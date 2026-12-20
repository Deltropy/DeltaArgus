"""Idempotent paid-request receipt ledger & rolling budget circuit breaker (ported from AIHOT receipts.ts)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import aiosqlite

PROVIDER_STOP_SECONDS = 900


class BudgetExceededError(RuntimeError):
    """Raised when a service's rolling rate/cost budget or provider stop cooldown is active."""

    def __init__(self, service: str, window: str, retry_after_sec: int) -> None:
        super().__init__(f"Budget for {service} exhausted ({window})")
        self.service = service
        self.window = window
        self.retry_after_sec = retry_after_sec


class ReceiptBusyError(RuntimeError):
    """Raised when the exact same logical paid request is currently in flight."""


class ReceiptUnknownError(RuntimeError):
    """Raised when a prior attempt crashed/timed out and may have been billed."""

    def __init__(self, receipt_id: int, message: str) -> None:
        super().__init__(message)
        self.receipt_id = receipt_id


class ProviderRejectedError(RuntimeError):
    """Raised when the upstream provider explicitly refused (and did not bill) the request."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        spending_refused: bool = False,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable
        self.spending_refused = spending_refused


@dataclass(frozen=True)
class ReceiptRequest:
    service: str
    purpose: str
    identity: Any
    model: str | None = None
    prompt_hash: str = "-"
    subject: str | None = None
    attempt_tag: str = "0"


@dataclass(frozen=True)
class CallOutcome:
    response: Any
    cost_usd: float = 0.0


@dataclass(frozen=True)
class ReceiptResult:
    receipt_id: int
    response: Any
    reused: bool


def stable_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def logical_key_for(req: ReceiptRequest) -> str:
    digest = hashlib.sha256(stable_json(req.identity).encode("utf-8")).hexdigest()
    return f"{req.service}:{req.purpose}:{req.model or '-'}:{req.prompt_hash}:{digest}:{req.attempt_tag}"


def _stop_key(service: str, model: str | None) -> str:
    return f"{service}:{model or '*'}"


def _utc_now() -> datetime:
    return datetime.now(UTC)


class PaidReceiptLedger:
    """Guarantees every logical paid call executes at most once and respects rolling budgets."""

    def __init__(self, db: aiosqlite.Connection) -> None:
        self._db = db
        self._lock = asyncio.Lock()

    async def set_budget(
        self,
        service: str,
        *,
        per_minute: int,
        per_hour: int,
        per_day: int,
        daily_cost_usd: float,
    ) -> None:
        async with self._lock:
            await self._db.execute(
                """
                INSERT INTO service_budgets (service, per_minute, per_hour, per_day, daily_cost_usd)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(service) DO UPDATE SET
                    per_minute=excluded.per_minute,
                    per_hour=excluded.per_hour,
                    per_day=excluded.per_day,
                    daily_cost_usd=excluded.daily_cost_usd
                """,
                (service, per_minute, per_hour, per_day, daily_cost_usd),
            )
            await self._db.commit()

    async def release_unknown(self, receipt_id: int, note: str, *, auto_released: bool = False) -> bool:
        """Release an unknown-outcome receipt so a caller may explicitly retry it once."""
        now_iso = _utc_now().isoformat()
        async with self._lock:
            cur = await self._db.execute(
                "UPDATE receipts SET status='failed', error=?, updated_at=? WHERE id=? AND status='unknown'",
                (note[:500], now_iso, receipt_id),
            )
            if cur.rowcount == 0:
                return False
            await self._db.execute(
                """
                UPDATE receipt_attempts
                SET status='failed', error=?, auto_released=?
                WHERE receipt_id=? AND status='unknown'
                """,
                (note[:500], 1 if auto_released else 0, receipt_id),
            )
            await self._db.commit()
            return True

    async def _check_budget_locked(self, service: str, model: str | None, now: datetime) -> None:
        skey = _stop_key(service, model)
        async with self._db.execute(
            "SELECT until_iso FROM provider_stops WHERE stop_key=?", (skey,)
        ) as cur:
            stop_row = await cur.fetchone()
        if stop_row is not None:
            until = datetime.fromisoformat(str(stop_row["until_iso"]))
            if until > now:
                raise BudgetExceededError(service, "provider_stop", max(1, int((until - now).total_seconds())))

        async with self._db.execute(
            "SELECT per_minute, per_hour, per_day, daily_cost_usd FROM service_budgets WHERE service=?",
            (service,),
        ) as cur:
            budget = await cur.fetchone()
        if budget is None:
            return
        if budget["per_minute"] <= 0 or budget["per_hour"] <= 0 or budget["per_day"] <= 0:
            raise BudgetExceededError(service, "stopped", 3600)

        t_min = (now - timedelta(minutes=1)).isoformat()
        t_hour = (now - timedelta(hours=1)).isoformat()
        t_day = (now - timedelta(days=1)).isoformat()
        async with self._db.execute(
            """
            SELECT
                SUM(CASE WHEN started_at > ? THEN 1 ELSE 0 END) AS c_min,
                SUM(CASE WHEN started_at > ? THEN 1 ELSE 0 END) AS c_hour,
                COUNT(*) AS c_day,
                COALESCE(SUM(cost_usd), 0.0) AS day_cost
            FROM receipt_attempts
            WHERE service=? AND started_at > ?
            """,
            (t_min, t_hour, service, t_day),
        ) as cur:
            counts = await cur.fetchone()
        assert counts is not None
        if (counts["c_min"] or 0) >= budget["per_minute"]:
            raise BudgetExceededError(service, "minute", 60)
        if (counts["c_hour"] or 0) >= budget["per_hour"]:
            raise BudgetExceededError(service, "hour", 600)
        if (counts["c_day"] or 0) >= budget["per_day"]:
            raise BudgetExceededError(service, "day", 3600)
        if float(counts["day_cost"] or 0.0) >= float(budget["daily_cost_usd"]):
            raise BudgetExceededError(service, "daily_cost_usd", 3600)

    async def execute(
        self,
        req: ReceiptRequest,
        call: Callable[[], Awaitable[CallOutcome]],
    ) -> ReceiptResult:
        """Reserve receipt under budget lock, execute once, persist raw answer before returning."""
        lkey = logical_key_for(req)
        now = _utc_now()
        now_iso = now.isoformat()

        async with self._lock:
            async with self._db.execute(
                "SELECT id, status, response_json, attempts FROM receipts WHERE logical_key=?",
                (lkey,),
            ) as cur:
                existing = await cur.fetchone()

            if existing is not None:
                status = str(existing["status"])
                rid = int(existing["id"])
                if status in ("received", "completed"):
                    return ReceiptResult(rid, json.loads(str(existing["response_json"])), reused=True)
                if status == "pending":
                    raise ReceiptBusyError(f"Receipt {rid} is currently in flight")
                if status == "unknown":
                    raise ReceiptUnknownError(rid, f"Receipt {rid} has unknown billing outcome; release before retry")
                # status == 'failed' -> allowed to retry under budget check.
                await self._check_budget_locked(req.service, req.model, now)
                attempt_no = int(existing["attempts"]) + 1
                await self._db.execute(
                    "UPDATE receipts SET status='pending', attempts=?, error=NULL, updated_at=? WHERE id=?",
                    (attempt_no, now_iso, rid),
                )
                receipt_id = rid
            else:
                await self._check_budget_locked(req.service, req.model, now)
                attempt_no = 1
                cur_ins = await self._db.execute(
                    """
                    INSERT INTO receipts (logical_key, service, model, purpose, subject, status, attempts, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, 'pending', 1, ?, ?)
                    """,
                    (lkey, req.service, req.model, req.purpose, req.subject, now_iso, now_iso),
                )
                assert cur_ins.lastrowid is not None
                receipt_id = int(cur_ins.lastrowid)

            cur_att = await self._db.execute(
                """
                INSERT INTO receipt_attempts (receipt_id, attempt, service, model, status, started_at)
                VALUES (?, ?, ?, ?, 'pending', ?)
                """,
                (receipt_id, attempt_no, req.service, req.model, now_iso),
            )
            assert cur_att.lastrowid is not None
            attempt_id = int(cur_att.lastrowid)
            await self._db.commit()

        started = time.perf_counter()
        try:
            outcome = await call()
        except Exception as exc:
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            fin_iso = _utc_now().isoformat()
            is_rejected = isinstance(exc, ProviderRejectedError)
            new_status = "failed" if is_rejected else "unknown"
            err_msg = str(exc)[:1000]
            async with self._lock:
                await self._db.execute(
                    "UPDATE receipts SET status=?, error=?, updated_at=? WHERE id=?",
                    (new_status, err_msg, fin_iso, receipt_id),
                )
                await self._db.execute(
                    "UPDATE receipt_attempts SET status=?, error=?, latency_ms=?, finished_at=? WHERE id=?",
                    (new_status, err_msg, elapsed_ms, fin_iso, attempt_id),
                )
                if isinstance(exc, ProviderRejectedError) and exc.spending_refused:
                    until_iso = (_utc_now() + timedelta(seconds=PROVIDER_STOP_SECONDS)).isoformat()
                    await self._db.execute(
                        """
                        INSERT INTO provider_stops (stop_key, until_iso, refused_at, reason)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(stop_key) DO UPDATE SET
                            until_iso=excluded.until_iso, refused_at=excluded.refused_at, reason=excluded.reason
                        """,
                        (_stop_key(req.service, req.model), until_iso, fin_iso, err_msg),
                    )
                await self._db.commit()
            if new_status == "unknown":
                raise ReceiptUnknownError(receipt_id, err_msg) from exc
            raise

        elapsed_ms = int((time.perf_counter() - started) * 1000)
        fin_iso = _utc_now().isoformat()
        payload_str = json.dumps(outcome.response, ensure_ascii=False)
        async with self._lock:
            await self._db.execute(
                """
                UPDATE receipts
                SET status='received', response_json=?, cost_usd=?, updated_at=?
                WHERE id=?
                """,
                (payload_str, outcome.cost_usd, fin_iso, receipt_id),
            )
            await self._db.execute(
                """
                UPDATE receipt_attempts
                SET status='received', cost_usd=?, latency_ms=?, finished_at=?
                WHERE id=?
                """,
                (outcome.cost_usd, elapsed_ms, fin_iso, attempt_id),
            )
            await self._db.execute(
                "DELETE FROM provider_stops WHERE stop_key=?", (_stop_key(req.service, req.model),)
            )
            await self._db.commit()

        return ReceiptResult(receipt_id, outcome.response, reused=False)
