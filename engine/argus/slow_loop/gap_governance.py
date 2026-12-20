"""A3 Knowledge-Gap governance: scope+question deduplication, cooldown, attempt cap, and cumulative budget."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

import aiosqlite

from argus.contracts import TicketReceipt

_WS_RE = re.compile(r"\s+")

DEFAULT_GAP_COOLDOWN_MINUTES = 60
DEFAULT_GAP_MAX_ATTEMPTS = 3
DEFAULT_GAP_MAX_CUMULATIVE_COST_USD = 1.00
DEFAULT_GAP_MAX_NO_PROGRESS = 2


def compute_gap_fingerprint(scope_key: str, question: str) -> str:
    """Deterministic fingerprint deduplicating identical knowledge gaps by normalized scope & question."""
    norm_scope = _WS_RE.sub(" ", scope_key.strip().lower())
    norm_q = _WS_RE.sub(" ", question.strip().lower())
    return hashlib.sha256(f"{norm_scope}::{norm_q}".encode()).hexdigest()[:24]


@dataclass(frozen=True)
class GapAdmissionDecision:
    allowed: bool
    gap_fingerprint: str
    reason: Literal[
        "admitted",
        "cooldown_active",
        "max_attempts_reached",
        "cumulative_budget_exceeded",
        "no_progress_stopped",
    ]
    attempts_so_far: int = 0
    cumulative_cost_usd: float = 0.0
    last_ticket_id: str | None = None


class GapGovernanceGuard:
    """SQLite-backed guard preventing infinite DeltaWorld knowledge-gap retry loops & budget burn."""

    def __init__(
        self,
        db: aiosqlite.Connection,
        *,
        cooldown_minutes: int = DEFAULT_GAP_COOLDOWN_MINUTES,
        max_attempts: int = DEFAULT_GAP_MAX_ATTEMPTS,
        max_cumulative_cost_usd: float = DEFAULT_GAP_MAX_CUMULATIVE_COST_USD,
        max_no_progress: int = DEFAULT_GAP_MAX_NO_PROGRESS,
    ) -> None:
        self._db = db
        self._cooldown_minutes = max(0, cooldown_minutes)
        self._max_attempts = max(1, max_attempts)
        self._max_cumulative_cost_usd = max(0.01, max_cumulative_cost_usd)
        self._max_no_progress = max(1, max_no_progress)

    async def admit_gap(
        self,
        *,
        gap_id: str,
        scope_key: str,
        question: str,
        ticket_id: str,
        planned_cost_usd: float = 0.0,
        now: datetime | None = None,
    ) -> GapAdmissionDecision:
        """Check dedup/cooldown/attempt/budget/no-progress guards and reserve an attempt if admitted."""
        ts = now or datetime.now(UTC)
        fp = compute_gap_fingerprint(scope_key, question)

        async with self._db.execute(
            """
            SELECT attempts, cumulative_cost_usd, cooldown_until, last_ticket_id, no_progress_streak
            FROM gap_governance
            WHERE gap_fingerprint=?
            """,
            (fp,),
        ) as cur:
            row = await cur.fetchone()

        if row is not None:
            attempts = int(row["attempts"])
            cum_cost = float(row["cumulative_cost_usd"])
            last_tkt = str(row["last_ticket_id"]) if row["last_ticket_id"] else None
            no_prog = int(row["no_progress_streak"])
            cd_raw = row["cooldown_until"]

            if no_prog >= self._max_no_progress:
                return GapAdmissionDecision(
                    allowed=False,
                    gap_fingerprint=fp,
                    reason="no_progress_stopped",
                    attempts_so_far=attempts,
                    cumulative_cost_usd=cum_cost,
                    last_ticket_id=last_tkt,
                )
            if attempts >= self._max_attempts:
                return GapAdmissionDecision(
                    allowed=False,
                    gap_fingerprint=fp,
                    reason="max_attempts_reached",
                    attempts_so_far=attempts,
                    cumulative_cost_usd=cum_cost,
                    last_ticket_id=last_tkt,
                )
            if cum_cost >= self._max_cumulative_cost_usd or (cum_cost + planned_cost_usd) > (
                self._max_cumulative_cost_usd + 1e-9
            ):
                return GapAdmissionDecision(
                    allowed=False,
                    gap_fingerprint=fp,
                    reason="cumulative_budget_exceeded",
                    attempts_so_far=attempts,
                    cumulative_cost_usd=cum_cost,
                    last_ticket_id=last_tkt,
                )
            if cd_raw:
                try:
                    cd_dt = datetime.fromisoformat(str(cd_raw))
                    if ts < cd_dt:
                        return GapAdmissionDecision(
                            allowed=False,
                            gap_fingerprint=fp,
                            reason="cooldown_active",
                            attempts_so_far=attempts,
                            cumulative_cost_usd=cum_cost,
                            last_ticket_id=last_tkt,
                        )
                except ValueError:
                    pass

            new_attempts = attempts + 1
            next_cd = (ts + timedelta(minutes=self._cooldown_minutes)).isoformat()
            await self._db.execute(
                """
                UPDATE gap_governance
                SET attempts=?, last_attempt_at=?, cooldown_until=?, last_ticket_id=?
                WHERE gap_fingerprint=?
                """,
                (new_attempts, ts.isoformat(), next_cd, ticket_id, fp),
            )
            await self._db.commit()
            return GapAdmissionDecision(
                allowed=True,
                gap_fingerprint=fp,
                reason="admitted",
                attempts_so_far=new_attempts,
                cumulative_cost_usd=cum_cost,
                last_ticket_id=ticket_id,
            )

        next_cd = (ts + timedelta(minutes=self._cooldown_minutes)).isoformat()
        await self._db.execute(
            """
            INSERT INTO gap_governance
                (gap_fingerprint, gap_id, scope_key, question, attempts, cumulative_cost_usd,
                 last_attempt_at, cooldown_until, last_ticket_id, last_outcome, no_progress_streak)
            VALUES (?, ?, ?, ?, 1, 0.0, ?, ?, ?, NULL, 0)
            """,
            (fp, gap_id, scope_key, question, ts.isoformat(), next_cd, ticket_id),
        )
        await self._db.commit()
        return GapAdmissionDecision(
            allowed=True,
            gap_fingerprint=fp,
            reason="admitted",
            attempts_so_far=1,
            cumulative_cost_usd=0.0,
            last_ticket_id=ticket_id,
        )

    async def record_receipt(
        self,
        *,
        gap_fingerprint: str,
        receipt: TicketReceipt,
    ) -> None:
        """Update cumulative spend and no-progress streak from a settled TicketReceipt."""
        async with self._db.execute(
            "SELECT cumulative_cost_usd, no_progress_streak FROM gap_governance WHERE gap_fingerprint=?",
            (gap_fingerprint,),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return
        new_cost = round(float(row["cumulative_cost_usd"]) + max(0.0, receipt.metrics.cost_usd), 6)
        made_progress = bool(receipt.new_event_ids) and not receipt.no_new_evidence
        new_streak = 0 if made_progress else (int(row["no_progress_streak"]) + 1)
        await self._db.execute(
            """
            UPDATE gap_governance
            SET cumulative_cost_usd=?, last_outcome=?, no_progress_streak=?
            WHERE gap_fingerprint=?
            """,
            (new_cost, receipt.outcome.value, new_streak, gap_fingerprint),
        )
        await self._db.commit()
