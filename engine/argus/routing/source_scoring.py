"""A5 Dynamic Source Scoring & Lifecycle State Machine (active -> degraded -> quarantined -> retired)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiosqlite
import yaml

from argus.contracts import TopicConfig
from argus.routing.sources import SourceLifecycle, SourceRegistry, SourceTier

_AUTHORITY_BASE: dict[SourceTier, float] = {
    "T1": 1.0,
    "T1_5": 0.85,
    "T2": 0.65,
    "unknown": 0.45,
}
_REPRINT_DISCOUNT = 0.75
_DEFAULT_NEUTRAL_UPTIME = 0.75
_QUARANTINE_DAYS = 7
_RECOVERY_SUCCESS_STREAK = 2


@dataclass(frozen=True)
class SourceScorecard:
    """Explainable multi-factor quality score and lifecycle state for an information source."""

    source_id: str
    tier: SourceTier
    is_reprint: bool
    lifecycle_status: SourceLifecycle
    score: float
    authority_component: float
    reliability_component: float
    verifiability_component: float
    signal_quality_component: float
    freshness_component: float
    total_runs_30d: int = 0
    ok_runs_30d: int = 0
    consecutive_failures: int = 0
    consecutive_successes: int = 0
    heal_failures: int = 0
    status_reason: str | None = None
    quarantined_until: str | None = None
    retired_at: str | None = None


def compute_source_score(
    *,
    tier: SourceTier,
    is_reprint: bool,
    uptime_30d: float | None,
    avg_fill_rate: float = 1.0,
    verifiable_ratio: float = 1.0,
    noisy_ratio: float = 0.0,
    overdue: bool = False,
    lifecycle_status: SourceLifecycle = "active",
) -> tuple[float, dict[str, float]]:
    """Deterministic 5-factor source trust & operational quality score in [0.0, 1.0]."""
    auth = _AUTHORITY_BASE.get(tier, 0.45)
    if is_reprint:
        auth = round(auth * _REPRINT_DISCOUNT, 4)

    rel = (
        max(0.0, min(1.0, float(uptime_30d)))
        if uptime_30d is not None
        else _DEFAULT_NEUTRAL_UPTIME
    )
    ver = max(0.0, min(1.0, 0.5 * float(verifiable_ratio) + 0.5 * float(avg_fill_rate)))
    sig = max(0.0, min(1.0, 1.0 - max(0.0, min(1.0, float(noisy_ratio)))))
    fresh = 0.35 if overdue else 1.0

    components = {
        "authority": round(auth, 4),
        "reliability": round(rel, 4),
        "verifiability": round(ver, 4),
        "signal_quality": round(sig, 4),
        "freshness": round(fresh, 4),
    }
    if lifecycle_status == "retired":
        return 0.0, components

    composite = (
        0.25 * auth
        + 0.30 * rel
        + 0.20 * ver
        + 0.15 * sig
        + 0.10 * fresh
    )
    return round(max(0.0, min(1.0, composite)), 4), components


def _next_lifecycle_state(
    *,
    current: SourceLifecycle,
    score: float,
    total_runs: int,
    uptime: float,
    consecutive_failures: int,
    consecutive_successes: int,
    heal_failures: int,
    quarantined_until: str | None,
    now: datetime,
) -> tuple[SourceLifecycle, str | None, str | None, str | None]:
    """Evaluate deterministic active <-> degraded <-> quarantined -> retired transitions."""
    if consecutive_successes >= _RECOVERY_SUCCESS_STREAK:
        return "active", "recovered_consecutive_ok", None, None

    quarantine_expired = False
    if current == "quarantined" and quarantined_until:
        try:
            quarantine_expired = now >= datetime.fromisoformat(quarantined_until)
        except ValueError:
            quarantine_expired = False

    if (
        current == "retired"
        or consecutive_failures >= 8
        or (heal_failures >= 3 and consecutive_failures >= 5)
        or (quarantine_expired and consecutive_failures >= 1)
    ):
        reason = (
            f"auto_retired(consec_fail={consecutive_failures},heal_fail={heal_failures},score={score:.2f})"
        )
        return "retired", reason, quarantined_until, now.isoformat()

    if heal_failures >= 2 or consecutive_failures >= 5 or (total_runs >= 3 and score < 0.35):
        q_until = quarantined_until or (now + timedelta(days=_QUARANTINE_DAYS)).isoformat()
        reason = f"quarantined(consec_fail={consecutive_failures},heal_fail={heal_failures},score={score:.2f})"
        return "quarantined", reason, q_until, None

    if (
        consecutive_failures >= 3
        or (total_runs >= 3 and uptime < 0.60)
        or (total_runs >= 3 and score < 0.55)
    ):
        reason = f"degraded(consec_fail={consecutive_failures},uptime={uptime:.2f},score={score:.2f})"
        return "degraded", reason, None, None

    return "active", None, None, None


class SourceLifecycleManager:
    """Maintains rolling SQLite `source_metrics`, computes dynamic scorecards, and retires dead topics."""

    def __init__(self, db: aiosqlite.Connection, *, ema_alpha: float = 0.25) -> None:
        self._db = db
        self._alpha = min(0.9, max(0.05, ema_alpha))

    async def record_run_outcome(
        self,
        *,
        source_id: str,
        registry: SourceRegistry,
        ok: bool,
        fill_rate: float = 1.0,
        verifiable_ratio: float = 1.0,
        noisy_ratio: float = 0.0,
        overdue: bool = False,
        is_source_failure: bool = True,
        now: datetime | None = None,
        sync_registry: bool = False,
    ) -> SourceScorecard:
        """Record a fast-loop observation for `source_id`, recompute score, and advance lifecycle state."""
        ts = now or datetime.now(UTC)
        entry = registry.resolve(source_id)
        sid = entry.source_id
        is_reprint = bool(entry.reprint_of or entry.original_source_id)

        async with self._db.execute(
            "SELECT * FROM source_metrics WHERE source_id=?",
            (sid,),
        ) as cur:
            row = await cur.fetchone()

        if row is None:
            cur_status: SourceLifecycle = entry.lifecycle_status
            total_runs = 0
            ok_runs = 0
            consec_fail = 0
            consec_ok = 0
            heal_fails = 0
            avg_fill = 1.0
            ver_ratio = 1.0
            n_ratio = 0.0
            q_until: str | None = None
            ret_at: str | None = None
        else:
            cur_status = str(row["lifecycle_status"])  # type: ignore[assignment]
            total_runs = int(row["total_runs_30d"])
            ok_runs = int(row["ok_runs_30d"])
            consec_fail = int(row["consecutive_failures"])
            consec_ok = int(row["consecutive_successes"])
            heal_fails = int(row["heal_failures"])
            avg_fill = float(row["avg_fill_rate"])
            ver_ratio = float(row["verifiable_ratio"])
            n_ratio = float(row["noisy_ratio"])
            q_until = str(row["quarantined_until"]) if row["quarantined_until"] else None
            ret_at = str(row["retired_at"]) if row["retired_at"] else None

        if ok:
            total_runs += 1
            ok_runs += 1
            consec_fail = 0
            consec_ok += 1
            if consec_ok >= _RECOVERY_SUCCESS_STREAK:
                heal_fails = 0
            a = self._alpha
            avg_fill = round((1.0 - a) * avg_fill + a * max(0.0, min(1.0, fill_rate)), 4)
            ver_ratio = round((1.0 - a) * ver_ratio + a * max(0.0, min(1.0, verifiable_ratio)), 4)
            n_ratio = round((1.0 - a) * n_ratio + a * max(0.0, min(1.0, noisy_ratio)), 4)
        elif is_source_failure:
            total_runs += 1
            consec_fail += 1
            consec_ok = 0

        uptime = (ok_runs / total_runs) if total_runs > 0 else _DEFAULT_NEUTRAL_UPTIME
        provisional_score, _ = compute_source_score(
            tier=entry.tier,
            is_reprint=is_reprint,
            uptime_30d=uptime if total_runs > 0 else None,
            avg_fill_rate=avg_fill,
            verifiable_ratio=ver_ratio,
            noisy_ratio=n_ratio,
            overdue=overdue,
            lifecycle_status=cur_status,
        )
        next_status, reason, next_q_until, next_ret_at = _next_lifecycle_state(
            current=cur_status,
            score=provisional_score,
            total_runs=total_runs,
            uptime=uptime,
            consecutive_failures=consec_fail,
            consecutive_successes=consec_ok,
            heal_failures=heal_fails,
            quarantined_until=q_until,
            now=ts,
        )
        if next_status == "retired" and ret_at is not None:
            next_ret_at = ret_at

        final_score, comps = compute_source_score(
            tier=entry.tier,
            is_reprint=is_reprint,
            uptime_30d=uptime if total_runs > 0 else None,
            avg_fill_rate=avg_fill,
            verifiable_ratio=ver_ratio,
            noisy_ratio=n_ratio,
            overdue=overdue,
            lifecycle_status=next_status,
        )

        await self._db.execute(
            """
            INSERT INTO source_metrics
                (source_id, lifecycle_status, total_runs_30d, ok_runs_30d, consecutive_failures,
                 consecutive_successes, heal_failures, avg_fill_rate, verifiable_ratio, noisy_ratio,
                 score, status_reason, quarantined_until, retired_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_id) DO UPDATE SET
                lifecycle_status=excluded.lifecycle_status,
                total_runs_30d=excluded.total_runs_30d,
                ok_runs_30d=excluded.ok_runs_30d,
                consecutive_failures=excluded.consecutive_failures,
                consecutive_successes=excluded.consecutive_successes,
                heal_failures=excluded.heal_failures,
                avg_fill_rate=excluded.avg_fill_rate,
                verifiable_ratio=excluded.verifiable_ratio,
                noisy_ratio=excluded.noisy_ratio,
                score=excluded.score,
                status_reason=excluded.status_reason,
                quarantined_until=excluded.quarantined_until,
                retired_at=excluded.retired_at,
                updated_at=excluded.updated_at
            """,
            (
                sid,
                next_status,
                total_runs,
                ok_runs,
                consec_fail,
                consec_ok,
                heal_fails,
                avg_fill,
                ver_ratio,
                n_ratio,
                final_score,
                reason,
                next_q_until,
                next_ret_at,
                ts.isoformat(),
            ),
        )
        await self._db.commit()

        if sync_registry:
            registry.upsert_entry(
                entry.model_copy(update={"lifecycle_status": next_status, "score": final_score}),
                persist=True,
            )

        return SourceScorecard(
            source_id=sid,
            tier=entry.tier,
            is_reprint=is_reprint,
            lifecycle_status=next_status,
            score=final_score,
            authority_component=comps["authority"],
            reliability_component=comps["reliability"],
            verifiability_component=comps["verifiability"],
            signal_quality_component=comps["signal_quality"],
            freshness_component=comps["freshness"],
            total_runs_30d=total_runs,
            ok_runs_30d=ok_runs,
            consecutive_failures=consec_fail,
            consecutive_successes=consec_ok,
            heal_failures=heal_fails,
            status_reason=reason,
            quarantined_until=next_q_until,
            retired_at=next_ret_at,
        )

    async def record_heal_outcome(
        self,
        *,
        source_id: str,
        registry: SourceRegistry,
        healed: bool,
        now: datetime | None = None,
        sync_registry: bool = False,
    ) -> SourceScorecard:
        """Update heal failure counters; repeated heal failures escalate degraded -> quarantined -> retired."""
        ts = now or datetime.now(UTC)
        entry = registry.resolve(source_id)
        sid = entry.source_id
        async with self._db.execute("SELECT * FROM source_metrics WHERE source_id=?", (sid,)) as cur:
            row = await cur.fetchone()

        if row is None:
            await self.record_run_outcome(
                source_id=sid,
                registry=registry,
                ok=healed,
                is_source_failure=not healed,
                now=ts,
            )
            async with self._db.execute("SELECT * FROM source_metrics WHERE source_id=?", (sid,)) as cur:
                row = await cur.fetchone()
        assert row is not None

        heal_fails = 0 if healed else (int(row["heal_failures"]) + 1)
        await self._db.execute(
            "UPDATE source_metrics SET heal_failures=?, updated_at=? WHERE source_id=?",
            (heal_fails, ts.isoformat(), sid),
        )
        await self._db.commit()
        return await self.record_run_outcome(
            source_id=sid,
            registry=registry,
            ok=healed,
            is_source_failure=not healed,
            now=ts,
            sync_registry=sync_registry,
        )

    async def get_scorecard(
        self,
        source_id: str,
        registry: SourceRegistry,
    ) -> SourceScorecard:
        entry = registry.resolve(source_id)
        sid = entry.source_id
        is_reprint = bool(entry.reprint_of or entry.original_source_id)
        async with self._db.execute("SELECT * FROM source_metrics WHERE source_id=?", (sid,)) as cur:
            row = await cur.fetchone()
        if row is None:
            score, comps = compute_source_score(
                tier=entry.tier,
                is_reprint=is_reprint,
                uptime_30d=None,
                lifecycle_status=entry.lifecycle_status,
            )
            return SourceScorecard(
                source_id=sid,
                tier=entry.tier,
                is_reprint=is_reprint,
                lifecycle_status=entry.lifecycle_status,
                score=score,
                authority_component=comps["authority"],
                reliability_component=comps["reliability"],
                verifiability_component=comps["verifiability"],
                signal_quality_component=comps["signal_quality"],
                freshness_component=comps["freshness"],
            )

        total_runs = int(row["total_runs_30d"])
        ok_runs = int(row["ok_runs_30d"])
        uptime = (ok_runs / total_runs) if total_runs > 0 else None
        status: SourceLifecycle = str(row["lifecycle_status"])  # type: ignore[assignment]
        score, comps = compute_source_score(
            tier=entry.tier,
            is_reprint=is_reprint,
            uptime_30d=uptime,
            avg_fill_rate=float(row["avg_fill_rate"]),
            verifiable_ratio=float(row["verifiable_ratio"]),
            noisy_ratio=float(row["noisy_ratio"]),
            lifecycle_status=status,
        )
        return SourceScorecard(
            source_id=sid,
            tier=entry.tier,
            is_reprint=is_reprint,
            lifecycle_status=status,
            score=score,
            authority_component=comps["authority"],
            reliability_component=comps["reliability"],
            verifiability_component=comps["verifiability"],
            signal_quality_component=comps["signal_quality"],
            freshness_component=comps["freshness"],
            total_runs_30d=total_runs,
            ok_runs_30d=ok_runs,
            consecutive_failures=int(row["consecutive_failures"]),
            consecutive_successes=int(row["consecutive_successes"]),
            heal_failures=int(row["heal_failures"]),
            status_reason=str(row["status_reason"]) if row["status_reason"] else None,
            quarantined_until=str(row["quarantined_until"]) if row["quarantined_until"] else None,
            retired_at=str(row["retired_at"]) if row["retired_at"] else None,
        )

    async def list_scorecards(self, registry: SourceRegistry) -> list[SourceScorecard]:
        seen: set[str] = set()
        cards: list[SourceScorecard] = []
        for entry in registry.all_entries():
            seen.add(entry.source_id.lower())
            cards.append(await self.get_scorecard(entry.source_id, registry))
        async with self._db.execute("SELECT source_id FROM source_metrics") as cur:
            rows = list(await cur.fetchall())
        for row in rows:
            sid = str(row["source_id"])
            if sid.lower() not in seen:
                seen.add(sid.lower())
                cards.append(await self.get_scorecard(sid, registry))
        return sorted(cards, key=lambda c: (-c.score, c.source_id))


def retire_dead_topic_if_needed(
    *,
    workspace_root: Path,
    topic_id: str,
    scorecard: SourceScorecard,
    registry: SourceRegistry | None = None,
    now: datetime | None = None,
) -> bool:
    """Pause an active Topic whose primary source has entered 'retired' status and log retirement."""
    if scorecard.lifecycle_status != "retired":
        return False
    topic_yaml = workspace_root / "topics" / topic_id / "topic.yaml"
    if not topic_yaml.exists():
        return False
    raw: dict[str, Any] = yaml.safe_load(topic_yaml.read_text(encoding="utf-8"))
    if raw.get("status") != "active":
        return False

    raw["status"] = "paused"
    TopicConfig.model_validate(raw)
    topic_yaml.write_text(
        yaml.safe_dump(raw, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )

    if registry is not None:
        entry = registry.resolve(scorecard.source_id)
        registry.upsert_entry(
            entry.model_copy(update={"lifecycle_status": "retired", "score": 0.0}),
            persist=True,
        )

    ts = now or datetime.now(UTC)
    runs_dir = workspace_root / "memory" / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    log_file = runs_dir / f"{ts.strftime('%Y-%m-%d')}.md"
    with log_file.open("a", encoding="utf-8") as fh:
        fh.write(
            f"- [{ts.strftime('%H:%M:%SZ')}] RETIRE topic={topic_id} source={scorecard.source_id} "
            f"reason={scorecard.status_reason or 'retired'}\n"
        )
    return True
