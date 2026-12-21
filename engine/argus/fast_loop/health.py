"""90-day own-rhythm silence detector and 5-class TOPIC_HEAL dispatcher (ported from AIHOT health.ts)."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from statistics import median
from typing import Literal

import aiosqlite

from argus.contracts import (
    SourceProblemKind,
    TicketEnvelope,
    TicketPriority,
    TicketRequester,
    TicketType,
)
from argus.storage.receipts import BudgetExceededError, ProviderRejectedError

FailureCause = Literal["budget", "provider", "source"]
BUDGET_COOLDOWN_MINUTES = 15
MAX_SOURCE_BACKOFF_MINUTES = 360

RHYTHM_WINDOW_DAYS = 90
RHYTHM_MIN_DAYS = 4
RHYTHM_MULTIPLE = 4.0
CONSECUTIVE_FAIL_THRESHOLD = 5
UNSTABLE_MIN_COUNT = 5
UNSTABLE_MIN_RATIO = 0.10
REPEATED_REVISION_THRESHOLD = 5


@dataclass(frozen=True)
class OutputEventStamp:
    occurred_date: date
    discovered_date: date
    is_first_import: bool = False


@dataclass(frozen=True)
class SourceRhythm:
    evidence_days: int
    median_gap_days: float | None
    quiet_days: int | None
    multiple: float | None
    overdue: bool


@dataclass(frozen=True)
class TopicHealthSnapshot:
    topic_id: str
    consecutive_source_failures: int
    runs_7d: int
    zero_item_ok_runs_7d: int
    noisy_revision_items_7d: int
    schema_drift_detected: bool
    last_error: str | None
    rhythm: SourceRhythm


def compute_source_rhythm(
    events: Sequence[OutputEventStamp],
    *,
    today: date,
) -> SourceRhythm:
    """Measure a source's own publication rhythm over the last 90 days.

    First-import backfill collapses to its single arrival day so historical archives
    never inflate the median gap or mask a source that has since gone dead.
    """
    window_start = date.fromordinal(today.toordinal() - RHYTHM_WINDOW_DAYS)
    dated_days: set[date] = set()
    for ev in events:
        day = ev.discovered_date if ev.is_first_import else ev.occurred_date
        if window_start <= day <= today:
            dated_days.add(day)

    if not dated_days:
        return SourceRhythm(0, None, None, None, False)

    ordered = sorted(dated_days)
    quiet_days = (today - ordered[-1]).days
    if len(ordered) < RHYTHM_MIN_DAYS:
        return SourceRhythm(len(ordered), None, quiet_days, None, False)

    gaps = [(ordered[i] - ordered[i - 1]).days for i in range(1, len(ordered))]
    med_gap = float(median(gaps))
    if med_gap <= 0:
        return SourceRhythm(len(ordered), med_gap, quiet_days, None, False)

    mult = quiet_days / med_gap
    return SourceRhythm(
        evidence_days=len(ordered),
        median_gap_days=med_gap,
        quiet_days=quiet_days,
        multiple=round(mult, 2),
        overdue=mult > RHYTHM_MULTIPLE,
    )


def classify_topic_problems(snap: TopicHealthSnapshot) -> list[SourceProblemKind]:
    """Identify fixable problems without letting budget/provider hiccups trigger false heals."""
    problems: list[SourceProblemKind] = []
    if snap.consecutive_source_failures >= CONSECUTIVE_FAIL_THRESHOLD:
        problems.append(SourceProblemKind.FAILING)
    if (
        snap.runs_7d > 0
        and snap.zero_item_ok_runs_7d >= UNSTABLE_MIN_COUNT
        and (snap.zero_item_ok_runs_7d / snap.runs_7d) >= UNSTABLE_MIN_RATIO
    ):
        problems.append(SourceProblemKind.UNSTABLE)
    if snap.noisy_revision_items_7d >= REPEATED_REVISION_THRESHOLD:
        problems.append(SourceProblemKind.REVISIONS)
    if snap.schema_drift_detected:
        problems.append(SourceProblemKind.SCHEMA_DRIFT)
    if snap.rhythm.overdue:
        problems.append(SourceProblemKind.OVERDUE)
    return problems


def build_heal_ticket(
    snap: TopicHealthSnapshot,
    *,
    now: datetime | None = None,
) -> TicketEnvelope | None:
    """Create an idempotent TOPIC_HEAL ticket if fixable problems exist."""
    problems = classify_topic_problems(snap)
    if not problems:
        return None
    ts = now or datetime.now(UTC)
    day_bucket = ts.strftime("%Y-%m-%d")
    primary = problems[0]
    idem = hashlib.sha256(f"TOPIC_HEAL:{snap.topic_id}:{primary.value}:{day_bucket}".encode()).hexdigest()[:24]
    priority = (
        TicketPriority.URGENT
        if primary in (SourceProblemKind.FAILING, SourceProblemKind.SCHEMA_DRIFT)
        else TicketPriority.NORMAL
    )
    return TicketEnvelope(
        ticket_id=f"tkt_heal_{snap.topic_id}_{ts.strftime('%Y%m%d%H%M%S')}",
        type=TicketType.TOPIC_HEAL,
        topic_id=snap.topic_id,
        idempotency_key=f"heal:{idem}",
        priority=priority,
        requester=TicketRequester(kind="fast_loop_monitor", ref_id="health_monitor"),
        created_at=ts,
        payload={
            "problems": [p.value for p in problems],
            "consecutive_failures": snap.consecutive_source_failures,
            "last_error": snap.last_error,
            "quiet_days": snap.rhythm.quiet_days,
            "median_gap_days": snap.rhythm.median_gap_days,
            "strict_contract_lock": True,
        },
    )


def classify_failure_cause(exc: BaseException) -> FailureCause:
    """3-way failure attribution separating budget/provider hiccups from genuine source breakage."""
    if isinstance(exc, BudgetExceededError):
        return "budget"
    if isinstance(exc, ProviderRejectedError):
        if exc.spending_refused or exc.status_code == 402:
            return "budget"
        if exc.retryable or (exc.status_code is not None and exc.status_code >= 500):
            return "provider"
    msg = str(exc).lower()
    if "402" in msg or "budget" in msg or "out of credits" in msg or "provider_stop" in msg:
        return "budget"
    if "503" in msg and ("firecrawl" in msg or "jina" in msg or "tavily" in msg):
        return "provider"
    return "source"


def compute_backoff_until(
    cause: FailureCause,
    fail_count: int,
    *,
    now: datetime,
) -> datetime | None:
    """Compute next allowed fetch time: budget=15m, provider=None, source=exp backoff capped at 6h."""
    if cause == "budget":
        return now + timedelta(minutes=BUDGET_COOLDOWN_MINUTES)
    if cause == "provider":
        return None
    step = max(0, fail_count - 1)
    minutes = min(MAX_SOURCE_BACKOFF_MINUTES, 15 * (2**step))
    return now + timedelta(minutes=minutes)


async def record_topic_run_log(
    db: aiosqlite.Connection,
    *,
    topic_id: str,
    started_at: datetime,
    status: Literal["ok", "failed", "budget", "provider"],
    fetched_count: int = 0,
    created_count: int = 0,
    updated_count: int = 0,
    error: str | None = None,
) -> None:
    """Persist per-run telemetry into SQLite `topic_run_logs` for 7-day health & instability triage."""
    await db.execute(
        """
        INSERT INTO topic_run_logs
            (topic_id, started_at, status, fetched_count, created_count, updated_count, error)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            topic_id,
            started_at.isoformat(),
            status,
            fetched_count,
            created_count,
            updated_count,
            error[:500] if error else None,
        ),
    )
    await db.commit()


@dataclass(frozen=True)
class HealthWindow7d:
    runs_7d: int
    zero_item_ok_runs_7d: int
    noisy_revision_items_7d: int


async def query_health_window_7d(
    db: aiosqlite.Connection,
    topic_id: str,
    *,
    now: datetime | None = None,
) -> HealthWindow7d:
    """Query real 7-day run telemetry and repeated-revision noise counts from SQLite."""
    ts = now or datetime.now(UTC)
    cutoff_iso = (ts - timedelta(days=7)).isoformat()

    async with db.execute(
        """
        SELECT
            COUNT(*) AS total_runs,
            SUM(CASE WHEN status = 'ok' AND fetched_count = 0 THEN 1 ELSE 0 END) AS zero_ok_runs
        FROM topic_run_logs
        WHERE topic_id = ? AND started_at >= ? AND status IN ('ok', 'failed')
        """,
        (topic_id, cutoff_iso),
    ) as cur:
        run_row = await cur.fetchone()
    runs_7d = int(run_row["total_runs"]) if run_row and run_row["total_runs"] else 0
    zero_ok = int(run_row["zero_ok_runs"]) if run_row and run_row["zero_ok_runs"] else 0

    async with db.execute(
        """
        SELECT COALESCE(MAX(rev_cnt), 0) AS max_revisions
        FROM (
            SELECT COUNT(*) AS rev_cnt
            FROM stream_outbox
            WHERE topic_id = ? AND created_at >= ?
            GROUP BY item_key
        )
        """,
        (topic_id, cutoff_iso),
    ) as cur:
        rev_row = await cur.fetchone()
    noisy_items = int(rev_row["max_revisions"]) if rev_row and rev_row["max_revisions"] else 0

    return HealthWindow7d(
        runs_7d=runs_7d,
        zero_item_ok_runs_7d=zero_ok,
        noisy_revision_items_7d=noisy_items,
    )
