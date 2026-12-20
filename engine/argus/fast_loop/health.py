"""90-day own-rhythm silence detector and 5-class TOPIC_HEAL dispatcher (ported from AIHOT health.ts)."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from statistics import median

from argus.contracts import (
    SourceProblemKind,
    TicketEnvelope,
    TicketPriority,
    TicketRequester,
    TicketType,
)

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
