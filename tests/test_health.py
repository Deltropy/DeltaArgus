"""Tests for 90-day own-rhythm silence detector and 5-class TOPIC_HEAL dispatcher."""

from __future__ import annotations

from datetime import date, timedelta

from argus.contracts import SourceProblemKind, TicketPriority, TicketType
from argus.fast_loop.health import (
    OutputEventStamp,
    TopicHealthSnapshot,
    build_heal_ticket,
    classify_topic_problems,
    compute_source_rhythm,
)


def test_rhythm_detector_respects_monthly_cadence_and_flags_broken_daily_source() -> None:
    today = date(2026, 12, 20)

    # Monthly blog: publishes every ~28 days, quiet for 25 days -> NOT overdue.
    monthly = [
        OutputEventStamp(today - timedelta(days=d), today - timedelta(days=d))
        for d in (81, 53, 25, 25)
    ]
    # Add 4th distinct day within 90d window (85, 60, 35, 10 -> median 25d, quiet 10d).
    monthly = [
        OutputEventStamp(today - timedelta(days=d), today - timedelta(days=d))
        for d in (85, 60, 35, 10)
    ]
    r_month = compute_source_rhythm(monthly, today=today)
    assert r_month.evidence_days == 4
    assert r_month.median_gap_days == 25.0
    assert not r_month.overdue

    # Daily feed: publishes every 1 day, then silent for 6 days (> 4 * 1) -> OVERDUE!
    daily = [
        OutputEventStamp(today - timedelta(days=d), today - timedelta(days=d))
        for d in (10, 9, 8, 7, 6)
    ]
    r_daily = compute_source_rhythm(daily, today=today)
    assert r_daily.median_gap_days == 1.0
    assert r_daily.quiet_days == 6
    assert r_daily.overdue


def test_first_import_backfill_collapses_to_single_arrival_day() -> None:
    today = date(2026, 12, 20)
    arrival = today - timedelta(days=20)
    # 10 historical articles spanning months all imported on one arrival day -> only 1 evidence day!
    backfill_only = [
        OutputEventStamp(today - timedelta(days=20 + i * 5), arrival, is_first_import=True)
        for i in range(10)
    ]
    r = compute_source_rhythm(backfill_only, today=today)
    assert r.evidence_days == 1
    assert r.median_gap_days is None
    assert not r.overdue


def test_heal_ticket_dispatch_for_fixable_problems() -> None:
    today = date(2026, 12, 20)
    rhythm = compute_source_rhythm([], today=today)

    healthy = TopicHealthSnapshot(
        topic_id="de_ba_jobs",
        consecutive_source_failures=1,
        runs_7d=20,
        zero_item_ok_runs_7d=0,
        noisy_revision_items_7d=0,
        schema_drift_detected=False,
        last_error=None,
        rhythm=rhythm,
    )
    assert classify_topic_problems(healthy) == []
    assert build_heal_ticket(healthy) is None

    broken = TopicHealthSnapshot(
        topic_id="de_daad_masters",
        consecutive_source_failures=5,
        runs_7d=20,
        zero_item_ok_runs_7d=6,
        noisy_revision_items_7d=0,
        schema_drift_detected=True,
        last_error="items path data.list did not resolve to an array",
        rhythm=rhythm,
    )
    problems = classify_topic_problems(broken)
    assert SourceProblemKind.FAILING in problems
    assert SourceProblemKind.UNSTABLE in problems
    assert SourceProblemKind.SCHEMA_DRIFT in problems

    ticket = build_heal_ticket(broken)
    assert ticket is not None
    assert ticket.type == TicketType.TOPIC_HEAL
    assert ticket.priority == TicketPriority.URGENT
    assert ticket.payload["strict_contract_lock"] is True
