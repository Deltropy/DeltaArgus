"""Tests for Phase 3: Pub/Sub Event Bus, Ranking/Decay, Memory Curator, ArgusBench, and CLI."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from argus.cli import main as cli_main
from argus.contracts import AcquisitionTier, SnapshotEvent, SourceWeightMeta
from argus.eval.bench import (
    BenchEvalRow,
    assert_consistent_multi_model_gold,
    compute_dual_denominator_metrics,
    parse_gold_jsonl,
)
from argus.fast_loop.event_bus import PubSubEventBus
from argus.ranking import (
    EvidenceCandidate,
    SignalObservation,
    SourceClock,
    behind_source_ids,
    compute_time_decayed_heat,
    pick_representative,
)
from argus.slow_loop.memory_curator import promote_to_strategies, scan_promotion_candidates
from argus.storage.db import open_db

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = REPO_ROOT / "workspace"


async def test_pubsub_event_bus_routes_by_filter_ignores_backfill_and_enforces_cooldown(tmp_path: Path) -> None:
    db = await open_db(tmp_path / "argus.db")
    try:
        bus = PubSubEventBus(db, WORKSPACE)
        now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)

        # Backfill event MUST NEVER wake any Project.
        backfill_ev = SnapshotEvent(
            event_id="evt_bf",
            topic_id="de_ba_jobs",
            source_id="rest.arbeitsagentur.de",
            url="https://example.de/1",
            canonical_hash="a" * 32,
            fetched_at=now,
            backfill_reason="first-import",
            active_tier=AcquisitionTier.L0A,
            payload={"job_type": "ausbildung", "title": "Fachinformatiker Ausbildung Berlin"},
            source_meta=SourceWeightMeta(source_id="rest.arbeitsagentur.de", tier="T1"),
        )
        assert await bus.route_snapshot(backfill_ev, change_kind="created", now=now) == []

        # Live Ausbildung item wakes de_migration_ausbildung (NOT de_migration_master).
        live_ev = backfill_ev.model_copy(update={"event_id": "evt_live_1", "backfill_reason": None})
        w1 = await bus.route_snapshot(live_ev, change_kind="created", now=now)
        assert [w.project_id for w in w1] == ["de_migration_ausbildung"]
        assert w1[0].matched_trigger == "new_item"

        # Within 360m cooldown window -> suppressed!
        live_ev2 = live_ev.model_copy(update={"event_id": "evt_live_2"})
        assert await bus.route_snapshot(live_ev2, change_kind="created", now=now + timedelta(minutes=30)) == []

        # After cooldown expires (361m) -> wakes again!
        w3 = await bus.route_snapshot(live_ev2, change_kind="created", now=now + timedelta(minutes=361))
        assert [w.project_id for w in w3] == ["de_migration_ausbildung"]
    finally:
        await db.close()


def test_time_decayed_heat_deduplicates_owner_and_guards_lagging_sources() -> None:
    at = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    old_since = at - timedelta(days=30)

    # Same owner_entity_id posting twice counts ONLY ONCE per window.
    obs = [
        SignalObservation("s1", at - timedelta(hours=1), old_since, owner_entity_id="openai"),
        SignalObservation("s2", at - timedelta(hours=2), old_since, owner_entity_id="openai"),
        SignalObservation("s3", at - timedelta(hours=24), old_since, community_author="alice"),
        SignalObservation("s4", at - timedelta(hours=1), old_since, community_author="bob"),
    ]
    res = compute_time_decayed_heat(obs, at=at)
    assert res.participant_count == 3  # openai(1) + alice(1) + bob(1)
    assert res.heat > 20.0

    # Source clock guard flags sources lagging > max(3*interval, 90m).
    clocks = [
        SourceClock("s1", at - timedelta(minutes=20), interval_minutes=15),
        SourceClock("s_lag", at - timedelta(hours=3), interval_minutes=30),
    ]
    assert behind_source_ids(clocks, at=at) == {"s_lag"}


def test_pick_representative_authority_order() -> None:
    t = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    media = EvidenceCandidate("m1", "T2", None, None, ("daad",), True, 95.0, t)
    org_account = EvidenceCandidate("o1", "T1_5", "daad", "organization", ("daad",), False, 70.0, t)
    first_party = EvidenceCandidate("f1", "T1", "daad", None, ("daad",), False, 65.0, t)

    assert pick_representative([media, org_account]).item_id == "o1"
    assert pick_representative([media, org_account, first_party]).item_id == "f1"


def test_memory_curator_enforces_min_occurrences_promotion_guard(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    shutil.copytree(WORKSPACE / "memory", ws / "memory")
    log_file = ws / "memory" / "runs" / "2026-12-20.md"
    log_file.write_text(
        "- [08:00:00Z] FAIL ticket=t1 topic=de_daad_masters steps=4 cost=$0.05 reason=HTTP 403 TLS blocked\n"
        "- [09:00:00Z] FAIL ticket=t2 topic=de_daad_masters steps=5 cost=$0.06 reason=HTTP 403 TLS blocked\n"
        "- [10:00:00Z] FAIL ticket=t3 topic=de_daad_masters steps=3 cost=$0.04 reason=HTTP 403 TLS blocked\n"
        "- [11:00:00Z] FAIL ticket=t4 topic=de_ba_jobs steps=2 cost=$0.01 reason=transient timeout\n",
        encoding="utf-8",
    )

    cands = scan_promotion_candidates(ws, min_occurrences=3)
    assert len(cands) == 1
    assert cands[0].topic_id == "de_daad_masters"
    assert cands[0].occurrences == 3

    promoted = promote_to_strategies(ws, min_occurrences=3, dry_run=False)
    assert len(promoted) == 1
    strategies = (ws / "memory" / "STRATEGIES.md").read_text("utf-8")
    assert "[FAIL:de_daad_masters] reason=HTTP 403 TLS blocked" in strategies

    # Idempotent: running again promotes nothing new.
    assert promote_to_strategies(ws, min_occurrences=3, dry_run=False) == []


def test_argusbench_dual_denominator_prevents_failure_hiding() -> None:
    jsonl = "\n".join(
        [
            json.dumps({"case_id": "c1", "split": "development", "gold": "accept"}),
            json.dumps({"case_id": "c2", "split": "development", "gold": "reject"}),
            json.dumps({"case_id": "c3", "split": "holdout", "gold": "either"}),
        ]
    )
    cases = parse_gold_jsonl(jsonl)
    assert len(cases) == 3

    # Model gets 2/2 right on answered cases (accuracy=1.0), BUT failed to parse 2 other decisive cases!
    rows = [
        BenchEvalRow("c1", "accept", "accept"),
        BenchEvalRow("c2", "reject", "reject"),
        BenchEvalRow("c3", "accept", None),
        BenchEvalRow("c4", "reject", None),
        BenchEvalRow("c5", "either", None),
    ]
    m = compute_dual_denominator_metrics(rows)
    assert m.accuracy == 1.0
    assert m.coverage == 0.5
    assert m.complete_accuracy == 0.5
    assert m.either_errors == 1

    with pytest.raises(ValueError, match="conflicting gold"):
        assert_consistent_multi_model_gold(
            {
                "m1": [BenchEvalRow("c1", "accept", "accept")],
                "m2": [BenchEvalRow("c1", "reject", "reject")],
            }
        )


def test_cli_list_workspace(capsys: pytest.CaptureFixture[str]) -> None:
    rc = cli_main(["--root", str(REPO_ROOT), "list-workspace"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert len(out["topics"]) >= 2
    assert len(out["subscriptions"]) >= 2


def test_argusbench_workspace_audit_reports_dual_denominator_by_region(tmp_path: Path) -> None:
    from argus.eval.bench import evaluate_workspace_streams

    ws = tmp_path / "workspace"
    (ws / "topics" / "ok_topic").mkdir(parents=True)
    (ws / "topics" / "missing_stream_topic").mkdir(parents=True)
    for tid, region in (("ok_topic", "AU"), ("missing_stream_topic", "US")):
        (ws / "topics" / tid / "topic.yaml").write_text(
            f"""
topic_id: {tid}
name: {tid}
version: v0.2
status: active
active_tier: L0a
schedule_cron: "0 * * * *"
scope:
  region: {region}
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
    required: true
    min_fill_rate: 1.0
""",
            encoding="utf-8",
        )
        (ws / "topics" / tid / "fetcher.py").write_text(
            "async def fetch(http_client):\n    return []\n",
            encoding="utf-8",
        )

    streams = tmp_path / "streams"
    (streams / "ok_topic").mkdir(parents=True)
    (streams / "ok_topic" / "2026-12.jsonl").write_text(
        json.dumps({"event_id": "e1", "url": "https://example.edu.au/1", "payload": {"title": "Live Grant"}}) + "\n",
        encoding="utf-8",
    )

    rep = evaluate_workspace_streams(ws, streams)
    assert rep.metrics.total == 2
    assert rep.metrics.coverage == 0.5
    assert rep.metrics.accuracy == 1.0
    assert rep.metrics.complete_accuracy == 0.5
    assert set(rep.by_region) == {"AU", "US"}
