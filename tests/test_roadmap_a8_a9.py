"""Acceptance tests for ROADMAP.md Milestones A8 and A9:
- A8: multi-format & configurable temporal anchor extraction, expires_time,
      per-item version timeline, point-in-time as-of time travel, structured field-level diffing,
      CLI/Webhook history query, and event_bus max_age_days freshness guard
- A9: ArgusBench temporal version-chain integrity audit, conflict detection, and anchor coverage
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import yaml

from argus.contracts import (
    AcquisitionTier,
    ArtifactRef,
    FieldContract,
    FieldObservationState,
    SnapshotEvent,
    SourceWeightMeta,
    TemporalAnchor,
    TopicConfig,
)
from argus.eval.bench import audit_topic_history
from argus.fast_loop.daemon import SignalWebhookServer
from argus.fast_loop.diff import extract_record_temporal_anchors, parse_temporal_anchor
from argus.fast_loop.event_bus import matches_filter
from argus.fast_loop.runner import run_topic_fast_loop
from argus.routing.http_client import GuardedHttpClient
from argus.slow_loop.mailbox import TicketMailbox
from argus.storage.db import open_db
from argus.storage.history import (
    build_item_timelines,
    diff_item_versions,
    load_topic_events,
    parse_as_of_timestamp,
    snapshot_as_of,
)

# ---------------------------------------------------------------------------
# A8.1: Multi-format & configurable temporal anchors + fast-loop persistence
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a8_multiformat_temporal_anchors_and_configurable_field_mapping(tmp_path: Path) -> None:
    a_int = parse_temporal_anchor(2026, basis="payload.funding_commencement_year")
    assert a_int is not None and a_int.normalized_iso == "2026" and a_int.precision == "year"

    a_zh = parse_temporal_anchor("2026年7月1日", basis="payload.posted_at")
    assert a_zh is not None and a_zh.normalized_iso == "2026-07-01" and a_zh.precision == "day"

    a_zh_ym = parse_temporal_anchor("2026年7月", basis="payload.posted_at")
    assert a_zh_ym is not None and a_zh_ym.normalized_iso == "2026-07" and a_zh_ym.precision == "month"

    a_slash = parse_temporal_anchor("2026/07/15", basis="payload.date")
    assert a_slash is not None and a_slash.normalized_iso == "2026-07-15" and a_slash.precision == "day"

    a_en1 = parse_temporal_anchor("1 July 2026", basis="payload.closing_date")
    assert a_en1 is not None and a_en1.normalized_iso == "2026-07-01" and a_en1.precision == "day"

    a_en2 = parse_temporal_anchor("July 1, 2026", basis="payload.closing_date")
    assert a_en2 is not None and a_en2.normalized_iso == "2026-07-01" and a_en2.precision == "day"

    # Custom scope.temporal_fields takes priority over default aliases.
    cfg = TopicConfig(
        topic_id="custom_temporal",
        name="Custom Temporal",
        schedule_cron="0 4 * * *",
        scope={
            "temporal_fields": {
                "published_field": "announced_on",
                "effective_field": "funding_commencement_year",
                "expires_field": "submission_cutoff",
            }
        },
        required_schema=[
            FieldContract(name="title", type="string", required=True, min_fill_rate=1.0),
            FieldContract(name="url", type="url", required=True, min_fill_rate=1.0),
        ],
    )
    pub_dt, pub_t, eff_t, exp_t = extract_record_temporal_anchors(
        {
            "announced_on": "2026年12月15日",
            "funding_commencement_year": 2027,
            "submission_cutoff": "1 March 2027",
        },
        cfg,
    )
    assert pub_dt == datetime(2026, 12, 15, tzinfo=UTC)
    assert pub_t is not None and pub_t.basis == "payload.announced_on"
    assert eff_t is not None and eff_t.normalized_iso == "2027" and eff_t.precision == "year"
    assert exp_t is not None and exp_t.normalized_iso == "2027-03-01" and exp_t.basis == "payload.submission_cutoff"

    # End-to-end fast-loop persistence of published_time, effective_time, and expires_time.
    ws = tmp_path / "workspace"
    streams = tmp_path / "streams"
    tdir = ws / "topics" / "grants_temporal"
    tdir.mkdir(parents=True)
    topic_cfg = TopicConfig(
        topic_id="grants_temporal",
        name="Grants Temporal",
        status="active",
        active_tier=AcquisitionTier.L0A,
        schedule_cron="0 4 * * *",
        entrypoint="fetcher.py",
        min_sample_count=1,
        identity_fields=["grant_id"],
        scope={"region": "AU", "source_domain": "grants.example.gov"},
        required_schema=[
            FieldContract(name="grant_id", type="string", required=True, min_fill_rate=1.0),
            FieldContract(name="title", type="string", required=True, min_fill_rate=1.0),
            FieldContract(name="url", type="url", required=True, min_fill_rate=1.0),
        ],
    )
    (tdir / "topic.yaml").write_text(yaml.safe_dump(topic_cfg.model_dump(mode="json")), encoding="utf-8")
    (tdir / "fetcher.py").write_text(
        """
async def fetch(http_client):
    return [{
        "grant_id": "DP2701001",
        "title": "Trustworthy AI",
        "url": "https://grants.example.gov/DP2701001",
        "posted_at": "2026年12月15日",
        "funding_commencement_year": 2027,
        "closing_date": "1 March 2027",
    }]
""",
        encoding="utf-8",
    )
    db = await open_db(tmp_path / "argus.db")
    try:
        summary = await run_topic_fast_loop(
            workspace_root=ws,
            streams_root=streams,
            db=db,
            topic_id="grants_temporal",
            http_client=GuardedHttpClient(allow_private=True),
        )
        assert summary.created_count == 1
        evs, conflicts = load_topic_events(streams, "grants_temporal")
        assert not conflicts and len(evs) == 1
        ev = evs[0]
        assert ev.published_time is not None and ev.published_time.normalized_iso == "2026-12-15"
        assert ev.effective_time is not None and ev.effective_time.normalized_iso == "2027"
        assert ev.expires_time is not None and ev.expires_time.normalized_iso == "2027-03-01"
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# A8.2: Version timelines, A->B->A as-of time travel, and field-level diffing
# ---------------------------------------------------------------------------


def _make_event(
    *,
    event_id: str,
    item_key: str,
    revision: int,
    prev_id: str | None,
    fetched_at: datetime,
    canonical_hash: str,
    payload: dict[str, object],
    field_states: dict[str, FieldObservationState] | None = None,
    migrated_from: str | None = None,
    artifact_digest: str | None = None,
) -> SnapshotEvent:
    return SnapshotEvent(
        event_id=event_id,
        topic_id="scholarships",
        source_id="flinders.edu.au",
        item_key=item_key,
        migrated_from_item_key=migrated_from,
        revision=revision,
        previous_event_id=prev_id,
        sequence_no=revision,
        url="https://flinders.edu.au/stipend",
        canonical_hash=canonical_hash,
        fetched_at=fetched_at,
        published_at=fetched_at,
        published_time=TemporalAnchor(
            raw_value=fetched_at.date().isoformat(),
            normalized_iso=fetched_at.date().isoformat(),
            precision="day",
            timezone="UTC",
            basis="payload.published_at",
        ),
        active_tier=AcquisitionTier.L0A,
        payload=payload,
        field_states=field_states or {},
        artifact_ref=ArtifactRef(digest_value=artifact_digest, verifiable=bool(artifact_digest))
        if artifact_digest
        else None,
        source_meta=SourceWeightMeta(source_id="flinders.edu.au", tier="T1_5"),
    )


def test_a8_history_time_travel_as_of_and_structured_version_diff() -> None:
    t1 = datetime(2026, 12, 10, 8, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 15, 8, 0, tzinfo=UTC)
    t3 = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)

    ev1 = _make_event(
        event_id="evt_1",
        item_key="item:old_key",
        revision=1,
        prev_id=None,
        fetched_at=t1,
        canonical_hash="a" * 64,
        payload={"title": "AGRTP", "stipend": 34000, "tuition_covered": False},
        field_states={
            "tuition_covered": FieldObservationState(state="explicit_false", raw_value=False),
            "stipend": FieldObservationState(state="present", raw_value=34000),
        },
        artifact_digest="1" * 64,
    )
    ev2 = _make_event(
        event_id="evt_2",
        item_key="item:new_key",
        migrated_from="item:old_key",
        revision=2,
        prev_id="evt_1",
        fetched_at=t2,
        canonical_hash="b" * 64,
        payload={"title": "AGRTP", "stipend": 36000, "tuition_covered": True, "notes": "Indexed 2027"},
        field_states={
            "tuition_covered": FieldObservationState(state="present", raw_value=True),
            "stipend": FieldObservationState(state="present", raw_value=36000),
        },
        artifact_digest="2" * 64,
    )
    ev3 = _make_event(
        event_id="evt_3",
        item_key="item:new_key",
        revision=3,
        prev_id="evt_2",
        fetched_at=t3,
        canonical_hash="a" * 64,
        payload={"title": "AGRTP", "stipend": 34000, "tuition_covered": False},
        field_states={
            "tuition_covered": FieldObservationState(state="explicit_false", raw_value=False),
            "stipend": FieldObservationState(state="present", raw_value=34000),
        },
        artifact_digest="3" * 64,
    )

    timelines, ordered = build_item_timelines([ev3, ev1, ev2])
    assert list(timelines.keys()) == ["item:new_key"]
    tl = timelines["item:new_key"]
    assert tl.chain_intact is True
    assert tl.revision_count == 3
    assert [v.revision for v in tl.versions] == [1, 2, 3]

    # Point-in-time as-of snapshots faithfully reconstruct A -> B -> A.
    s1, _ = snapshot_as_of([ev1, ev2, ev3], parse_as_of_timestamp("2026-12-12"))
    assert s1["item:new_key"].revision == 1
    assert s1["item:new_key"].payload["stipend"] == 34000

    s2, _ = snapshot_as_of([ev1, ev2, ev3], parse_as_of_timestamp("2026-12-17"))
    assert s2["item:new_key"].revision == 2
    assert s2["item:new_key"].payload["stipend"] == 36000

    s3, _ = snapshot_as_of([ev1, ev2, ev3], parse_as_of_timestamp("2026-12-21"))
    assert s3["item:new_key"].revision == 3
    assert s3["item:new_key"].payload["stipend"] == 34000

    # Structured field-level diff between rev 1 and rev 2.
    cmp_12 = diff_item_versions(ordered["item:new_key"][0], ordered["item:new_key"][1])
    assert cmp_12.same_content is False
    assert cmp_12.elapsed_seconds == 5 * 86400.0
    by_field = {d.field_name: d for d in cmp_12.field_diffs}
    assert by_field["stipend"].kind == "changed"
    assert by_field["stipend"].old_value == 34000 and by_field["stipend"].new_value == 36000
    assert by_field["notes"].kind == "added" and by_field["notes"].new_value == "Indexed 2027"
    assert by_field["tuition_covered"].old_state == "explicit_false"
    assert by_field["tuition_covered"].new_state == "present"

    # Comparing rev 1 vs rev 3 confirms content rolled back identically while capturing different artifacts.
    cmp_13 = diff_item_versions(ordered["item:new_key"][0], ordered["item:new_key"][2])
    assert cmp_13.same_content is True
    assert cmp_13.from_artifact_digest == "1" * 64 and cmp_13.to_artifact_digest == "3" * 64


# ---------------------------------------------------------------------------
# A8.3: Webhook /v1/topics/<topic_id>/history API & event_bus max_age_days guard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a8_webhook_history_endpoint_and_max_age_days_filter(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    streams = tmp_path / "streams"
    tdir = streams / "scholarships"
    tdir.mkdir(parents=True)

    t1 = datetime(2026, 12, 10, 8, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 18, 8, 0, tzinfo=UTC)
    ev1 = _make_event(
        event_id="evt_h1",
        item_key="k:stipend",
        revision=1,
        prev_id=None,
        fetched_at=t1,
        canonical_hash="a" * 64,
        payload={"title": "Stipend", "amount": 34000},
    )
    ev2 = _make_event(
        event_id="evt_h2",
        item_key="k:stipend",
        revision=2,
        prev_id="evt_h1",
        fetched_at=t2,
        canonical_hash="b" * 64,
        payload={"title": "Stipend", "amount": 37000},
    )
    (tdir / "2026-12.jsonl").write_text(
        ev1.model_dump_json() + "\n" + ev2.model_dump_json() + "\n",
        encoding="utf-8",
    )

    db = await open_db(tmp_path / "argus.db")
    try:
        mailbox = TicketMailbox(db, tickets_archive_dir=ws / "tickets")
        srv = SignalWebhookServer(
            host="127.0.0.1",
            port=0,
            workspace_root=ws,
            streams_root=streams,
            db=db,
            mailbox=mailbox,
        )
        await srv.start()
        try:
            base = f"http://127.0.0.1:{srv.bound_port}"
            async with httpx.AsyncClient() as client:
                r_diff = await client.get(
                    f"{base}/v1/topics/scholarships/history",
                    params={"item_key": "k:stipend", "from_rev": "1", "to_rev": "2"},
                )
                assert r_diff.status_code == 200
                body = r_diff.json()
                assert body["mode"] == "timeline"
                assert body["comparison"]["field_diffs"][0]["field_name"] == "amount"
                assert body["comparison"]["field_diffs"][0]["new_value"] == 37000

                r_asof = await client.get(
                    f"{base}/v1/topics/scholarships/history",
                    params={"as_of": "2026-12-12"},
                )
                assert r_asof.status_code == 200
                asof_body = r_asof.json()
                assert asof_body["mode"] == "as_of"
                assert asof_body["snapshot"][0]["revision"] == 1
                assert asof_body["snapshot"][0]["payload"]["amount"] == 34000
        finally:
            await srv.stop()
    finally:
        await db.close()

    # EventBus max_age_days guard.
    now = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    fexpr = {"keywords": ["phd"], "max_age_days": 7}
    assert matches_filter(
        {"title": "Fresh PhD Opening"},
        fexpr,
        event_time=now - timedelta(days=2),
        now=now,
    )
    assert not matches_filter(
        {"title": "Old PhD Opening"},
        fexpr,
        event_time=now - timedelta(days=30),
        now=now,
    )


# ---------------------------------------------------------------------------
# A9: ArgusBench temporal version-chain integrity & conflict audit
# ---------------------------------------------------------------------------


def test_a9_bench_temporal_audit_detects_broken_chains_and_conflicts(tmp_path: Path) -> None:
    streams = tmp_path / "streams"
    clean_dir = streams / "clean_topic"
    clean_dir.mkdir(parents=True)

    t1 = datetime(2026, 12, 10, 8, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 12, 8, 0, tzinfo=UTC)
    e1 = _make_event(
        event_id="evt_c1",
        item_key="k:1",
        revision=1,
        prev_id=None,
        fetched_at=t1,
        canonical_hash="a" * 64,
        payload={"title": "A"},
    )
    e2 = _make_event(
        event_id="evt_c2",
        item_key="k:1",
        revision=2,
        prev_id="evt_c1",
        fetched_at=t2,
        canonical_hash="b" * 64,
        payload={"title": "B"},
    )
    (clean_dir / "2026-12.jsonl").write_text(
        e1.model_dump_json() + "\n" + e2.model_dump_json() + "\n",
        encoding="utf-8",
    )

    clean_audit = audit_topic_history(streams, "clean_topic")
    assert clean_audit.total_events == 2
    assert clean_audit.unique_items == 1
    assert clean_audit.multi_revision_items == 1
    assert clean_audit.broken_chains == 0
    assert clean_audit.version_chain_integrity == 1.0
    assert clean_audit.temporal_anchor_coverage == 1.0
    assert clean_audit.conflict_count == 0

    # Corrupted stream: revision gap (1 -> 3) + conflicting duplicate event_id with different canonical_hash.
    bad_dir = streams / "bad_topic"
    bad_dir.mkdir(parents=True)
    e_gap = _make_event(
        event_id="evt_b3",
        item_key="k:1",
        revision=3,
        prev_id="evt_missing_2",
        fetched_at=t2,
        canonical_hash="c" * 64,
        payload={"title": "C"},
    )
    e_conflict = _make_event(
        event_id="evt_c1",
        item_key="k:1",
        revision=1,
        prev_id=None,
        fetched_at=t1,
        canonical_hash="f" * 64,
        payload={"title": "TAMPERED"},
    )
    (bad_dir / "2026-12.jsonl").write_text(
        f"{e1.model_dump_json()}\n{e_gap.model_dump_json()}\n{e_conflict.model_dump_json()}\n",
        encoding="utf-8",
    )

    bad_audit = audit_topic_history(streams, "bad_topic")
    assert bad_audit.broken_chains == 1
    assert bad_audit.version_chain_integrity == 0.0
    assert bad_audit.conflict_count == 1
