"""End-to-end acceptance tests for ROADMAP.md Milestones A1, A2, A3, and ArgusBench V2 delivery metrics."""

from __future__ import annotations

import asyncio
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from argus.cli import main as cli_main
from argus.contracts import (
    AcquisitionTier,
    ExternalSignal,
    FieldContract,
    RunReceiptEvent,
    SnapshotEvent,
    TicketMetrics,
    TicketOutcome,
    TicketPriority,
    TicketReceipt,
    TopicConfig,
)
from argus.eval.bench import DeliveryGoldItem, evaluate_delivery_audit
from argus.fast_loop.daemon import dispatch_external_signal
from argus.fast_loop.diff import classify_field_states, parse_temporal_anchor
from argus.fast_loop.runner import run_topic_fast_loop
from argus.ranking import SignalObservation, compute_time_decayed_heat
from argus.routing.http_client import GuardedHttpClient
from argus.routing.sources import SourceRegistry, SourceRegistryEntry
from argus.slow_loop.gap_governance import GapGovernanceGuard, compute_gap_fingerprint
from argus.slow_loop.mailbox import TicketMailbox
from argus.storage.artifacts import ArtifactAccessDeniedError, ArtifactStore
from argus.storage.db import open_db
from argus.storage.stream_reader import (
    adapt_raw_snapshot_event,
    read_partition_with_recovery,
    replay_current_state,
)
from argus.storage.streams import (
    AppendOnlyStreamStore,
    compute_record_identity,
    load_latest_payloads,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SCHEMAS_DIR = REPO_ROOT / "docs" / "schemas"


# ---------------------------------------------------------------------------
# A1 Acceptance: ARC same-ID dual entrypoints, same-URL multi-rule Hop-2,
# A->B->A 3 revisions, provisional no-overwrite, outbox crash recovery,
# duplicate/out-of-order replay, event_id conflict alarm, half-line & bad-line,
# gap redelivery, and V1/V2 schema samples.
# ---------------------------------------------------------------------------


async def test_a1_same_url_multi_rule_and_arc_dual_entrypoint_hop2(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    (ws / "projects").mkdir(parents=True)
    (ws / "registry").mkdir(parents=True)
    (ws / "registry" / "sources.yaml").write_text(
        (REPO_ROOT / "workspace" / "registry" / "sources.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    # Topic 1: Compliance monitor emitting TWO rules from the EXACT SAME URL.
    comp_dir = ws / "topics" / "compliance_multi"
    comp_dir.mkdir(parents=True)
    (comp_dir / "topic.yaml").write_text(
        """
topic_id: compliance_multi
name: Compliance Multi-Rule
version: v0.3
contract_version: cv2
status: active
active_tier: L0a
schedule_cron: "0 3 * * *"
identity_fields: ["rule_identifier", "jurisdiction"]
identity_version: idv1
scope:
  source_domain: www.ecfr.gov
entrypoint: fetcher.py
min_sample_count: 2
required_schema:
  - name: rule_identifier
    type: string
  - name: jurisdiction
    type: string
  - name: title
    type: string
  - name: url
    type: url
""",
        encoding="utf-8",
    )
    (comp_dir / "fetcher.py").write_text(
        """
import json
async def fetch(http_client):
    resp = await http_client.get("https://www.ecfr.gov/on/2025-04-08/title-28/part-202/subpart-C")
    return json.loads(resp.text())["rules"]
""",
        encoding="utf-8",
    )

    # Topic 2: ARC grant appearing under TWO different URLs with the SAME grant_id.
    arc_dir = ws / "topics" / "arc_dual"
    arc_dir.mkdir(parents=True)
    (arc_dir / "topic.yaml").write_text(
        """
topic_id: arc_dual
name: ARC Dual Entrypoint
version: v0.2
status: active
active_tier: L0a
schedule_cron: "0 4 * * 1"
identity_fields: ["grant_id"]
identity_version: idv1
scope:
  source_domain: dataportal.arc.gov.au
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: grant_id
    type: string
  - name: funding_amount_aud
    type: number
  - name: url
    type: url
""",
        encoding="utf-8",
    )
    (arc_dir / "fetcher.py").write_text(
        """
import json
async def fetch(http_client):
    resp = await http_client.get("https://dataportal.arc.gov.au/RGS/API/grants")
    return json.loads(resp.text())["grants"]
""",
        encoding="utf-8",
    )

    same_url = "https://www.ecfr.gov/on/2025-04-08/title-28/part-202/subpart-C"
    arc_amount = 450000
    arc_url = "https://dataportal.arc.gov.au/RGS/API/grants/DP260101187"

    def handler(request: httpx.Request) -> httpx.Response:
        if "ecfr.gov" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "rules": [
                        {
                            "rule_identifier": "28 CFR 202.303",
                            "jurisdiction": "United States",
                            "title": "Prohibited data brokerage",
                            "url": same_url,
                        },
                        {
                            "rule_identifier": "28 CFR 202.304",
                            "jurisdiction": "United States",
                            "title": "Prohibited genomic transfers",
                            "url": same_url,
                        },
                    ]
                },
            )
        return httpx.Response(
            200,
            json={
                "grants": [
                    {
                        "grant_id": "DP260101187",
                        "funding_amount_aud": arc_amount,
                        "url": arc_url,
                    }
                ]
            },
        )

    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    try:
        client = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(handler))

        # 1. Both compliance rules sharing the exact same URL MUST enter Hop-2 without collision!
        comp_run = await run_topic_fast_loop(
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            topic_id="compliance_multi",
            http_client=client,
        )
        assert comp_run.created_count == 2
        hop2_rules = load_latest_payloads(streams_dir, "compliance_multi")
        assert len(hop2_rules) == 2
        assert {r["rule_identifier"] for r in hop2_rules} == {"28 CFR 202.303", "28 CFR 202.304"}

        # 2. ARC A -> B -> A across two different URLs with the SAME grant_id writes 3 revisions!
        r1 = await run_topic_fast_loop(
            workspace_root=ws, streams_root=streams_dir, db=db, topic_id="arc_dual", http_client=client
        )
        assert r1.created_count == 1

        # Unchanged run emits lightweight RunReceiptEvent without creating a duplicate SnapshotEvent.
        r1_same = await run_topic_fast_loop(
            workspace_root=ws, streams_root=streams_dir, db=db, topic_id="arc_dual", http_client=client
        )
        assert r1_same.unchanged_count == 1 and r1_same.observation_status == "unchanged"
        receipt_lines = (streams_dir / "arc_dual" / "receipts" / "runs.jsonl").read_text("utf-8").splitlines()
        assert len(receipt_lines) == 2
        assert RunReceiptEvent.model_validate_json(receipt_lines[-1]).observation_status == "unchanged"

        # State B (different URL + changed amount -> revision 2)
        arc_amount = 520000
        arc_url = "https://dataportal.arc.gov.au/NCGP/Web/Grant/Grant/DP260101187"
        r2 = await run_topic_fast_loop(
            workspace_root=ws, streams_root=streams_dir, db=db, topic_id="arc_dual", http_client=client
        )
        assert r2.updated_count == 1

        # State A again (back to original amount + URL -> revision 3!)
        arc_amount = 450000
        arc_url = "https://dataportal.arc.gov.au/RGS/API/grants/DP260101187"
        r3 = await run_topic_fast_loop(
            workspace_root=ws, streams_root=streams_dir, db=db, topic_id="arc_dual", http_client=client
        )
        assert r3.updated_count == 1

        stream_file = next(
            p for p in (streams_dir / "arc_dual").glob("*.jsonl") if p.name != "run_receipts.jsonl"
        )
        res = read_partition_with_recovery(stream_file)
        assert len(res.events) == 3
        assert [e.revision for e in res.events] == [1, 2, 3]
        assert res.events[0].previous_event_id is None
        assert res.events[1].previous_event_id == res.events[0].event_id
        assert res.events[2].previous_event_id == res.events[1].event_id
        assert len({e.item_key for e in res.events}) == 1
        assert res.events[2].schema_version == "v2"
        assert res.events[2].fetcher_version == "v0.2"
        assert res.events[2].contract_version == "cv1"

        # Hop-2 reads single latest payload (revision 3 -> 450000).
        hop2_arc = load_latest_payloads(streams_dir, "arc_dual")
        assert len(hop2_arc) == 1 and hop2_arc[0]["funding_amount_aud"] == 450000
    finally:
        await db.close()


async def test_a1_provisional_no_overwrite_outbox_crash_replay_recovery_and_schemas(tmp_path: Path) -> None:
    topic = TopicConfig(
        topic_id="prov_topic",
        name="Provisional Test",
        schedule_cron="0 * * * *",
        identity_fields=["grant_id"],
        identity_version="idv2",
        identity_migrations={
            "delta-argus:prov_topic:src:idv1:grant_id=G1": "delta-argus:prov_topic:src:idv2:grant_id=G1"
        },
        required_schema=[FieldContract(name="title", type="string")],
    )
    # Missing grant_id -> provisional identity (never auto-overwrites!)
    id_p1 = compute_record_identity({"title": "Unkeyed"}, topic, source_id="src", run_id="r1", record_index=0)
    id_p2 = compute_record_identity({"title": "Unkeyed"}, topic, source_id="src", run_id="r2", record_index=0)
    assert id_p1.identity_kind == "provisional" and id_p2.identity_kind == "provisional"
    assert id_p1.item_key != id_p2.item_key

    # Migration mapping carries old key reference forward.
    id_mig = compute_record_identity({"grant_id": "G1", "title": "Migrated"}, topic, source_id="src")
    assert id_mig.identity_kind == "stable"
    assert id_mig.migrated_from_item_key == "delta-argus:prov_topic:src:idv1:grant_id=G1"

    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    try:
        store = AppendOnlyStreamStore(db, streams_dir)
        t0 = datetime(2026, 12, 20, 4, 0, tzinfo=UTC)

        def _make_ev(eid: str, digest_char: str, rev_hint: int, val: str) -> SnapshotEvent:
            return SnapshotEvent(
                event_id=eid,
                topic_id="prov_topic",
                source_id="src",
                url="https://example.org/item",
                canonical_hash=digest_char * 32,
                fetched_at=t0 + timedelta(minutes=rev_hint),
                active_tier=AcquisitionTier.L0A,
                payload={"val": val},
                source_meta={"source_id": "src", "tier": "T1"},  # type: ignore[arg-type]
            )

        # Simulate crash after SQLite commit BEFORE JSONL flush (`auto_flush=False`).
        await store.append_if_changed(
            item_key="k1", canonical_text="A", event=_make_ev("evt_1", "a", 1, "A"), auto_flush=False
        )
        await store.append_if_changed(
            item_key="k1", canonical_text="B", event=_make_ev("evt_2", "b", 2, "B"), auto_flush=False
        )
        await store.append_if_changed(
            item_key="k1", canonical_text="C", event=_make_ev("evt_3", "c", 3, "C"), auto_flush=False
        )
        # Partition file doesn't exist yet before recovery flush.
        part_path = streams_dir / "prov_topic" / "2026-12.jsonl"
        assert not part_path.exists()

        # Recovery flush writes all 3 outbox events in sequence order.
        flushed = await store.flush_outbox(topic_id="prov_topic")
        assert flushed == 3 and part_path.exists()

        # Test duplicate delivery + shuffled out-of-order replay -> deterministic same final state!
        base_read = read_partition_with_recovery(part_path)
        assert [e.sequence_no for e in base_read.events] == [1, 2, 3]
        shuffled = list(base_read.events) + [base_read.events[1], base_read.events[0]]
        random.Random(42).shuffle(shuffled)
        state, conflicts = replay_current_state(shuffled)
        assert not conflicts
        assert state["k1"].event_id == "evt_3" and state["k1"].revision == 3

        # Same event_id with DIFFERENT canonical_hash MUST raise a conflict alarm!
        tampered = base_read.events[1].model_copy(update={"canonical_hash": "f" * 32})
        _state2, alarms = replay_current_state([base_read.events[1], tampered])
        assert len(alarms) == 1 and alarms[0].event_id == "evt_2"

        # Test tail half-line recovery, mid-file bad-line quarantine, and missing sequence gap redelivery!
        raw_lines = part_path.read_text(encoding="utf-8").splitlines()
        # Drop sequence 2 to simulate gap, insert corrupted mid-line, and append truncated half-line without \n.
        broken_file = tmp_path / "broken_2026-12.jsonl"
        tail_full_line = raw_lines[2]
        split_at = len(tail_full_line) // 2
        broken_file.write_text(
            raw_lines[0] + "\n" + "{corrupted_json_line\n" + tail_full_line[:split_at],
            encoding="utf-8",
        )
        q_dir = tmp_path / "quarantine"
        r_partial = read_partition_with_recovery(broken_file, quarantine_dir=q_dir)
        assert len(r_partial.events) == 1 and r_partial.events[0].sequence_no == 1
        assert r_partial.tail_incomplete is True
        assert len(r_partial.quarantined) == 1
        assert (q_dir / "broken_2026-12.bad.jsonl").exists()

        # Append the remaining bytes of the tail half-line -> cursor resumes cleanly!
        with broken_file.open("a", encoding="utf-8") as fh:
            fh.write(tail_full_line[split_at:] + "\n")
        r_rest = read_partition_with_recovery(broken_file, byte_offset=r_partial.next_byte_offset)
        assert len(r_rest.events) == 1 and r_rest.events[0].sequence_no == 3
        assert r_rest.tail_incomplete is False

        # Detect missing sequence [2] on full read and redeliver from SQLite outbox!
        full_with_gap = read_partition_with_recovery(broken_file)
        assert full_with_gap.missing_sequences == [2]
        redelivered = await store.redeliver_sequences(
            topic_id="prov_topic", partition_key="2026-12", sequences=[2]
        )
        assert redelivered == 1

        # V1 & V2 sanitized sample validation + dual-read adapter (V1 never guesses previous_event_id).
        v1_raw = json.loads((SCHEMAS_DIR / "samples" / "snapshot_v1.sample.json").read_text("utf-8"))
        v1_adapted = adapt_raw_snapshot_event(v1_raw)
        assert v1_adapted.schema_version == "v1" and v1_adapted.previous_event_id is None
        v2_raw = json.loads((SCHEMAS_DIR / "samples" / "snapshot_v2.sample.json").read_text("utf-8"))
        v2_event = SnapshotEvent.model_validate(v2_raw)
        assert v2_event.schema_version == "v2" and v2_event.revision == 2
        assert (SCHEMAS_DIR / "snapshot_event.v1.schema.json").exists()
        assert (SCHEMAS_DIR / "snapshot_event.v2.schema.json").exists()
        assert (SCHEMAS_DIR / "run_receipt.v2.schema.json").exists()
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# A2 Acceptance: offline raw artifact location of scholarship amount,
# license-restricted unverifiable reason, access control rejection,
# 4-way distinguishable failure/missing/false states, and temporal precision.
# ---------------------------------------------------------------------------


async def test_a2_artifact_location_access_control_and_four_state_semantics(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    (ws / "projects").mkdir(parents=True)
    (ws / "registry").mkdir(parents=True)
    (ws / "registry" / "sources.yaml").write_text(
        (REPO_ROOT / "workspace" / "registry" / "sources.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    sch_dir = ws / "topics" / "au_sch_a2"
    sch_dir.mkdir(parents=True)
    (sch_dir / "topic.yaml").write_text(
        """
topic_id: au_sch_a2
name: AU Scholarship A2 Test
version: v0.2
status: active
active_tier: L0a
schedule_cron: "0 4 * * 1"
identity_fields: ["title"]
scope:
  source_domain: www.flinders.edu.au
  access_scope: restricted
  retention_policy: keep_90d
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
  - name: stipend_amount_aud_per_year
    type: number
  - name: tuition_covered
    type: boolean
  - name: application_deadline
    type: date
    required: false
  - name: summary
    type: string
""",
        encoding="utf-8",
    )
    (sch_dir / "fetcher.py").write_text(
        """
import json
async def fetch(http_client):
    resp = await http_client.get("https://www.flinders.edu.au/api/scholarships.json")
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code}")
    return json.loads(resp.text())["items"]
""",
        encoding="utf-8",
    )

    mode = "ok"

    def handler(request: httpx.Request) -> httpx.Response:
        if mode == "404":
            return httpx.Response(404, text="Not Found")
        if mode == "500":
            return httpx.Response(500, text="Server Error")
        return httpx.Response(
            200,
            headers={"Content-Type": "application/json", "Set-Cookie": "session=TOPSECRET"},
            json={
                "items": [
                    {
                        "title": "Flinders AGRTP Stipend",
                        "stipend_amount_aud_per_year": 36000,
                        "tuition_covered": False,
                        "summary": "Available to international students enrolled full-time. Stipend is 36000 AUD per annum.",
                        "published_at": "2026-12-19",
                        "effective_date": "2026-07",
                    }
                ]
            },
        )

    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    artifacts_dir = tmp_path / "artifacts"
    try:
        client = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(handler))
        summary = await run_topic_fast_loop(
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            topic_id="au_sch_a2",
            http_client=client,
            artifacts_root=artifacts_dir,
        )
        assert summary.verification.passed and summary.created_count == 1

        stream_file = next(
            p for p in (streams_dir / "au_sch_a2").glob("*.jsonl") if p.name != "run_receipts.jsonl"
        )
        ev = read_partition_with_recovery(stream_file).events[0]

        # 1. Sensitive headers (Set-Cookie) MUST NOT appear anywhere in emitted event!
        assert "TOPSECRET" not in ev.model_dump_json()

        # 2. Offline verification locates stipend amount (36000) via JSON Pointer in raw artifact!
        art_store = ArtifactStore(db, artifacts_dir)
        loc = await art_store.locate_field_in_artifact(
            ev, "stipend_amount_aud_per_year", consumer_scopes={"restricted"}
        )
        assert loc.verified is True
        assert loc.raw_value == 36000
        assert loc.json_pointer == "/items/0/stipend_amount_aud_per_year"

        # 3. Unauthorized consumer (only 'public') MUST be denied access to 'restricted' raw artifact!
        with pytest.raises(ArtifactAccessDeniedError):
            await art_store.locate_field_in_artifact(
                ev, "stipend_amount_aud_per_year", consumer_scopes={"public"}
            )

        # 4. Summary provenance is explicitly marked 'summary' (never masquerades as raw_artifact).
        sum_prov = next(p for p in ev.field_provenance if p.field_name == "summary")
        assert sum_prov.source_layer == "summary"
        assert any(c.grounded_in == "raw_artifact" for c in ev.claims)

        # 5. Field states cleanly distinguish explicit_false vs not_provided vs parse_failed vs explicitly_cleared!
        assert ev.field_states["tuition_covered"].state == "explicit_false"
        assert ev.field_states["application_deadline"].state == "not_provided"
        extra_states = classify_field_states(
            {
                "title": "X",
                "stipend_amount_aud_per_year": "not-a-number",
                "tuition_covered": False,
                "application_deadline": "",
                "summary": "S",
            },
            TopicConfig(
                topic_id="t",
                name="t",
                schedule_cron="0 * * * *",
                required_schema=[
                    FieldContract(name="stipend_amount_aud_per_year", type="number"),
                    FieldContract(name="tuition_covered", type="boolean"),
                    FieldContract(name="application_deadline", type="date", required=False),
                ],
            ),
        )
        assert extra_states["stipend_amount_aud_per_year"].state == "parse_failed"
        assert extra_states["tuition_covered"].state == "explicit_false"
        assert extra_states["application_deadline"].state == "explicitly_cleared"

        # 6. Temporal precision & basis preserved cleanly.
        assert ev.published_time is not None and ev.published_time.precision == "day"
        assert ev.effective_time is not None and ev.effective_time.precision == "month"
        assert parse_temporal_anchor("2026-12-20T04:00:00Z", basis="x").timezone == "UTC"  # type: ignore[union-attr]

        # 7. Distinguish 404 dead page vs 500 fetch failure in RunReceiptEvent (NEVER emit world-fact deletion).
        mode = "404"
        with pytest.raises(RuntimeError):
            await run_topic_fast_loop(
                workspace_root=ws, streams_root=streams_dir, db=db, topic_id="au_sch_a2", http_client=client
            )
        mode = "500"
        with pytest.raises(RuntimeError):
            await run_topic_fast_loop(
                workspace_root=ws, streams_root=streams_dir, db=db, topic_id="au_sch_a2", http_client=client
            )

        receipts = [
            RunReceiptEvent.model_validate_json(line)
            for line in (streams_dir / "au_sch_a2" / "receipts" / "runs.jsonl").read_text("utf-8").splitlines()
        ]
        assert [r.observation_status for r in receipts[-2:]] == ["dead_page_404", "fetch_failed"]
        # Stream still has only the 1 original snapshot — no synthetic deletion emitted!
        assert len(read_partition_with_recovery(stream_file).events) == 1

        # 8. License-restricted artifact returns explicit unverifiable_reason.
        no_store_ref = await art_store.store_response(
            url="https://licensed.example/page",
            body=b"Licensed text $50,000",
            media_type="text/plain",
            access_scope="public",
            retention_policy="no_store_license",
        )
        assert not no_store_ref.verifiable
        ev_unver = ev.model_copy(update={"artifact_ref": no_store_ref})
        loc_unver = await art_store.locate_field_in_artifact(
            ev_unver, "stipend_amount_aud_per_year", consumer_scopes={"public"}
        )
        assert not loc_unver.verified
        assert loc_unver.unverifiable_reason == "license_prohibits_raw_retention"
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# A3 Acceptance: Source Registry (no blanket T1), reprint-chain single count,
# DeltaWorld knowledge-gap governance (dedup/cooldown/budget/no-progress),
# independent Cassandra VoI, and ArgusBench V2 delivery metrics.
# ---------------------------------------------------------------------------


async def test_a3_source_registry_reprint_dedup_gap_governance_and_bench_metrics(tmp_path: Path) -> None:
    # 1. Source Registry: unknown source explicitly gets tier='unknown' (never hardcoded T1).
    reg = SourceRegistry(
        [
            SourceRegistryEntry(
                source_id="gov_origin",
                domain="policy.gov.au",
                publisher="Dept of Policy",
                tier="T1",
                tier_rationale="Official federal release",
            ),
            SourceRegistryEntry(
                source_id="mirror_blog",
                domain="blog.example.com",
                publisher="Migration Blog",
                reprint_of="gov_origin",
                tier="T2",
                tier_rationale="Syndicated reprint",
            ),
            SourceRegistryEntry(
                source_id="aggregator_feed",
                domain="news.example.org",
                publisher="News Aggregator",
                reprint_of="mirror_blog",
                tier="T2",
                tier_rationale="Second-hop reprint",
            ),
        ]
    )
    assert reg.resolve("unknown-site.example").tier == "unknown"
    assert reg.canonical_origin("aggregator_feed") == "gov_origin"

    # Reprint chain MUST count as 1 independent participant, NOT 3!
    at = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    old_since = at - timedelta(days=30)
    obs = [
        SignalObservation("gov_origin", at - timedelta(hours=1), old_since),
        SignalObservation("mirror_blog", at - timedelta(hours=1), old_since, reprint_of="gov_origin"),
        SignalObservation("aggregator_feed", at - timedelta(hours=1), old_since),
    ]
    heat = compute_time_decayed_heat(obs, at=at, canonical_origin_fn=reg.canonical_origin)
    assert heat.participant_count == 1

    # 2. DeltaWorld knowledge-gap governance: dedup, cooldown, cumulative budget, no-progress stop,
    #    while DeltaCassandra VoI remains independent (`requester.kind='decision_system'`).
    ws = tmp_path / "workspace"
    (ws / "topics").mkdir(parents=True)
    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    try:
        mailbox = TicketMailbox(db)

        gap_sig_1 = ExternalSignal(
            signal_id="sig_gap_1",
            source="delta_world",
            kind="knowledge_gap",
            topic_id="au_phd_funding",
            gap_id="gap_001",
            query="What is the 2026 RTP base stipend rate?",
            target_variables=["stipend_aud"],
            evidence_requirements=["raw_artifact"],
            existing_sources=["www.flinders.edu.au"],
            max_cost_usd=0.25,
            created_at=at,
        )
        d1 = await dispatch_external_signal(
            gap_sig_1, workspace_root=ws, streams_root=streams_dir, db=db, mailbox=mailbox
        )
        assert d1.action == "enqueued_ticket" and d1.ticket_id is not None
        claimed_gap = await mailbox.claim_ticket(d1.ticket_id)
        assert claimed_gap is not None
        assert claimed_gap.envelope.requester.kind == "delta_world"
        assert claimed_gap.envelope.payload["gap_id"] == "gap_001"
        assert claimed_gap.envelope.payload["evidence_requirements"] == ["raw_artifact"]
        assert claimed_gap.envelope.budget.max_cost_usd == 0.25

        # Same question from a different signal_id inside cooldown -> MUST deduplicate!
        gap_sig_dup = gap_sig_1.model_copy(
            update={"signal_id": "sig_gap_2", "created_at": at + timedelta(minutes=10)}
        )
        d2 = await dispatch_external_signal(
            gap_sig_dup, workspace_root=ws, streams_root=streams_dir, db=db, mailbox=mailbox
        )
        assert d2.action == "deduplicated" and "cooldown_active" in d2.detail

        # Record 2 consecutive no_new_evidence receipts -> governance stops further retries cleanly!
        fp = compute_gap_fingerprint("au_phd_funding", "What is the 2026 RTP base stipend rate?")
        guard = GapGovernanceGuard(db)
        no_ev_receipt = TicketReceipt(
            ticket_id=d1.ticket_id,
            topic_id="au_phd_funding",
            outcome=TicketOutcome.READY,
            metrics=TicketMetrics(steps_used=3, cost_usd=0.20, sample_count=0, required_fill_rate=1.0),
            gap_id="gap_001",
            new_event_ids=[],
            no_new_evidence=True,
        )
        await guard.record_receipt(gap_fingerprint=fp, receipt=no_ev_receipt)
        await guard.record_receipt(gap_fingerprint=fp, receipt=no_ev_receipt)

        gap_sig_after = gap_sig_1.model_copy(
            update={"signal_id": "sig_gap_3", "created_at": at + timedelta(hours=3)}
        )
        d3 = await dispatch_external_signal(
            gap_sig_after, workspace_root=ws, streams_root=streams_dir, db=db, mailbox=mailbox
        )
        assert d3.action == "ignored" and "no_progress_stopped" in d3.detail

        # Independent DeltaCassandra VoI ticket is NOT blocked by DeltaWorld gap stop!
        voi_sig = ExternalSignal(
            signal_id="sig_cass_1",
            source="delta_cassandra",
            kind="voi_backfill",
            topic_id="au_phd_funding",
            voi_score=0.91,
            target_variables=["stipend_aud"],
            priority=TicketPriority.URGENT,
            max_cost_usd=0.35,
            created_at=at + timedelta(hours=3),
        )
        d_voi = await dispatch_external_signal(
            voi_sig, workspace_root=ws, streams_root=streams_dir, db=db, mailbox=mailbox
        )
        assert d_voi.action == "enqueued_ticket" and d_voi.ticket_id is not None

        # 3. ArgusBench V2 delivery audit: complete delivery rate, artifact locatability, false merge, silent loss.
        v2_sample = SnapshotEvent.model_validate(
            json.loads((SCHEMAS_DIR / "samples" / "snapshot_v2.sample.json").read_text("utf-8"))
        )
        gold = [
            DeliveryGoldItem(
                expected_id="g1",
                expected_item_key=str(v2_sample.item_key),
                verify_field="stipend_amount_aud_per_year",
                expected_value=36000,
            ),
            DeliveryGoldItem(
                expected_id="g2_missing",
                expected_item_key="delta-argus:au_phd_funding_scholarships:www.flinders.edu.au:idv1:title=Missing",
                verify_field="stipend_amount_aud_per_year",
            ),
        ]
        audit = await evaluate_delivery_audit(gold, [v2_sample])
        assert audit.total_expected == 2
        assert audit.delivered_count == 1
        assert audit.complete_delivery_rate == 0.5
        assert audit.artifact_locatable_count == 1
        assert audit.artifact_locatable_rate == 1.0
        assert audit.false_merge_count == 0
        assert audit.silent_loss_count == 1
    finally:
        await db.close()


def test_cli_outbox_replay_verify_artifact_and_mailbox_gap_feedback(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    repo = tmp_path / "repo"
    ws = repo / "workspace"
    (ws / "projects").mkdir(parents=True)
    (ws / "registry").mkdir(parents=True)
    (ws / "registry" / "sources.yaml").write_text(
        (REPO_ROOT / "workspace" / "registry" / "sources.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    tdir = ws / "topics" / "cli_demo"
    tdir.mkdir(parents=True)
    (tdir / "topic.yaml").write_text(
        """
topic_id: cli_demo
name: CLI Demo
version: v0.1
status: active
active_tier: L0a
schedule_cron: "0 * * * *"
identity_fields: ["id"]
scope:
  source_domain: www.flinders.edu.au
  access_scope: internal
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: id
    type: string
  - name: amount
    type: number
""",
        encoding="utf-8",
    )
    (tdir / "fetcher.py").write_text(
        """
import json
async def fetch(http_client):
    resp = await http_client.get("https://www.flinders.edu.au/api/demo.json")
    return json.loads(resp.text())["items"]
""",
        encoding="utf-8",
    )

    async def _seed_and_run() -> str:
        db = await open_db(repo / "data" / "argus.db")
        try:
            client = GuardedHttpClient(
                allow_private=True,
                transport=httpx.MockTransport(
                    lambda r: httpx.Response(200, json={"items": [{"id": "X1", "amount": 42000}]})
                ),
            )
            summary = await run_topic_fast_loop(
                workspace_root=ws,
                streams_root=repo / "data" / "streams",
                db=db,
                topic_id="cli_demo",
                http_client=client,
                auto_flush_outbox=False,
            )
            assert summary.created_count == 1
            return summary.emitted_event_ids[0]
        finally:
            await db.close()

    evt_id = asyncio.run(_seed_and_run())

    # 1. flush-outbox flushes the 1 pending outbox event to JSONL.
    assert cli_main(["--root", str(repo), "flush-outbox", "--topic-id", "cli_demo"]) == 0
    flushed_out = json.loads(capsys.readouterr().out)
    assert flushed_out["flushed"] == 1

    # 2. replay-stream reads V2 stream cleanly with zero conflicts and zero gaps.
    assert cli_main(["--root", str(repo), "replay-stream", "cli_demo"]) == 0
    replay_out = json.loads(capsys.readouterr().out)
    assert replay_out["v2_events"] == 1 and replay_out["replayed_keys"] == 1 and not replay_out["conflicts"]

    # 3. verify-artifact locates amount=42000 with 'internal' scope, and denies 'public'-only scope!
    assert (
        cli_main(["--root", str(repo), "verify-artifact", "cli_demo", evt_id, "amount", "--scopes", "internal"])
        == 0
    )
    ver_ok = json.loads(capsys.readouterr().out)
    assert ver_ok["verified"] is True and ver_ok["raw_value"] == 42000

    assert (
        cli_main(["--root", str(repo), "verify-artifact", "cli_demo", evt_id, "amount", "--scopes", "public"])
        == 3
    )
    ver_denied = json.loads(capsys.readouterr().out)
    assert ver_denied["access_denied"] is True

    # 4. dispatch-signal (--source delta_world --gap-id) + TicketMailbox.settle() auto-updates gap_governance!
    assert (
        cli_main(
            [
                "--root",
                str(repo),
                "dispatch-signal",
                "--source",
                "delta_world",
                "--kind",
                "knowledge_gap",
                "--topic-id",
                "cli_demo",
                "--gap-id",
                "gap_cli_1",
                "--query",
                "Verify 2026 stipend cap",
                "--evidence-req",
                "raw_artifact",
                "--max-cost-usd",
                "0.25",
            ]
        )
        == 0
    )
    sig_out = json.loads(capsys.readouterr().out)
    assert sig_out["action"] == "enqueued_ticket" and sig_out["ticket_id"]

    async def _settle_and_check_governance() -> None:
        db = await open_db(repo / "data" / "argus.db")
        try:
            mailbox = TicketMailbox(db)
            claimed = await mailbox.claim_ticket(sig_out["ticket_id"])
            assert claimed is not None
            await mailbox.settle(
                TicketReceipt(
                    ticket_id=claimed.envelope.ticket_id,
                    topic_id="cli_demo",
                    outcome=TicketOutcome.READY,
                    metrics=TicketMetrics(steps_used=2, cost_usd=0.12, sample_count=0, required_fill_rate=1.0),
                    gap_id="gap_cli_1",
                    new_event_ids=[],
                    no_new_evidence=True,
                )
            )
            async with db.execute(
                "SELECT cumulative_cost_usd, no_progress_streak FROM gap_governance WHERE gap_id='gap_cli_1'"
            ) as cur:
                row = await cur.fetchone()
            assert row is not None
            assert abs(float(row["cumulative_cost_usd"]) - 0.12) < 1e-6
            assert int(row["no_progress_streak"]) == 1
        finally:
            await db.close()

    asyncio.run(_settle_and_check_governance())
