"""Tests covering all 7 P0/P1 Argus V1 closures:
1. RECIPES.md read-driven probing & 30-day downgrade cooldown enforcement
2. Fast-loop AtomicClaim deterministic extraction + verbatim substring grounding
3. curl_cffi L0b TLS impersonation, LiveProbeBackend L3 XHR sniffer, and downgrade-scan
4. Cron scheduler daemon, ExternalSignal (DeltaWorld / DeltaCassandra VoI), and local HTTP webhook
5. Dynamic Capability Registry loading & EMA health self-learning routing
6. TicketMailbox & CLI list-tickets / resume-ticket human-in-the-loop recovery
7. Persistent SQLite HTTP 304 conditional cache & isolated subprocess sandbox execution
"""

from __future__ import annotations

import asyncio
import json
import shutil
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Self

import httpx
import pytest

from argus.cli import main as cli_main
from argus.contracts import (
    AcquisitionTier,
    ExternalSignal,
    FieldContract,
    HumanActionReason,
    HumanActionRequest,
    TicketEnvelope,
    TicketMetrics,
    TicketOutcome,
    TicketPhase,
    TicketPriority,
    TicketReceipt,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.fast_loop.daemon import (
    SignalWebhookServer,
    cron_matches,
    dispatch_external_signal,
    is_topic_due,
    run_daemon_tick,
)
from argus.fast_loop.diff import (
    canonicalize_page_text,
    extract_grounded_claims,
    verify_grounded_claim,
)
from argus.fast_loop.downgrade import run_downgrade_scan
from argus.fast_loop.runner import run_topic_fast_loop
from argus.providers.router import SearchRouter
from argus.providers.search import (
    ExaKeylessClient,
    FirecrawlScrapeClient,
    JinaReaderClient,
    TavilySearchClient,
)
from argus.routing.capabilities import CapabilityRegistry
from argus.routing.http_client import GuardedHttpClient
from argus.routing.live_prober import LiveProbeBackend
from argus.routing.probe import CapturedXhrCall, ProbeOutcome
from argus.routing.recipes import (
    is_in_downgrade_cooldown,
    lookup_recipe,
    update_recipes_md,
)
from argus.routing.ssrf import SSRFBlockedError
from argus.sandbox.subprocess_runner import SandboxTimeoutError, execute_fetcher_in_sandbox
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.topic_engineer import PatchProposal, TopicEngineer
from argus.storage.db import open_db
from argus.storage.http_cache import SqliteHttpCacheStore

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = REPO_ROOT / "workspace"


# ---------------------------------------------------------------------------
# 1. RECIPES.md read/write loop & cooldown enforcement
# ---------------------------------------------------------------------------


async def test_recipes_md_drives_initial_probe_tier_and_respects_cooldown(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    ws = repo / "workspace"
    (ws / "topics" / "uni_scholarships").mkdir(parents=True)
    (ws / "memory").mkdir(parents=True)
    (ws / "topics" / "uni_scholarships" / "topic.yaml").write_text(
        """
topic_id: uni_scholarships
name: Uni Scholarships
version: v0.1
status: draft
active_tier: L0a
schedule_cron: "0 4 * * 1"
scope:
  source_domain: www.flinders.edu.au
  seed_url: https://www.flinders.edu.au/scholarships
min_sample_count: 1
required_schema:
  - name: title
    type: string
    required: true
    min_fill_rate: 1.0
""",
        encoding="utf-8",
    )

    future_day = (datetime.now(UTC).date() + timedelta(days=20)).isoformat()
    update_recipes_md(
        ws,
        domain="www.flinders.edu.au",
        active_tier=AcquisitionTier.L2,
        downgrade_feasible=False,
        notes="Known SPA requiring L2",
        cooldown_until=future_day,
    )

    # Lookup works for both exact and www.-stripped hostnames.
    rec = lookup_recipe(ws, "flinders.edu.au")
    assert rec is not None
    assert rec.active_tier == AcquisitionTier.L2
    assert is_in_downgrade_cooldown(rec)
    assert not is_in_downgrade_cooldown(rec, today=date.fromisoformat(future_day) + timedelta(days=1))

    seen_probe_tiers: list[AcquisitionTier] = []
    seen_contexts: list[dict[str, Any]] = []

    class _RecordingProber:
        async def probe(
            self,
            topic: TopicConfig,
            *,
            target_tier: AcquisitionTier,
            context: dict[str, Any],
        ) -> ProbeOutcome:
            seen_probe_tiers.append(target_tier)
            seen_contexts.append(dict(context))
            return ProbeOutcome(status="ok", tier_used=target_tier)

    class _SimplePatcher:
        async def generate_patch(self, **_: Any) -> PatchProposal:
            src = (
                'async def fetch(http_client):\n'
                '    resp = await http_client.get("https://www.flinders.edu.au/scholarships")\n'
                '    if not resp.text().strip():\n'
                '        return []\n'
                '    return [{"title": "RTP Scholarship"}]\n'
            )
            return PatchProposal(fetcher_source=src, target_tier=AcquisitionTier.L2, summary="L2 ok")

    client = GuardedHttpClient(
        allow_private=True,
        transport=httpx.MockTransport(lambda r: httpx.Response(200, text="RTP Scholarship content")),
    )
    engineer = TopicEngineer(
        repo_root=repo,
        prober=_RecordingProber(),
        patcher=_SimplePatcher(),
        http_client=client,
    )

    # 1a. Downgrade attempt during active cooldown MUST short-circuit in DIAGNOSE without probing!
    dg_ticket = TicketEnvelope(
        ticket_id="tkt_dg_skip",
        type=TicketType.TOPIC_EXTEND,
        topic_id="uni_scholarships",
        idempotency_key="dg_skip",
        requester=TicketRequester(kind="fast_loop_monitor", ref_id="downgrade_scanner"),
        created_at=datetime.now(UTC),
        payload={"downgrade_attempt": True, "force_tier": "L0a"},
    )
    dg_receipt, _ = await engineer.execute_ticket(dg_ticket)
    assert dg_receipt.outcome == TicketOutcome.FAILED
    assert seen_probe_tiers == []

    # 1b. Normal TOPIC_CREATE reads RECIPES.md and starts directly at L2 instead of topic.yaml's L0a!
    create_ticket = TicketEnvelope(
        ticket_id="tkt_create_l2",
        type=TicketType.TOPIC_CREATE,
        topic_id="uni_scholarships",
        idempotency_key="create_l2",
        requester=TicketRequester(kind="project_architect", ref_id="p1"),
        created_at=datetime.now(UTC),
    )
    receipt, _ = await engineer.execute_ticket(create_ticket)
    assert receipt.outcome == TicketOutcome.READY
    assert seen_probe_tiers == [AcquisitionTier.L2]
    assert seen_contexts[0]["recipe_active_tier"] == "L2"
    assert seen_contexts[0]["in_downgrade_cooldown"] is True


# ---------------------------------------------------------------------------
# 2. AtomicClaim extraction & fast-loop JSONL integration
# ---------------------------------------------------------------------------


async def test_atomic_claims_extracted_and_substring_grounded_in_fast_loop(tmp_path: Path) -> None:
    topic = TopicConfig(
        topic_id="au_scholarships",
        name="AU PhD Scholarships",
        schedule_cron="0 4 * * 1",
        required_schema=[
            FieldContract(name="title", type="string"),
            FieldContract(name="institution", type="string"),
            FieldContract(name="stipend_aud", type="number"),
            FieldContract(name="effective_date", type="date"),
        ],
    )
    record = {
        "title": "AGRTP International Stipend",
        "institution": "Flinders University",
        "stipend_aud": 36000,
        "effective_date": "2026-07-01",
        "url": "https://www.flinders.edu.au/agrtp",
        "summary": "Available to international students enrolled full-time. Annual stipend is 36000 AUD per annum.",
    }
    snap = canonicalize_page_text(json.dumps(record, ensure_ascii=False, sort_keys=True, indent=2), is_markdown=True)
    claims = extract_grounded_claims(record, topic=topic, source_text=snap.text)
    assert len(claims) >= 2
    assert any(c.predicate == "institution" and c.object_value == "Flinders University" for c in claims)
    assert any(c.predicate == "stipend_aud" and c.object_value == "36000" for c in claims)
    assert all(c.effective_at == "2026-07-01" for c in claims)
    # Every emitted claim MUST pass code-level verbatim substring verification.
    for claim in claims:
        assert verify_grounded_claim(claim, snap.text) is not None
    assert any(len(c.conditions) >= 1 for c in claims)

    # End-to-end check inside run_topic_fast_loop on de_ba_jobs.
    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"

    def mock_ba(request: httpx.Request) -> httpx.Response:
        art = request.url.params.get("angebotsart")
        items = [
            {
                "refnr": f"REF-{art}-{i}",
                "titel": f"Software Engineer {art}-{i}",
                "arbeitgeber": f"TechCo {i} GmbH",
                "arbeitsort": {"ort": "Munich"},
                "aktuelleVeroeffentlichungsdatum": "2026-12-20",
            }
            for i in range(6)
        ]
        return httpx.Response(200, json={"stellenangebote": items})

    try:
        client = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(mock_ba))
        summary = await run_topic_fast_loop(
            workspace_root=WORKSPACE,
            streams_root=streams_dir,
            db=db,
            topic_id="de_ba_jobs",
            http_client=client,
        )
        assert summary.verification.passed
        assert summary.claims_emitted > 0
        jsonl = next((streams_dir / "de_ba_jobs").glob("*.jsonl"))
        events = [json.loads(line) for line in jsonl.read_text(encoding="utf-8").splitlines()]
        assert all(len(ev["claims"]) >= 2 for ev in events)
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 3. curl_cffi L0b TLS impersonation + L3 XHR probe + downgrade-scan
# ---------------------------------------------------------------------------


async def test_l0b_curl_cffi_impersonation_ssrf_and_l3_live_prober(tmp_path: Path) -> None:
    seen_impersonations: list[str] = []

    class _FakeCffiResponse:
        def __init__(self, status_code: int, url: str, headers: dict[str, str], content: bytes) -> None:
            self.status_code = status_code
            self.url = url
            self.headers = headers
            self.content = content

    class _FakeCffiSession:
        def __init__(self, impersonate: str) -> None:
            seen_impersonations.append(impersonate)

        async def __aenter__(self) -> Self:
            return self

        async def __aexit__(self, *_: object) -> None:
            return None

        async def get(self, url: str, **kwargs: Any) -> _FakeCffiResponse:
            if "redirect-evil" in url:
                return _FakeCffiResponse(
                    302, url, {"Location": "https://evil.example.org/leak"}, b""
                )
            return _FakeCffiResponse(
                200,
                url,
                {"Content-Type": "application/json"},
                b'{"items": [{"id": 1, "name": "TLS OK"}]}',
            )

    client = GuardedHttpClient(
        allow_private=True,
        cffi_session_factory=_FakeCffiSession,
    )
    resp = await client.get_l0b("https://tls-guarded.example.com/api", impersonate="chrome")
    assert resp.status_code == 200
    assert resp.impersonated == "chrome"
    assert "TLS OK" in resp.text()
    assert seen_impersonations == ["chrome"]

    # Same-origin credential redirect lock holds on curl_cffi L0b path too!
    with pytest.raises(SSRFBlockedError):
        await client.get_l0b(
            "https://tls-guarded.example.com/redirect-evil",
            headers={"Authorization": "Bearer secret"},
        )

    # LiveProbeBackend uses L0b curl_cffi and L3 PatchrightXhrSniffer!
    class _FakeSniffer:
        async def sniff_json_xhr(self, url: str) -> list[CapturedXhrCall]:
            return [
                CapturedXhrCall(
                    url=f"{url}/internal/api.json",
                    method="GET",
                    status_code=200,
                    content_type="application/json",
                    request_headers={"x-requested-with": "XMLHttpRequest"},
                    sample_json_keys=["results"],
                    sample_preview='{"results": [{"id": 1}]}',
                )
            ]

    prober = LiveProbeBackend(http_client=client, l3_sniffer=_FakeSniffer())
    topic = TopicConfig(
        topic_id="tls_test",
        name="TLS Test",
        schedule_cron="0 * * * *",
        scope={"seed_url": "https://tls-guarded.example.com/api", "source_domain": "tls-guarded.example.com"},
        required_schema=[FieldContract(name="id", type="string")],
    )

    out_l0b = await prober.probe(topic, target_tier=AcquisitionTier.L0B, context={})
    assert out_l0b.status == "ok" and out_l0b.tier_used == AcquisitionTier.L0B
    assert len(out_l0b.xhr_calls) == 1

    out_l3 = await prober.probe(topic, target_tier=AcquisitionTier.L3, context={})
    assert out_l3.status == "ok" and out_l3.tier_used == AcquisitionTier.L3
    assert len(out_l3.xhr_calls) == 1
    assert out_l3.xhr_calls[0].url.endswith("/internal/api.json")


async def test_downgrade_scan_enqueues_viable_and_records_cooldown_for_blocked(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    (ws / "memory").mkdir(parents=True)
    for tid, dom, url in (
        ("l2_open", "open.example.com", "https://open.example.com/data"),
        ("l2_spa", "spa.example.com", "https://spa.example.com/app"),
        ("l2_cooling", "cool.example.com", "https://cool.example.com/app"),
    ):
        tdir = ws / "topics" / tid
        tdir.mkdir(parents=True)
        (tdir / "fetcher.py").write_text("async def fetch(http_client): return []\n", encoding="utf-8")
        (tdir / "topic.yaml").write_text(
            f"""
topic_id: {tid}
name: {tid}
version: v0.2
status: active
active_tier: L2
schedule_cron: "0 4 * * 1"
scope:
  source_domain: {dom}
  seed_url: {url}
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
""",
            encoding="utf-8",
        )

    future_day = (datetime.now(UTC).date() + timedelta(days=15)).isoformat()
    update_recipes_md(
        ws,
        domain="cool.example.com",
        active_tier=AcquisitionTier.L2,
        downgrade_feasible=False,
        notes="Already cooling",
        cooldown_until=future_day,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if "open.example.com" in str(request.url):
            return httpx.Response(200, json={"items": [{"title": "Direct API works"}]})
        return httpx.Response(
            200,
            headers={"Content-Type": "text/html"},
            text='<html><body><div id="root"></div><script src="/bundle.js"></script></body></html>',
        )

    db = await open_db(tmp_path / "argus.db")
    try:
        mailbox = TicketMailbox(db)
        client = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(handler))
        report = await run_downgrade_scan(
            workspace_root=ws,
            http_client=client,
            mailbox=mailbox,
        )
        assert report.total_candidates == 3
        assert report.skipped_cooldown == 1
        assert report.viable_count == 1
        assert report.cooldowns_recorded == 1

        by_tid = {item.topic_id: item for item in report.items}
        assert by_tid["l2_cooling"].status == "skipped_cooldown"
        assert by_tid["l2_open"].status == "viable_enqueued"
        assert by_tid["l2_open"].recommended_tier == "L0a"
        assert by_tid["l2_spa"].status == "blocked_cooldown_set"

        # Verify cooldown was persisted into RECIPES.md for l2_spa!
        spa_recipe = lookup_recipe(ws, "spa.example.com")
        assert spa_recipe is not None and is_in_downgrade_cooldown(spa_recipe)
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 4. Cron daemon, external signals (DeltaWorld / DeltaCassandra VoI), webhook
# ---------------------------------------------------------------------------


async def test_cron_matcher_external_signals_and_webhook_server(tmp_path: Path) -> None:
    # 2026-12-20 is a Sunday (cron dow 0 and 7).
    sun = datetime(2026, 12, 20, 4, 15, tzinfo=UTC)
    assert cron_matches("15 4 * * 0", sun)
    assert cron_matches("15 4 * * 7", sun)
    assert cron_matches("*/15 0-6 * * *", sun)
    assert not cron_matches("0 4 * * 1", sun)

    topic = TopicConfig(
        topic_id="cron_demo",
        name="Cron Demo",
        status="active",
        schedule_cron="15 4 * * 0",
        entrypoint="fetcher.py",
        required_schema=[FieldContract(name="title", type="string")],
    )
    assert is_topic_due(topic, now=sun, last_fetch_at=None)
    assert not is_topic_due(topic, now=sun, last_fetch_at=sun.replace(second=5))
    assert is_topic_due(topic, now=sun, last_fetch_at=sun - timedelta(days=7))

    ws = tmp_path / "workspace"
    (ws / "topics" / "cron_demo").mkdir(parents=True)
    (ws / "projects").mkdir(parents=True)
    (ws / "topics" / "cron_demo" / "topic.yaml").write_text(
        """
topic_id: cron_demo
name: Cron Demo
version: v0.1
status: active
active_tier: L0a
schedule_cron: "15 4 * * 0"
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
""",
        encoding="utf-8",
    )
    (ws / "topics" / "cron_demo" / "fetcher.py").write_text(
        'async def fetch(http_client):\n    return [{"title": "Scheduled Item"}]\n',
        encoding="utf-8",
    )

    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    try:
        mailbox = TicketMailbox(db)

        # Daemon tick runs cron_demo on Sunday 04:15, then skips within same minute.
        tick1 = await run_daemon_tick(
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            mailbox=mailbox,
            now=sun,
        )
        assert tick1.due_topics == ["cron_demo"] and tick1.succeeded == 1
        tick2 = await run_daemon_tick(
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            mailbox=mailbox,
            now=sun.replace(second=40),
        )
        assert tick2.due_topics == []

        # External VoI signal from DeltaCassandra enqueues a decision_system ticket idempotently.
        voi_sig = ExternalSignal(
            signal_id="sig_voi_001",
            source="delta_cassandra",
            kind="voi_backfill",
            topic_id="cron_demo",
            project_id="au_phd_pr",
            query="Resolve 2026 stipend indexation uncertainty",
            voi_score=0.82,
            target_variables=["stipend_aud", "visa_processing_days"],
            max_cost_usd=0.25,
            priority=TicketPriority.URGENT,
            created_at=sun,
        )
        r1 = await dispatch_external_signal(
            voi_sig,
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            mailbox=mailbox,
        )
        assert r1.action == "enqueued_ticket" and r1.ticket_id is not None
        r2 = await dispatch_external_signal(
            voi_sig,
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            mailbox=mailbox,
        )
        assert r2.action == "deduplicated"

        claimed = await mailbox.claim_ticket(r1.ticket_id)
        assert claimed is not None
        assert claimed.envelope.requester.kind == "decision_system"
        assert claimed.envelope.payload["voi_score"] == 0.82
        assert claimed.envelope.budget.max_cost_usd == 0.25

        # Local HTTP Webhook Server end-to-end test on ephemeral localhost port.
        server = SignalWebhookServer(
            host="127.0.0.1",
            port=0,
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            mailbox=mailbox,
            bearer_token="secret-token",
        )
        await server.start()
        try:
            base = f"http://127.0.0.1:{server.bound_port}"
            async with httpx.AsyncClient() as http:
                health = await http.get(f"{base}/health")
                assert health.status_code == 200 and health.json()["status"] == "ok"

                unauth = await http.post(f"{base}/v1/signals", json={"signal_id": "x", "kind": "knowledge_gap"})
                assert unauth.status_code == 401

                resp = await http.post(
                    f"{base}/v1/signals",
                    headers={"Authorization": "Bearer secret-token"},
                    json={
                        "signal_id": "sig_world_gap_1",
                        "source": "delta_world",
                        "kind": "knowledge_gap",
                        "topic_id": "cron_demo",
                        "query": "Missing 2026 cutoff score",
                    },
                )
                assert resp.status_code == 202
                body = resp.json()
                assert body["action"] == "enqueued_ticket" and body["ticket_id"]

                tlist = await http.get(
                    f"{base}/v1/tickets",
                    headers={"Authorization": "Bearer secret-token"},
                )
                assert tlist.status_code == 200 and len(tlist.json()["tickets"]) >= 2
        finally:
            await server.stop()
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 5. Dynamic Capability Registry & EMA health self-learning routing
# ---------------------------------------------------------------------------


async def test_capability_registry_loads_new_providers_and_adapts_routing(tmp_path: Path) -> None:
    reg_copy = tmp_path / "capabilities.yaml"
    shutil.copyfile(WORKSPACE / "registry" / "capabilities.yaml", reg_copy)

    reg = CapabilityRegistry.load(reg_copy)
    ids = {e.id for e in reg.all_entries()}
    assert {"aihot_api", "jina_reader", "socialdata_x"} <= ids

    # Degrade firecrawl_cloud via repeated failures -> LiveProbeBackend must route L2 to jina_reader first!
    for _ in range(4):
        reg.record_outcome("firecrawl_cloud", success=False, latency_ms=9000.0)
    reloaded = CapabilityRegistry.load(reg_copy)
    fc_entry = reloaded.get("firecrawl_cloud")
    assert fc_entry is not None and fc_entry.health.success_rate_7d < 0.4

    order_called: list[str] = []

    def fc_handler(request: httpx.Request) -> httpx.Response:
        order_called.append("firecrawl")
        return httpx.Response(200, json={"data": {"markdown": "# FC", "metadata": {"title": "FC"}}})

    def jina_handler(request: httpx.Request) -> httpx.Response:
        order_called.append("jina")
        return httpx.Response(200, text="Title: Jina\n\nMarkdown Content:\n# Jina OK")

    fc = FirecrawlScrapeClient(api_key="fc", transport=httpx.MockTransport(fc_handler))
    jina = JinaReaderClient(transport=httpx.MockTransport(jina_handler))
    prober = LiveProbeBackend(firecrawl=fc, jina=jina, registry=reloaded)
    topic = TopicConfig(
        topic_id="l2_adapt",
        name="L2 Adapt",
        schedule_cron="0 * * * *",
        scope={"seed_url": "https://example.edu.au/page"},
        required_schema=[FieldContract(name="title", type="string")],
    )
    out = await prober.probe(topic, target_tier=AcquisitionTier.L2, context={})
    assert out.status == "ok"
    assert order_called == ["jina"]

    # SearchRouter records health outcomes back to registry too!
    for _ in range(4):
        reloaded.record_outcome("tavily_search", success=False, latency_ms=5000.0)
    exa = ExaKeylessClient(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, text="Title: Exa First\nURL: https://exa.example.org/1\nText")
        )
    )
    tavily = TavilySearchClient(
        api_key="tv",
        transport=httpx.MockTransport(lambda r: httpx.Response(503, text="down")),
    )
    router = SearchRouter(tavily=tavily, exa=exa, registry=reloaded)
    hits = await router.search("Germany migration policy", max_results=2)
    assert len(hits) == 1 and hits[0].url == "https://exa.example.org/1"


# ---------------------------------------------------------------------------
# 6. CLI list-tickets & resume-ticket human-in-the-loop recovery
# ---------------------------------------------------------------------------


def test_cli_list_tickets_and_resume_ticket(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    repo = tmp_path / "repo"
    (repo / "workspace").mkdir(parents=True)

    async def _seed_suspended() -> None:
        db = await open_db(repo / "data" / "argus.db")
        try:
            mailbox = TicketMailbox(db, tickets_archive_dir=repo / "workspace" / "tickets")
            tkt = TicketEnvelope(
                ticket_id="tkt_human_01",
                type=TicketType.TOPIC_CREATE,
                topic_id="de_daad_masters",
                idempotency_key="human_01",
                requester=TicketRequester(kind="project_architect", ref_id="p1"),
                created_at=datetime.now(UTC),
            )
            await mailbox.enqueue(tkt)
            claimed = await mailbox.claim_next()
            assert claimed is not None
            receipt = TicketReceipt(
                ticket_id="tkt_human_01",
                topic_id="de_daad_masters",
                outcome=TicketOutcome.SUSPENDED_NEEDS_HUMAN,
                active_tier=AcquisitionTier.L3,
                metrics=TicketMetrics(steps_used=2, cost_usd=0.01, sample_count=0, required_fill_rate=0.0),
                human_action_required=HumanActionRequest(
                    reason=HumanActionReason.CAPTCHA_OR_LOGIN,
                    message="Solve Turnstile in local Chrome profile",
                    resume_checkpoint=TicketPhase.PROBE,
                ),
            )
            await mailbox.settle(receipt, checkpoint={"resume_phase": "PROBE", "steps_used": 2, "target_tier": "L3"})
        finally:
            await db.close()

    asyncio.run(_seed_suspended())

    rc_list = cli_main(["--root", str(repo), "list-tickets", "--status", "suspended"])
    assert rc_list == 0
    listed = json.loads(capsys.readouterr().out)
    assert listed["count"] == 1
    assert listed["tickets"][0]["ticket_id"] == "tkt_human_01"
    assert listed["tickets"][0]["human_action_required"]["reason"] == "CAPTCHA_OR_LOGIN"

    rc_resume = cli_main(
        [
            "--root",
            str(repo),
            "resume-ticket",
            "tkt_human_01",
            "--note",
            "Signed in via local Chrome profile",
        ]
    )
    assert rc_resume == 0
    resumed_out = json.loads(capsys.readouterr().out)
    assert resumed_out["ok"] is True and resumed_out["status"] == "queued"

    async def _verify_resumed() -> None:
        db2 = await open_db(repo / "data" / "argus.db")
        try:
            box2 = TicketMailbox(db2)
            claimed2 = await box2.claim_ticket("tkt_human_01")
            assert claimed2 is not None and claimed2.checkpoint is not None
            assert claimed2.checkpoint["human_note"] == "Signed in via local Chrome profile"
            assert claimed2.checkpoint["resume_phase"] == "PROBE"
        finally:
            await db2.close()

    asyncio.run(_verify_resumed())


# ---------------------------------------------------------------------------
# 7. Persistent SQLite HTTP 304 cache & isolated subprocess sandbox
# ---------------------------------------------------------------------------


async def test_sqlite_persistent_304_cache_skips_body_transfer_in_fast_loop(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    (ws / "topics" / "etag_topic").mkdir(parents=True)
    (ws / "projects").mkdir(parents=True)
    (ws / "topics" / "etag_topic" / "topic.yaml").write_text(
        """
topic_id: etag_topic
name: ETag Topic
version: v0.1
status: active
active_tier: L0a
schedule_cron: "0 * * * *"
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: id
    type: string
  - name: title
    type: string
""",
        encoding="utf-8",
    )
    (ws / "topics" / "etag_topic" / "fetcher.py").write_text(
        """
import json
async def fetch(http_client):
    resp = await http_client.get("https://feed.example.com/items.json")
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code}")
    return json.loads(resp.text())["items"]
""",
        encoding="utf-8",
    )

    wire_200_count = 0
    wire_304_count = 0

    def etag_handler(request: httpx.Request) -> httpx.Response:
        nonlocal wire_200_count, wire_304_count
        if request.headers.get("if-none-match") == '"etag-v1"':
            wire_304_count += 1
            return httpx.Response(304, headers={"ETag": '"etag-v1"'})
        wire_200_count += 1
        return httpx.Response(
            200,
            headers={"ETag": '"etag-v1"', "Last-Modified": "Sun, 20 Dec 2026 04:00:00 GMT"},
            json={"items": [{"id": "1", "title": "Cached Policy Item"}]},
        )

    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    try:
        # Run 1: fetches 200 and persists ETag/Last-Modified into SQLite http_cache & topic_state.
        client1 = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(etag_handler))
        run1 = await run_topic_fast_loop(
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            topic_id="etag_topic",
            http_client=client1,
        )
        assert run1.verification.passed and run1.created_count == 1 and not run1.skipped_304
        assert wire_200_count == 1 and wire_304_count == 0

        store = SqliteHttpCacheStore(db, scope_key="etag_topic")
        cached = await store.get("https://feed.example.com/items.json")
        assert cached is not None and cached.etag == '"etag-v1"'

        # Run 2 with a BRAND NEW client instance: automatically sends If-None-Match -> server replies 304!
        client2 = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(etag_handler))
        run2 = await run_topic_fast_loop(
            workspace_root=ws,
            streams_root=streams_dir,
            db=db,
            topic_id="etag_topic",
            http_client=client2,
        )
        assert run2.verification.passed
        assert run2.skipped_304 is True
        assert run2.unchanged_count == 1 and run2.created_count == 0
        assert wire_200_count == 1 and wire_304_count == 1
    finally:
        await db.close()


async def test_subprocess_sandbox_enforces_timeout_and_isolates_stdout() -> None:
    # 1. Print statements inside untrusted fetcher must NOT corrupt JSON-RPC framing.
    noisy_fetcher = """
async def fetch(http_client):
    print("noisy debug stdout line")
    resp = await http_client.get("https://sandbox.example.com/data")
    return [{"body": resp.text()}]
"""
    client = GuardedHttpClient(
        allow_private=True,
        transport=httpx.MockTransport(lambda r: httpx.Response(200, text="clean payload")),
    )
    rows = await execute_fetcher_in_sandbox(noisy_fetcher, http_client=client, timeout_sec=10.0)
    assert rows == [{"body": "clean payload"}]

    # 2. Infinite CPU loop inside untrusted fetcher MUST be killed cleanly at timeout_sec!
    hang_fetcher = """
async def fetch(http_client):
    while True:
        pass
"""
    with pytest.raises(SandboxTimeoutError):
        await execute_fetcher_in_sandbox(hang_fetcher, http_client=client, timeout_sec=0.8)
