"""Acceptance tests for ROADMAP.md Milestone A7:
- Closed-loop SourceScout -> TopicEngineer -> LiveProbeBackend autonomous source hot-swap & topic resurrection
- Daemon auto-retire + periodic SourceScout patrol + SignalWebhookServer /v1/sources/scores & /v1/candidates
- Scheduler exponential backoff guard (`respect_backoff` / `--force`)
- ProjectArchitect retired-source filtering & lifecycle-aware Recon annotations
- Ranking lifecycle guard & dynamic source_score heat weighting
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from argus.contracts import (
    AcquisitionTier,
    FieldContract,
    TicketOutcome,
    TopicConfig,
)
from argus.fast_loop.daemon import SignalWebhookServer, run_daemon_tick
from argus.fast_loop.runner import load_topic_config
from argus.fast_loop.scheduler import run_all_active_topics
from argus.providers.llm import OpenAICompatLLM
from argus.providers.search import SearchHit
from argus.ranking import (
    EvidenceCandidate,
    SignalObservation,
    compute_time_decayed_heat,
    pick_representative,
)
from argus.routing.http_client import GuardedHttpClient
from argus.routing.live_prober import LiveProbeBackend
from argus.routing.probe import ProbeOutcome
from argus.routing.recipes import lookup_recipe
from argus.routing.source_scoring import SourceLifecycleManager, retire_dead_topic_if_needed
from argus.routing.sources import SourceRegistry, SourceRegistryEntry
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.project_architect import (
    DivergencePlan,
    ProjectArchitect,
    ProposedTopic,
    ReconDossier,
    ReconEvidenceItem,
    UpstreamRegistryHypothesis,
)
from argus.slow_loop.source_scout import SourceScout
from argus.slow_loop.topic_engineer import PatchProposal, TopicEngineer
from argus.storage.db import open_db


class _StubSearchBackend:
    def __init__(self, hits: list[SearchHit]) -> None:
        self._hits = hits
        self.calls: list[dict[str, Any]] = []

    async def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        include_domains: list[str] | None = None,
        exclude_domains: list[str] | None = None,
    ) -> list[SearchHit]:
        self.calls.append(
            {
                "query": query,
                "include_domains": include_domains,
                "exclude_domains": exclude_domains,
            }
        )
        return self._hits[:max_results]


class _ReplacementAwarePatcher:
    """Deterministic PatchGenerator verifying LiveProbeBackend probed the replacement candidate_url."""

    def __init__(self) -> None:
        self.probed_urls: list[str] = []

    async def generate_patch(
        self,
        *,
        ticket: Any,
        topic: TopicConfig,
        probe: ProbeOutcome,
        previous_errors: list[str],
        attempt: int,
    ) -> PatchProposal:
        assert probe.xhr_calls, "Expected LiveProbeBackend to capture replacement JSON endpoint"
        probed_url = probe.xhr_calls[0].url
        self.probed_urls.append(probed_url)
        src = f'''"""Auto-swapped replacement fetcher."""
from __future__ import annotations

import json

async def fetch(http_client):
    resp = await http_client.get({probed_url!r})
    data = json.loads(resp.text())
    return [
        {{"grant_id": item["id"], "title": item["title"], "url": item["url"]}}
        for item in data["items"]
    ]
'''
        return PatchProposal(
            fetcher_source=src,
            target_tier=AcquisitionTier.L0A,
            summary=f"Hot-swapped fetcher to {probed_url}",
            cost_usd=0.001,
        )


def _write_topic(
    workspace_root: Path,
    topic_id: str,
    *,
    domain: str,
    seed_url: str,
    api_endpoint: str | None = None,
    status: str = "active",
    fetcher_source: str | None = None,
    schedule_cron: str = "* * * * *",
) -> Path:
    tdir = workspace_root / "topics" / topic_id
    tdir.mkdir(parents=True, exist_ok=True)
    scope: dict[str, Any] = {
        "region": "AU",
        "source_domain": domain,
        "seed_url": seed_url,
        "search_queries": ["official research grants open API"],
    }
    if api_endpoint:
        scope["api_endpoint"] = api_endpoint
    cfg = TopicConfig(
        topic_id=topic_id,
        name=f"Topic {topic_id}",
        status=status,  # type: ignore[arg-type]
        active_tier=AcquisitionTier.L0A,
        entrypoint="fetcher.py",
        schedule_cron=schedule_cron,
        min_sample_count=2,
        identity_fields=["grant_id"],
        scope=scope,
        required_schema=[
            FieldContract(name="grant_id", type="string", required=True, min_fill_rate=1.0),
            FieldContract(name="title", type="string", required=True, min_fill_rate=1.0),
            FieldContract(name="url", type="url", required=True, min_fill_rate=1.0),
        ],
    )
    (tdir / "topic.yaml").write_text(
        yaml.safe_dump(cfg.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )
    if fetcher_source is not None:
        (tdir / "fetcher.py").write_text(fetcher_source, encoding="utf-8")
    return tdir


def _write_sources(workspace_root: Path, entries: list[SourceRegistryEntry]) -> SourceRegistry:
    reg_path = workspace_root / "registry" / "sources.yaml"
    reg = SourceRegistry(entries, registry_path=reg_path)
    reg.save()
    return reg


# ---------------------------------------------------------------------------
# 1. Full autonomous loop: retire -> scout -> probe replacement -> hot-swap -> resurrect
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a7_autonomous_source_retirement_scout_and_hot_swap_end_to_end(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    db = await open_db(tmp_path / "argus.db")
    try:
        dead_domain = "dead.legacy.gov"
        new_domain = "newportal.official.gov"
        new_url = f"https://{new_domain}/api/v2/grants"

        _write_topic(
            ws,
            "au_grants",
            domain=dead_domain,
            seed_url=f"https://{dead_domain}/grants",
            api_endpoint=f"https://{dead_domain}/api/v1/grants",
            status="active",
            fetcher_source="async def fetch(http_client):\n    return []\n",
        )
        reg = _write_sources(
            ws,
            [
                SourceRegistryEntry(
                    source_id=dead_domain,
                    domain=dead_domain,
                    publisher="Legacy Dead Agency",
                    tier="T1",
                    lifecycle_status="active",
                )
            ],
        )

        # Simulate retirement of dead_domain.
        lifecycle = SourceLifecycleManager(db)
        now = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)
        card = None
        for i in range(6):
            card = await lifecycle.record_run_outcome(
                source_id=dead_domain,
                registry=reg,
                ok=False,
                now=now + timedelta(minutes=i),
                sync_registry=True,
            )
        card = await lifecycle.record_heal_outcome(
            source_id=dead_domain, registry=reg, healed=False, now=now + timedelta(minutes=10), sync_registry=True
        )
        card = await lifecycle.record_heal_outcome(
            source_id=dead_domain, registry=reg, healed=False, now=now + timedelta(minutes=11), sync_registry=True
        )
        assert card.lifecycle_status == "retired"
        assert retire_dead_topic_if_needed(
            workspace_root=ws, topic_id="au_grants", scorecard=card, registry=reg, now=now
        )
        assert load_topic_config(ws, "au_grants").status == "paused"

        # Mock HTTP transport: old dead source returns 404; replacement official API returns valid JSON.
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.host == dead_domain:
                return httpx.Response(404, text="Gone forever")
            if request.url.host == new_domain:
                return httpx.Response(
                    200,
                    headers={"content-type": "application/json"},
                    json={
                        "items": [
                            {"id": "G-101", "title": "Quantum AI Grant", "url": f"https://{new_domain}/g/101"},
                            {"id": "G-102", "title": "Robotics Fellowship", "url": f"https://{new_domain}/g/102"},
                        ]
                    },
                )
            return httpx.Response(404, text="Unknown")

        http_client = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(handler))
        mailbox = TicketMailbox(db, tickets_archive_dir=ws / "tickets")
        search = _StubSearchBackend(
            [
                SearchHit(title="Dead Old Portal", url=f"https://{dead_domain}/v2", snippet="dead", score=0.99),
                SearchHit(title="Official New Grants API", url=new_url, snippet="live JSON API", score=0.95),
            ]
        )
        scout = SourceScout(
            db=db,
            workspace_root=ws,
            search_backend=search,
            http_client=http_client,
            mailbox=mailbox,
            source_registry=reg,
        )

        # Scout finds replacement, registers it, and enqueues urgent TOPIC_EXTEND.
        srep = await scout.scout_for_topic(
            load_topic_config(ws, "au_grants"),
            promote=True,
            replace_retired_source=dead_domain,
            now=now,
        )
        assert srep.candidates_found == 1
        assert srep.promoted_count == 1
        assert srep.candidates[0].l0_probe_ok is True
        assert srep.candidates[0].domain == new_domain
        assert srep.candidates[0].ticket_id is not None

        # TopicEngineer executes the queued TOPIC_EXTEND using real LiveProbeBackend.
        claimed = await mailbox.claim_next(topic_id="au_grants")
        assert claimed is not None
        assert claimed.envelope.payload.get("candidate_url") == new_url

        prober = LiveProbeBackend(http_client=http_client)
        patcher = _ReplacementAwarePatcher()
        engineer = TopicEngineer(
            repo_root=tmp_path,
            prober=prober,
            patcher=patcher,
            http_client=http_client,
        )
        receipt, cp = await engineer.execute_ticket(claimed.envelope, checkpoint=claimed.checkpoint)
        await mailbox.settle(receipt, checkpoint=cp)

        assert receipt.outcome == TicketOutcome.READY, f"Unexpected failure: {receipt.failure_reason}"
        assert patcher.probed_urls == [new_url]

        # Verify topic.yaml was hot-swapped to new_domain & resurrected to active without altering required_schema.
        updated_cfg = load_topic_config(ws, "au_grants")
        assert updated_cfg.status == "active"
        assert updated_cfg.scope["seed_url"] == new_url
        assert updated_cfg.scope["source_domain"] == new_domain
        assert "api_endpoint" not in updated_cfg.scope
        assert dead_domain in updated_cfg.scope.get("retired_sources", [])
        assert [f.name for f in updated_cfg.required_schema] == ["grant_id", "title", "url"]

        # Verify RECIPES.md recorded the new replacement domain.
        recipe = lookup_recipe(ws, new_domain)
        assert recipe is not None
        assert recipe.active_tier == AcquisitionTier.L0A
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 2. Daemon retirement + periodic scouting + Webhook HTTP observability endpoints
# ---------------------------------------------------------------------------


class _AlwaysFailEngineer:
    async def execute_ticket(self, ticket: Any, *, checkpoint: Any = None) -> tuple[Any, Any]:
        from argus.contracts import TicketMetrics, TicketReceipt

        return (
            TicketReceipt(
                ticket_id=ticket.ticket_id,
                topic_id=ticket.topic_id,
                outcome=TicketOutcome.FAILED,
                active_tier=AcquisitionTier.L0A,
                metrics=TicketMetrics(steps_used=2, cost_usd=0.01, sample_count=0, required_fill_rate=0.0),
                failure_reason="Source permanently dead (HTTP 410)",
            ),
            None,
        )


@pytest.mark.asyncio
async def test_a7_daemon_retire_scout_patrol_and_webhook_observability(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    streams = tmp_path / "streams"
    db = await open_db(tmp_path / "argus.db")
    try:
        dead_dom = "gone.example.gov"
        fresh_dom = "fresh.example.gov"
        fresh_url = f"https://{fresh_dom}/api/items"
        _write_topic(
            ws,
            "gone_topic",
            domain=dead_dom,
            seed_url=f"https://{dead_dom}/list",
            status="active",
            fetcher_source="async def fetch(http_client):\n    raise RuntimeError('HTTP 410 Gone')\n",
        )
        reg = _write_sources(
            ws,
            [
                SourceRegistryEntry(
                    source_id=dead_dom,
                    domain=dead_dom,
                    publisher="Gone Gov",
                    tier="T1",
                    lifecycle_status="quarantined",
                )
            ],
        )

        # Pre-seed 5 source failures & 1 prior heal failure so the next failed auto-heal triggers retirement.
        now = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
        lifecycle = SourceLifecycleManager(db)
        for i in range(5):
            await lifecycle.record_run_outcome(
                source_id=dead_dom, registry=reg, ok=False, now=now - timedelta(hours=6 - i)
            )
        await lifecycle.record_heal_outcome(source_id=dead_dom, registry=reg, healed=False, now=now - timedelta(hours=1))
        await db.execute(
            "INSERT OR REPLACE INTO topic_state (topic_id, fail_count, last_fetch_at) VALUES (?, ?, ?)",
            ("gone_topic", 3, (now - timedelta(hours=2)).isoformat()),
        )
        await db.commit()

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.host == fresh_dom:
                return httpx.Response(200, headers={"content-type": "application/json"}, json={"ok": True})
            return httpx.Response(410, text="Gone")

        http_client = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(handler))
        mailbox = TicketMailbox(db, tickets_archive_dir=ws / "tickets")
        scout = SourceScout(
            db=db,
            workspace_root=ws,
            search_backend=_StubSearchBackend(
                [SearchHit(title="Fresh Official Feed", url=fresh_url, snippet="Active API", score=0.92)]
            ),
            http_client=http_client,
            mailbox=mailbox,
            source_registry=reg,
        )

        rep = await run_daemon_tick(
            workspace_root=ws,
            streams_root=streams,
            db=db,
            http_client=http_client,
            mailbox=mailbox,
            engineer=_AlwaysFailEngineer(),
            scout=scout,
            auto_heal=True,
            run_scout=False,
            now=now,
        )
        assert "gone_topic" in rep.retired_topics
        assert rep.scouted_candidates >= 1
        assert load_topic_config(ws, "gone_topic").status == "paused"

        # Verify SignalWebhookServer exposes /health (service=argus), /v1/sources/scores, and /v1/candidates.
        srv = SignalWebhookServer(
            host="127.0.0.1",
            port=0,
            workspace_root=ws,
            streams_root=streams,
            db=db,
            mailbox=mailbox,
            http_client=http_client,
        )
        await srv.start()
        try:
            base = f"http://127.0.0.1:{srv.bound_port}"
            async with httpx.AsyncClient() as client:
                r_health = await client.get(f"{base}/health")
                assert r_health.status_code == 200
                assert r_health.json()["service"] == "argus"

                r_scores = await client.get(f"{base}/v1/sources/scores")
                assert r_scores.status_code == 200
                scores_body = r_scores.json()
                by_id = {s["source_id"]: s for s in scores_body["sources"]}
                assert by_id[dead_dom]["lifecycle_status"] == "retired"
                assert by_id[dead_dom]["score"] == 0.0
                assert fresh_dom in by_id

                r_cands = await client.get(f"{base}/v1/candidates")
                assert r_cands.status_code == 200
                cands_body = r_cands.json()
                assert cands_body["count"] >= 1
                assert any(c["domain"] == fresh_dom and c["status"] == "promoted" for c in cands_body["candidates"])
        finally:
            await srv.stop()
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 3. Scheduler exponential backoff guard (`respect_backoff` vs `--force`)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a7_scheduler_respects_backoff_and_force_overrides(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    streams = tmp_path / "streams"
    db = await open_db(tmp_path / "argus.db")
    try:
        _write_topic(
            ws,
            "backed_off_topic",
            domain="ok.example.gov",
            seed_url="https://ok.example.gov/api",
            fetcher_source=(
                "async def fetch(http_client):\n"
                "    return [\n"
                "        {'grant_id': '1', 'title': 'A', 'url': 'https://ok.example.gov/1'},\n"
                "        {'grant_id': '2', 'title': 'B', 'url': 'https://ok.example.gov/2'},\n"
                "    ]\n"
            ),
        )
        now = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
        await db.execute(
            "INSERT INTO topic_state (topic_id, fail_count, next_allowed_fetch_at) VALUES (?, ?, ?)",
            ("backed_off_topic", 2, (now + timedelta(hours=1)).isoformat()),
        )
        await db.commit()

        rep_guarded = await run_all_active_topics(
            workspace_root=ws,
            streams_root=streams,
            db=db,
            respect_backoff=True,
            now=now,
        )
        assert rep_guarded.skipped_backoff == ["backed_off_topic"]
        assert rep_guarded.succeeded == 0
        assert rep_guarded.failed == 0

        rep_forced = await run_all_active_topics(
            workspace_root=ws,
            streams_root=streams,
            db=db,
            respect_backoff=False,
            now=now,
        )
        assert rep_forced.skipped_backoff == []
        assert rep_forced.succeeded == 1
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 4. ProjectArchitect retired-source filtering & lifecycle-aware ranking
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a7_project_architect_excludes_retired_and_prefers_healthy_sources(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    reg = _write_sources(
        ws,
        [
            SourceRegistryEntry(
                source_id="dead.agency.gov",
                domain="dead.agency.gov",
                publisher="Dead Agency",
                tier="T1",
                lifecycle_status="retired",
                score=0.0,
            ),
            SourceRegistryEntry(
                source_id="flaky.agency.gov",
                domain="flaky.agency.gov",
                publisher="Flaky Agency",
                tier="T1",
                lifecycle_status="degraded",
                score=0.38,
            ),
            SourceRegistryEntry(
                source_id="healthy.agency.gov",
                domain="healthy.agency.gov",
                publisher="Healthy Agency",
                tier="T1",
                lifecycle_status="active",
                score=0.93,
            ),
        ],
    )
    stub_hits = [
        SearchHit(title="Dead", url="https://dead.agency.gov/api/grants", snippet="old", score=0.99),
        SearchHit(title="Flaky", url="https://flaky.agency.gov/api/grants", snippet="flaky", score=0.96),
        SearchHit(title="Healthy", url="https://healthy.agency.gov/api/grants", snippet="solid", score=0.88),
    ]
    search = _StubSearchBackend(stub_hits)
    llm = OpenAICompatLLM(base_url="http://127.0.0.1:1/v1", api_key="test", model="test")
    architect = ProjectArchitect(workspace_root=ws, llm=llm, tavily=search)

    plan = DivergencePlan(
        domain_diagnosis="Test",
        upstream_registries=[
            UpstreamRegistryHypothesis(
                name="Grants",
                why_upstream="Primary ledger",
                preferred_domains=[".gov"],
                recon_queries=["official grants API"],
            )
        ],
    )
    dossier = await architect.run_live_recon(plan, max_queries=2, max_api_probes=0)
    urls = dossier.all_urls()
    assert "https://dead.agency.gov/api/grants" not in urls
    assert "https://healthy.agency.gov/api/grants" in urls
    assert "dead.agency.gov" in (search.calls[0]["exclude_domains"] or [])

    block = dossier.to_prompt_block(source_registry=reg)
    assert "status=degraded, score=0.38 — caution" in block
    assert "status=active, score=0.93" in block

    # Even if retired URL were injected into recon & verified_seed_urls, discover_sources strips it
    # and ranks healthy active source ahead of degraded source.
    tainted_dossier = ReconDossier(
        items=[ReconEvidenceItem(axis="upstream_registry", query="q", hits=stub_hits)]
    )
    prop = ProposedTopic(
        topic_id="gov_grants",
        name="Gov Grants",
        role="upstream_registry",
        verified_seed_urls=[
            "https://dead.agency.gov/api/grants",
            "https://flaky.agency.gov/api/grants",
            "https://healthy.agency.gov/api/grants",
        ],
        preferred_domains=[".gov"],
        search_queries=["official grants API"],
        required_schema=[
            FieldContract(name="title", type="string", required=True, min_fill_rate=1.0),
            FieldContract(name="url", type="url", required=True, min_fill_rate=1.0),
        ],
    )
    disc = await architect.discover_sources(prop, recon=tainted_dossier)
    assert disc.source_domain == "healthy.agency.gov"
    assert all("dead.agency.gov" not in h.url for h in disc.candidate_hits)


# ---------------------------------------------------------------------------
# 5. Ranking lifecycle guard & dynamic source_score heat weighting
# ---------------------------------------------------------------------------


def test_a7_ranking_lifecycle_guard_and_dynamic_score_heat() -> None:
    now = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    retired_t1 = EvidenceCandidate(
        item_id="old_t1",
        source_tier="T1",
        owner_entity_id=None,
        publisher_role="organization",
        fact_subjects=("arc",),
        has_full_text=True,
        score=0.99,
        published_at=now - timedelta(hours=2),
        lifecycle_status="retired",
        source_score=0.0,
    )
    quarantined_t1 = EvidenceCandidate(
        item_id="quar_t1",
        source_tier="T1",
        owner_entity_id=None,
        publisher_role="organization",
        fact_subjects=("arc",),
        has_full_text=True,
        score=0.98,
        published_at=now - timedelta(hours=1),
        lifecycle_status="quarantined",
        source_score=0.25,
    )
    active_t2 = EvidenceCandidate(
        item_id="live_t2",
        source_tier="T2",
        owner_entity_id=None,
        publisher_role="organization",
        fact_subjects=("arc",),
        has_full_text=True,
        score=0.80,
        published_at=now,
        lifecycle_status="active",
        source_score=0.82,
    )
    winner = pick_representative([retired_t1, quarantined_t1, active_t2])
    assert winner.item_id == "live_t2"

    # Dynamic source_score scales heat contribution (retired=0.0 contributes 0 heat).
    h_active = compute_time_decayed_heat(
        [
            SignalObservation(
                source_id="healthy.gov",
                observed_at=now,
                source_since=now - timedelta(days=7),
                weight=1.0,
                source_score=0.9,
            ),
            SignalObservation(
                source_id="dead.gov",
                observed_at=now,
                source_since=now - timedelta(days=7),
                weight=1.0,
                source_score=0.0,
            ),
        ],
        at=now,
    )
    assert h_active.heat == 9.0
    assert json.dumps({"winner": winner.item_id})  # sanity JSON check
