"""Acceptance tests for ROADMAP.md Milestones A4, A5, and A6:
- A4: exclude_keywords filter fix, 3-way failure attribution & backoff, 7d unstable/revisions telemetry, per-origin semaphore
- A5: multi-factor dynamic source scoring, lifecycle transitions (active->degraded->quarantined->retired), auto-pause & recovery
- A6: proactive SourceScout discovery/filtering/L0-probe/promotion & STRATEGIES.md feedback loop into LLMPatchGenerator
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from argus.cli import main as cli_main
from argus.contracts import (
    AcquisitionTier,
    FieldContract,
    SnapshotEvent,
    SourceProblemKind,
    TicketEnvelope,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.fast_loop.daemon import run_daemon_tick
from argus.fast_loop.event_bus import matches_filter
from argus.fast_loop.health import (
    classify_failure_cause,
    compute_backoff_until,
    query_health_window_7d,
    record_topic_run_log,
)
from argus.fast_loop.runner import run_topic_fast_loop
from argus.fast_loop.scheduler import _evaluate_and_enqueue_heal
from argus.providers.llm import LLMPatchGenerator, OpenAICompatLLM
from argus.providers.search import SearchHit
from argus.routing.http_client import GuardedHttpClient
from argus.routing.probe import ProbeOutcome
from argus.routing.source_scoring import (
    SourceLifecycleManager,
    compute_source_score,
    retire_dead_topic_if_needed,
)
from argus.routing.sources import SourceRegistry, SourceRegistryEntry
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.memory_curator import load_relevant_strategies, promote_to_strategies
from argus.slow_loop.source_scout import SourceScout
from argus.storage.db import open_db
from argus.storage.receipts import BudgetExceededError, ProviderRejectedError
from argus.storage.streams import AppendOnlyStreamStore

# ---------------------------------------------------------------------------
# A4: exclude_keywords fix, 3-way attribution, 7d telemetry, backoff, semaphore
# ---------------------------------------------------------------------------


def test_a4_event_bus_exclude_keywords_and_numeric_bounds() -> None:
    expr = {
        "keywords": ["phd", "scholarship"],
        "exclude_keywords": ["domestic only", "unpaid"],
        "min_stipend_aud": 32000,
    }
    clean = {
        "title": "International PhD Scholarship",
        "summary": "Fully funded for overseas candidates",
        "stipend_aud": 36000,
    }
    excluded = {
        "title": "PhD Scholarship",
        "summary": "Domestic only applicants eligible",
        "stipend_aud": 36000,
    }
    too_low = {
        "title": "PhD Scholarship",
        "summary": "International applicants welcome",
        "stipend_aud": 20000,
    }
    assert matches_filter(clean, expr) is True
    assert matches_filter(excluded, expr) is False
    assert matches_filter(too_low, expr) is False


async def test_a4_telemetry_activates_unstable_and_revisions_and_backoff_guards(tmp_path: Path) -> None:
    now = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)

    # 3-way failure attribution & backoff durations.
    assert classify_failure_cause(BudgetExceededError("llm", "per_day", 900)) == "budget"
    assert classify_failure_cause(ProviderRejectedError("503", status_code=503, retryable=True)) == "provider"
    assert classify_failure_cause(RuntimeError("HTML selector missing")) == "source"
    assert compute_backoff_until("budget", 1, now=now) == now + timedelta(minutes=15)
    assert compute_backoff_until("provider", 3, now=now) is None
    assert compute_backoff_until("source", 1, now=now) == now + timedelta(minutes=15)
    assert compute_backoff_until("source", 10, now=now) == now + timedelta(minutes=360)

    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    try:
        mailbox = TicketMailbox(db)

        # Seed 5 HTTP-200 zero-item runs -> MUST activate SourceProblemKind.UNSTABLE!
        for i in range(5):
            await record_topic_run_log(
                db,
                topic_id="unstable_topic",
                started_at=now - timedelta(hours=i + 1),
                status="ok",
                fetched_count=0,
            )
        win_u = await query_health_window_7d(db, "unstable_topic", now=now)
        assert win_u.runs_7d == 5 and win_u.zero_item_ok_runs_7d == 5
        heal_u = await _evaluate_and_enqueue_heal(
            db=db,
            streams_root=streams_dir,
            mailbox=mailbox,
            topic_id="unstable_topic",
            schema_drift=False,
            last_error=None,
            now=now,
        )
        assert heal_u is not None
        claimed_u = await mailbox.claim_ticket(heal_u)
        assert claimed_u is not None
        assert SourceProblemKind.UNSTABLE.value in claimed_u.envelope.payload["problems"]

        # Seed 5 revisions of the same item_key within 7 days -> MUST activate SourceProblemKind.REVISIONS!
        store = AppendOnlyStreamStore(db, streams_dir)
        for rev_i in range(5):
            ev = SnapshotEvent(
                event_id=f"evt_rev_{rev_i}",
                topic_id="noisy_topic",
                source_id="noisy.example",
                url="https://noisy.example/1",
                canonical_hash=f"{rev_i}" * 32,
                fetched_at=now - timedelta(hours=5 - rev_i),
                active_tier=AcquisitionTier.L0A,
                payload={"v": rev_i},
                source_meta={"source_id": "noisy.example", "tier": "T2"},  # type: ignore[arg-type]
            )
            await store.append_if_changed(item_key="same_item", canonical_text=f"v{rev_i}", event=ev)

        win_r = await query_health_window_7d(db, "noisy_topic", now=now)
        assert win_r.noisy_revision_items_7d == 5
        heal_r = await _evaluate_and_enqueue_heal(
            db=db,
            streams_root=streams_dir,
            mailbox=mailbox,
            topic_id="noisy_topic",
            schema_drift=False,
            last_error=None,
            now=now,
        )
        assert heal_r is not None
        claimed_r = await mailbox.claim_ticket(heal_r)
        assert claimed_r is not None
        assert SourceProblemKind.REVISIONS.value in claimed_r.envelope.payload["problems"]

        # Daemon respects next_allowed_fetch_at backoff window!
        ws = tmp_path / "workspace"
        tdir = ws / "topics" / "backed_off"
        tdir.mkdir(parents=True)
        (tdir / "topic.yaml").write_text(
            """
topic_id: backed_off
name: Backed Off
status: active
schedule_cron: "* * * * *"
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
""",
            encoding="utf-8",
        )
        (tdir / "fetcher.py").write_text('async def fetch(c):\n    return [{"title": "ok"}]\n', encoding="utf-8")
        await db.execute(
            "INSERT INTO topic_state (topic_id, next_allowed_fetch_at) VALUES (?, ?)",
            ("backed_off", (now + timedelta(minutes=30)).isoformat()),
        )
        await db.commit()
        tick = await run_daemon_tick(workspace_root=ws, streams_root=streams_dir, db=db, now=now)
        assert tick.due_topics == []
    finally:
        await db.close()


async def test_a4_per_origin_concurrency_semaphore() -> None:
    in_flight = 0
    peak_in_flight = 0

    class _SlowTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal in_flight, peak_in_flight
            in_flight += 1
            peak_in_flight = max(peak_in_flight, in_flight)
            await asyncio.sleep(0.03)
            in_flight -= 1
            return httpx.Response(200, text="ok")

    client = GuardedHttpClient(
        allow_private=True,
        transport=_SlowTransport(),
        max_concurrency_per_origin=2,
    )
    await asyncio.gather(*[client.get(f"https://same.example.com/item/{i}") for i in range(6)])
    assert peak_in_flight == 2


# ---------------------------------------------------------------------------
# A5: Dynamic multi-factor source scoring & lifecycle retirement / recovery
# ---------------------------------------------------------------------------


async def test_a5_dynamic_source_scoring_lifecycle_retirement_and_recovery(tmp_path: Path) -> None:
    # 1. Pure score ranking: T1 original > T1 reprint > T2 > retired (0.0).
    s_t1, _ = compute_source_score(tier="T1", is_reprint=False, uptime_30d=0.98)
    s_reprint, _ = compute_source_score(tier="T1", is_reprint=True, uptime_30d=0.98)
    s_t2, _ = compute_source_score(tier="T2", is_reprint=False, uptime_30d=0.98)
    s_ret, _ = compute_source_score(
        tier="T1", is_reprint=False, uptime_30d=0.98, lifecycle_status="retired"
    )
    assert s_t1 > s_reprint > s_t2 > s_ret == 0.0

    ws = tmp_path / "workspace"
    (ws / "registry").mkdir(parents=True)
    (ws / "topics" / "dying_topic").mkdir(parents=True)
    (ws / "topics" / "dying_topic" / "topic.yaml").write_text(
        """
topic_id: dying_topic
name: Dying Source Topic
version: v0.2
status: active
active_tier: L0a
schedule_cron: "0 * * * *"
scope:
  source_domain: dying.example.gov
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
""",
        encoding="utf-8",
    )
    reg_path = ws / "registry" / "sources.yaml"
    reg = SourceRegistry(
        [
            SourceRegistryEntry(
                source_id="dying.example.gov",
                domain="dying.example.gov",
                publisher="Legacy Portal",
                tier="T1",
                tier_rationale="Official portal",
            )
        ],
        registry_path=reg_path,
    )
    reg.save()

    db = await open_db(tmp_path / "argus.db")
    try:
        mgr = SourceLifecycleManager(db)
        t0 = datetime(2026, 12, 21, 8, 0, tzinfo=UTC)

        # 3 consecutive failures -> degraded
        for i in range(3):
            card = await mgr.record_run_outcome(
                source_id="dying.example.gov", registry=reg, ok=False, now=t0 + timedelta(minutes=i)
            )
        assert card.lifecycle_status == "degraded"

        # 2 more failures (total 5) -> quarantined
        for i in range(2):
            card = await mgr.record_run_outcome(
                source_id="dying.example.gov", registry=reg, ok=False, now=t0 + timedelta(minutes=10 + i)
            )
        assert card.lifecycle_status == "quarantined" and card.quarantined_until is not None

        # Repeated heal failures (total 8 consecutive fails) -> retired!
        for i in range(3):
            card = await mgr.record_heal_outcome(
                source_id="dying.example.gov",
                registry=reg,
                healed=False,
                now=t0 + timedelta(hours=1 + i),
            )
        assert card.lifecycle_status == "retired" and card.score == 0.0

        # Auto-retire pauses the active Topic and marks sources.yaml entry retired!
        retired = retire_dead_topic_if_needed(
            workspace_root=ws,
            topic_id="dying_topic",
            scorecard=card,
            registry=reg,
            now=t0 + timedelta(hours=4),
        )
        assert retired is True
        updated_yaml = yaml.safe_load((ws / "topics" / "dying_topic" / "topic.yaml").read_text("utf-8"))
        assert updated_yaml["status"] == "paused"
        assert "dying.example.gov" in SourceRegistry.load(reg_path).retired_domains()

        # Recovery: 2 consecutive successful runs restore lifecycle back to 'active'!
        await mgr.record_run_outcome(source_id="dying.example.gov", registry=reg, ok=True, now=t0 + timedelta(days=1))
        recovered = await mgr.record_run_outcome(
            source_id="dying.example.gov", registry=reg, ok=True, now=t0 + timedelta(days=1, minutes=5)
        )
        assert recovered.lifecycle_status == "active" and recovered.score > 0.5
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# A6: Proactive SourceScout & STRATEGIES.md feedback loop + CLI smoke test
# ---------------------------------------------------------------------------


async def test_a6_proactive_source_scout_and_strategies_feedback_into_llm(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    (ws / "registry").mkdir(parents=True)
    (ws / "memory" / "runs").mkdir(parents=True)
    reg_path = ws / "registry" / "sources.yaml"
    reg = SourceRegistry(
        [
            SourceRegistryEntry(
                source_id="dead.old.gov.au",
                domain="dead.old.gov.au",
                tier="T1",
                lifecycle_status="retired",
                score=0.0,
            )
        ],
        registry_path=reg_path,
    )
    reg.save()

    class _FakeSearch:
        async def search(self, query: str, **_: Any) -> list[SearchHit]:
            return [
                SearchHit("Retired Portal", "https://dead.old.gov.au/api/grants", "old dead", 0.99),
                SearchHit("Reddit Thread", "https://www.reddit.com/r/phd/123", "forum", 0.95),
                SearchHit("New Official Open API", "https://open.grants.gov.au/api/v2/programs", "Live JSON API", 0.92),
            ]

    client = GuardedHttpClient(
        allow_private=True,
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"programs": [{"id": "P1"}]})),
    )
    topic = TopicConfig(
        topic_id="au_grants_scout",
        name="AU Grants",
        status="active",
        schedule_cron="0 4 * * 1",
        scope={
            "source_domain": "dead.old.gov.au",
            "search_queries": ["Australia official grants JSON API"],
        },
        required_schema=[FieldContract(name="id", type="string")],
    )

    db = await open_db(tmp_path / "argus.db")
    try:
        mailbox = TicketMailbox(db)
        scout = SourceScout(
            db=db,
            workspace_root=ws,
            search_backend=_FakeSearch(),
            http_client=client,
            mailbox=mailbox,
            source_registry=reg,
        )
        rep = await scout.scout_for_topic(
            topic,
            promote=True,
            replace_retired_source="dead.old.gov.au",
        )
        # Retired domain & Reddit MUST be filtered out; only the new official gov.au API survives & promotes!
        assert rep.candidates_found == 1
        assert rep.promoted_count == 1
        cand = rep.candidates[0]
        assert cand.domain == "open.grants.gov.au"
        assert cand.l0_probe_ok is True
        assert cand.status == "promoted"
        assert cand.ticket_id is not None

        reloaded_reg = SourceRegistry.load(reg_path)
        new_entry = reloaded_reg.resolve("open.grants.gov.au")
        assert new_entry.tier == "T1" and new_entry.lifecycle_status == "active"

        # STRATEGIES.md feedback loop: promote recurring log -> load -> inject into LLMPatchGenerator prompt!
        (ws / "memory" / "runs" / "2026-12-21.md").write_text(
            "- [08:00:00Z] FAIL ticket=t1 topic=au_grants_scout steps=3 cost=$0.02 reason=missing pagination token\n"
            "- [09:00:00Z] FAIL ticket=t2 topic=au_grants_scout steps=4 cost=$0.03 reason=missing pagination token\n"
            "- [10:00:00Z] FAIL ticket=t3 topic=au_grants_scout steps=3 cost=$0.02 reason=missing pagination token\n",
            encoding="utf-8",
        )
        promoted = promote_to_strategies(ws, min_occurrences=3, dry_run=False)
        assert len(promoted) == 1
        lessons = load_relevant_strategies(ws, "au_grants_scout")
        assert any("missing pagination token" in item for item in lessons)

        captured_prompts: list[str] = []

        def llm_handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            captured_prompts.append(str(body["messages"][1]["content"]))
            return httpx.Response(
                200,
                json={
                    "model": "test-model",
                    "choices": [{"message": {"content": "```python\nasync def fetch(c):\n    return []\n```"}}],
                    "usage": {"prompt_tokens": 50, "completion_tokens": 20},
                },
            )

        llm = OpenAICompatLLM(
            base_url="https://api.example.com/v1",
            api_key="k",
            model="test-model",
            transport=httpx.MockTransport(llm_handler),
        )
        gen = LLMPatchGenerator(llm, workspace_root=ws)
        tkt = TicketEnvelope(
            ticket_id="t_strat",
            type=TicketType.TOPIC_HEAL,
            topic_id="au_grants_scout",
            idempotency_key="k_strat",
            requester=TicketRequester(kind="fast_loop_monitor", ref_id="health"),
            created_at=datetime.now(UTC),
        )
        await gen.generate_patch(
            ticket=tkt,
            topic=topic,
            probe=ProbeOutcome(status="ok", tier_used=AcquisitionTier.L0A),
            previous_errors=[],
            attempt=1,
        )
        assert captured_prompts and "missing pagination token" in captured_prompts[0]
    finally:
        await db.close()


def test_a5_cli_source_scores_and_fast_loop_populates_score_in_snapshot(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    repo = tmp_path / "repo"
    ws = repo / "workspace"
    (ws / "projects").mkdir(parents=True)
    (ws / "registry").mkdir(parents=True)
    (ws / "registry" / "sources.yaml").write_text(
        """
version: sr-v1
sources:
  - source_id: api.trusted.gov
    domain: api.trusted.gov
    publisher: Trusted Gov
    tier: T1
    tier_rationale: Official API
""",
        encoding="utf-8",
    )
    tdir = ws / "topics" / "scored_topic"
    tdir.mkdir(parents=True)
    (tdir / "topic.yaml").write_text(
        """
topic_id: scored_topic
name: Scored Topic
status: active
schedule_cron: "0 * * * *"
identity_fields: ["id"]
scope:
  source_domain: api.trusted.gov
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
    (tdir / "fetcher.py").write_text(
        """
import json
async def fetch(http_client):
    resp = await http_client.get("https://api.trusted.gov/items")
    return json.loads(resp.text())["items"]
""",
        encoding="utf-8",
    )

    async def _run() -> None:
        db = await open_db(repo / "data" / "argus.db")
        try:
            client = GuardedHttpClient(
                allow_private=True,
                transport=httpx.MockTransport(
                    lambda r: httpx.Response(200, json={"items": [{"id": "1", "title": "Live"}]})
                ),
            )
            res = await run_topic_fast_loop(
                workspace_root=ws,
                streams_root=repo / "data" / "streams",
                db=db,
                topic_id="scored_topic",
                http_client=client,
            )
            assert res.verification.passed and res.created_count == 1
            jsonl = next((repo / "data" / "streams" / "scored_topic").glob("*.jsonl"))
            ev = json.loads(jsonl.read_text("utf-8").splitlines()[0])
            assert ev["source_meta"]["source_score"] is not None
            assert ev["source_meta"]["source_score"] > 0.8
            assert ev["source_meta"]["lifecycle_status"] == "active"
        finally:
            await db.close()

    asyncio.run(_run())

    assert cli_main(["--root", str(repo), "source-scores"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["count"] == 1
    assert out["sources"][0]["source_id"] == "api.trusted.gov"
    assert out["sources"][0]["score"] > 0.8
