"""Acceptance tests for ROADMAP.md Phase IV (Milestones A12 & A13):
- Stage-0 High-VoI Clarification triage, brief composition with explicit default assumptions,
  and POST /v1/clarify HTTP endpoint
- PersonaPrecedentMiner promotional agency / AI-slop filtering (`filtered_promo_count`)
  and cross-region off-topic filtering (`filtered_offtopic_count`)
- Automatic GoalGraph `persona_queries` backfill from Stage-1 AchieverPersonaHypotheses
- Dynamic stale-year PDF penalty in `_score_hit_authority()`
- First-run CLI setup (`argus init`) and diagnostics (`argus doctor`)
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from argus.contracts import (
    ClarificationPlan,
    ClarificationQuestion,
    GoalGraph,
    GoalNode,
)
from argus.fast_loop.daemon import SignalWebhookServer
from argus.onboarding import run_doctor, run_init
from argus.providers.llm import ChatCompletionResult, OpenAICompatLLM
from argus.providers.search import SearchHit
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.persona_miner import (
    PersonaPrecedentMiner,
    detect_regions,
    is_offtopic_region,
    is_promotional_or_ai_slop,
)
from argus.slow_loop.project_architect import (
    AchieverPersonaHypothesis,
    DivergencePlan,
    ProjectArchitect,
    _backfill_goal_graph_persona_queries,
    _score_hit_authority,
    compose_clarified_brief,
)
from argus.storage.db import open_db


class _FakeLLM(OpenAICompatLLM):
    def __init__(self, reply_text: str) -> None:
        super().__init__(base_url="http://127.0.0.1:1/v1", api_key="test", model="test-model")
        self._reply = reply_text

    async def chat(self, **kwargs: Any) -> ChatCompletionResult:  # type: ignore[override]
        return ChatCompletionResult(
            content=self._reply,
            model="test-model",
            prompt_tokens=100,
            completion_tokens=120,
            cost_usd=0.0012,
            reused=False,
        )


# ---------------------------------------------------------------------------
# 1. Stage-0 High-VoI clarification triage, brief composition & POST /v1/clarify
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a12_stage0_clarification_triage_brief_and_webhook_endpoint(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    streams = tmp_path / "streams"

    llm_json = """```json
{
  "is_sufficient": false,
  "ambiguity_summary": "Missing target industry vertical, compliance deadline, and budget ceiling to prune market-entry routes.",
  "known_facts": {"product": "B2B developer analytics tool", "target_region": "Germany"},
  "questions": [
    {
      "slot_key": "Target-Vertical",
      "question": "Which industry vertical is your primary launch target?",
      "why_it_matters": "Regulated sectors trigger mandatory certification gates before procurement.",
      "impacted_dimensions": ["compliance_gates", "route_pruning"],
      "suggested_options": ["FinTech", "Industrial IoT", "General SaaS"],
      "default_assumption": "General B2B SaaS with standard GDPR compliance",
      "priority": "critical"
    },
    {
      "slot_key": "launch_objective",
      "question": "Is your primary objective direct enterprise sales or channel partner OEM distribution?",
      "why_it_matters": "Determines whether to monitor public tender ledgers or partner ecosystem directories.",
      "impacted_dimensions": ["route_pruning", "registry_selection"],
      "suggested_options": ["Direct enterprise sales", "OEM channel partners", "Evaluate both"],
      "default_assumption": "Evaluate both direct and partner channels in parallel",
      "priority": "critical"
    },
    {
      "slot_key": "annual_budget",
      "question": "What is your annual market-entry budget ceiling?",
      "why_it_matters": "Prunes high-overhead local subsidiary branches if budget is lean.",
      "impacted_dimensions": ["cost_pruning"],
      "suggested_options": ["Under $150k", "$150k-$500k", "Above $500k"],
      "default_assumption": "Mid-tier budget ($150k-$500k)",
      "priority": "high"
    }
  ]
}
```"""
    architect = ProjectArchitect(workspace_root=ws, llm=_FakeLLM(llm_json))
    plan, cost = await architect.triage_clarification("Expand a B2B analytics tool into Germany")
    assert cost == pytest.approx(0.0012)
    assert plan.is_sufficient is False
    assert len(plan.questions) == 3
    # slot_key normalized from 'Target-Vertical' -> 'target_vertical'
    assert plan.questions[0].slot_key == "target_vertical"

    # Answer 2 questions and skip 1 -> skipped question recorded as explicit_assumption!
    brief = compose_clarified_brief(
        plan,
        answers={
            "target_vertical": "Industrial IoT",
            "2": "OEM channel partners",  # 1-based index answer also supported
        },
    )
    assert brief.answered_slots == {
        "target_vertical": "Industrial IoT",
        "launch_objective": "OEM channel partners",
    }
    assert brief.explicit_assumptions == {"annual_budget": "Mid-tier budget ($150k-$500k)"}
    assert "Confirmed User Constraints" in brief.enriched_goal_text
    assert "Industrial IoT" in brief.enriched_goal_text
    assert "Explicit Default Assumptions" in brief.enriched_goal_text

    # Test POST /v1/clarify via SignalWebhookServer.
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
            clarifier=architect,
        )
        await srv.start()
        try:
            base = f"http://127.0.0.1:{srv.bound_port}"
            async with httpx.AsyncClient() as client:
                r = await client.post(
                    f"{base}/v1/clarify",
                    json={"goal": "Expand a B2B analytics tool into Germany"},
                )
                assert r.status_code == 200
                body = r.json()
                assert body["status"] == "needs_clarification"
                assert len(body["plan"]["questions"]) == 3
        finally:
            await srv.stop()
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 2. PersonaPrecedentMiner promotional agency / AI-slop & off-topic region filtering
# ---------------------------------------------------------------------------


class _StubSocialSearch:
    def __init__(self, hits: list[SearchHit]) -> None:
        self._hits = hits

    async def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        include_domains: list[str] | None = None,
        exclude_domains: list[str] | None = None,
    ) -> list[SearchHit]:
        return self._hits[:max_results]


@pytest.mark.asyncio
async def test_a12_a13_persona_miner_filters_promos_and_offtopic_regions() -> None:
    assert is_promotional_or_ai_slop(
        "Fast Market Entry Guide",
        "Book a free consultation with our education consultancy today! DM us for a quote.",
        "https://x.com/promo_broker/status/1",
    )
    assert is_promotional_or_ai_slop(
        "Synthetic Agency Co",
        "Congratulations to our client on their approval!",
        "https://www.linkedin.com/company/synthetic-agency-co",
    )
    assert not is_promotional_or_ai_slop(
        "First-hand timeline launching our robotics product in Germany",
        "2026-06-12 Applied via DAAD/German partner lab, pitfall: watch out for 4-month certification queue.",
        "https://www.reddit.com/u/founder_de/comments/xyz999",
    )

    target_regs = detect_regions("Launch a hardware research fellowship in Germany")
    assert target_regs == {"DE"}
    assert is_offtopic_region(
        "My H1B OPT timeline in the United States",
        "Working in Stanford / USA after graduation",
        target_regs,
    )
    assert not is_offtopic_region(
        "My DAAD fellowship approval in Germany",
        "Timeline and funding breakdown for German labs",
        target_regs,
    )

    graph = GoalGraph(
        project_id="de_robotics",
        goal_summary="Research fellowship and industry placement in Germany",
        start_node_id="s0",
        terminal_node_id="d_placed",
        nodes=[
            GoalNode(node_id="s0", label="Start", kind="start"),
            GoalNode(
                node_id="d_placed",
                label="Germany Fellowship Placed",
                kind="terminal",
                persona_queries=["Germany DAAD fellowship timeline"],
            ),
        ],
    )
    hits = [
        SearchHit(
            title="Synthetic Agency Co",
            url="https://www.linkedin.com/company/synthetic-agency-co",
            snippet="Book a free consultation — congratulations to our client!",
            score=0.96,
        ),
        SearchHit(
            title="My USA H1B OPT Experience",
            url="https://www.reddit.com/u/us_grad/comments/us123",
            snippet="2026-07-01 Graduated in the United States on F1 visa and got OPT.",
            score=0.94,
        ),
        SearchHit(
            title="First-hand Germany DAAD fellowship timeline",
            url="https://www.reddit.com/u/de_fellow/comments/de456",
            snippet="2026-08-10 Applied to German university lab, pitfall: APS review took 3 months.",
            score=0.89,
        ),
    ]
    miner = PersonaPrecedentMiner(search_backend=_StubSocialSearch(hits))
    rep = await miner.mine_stage_precedents(
        graph,
        target_stage_id="d_placed",
        now=datetime(2026, 12, 21, 12, 0, tzinfo=UTC),
    )
    assert rep.filtered_promo_count == 1
    assert rep.filtered_offtopic_count == 1
    assert rep.independent_authors_count == 1
    assert rep.signals[0].evidence_url == "https://www.reddit.com/u/de_fellow/comments/de456"


# ---------------------------------------------------------------------------
# 3. GoalGraph persona_queries backfill, stale-year PDF penalty & init/doctor
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a12_a13_persona_backfill_stale_pdf_and_init_doctor(tmp_path: Path) -> None:
    graph = GoalGraph(
        project_id="de_robotics",
        goal_summary="Germany Fellowship",
        start_node_id="s0",
        terminal_node_id="d_fellowship_granted",
        nodes=[
            GoalNode(node_id="s0", label="Start", kind="start"),
            GoalNode(node_id="c2_visa_approved", label="Visa Approved", kind="gate"),
            GoalNode(node_id="d_fellowship_granted", label="Fellowship Granted", kind="terminal"),
        ],
    )
    plan = DivergencePlan(
        domain_diagnosis="Diag",
        achiever_personas=[
            AchieverPersonaHypothesis(
                target_stage="stage_c_visa_approved",
                who_achieved_it="Applicants approved for German research visa",
                social_queries=["Germany research visa timeline reddit"],
            ),
            AchieverPersonaHypothesis(
                target_stage="stage_d_fellowship_granted",
                who_achieved_it="DAAD robotics fellows",
                social_queries=["DAAD robotics fellowship experience"],
            ),
        ],
    )
    enriched = _backfill_goal_graph_persona_queries(graph, plan)
    by_id = {n.node_id: n for n in enriched.nodes}
    assert "Germany research visa timeline reddit" in by_id["c2_visa_approved"].persona_queries
    assert "DAAD robotics fellowship experience" in by_id["d_fellowship_granted"].persona_queries

    # Dynamic stale-year penalty: 2013 report PDF ranks strictly below current 2026 official HTML page.
    old_pdf = SearchHit(
        title="2013 Archive Report",
        url="https://www.example.gov/reports/review-framework-2013.pdf",
        snippet="old",
        score=0.99,
    )
    current_page = SearchHit(
        title="Current Official Guidelines",
        url="https://www.example.gov/guidelines/current-rules",
        snippet="live",
        score=0.80,
    )
    assert _score_hit_authority(current_page, [".gov"], reference_year=2026) > _score_hit_authority(
        old_pdf, [".gov"], reference_year=2026
    )

    # Sanity check: ClarificationPlan & ClarificationQuestion validation.
    suf = ClarificationPlan(original_goal="Detailed goal", is_sufficient=True, questions=[])
    assert suf.is_sufficient is True
    assert ClarificationQuestion(
        slot_key="budget",
        question="Budget?",
        why_it_matters="Prunes paths",
        default_assumption="Medium",
    )

    # Out-of-the-box `argus init --non-interactive` & `argus doctor`.
    init_res = await run_init(
        tmp_path,
        non_interactive=True,
        preset="deepseek",
        llm_api_key="sk-demo-placeholder",
    )
    assert init_res["initialized"] is True
    assert (tmp_path / ".env").exists()
    assert (tmp_path / "data" / "argus.db").exists()

    doc = await run_doctor(tmp_path)
    assert doc["overall_status"] == "ok"
    check_map = {c["name"]: c["status"] for c in doc["checks"]}
    assert check_map["llm_provider"] == "ok"
    assert check_map["database"] == "ok"
