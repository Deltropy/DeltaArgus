"""Acceptance tests for ROADMAP.md Phase III (Milestones A10 & A11):
- A10: Non-linear AND/OR GoalGraph validation, multi-path route enumeration (B1/B2/B3 -> C1, C1 & C2 -> D),
       backward constraint propagation, choke-point detection, and Topic-block route impact simulation
- A11: Dual-layer domain governance (official vs social precedent), PersonaPrecedentMiner independent-author
       deduplication, temporal half-life decay, epistemic separation (empirical_precedent vs T1),
       unverified candidate branch merge into GoalGraph, ProjectArchitect 5-axis split recon,
       and GET /v1/projects/<id>/goal-graph HTTP observability
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from argus.contracts import (
    AcquisitionTier,
    BackwardConstraint,
    FieldContract,
    GoalGraph,
    GoalNode,
    TopicConfig,
    TransitionRule,
)
from argus.fast_loop.daemon import SignalWebhookServer
from argus.fast_loop.runner import run_topic_fast_loop
from argus.planning.goal_graph import (
    backchain_constraints,
    enumerate_viable_routes,
    evaluate_topic_change_impact,
    merge_precedent_signals_into_graph,
    save_goal_graph,
    validate_goal_graph,
)
from argus.providers.llm import OpenAICompatLLM
from argus.providers.search import SearchHit
from argus.routing.http_client import GuardedHttpClient
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.persona_miner import (
    SOCIAL_PRECEDENT_DOMAINS,
    PersonaPrecedentMiner,
)
from argus.slow_loop.project_architect import (
    AchieverPersonaHypothesis,
    DivergencePlan,
    ProjectArchitect,
    UpstreamRegistryHypothesis,
)
from argus.storage.db import open_db
from argus.storage.history import load_topic_events


def _sample_nonlinear_graph() -> GoalGraph:
    """Non-linear AND/OR graph: S0 -> (B1 | B2 | B3 -> C1) AND (S0 -> C2) -> D."""
    return GoalGraph(
        project_id="au_phd_pr",
        goal_summary="Obtain Australian PR via funded PhD or alternative skilled pathway",
        start_node_id="s0",
        terminal_node_id="d_pr",
        nodes=[
            GoalNode(node_id="s0", label="Current Baseline", kind="start"),
            GoalNode(node_id="b1", label="ARC Grant Direct PI Hire", kind="method", monitoring_topic_ids=["topic_b1"]),
            GoalNode(node_id="b2", label="University RTP Stipend", kind="method", monitoring_topic_ids=["topic_b2"]),
            GoalNode(node_id="b3", label="CSC Joint Funded Lab", kind="method", monitoring_topic_ids=["topic_b3"]),
            GoalNode(
                node_id="c1",
                label="Funded Regional PhD Enrolled",
                kind="milestone",
                monitoring_topic_ids=["topic_c1"],
            ),
            GoalNode(
                node_id="c2",
                label="ACS 2613 Skills Assessment Passed",
                kind="gate",
                monitoring_topic_ids=["topic_c2"],
            ),
            GoalNode(
                node_id="d_pr",
                label="State Nominated 190/491 PR Granted",
                kind="terminal",
                monitoring_topic_ids=["topic_d"],
                persona_queries=["Australia 190 491 PhD PR timeline experience"],
            ),
        ],
        transitions=[
            TransitionRule(rule_id="r_s0_b1", target_node_id="b1", prerequisite_node_ids=["s0"], logic="OR"),
            TransitionRule(rule_id="r_s0_b2", target_node_id="b2", prerequisite_node_ids=["s0"], logic="OR"),
            TransitionRule(rule_id="r_s0_b3", target_node_id="b3", prerequisite_node_ids=["s0"], logic="OR"),
            TransitionRule(
                rule_id="r_or_c1",
                target_node_id="c1",
                prerequisite_node_ids=["b1", "b2", "b3"],
                logic="OR",
                method_label="Any of B1/B2/B3 achieves funded PhD enrollment C1",
            ),
            TransitionRule(rule_id="r_s0_c2", target_node_id="c2", prerequisite_node_ids=["s0"], logic="OR"),
            TransitionRule(
                rule_id="r_and_d",
                target_node_id="d_pr",
                prerequisite_node_ids=["c1", "c2"],
                logic="AND",
                method_label="Both C1 and C2 must hold to grant PR D",
            ),
        ],
        backward_constraints=[
            BackwardConstraint(
                constraint_id="bc_regional_postcode",
                origin_node_id="d_pr",
                constrained_node_ids=["b1", "b2", "c1"],
                condition="Campus postcode must be in designated regional Australia for 491/190 points",
                severity="hard_blocker",
                detection_field="is_designated_regional",
                monitoring_topic_ids=["topic_d"],
            )
        ],
    )


# ---------------------------------------------------------------------------
# A10: Non-linear AND/OR GoalGraph, backchaining, choke points, impact analysis
# ---------------------------------------------------------------------------


def test_a10_nonlinear_and_or_goal_graph_backchaining_choke_points_and_impact() -> None:
    graph = _sample_nonlinear_graph()
    assert validate_goal_graph(graph) == []

    # Cycle detection catches invalid cyclic transitions.
    cyclic = graph.model_copy(
        update={
            "transitions": [
                *graph.transitions,
                TransitionRule(rule_id="r_bad_cycle", target_node_id="b1", prerequisite_node_ids=["c1"], logic="OR"),
            ]
        }
    )
    cycle_errs = validate_goal_graph(cyclic)
    assert any("Cycle" in e for e in cycle_errs)

    routes = enumerate_viable_routes(graph)
    assert len(routes) == 3
    branch_sets = [set(r.ordered_nodes) for r in routes]
    assert {"s0", "b1", "c1", "c2", "d_pr"} in branch_sets
    assert {"s0", "b2", "c1", "c2", "d_pr"} in branch_sets
    assert {"s0", "b3", "c1", "c2", "d_pr"} in branch_sets

    analysis = backchain_constraints(graph)
    assert analysis.total_viable_routes == 3
    assert analysis.choke_point_nodes == ("c1", "c2")
    assert analysis.substitutable_nodes == ("b1", "b2", "b3")
    assert len(analysis.propagated_constraints) == 1
    assert analysis.propagated_constraints[0].constraint_id == "bc_regional_postcode"
    # Choke point and terminal topics appear ahead of substitutable branch topics.
    assert analysis.monitoring_priority_topics[:3] == ("topic_d", "topic_c1", "topic_c2")

    # Blocking B1 (via its bound Topic ID) invalidates 1 route, leaving 2 surviving fallback branches.
    imp_b1 = evaluate_topic_change_impact(graph, blocked_targets=["topic_b1"])
    assert imp_b1.affected_nodes == ("b1",)
    assert imp_b1.routes_before == 3 and imp_b1.routes_after == 2
    assert imp_b1.goal_still_reachable is True
    assert "b2" in imp_b1.fallback_branches and "b3" in imp_b1.fallback_branches

    # Blocking choke-point C2 (AND prerequisite) invalidates ALL 3 routes!
    imp_c2 = evaluate_topic_change_impact(graph, blocked_targets=["topic_c2"])
    assert imp_c2.routes_before == 3 and imp_c2.routes_after == 0
    assert imp_c2.goal_still_reachable is False


# ---------------------------------------------------------------------------
# A11: Social reverse-persona miner, author dedup, temporal decay & graph merge
# ---------------------------------------------------------------------------


class _StubSearch:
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


@pytest.mark.asyncio
async def test_a11_persona_miner_dedup_temporal_decay_and_graph_feedback() -> None:
    graph = _sample_nonlinear_graph()
    now = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)

    stub_hits = [
        # Spam broker: must be dropped!
        SearchHit(
            title="Guaranteed PR Agency",
            url="https://aoji.cn/au-pr-ad",
            snippet="Pay us to get 190 PR fast",
            score=0.99,
        ),
        # Official T1 domain: must NOT leak into social empirical_precedent miner!
        SearchHit(
            title="Home Affairs Official Policy",
            url="https://immi.homeaffairs.gov.au/visas/190",
            snippet="Official rules",
            score=0.98,
        ),
        # Two posts by the SAME X author (@alice_phd) -> must deduplicate to 1 independent author!
        SearchHit(
            title="My 190 PhD PR timeline part 1",
            url="https://x.com/alice_phd/status/1001",
            snippet="2026-11-10 Got invited with 85 points EOI via b2 University RTP Stipend. Watch out trap: ACS took 4 months.",
            score=0.92,
        ),
        SearchHit(
            title="My 190 PhD PR timeline part 2",
            url="https://x.com/alice_phd/status/1002",
            snippet="2026-11-11 Extra update on same timeline.",
            score=0.90,
        ),
        # Fresh Reddit achiever revealing an alternative path (482 employer bypass)!
        SearchHit(
            title="Got AU PR after PhD without waiting for 190",
            url="https://www.reddit.com/u/dev_oz/comments/abc123",
            snippet="2026-10-05 Minimum threshold was 80 points. Alternative: Employer 482 to 186 TRT bypass worked in 6 months.",
            score=0.89,
        ),
        # Stale 2022 X post -> must receive heavy temporal decay!
        SearchHit(
            title="2022 PR timeline",
            url="https://x.com/old_bob/status/555",
            snippet="2022-03-01 Invited at 65 points back in 2022.",
            score=0.88,
        ),
    ]

    miner = PersonaPrecedentMiner(search_backend=_StubSearch(stub_hits), half_life_days=365.0)
    report = await miner.mine_stage_precedents(graph, target_stage_id="d_pr", max_results_per_query=10, now=now)

    assert report.evidence_class == "empirical_precedent"
    assert report.raw_hits_count == 4  # spam + .gov excluded; 4 social hits remain
    assert report.independent_authors_count == 3  # @alice_phd deduplicated from 2 -> 1!

    by_author = {s.author_id: s for s in report.signals}
    assert set(by_author.keys()) == {"x:alice_phd", "reddit:dev_oz", "x:old_bob"}
    assert by_author["x:alice_phd"].freshness_weight > 0.85
    assert by_author["x:old_bob"].freshness_weight < 0.10
    assert report.top_thresholds
    assert report.top_tacit_traps
    assert any("482" in alt for alt in report.candidate_alternatives)
    assert report.t1_verification_queries

    # Merge empirical precedents into GoalGraph: adds unverified_precedent branch WITHOUT overwriting T1 nodes.
    updated_graph, merge_rep = merge_precedent_signals_into_graph(graph, report.signals)
    assert validate_goal_graph(updated_graph) == []
    assert "d_pr" in merge_rep.supported_nodes_updated
    assert len(merge_rep.candidate_nodes_added) == 1
    assert merge_rep.t1_verification_queries

    cand_nid = merge_rep.candidate_nodes_added[0]
    cand_node = next(n for n in updated_graph.nodes if n.node_id == cand_nid)
    assert cand_node.status == "unverified_precedent"
    assert cand_node.evidence_class == "empirical_precedent"

    # Official-only route enumeration ignores unverified social candidates; full enumeration includes them clearly flagged.
    verified_only = enumerate_viable_routes(updated_graph, include_unverified=False)
    with_unverified = enumerate_viable_routes(updated_graph, include_unverified=True)
    assert len(verified_only) == 3
    assert len(with_unverified) == 4
    assert sum(1 for r in with_unverified if r.has_unverified_precedent) == 1


# ---------------------------------------------------------------------------
# A10/A11 integration: Architect split recon, Webhook goal-graph, precedent_persona runner
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a10_a11_architect_split_recon_webhook_and_precedent_topic(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    streams = tmp_path / "streams"

    # 1. ProjectArchitect Stage 2 Split Recon: official axis bans social; Axis 5 explicitly mines social.
    mixed_hits = [
        SearchHit(title="Official ARC Portal", url="https://dataportal.arc.gov.au/api/grants", snippet="grants", score=0.95),
        SearchHit(title="X Achiever Thread", url="https://x.com/phd_winner/status/99", snippet="my path", score=0.91),
        SearchHit(title="Spam Agency", url="https://aoji.cn/spam", snippet="buy package", score=0.99),
    ]
    search = _StubSearch(mixed_hits)
    llm = OpenAICompatLLM(base_url="http://127.0.0.1:1/v1", api_key="test", model="test")
    architect = ProjectArchitect(workspace_root=ws, llm=llm, tavily=search)
    plan = DivergencePlan(
        domain_diagnosis="Multi-stage AU PhD to PR",
        upstream_registries=[
            UpstreamRegistryHypothesis(
                name="ARC Portal",
                why_upstream="Primary grant ledger",
                preferred_domains=[".gov.au"],
                recon_queries=["ARC grants API"],
            )
        ],
        achiever_personas=[
            AchieverPersonaHypothesis(
                target_stage="d_pr",
                who_achieved_it="PhD graduates granted 190/491 PR",
                social_queries=["AU PhD 190 PR timeline experience"],
            )
        ],
    )
    dossier = await architect.run_live_recon(plan, max_queries=4, max_api_probes=0)
    official_call = next(c for c in search.calls if "ARC grants API" in c["query"])
    persona_call = next(c for c in search.calls if "190 PR timeline" in c["query"])
    assert "x.com" in (official_call["exclude_domains"] or [])
    assert set(persona_call["include_domains"] or []) == set(SOCIAL_PRECEDENT_DOMAINS)
    assert "aoji.cn" in (persona_call["exclude_domains"] or [])

    persona_item = next(it for it in dossier.items if it.axis == "achiever_persona")
    assert [h.url for h in persona_item.hits] == ["https://x.com/phd_winner/status/99"]

    # 2. Persist goal_graph.yaml and query via SignalWebhookServer GET /v1/projects/<id>/goal-graph.
    graph = _sample_nonlinear_graph()
    save_goal_graph(ws, graph)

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
                r = await client.get(
                    f"{base}/v1/projects/au_phd_pr/goal-graph",
                    params={"simulate_block": "topic_b1"},
                )
                assert r.status_code == 200
                body = r.json()
                assert body["valid"] is True
                assert body["backchain"]["choke_point_nodes"] == ["c1", "c2"]
                assert body["impact_simulation"]["routes_before"] == 3
                assert body["impact_simulation"]["routes_after"] == 2
                assert body["impact_simulation"]["goal_still_reachable"] is True
        finally:
            await srv.stop()

        # 3. Fast-loop Topic with role='precedent_persona' stamps evidence_class='empirical_precedent'.
        tdir = ws / "topics" / "x_achiever_personas"
        tdir.mkdir(parents=True)
        tcfg = TopicConfig(
            topic_id="x_achiever_personas",
            name="X PhD PR Achiever Personas",
            status="active",
            role="precedent_persona",
            active_tier=AcquisitionTier.L0A,
            schedule_cron="0 4 * * *",
            entrypoint="fetcher.py",
            min_sample_count=1,
            identity_fields=["author_handle"],
            scope={"region": "AU", "source_domain": "x.com"},
            required_schema=[
                FieldContract(name="author_handle", type="string", required=True, min_fill_rate=1.0),
                FieldContract(name="title", type="string", required=True, min_fill_rate=1.0),
                FieldContract(name="url", type="url", required=True, min_fill_rate=1.0),
            ],
        )
        (tdir / "topic.yaml").write_text(yaml.safe_dump(tcfg.model_dump(mode="json")), encoding="utf-8")
        (tdir / "fetcher.py").write_text(
            """
async def fetch(http_client):
    return [{
        "author_handle": "alice_phd",
        "title": "Got AU 190 PR via regional PhD",
        "url": "https://x.com/alice_phd/status/1001",
    }]
""",
            encoding="utf-8",
        )
        summary = await run_topic_fast_loop(
            workspace_root=ws,
            streams_root=streams,
            db=db,
            topic_id="x_achiever_personas",
            http_client=GuardedHttpClient(allow_private=True),
        )
        assert summary.created_count == 1
        evs, _ = load_topic_events(streams, "x_achiever_personas")
        assert len(evs) == 1
        assert evs[0].source_meta.evidence_class == "empirical_precedent"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_a10_a11_hardening_rfc2822_llm_normalization_and_choke_point_wakeup(tmp_path: Path) -> None:
    from argus.contracts import (
        ProjectSubscriptions,
        SnapshotEvent,
        SourceWeightMeta,
        SubscriptionEdge,
    )
    from argus.fast_loop.diff import parse_temporal_anchor
    from argus.fast_loop.event_bus import PubSubEventBus
    from argus.slow_loop.project_architect import (
        ArchitectureBlueprint,
        _normalize_blueprint_payload,
    )

    # 1. RFC-2822 Twitter/RSS timestamp parsing.
    rfc = parse_temporal_anchor("Tue Nov 10 08:12:34 +0000 2026", basis="socialdata.tweet_created_at")
    assert rfc is not None
    assert rfc.precision == "second"
    assert rfc.normalized_iso == "2026-11-10T08:12:34+00:00"

    # 2. LLM goal_graph casing/alias drift normalization.
    raw_bp: dict[str, Any] = {
        "project": {"project_id": "demo_proj", "name": "Demo", "goal": "Reach D"},
        "strategic_notes": "Notes",
        "reuse_topics": [],
        "new_topics": [],
        "subscriptions": [{"topic_id": "t1", "weight": 2.0, "trigger_on": ["material_diff"]}],
        "goal_graph": {
            "start_node_id": "Start-State",
            "terminal_node_id": "Final-Goal",
            "nodes": [
                {"node_id": "Start-State", "label": "Start", "kind": "baseline"},
                {"node_id": "Stage-B1", "label": "Method B1", "kind": "method"},
                {"node_id": "Final-Goal", "label": "Goal D", "kind": "goal"},
            ],
            "transitions": [
                {
                    "rule_id": "r1",
                    "target_node_id": "Stage-B1",
                    "prerequisite_node_ids": ["Start-State"],
                    "logic": "or",
                },
                {
                    "rule_id": "r2",
                    "target_node_id": "Final-Goal",
                    "prerequisite_node_ids": ["Stage-B1"],
                    "logic": "and",
                },
            ],
            "backward_constraints": [
                {
                    "origin_node_id": "Final-Goal",
                    "constrained_node_ids": ["Stage-B1"],
                    "condition": "Must satisfy D gate",
                    "severity": "critical",
                }
            ],
        },
    }
    bp = ArchitectureBlueprint.model_validate(_normalize_blueprint_payload(raw_bp))
    assert bp.goal_graph is not None
    assert bp.goal_graph.project_id == "demo_proj"
    assert bp.goal_graph.start_node_id == "start_state"
    assert bp.goal_graph.terminal_node_id == "final_goal"
    assert bp.goal_graph.transitions[0].logic == "OR"
    assert bp.goal_graph.transitions[1].logic == "AND"
    assert bp.goal_graph.backward_constraints[0].severity == "hard_blocker"

    # 3. PubSubEventBus wakeups annotate impacted GoalGraph nodes & choke-point criticality.
    ws = tmp_path / "workspace"
    graph = _sample_nonlinear_graph()
    save_goal_graph(ws, graph)
    pdir = ws / "projects" / "au_phd_pr"
    subs = ProjectSubscriptions(
        project_id="au_phd_pr",
        edges=[
            SubscriptionEdge(topic_id="topic_c2", weight=3.0, trigger_on=["new_item"], cooldown_minutes=0),
            SubscriptionEdge(topic_id="topic_b1", weight=1.5, trigger_on=["new_item"], cooldown_minutes=0),
        ],
    )
    (pdir / "subscriptions.yaml").write_text(yaml.safe_dump(subs.model_dump(mode="json")), encoding="utf-8")

    db = await open_db(tmp_path / "argus.db")
    try:
        bus = PubSubEventBus(db, ws)
        now = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
        ev_choke = SnapshotEvent(
            event_id="evt_choke",
            topic_id="topic_c2",
            source_id="acs.org.au",
            url="https://acs.org.au/rules",
            canonical_hash="a" * 64,
            fetched_at=now,
            active_tier=AcquisitionTier.L0A,
            payload={"title": "ACS Rule Change"},
            source_meta=SourceWeightMeta(source_id="acs.org.au", tier="T1"),
        )
        ev_branch = SnapshotEvent(
            event_id="evt_branch",
            topic_id="topic_b1",
            source_id="arc.gov.au",
            url="https://arc.gov.au/grants",
            canonical_hash="b" * 64,
            fetched_at=now,
            active_tier=AcquisitionTier.L0A,
            payload={"title": "ARC Round Update"},
            source_meta=SourceWeightMeta(source_id="arc.gov.au", tier="T1"),
        )
        w_choke = await bus.route_snapshot(ev_choke, change_kind="created", now=now)
        w_branch = await bus.route_snapshot(ev_branch, change_kind="created", now=now)
        assert len(w_choke) == 1
        assert w_choke[0].impacted_goal_nodes == ("c2",)
        assert w_choke[0].is_choke_point_impact is True

        assert len(w_branch) == 1
        assert w_branch[0].impacted_goal_nodes == ("b1",)
        assert w_branch[0].is_choke_point_impact is False
    finally:
        await db.close()


def test_a10_a11_diamond_minimality_root_attach_and_subdomain_matching() -> None:
    from argus.planning.goal_graph import attach_root_entry_transitions
    from argus.slow_loop.persona_miner import is_domain_in_set

    # Subdomain matching for social precedent platforms.
    assert is_domain_in_set("zhuanlan.zhihu.com", SOCIAL_PRECEDENT_DOMAINS) is True
    assert is_domain_in_set("old.reddit.com", SOCIAL_PRECEDENT_DOMAINS) is True
    assert is_domain_in_set("evilzhihu.com", SOCIAL_PRECEDENT_DOMAINS) is False

    # Diamond graph where LLM omitted start_state -> b1/b2/b3 edges AND has shared diamond (c2 -> c3 -> c4 AND c2 -> c4).
    diamond = GoalGraph(
        project_id="diamond_test",
        goal_summary="Diamond minimality",
        start_node_id="s0",
        terminal_node_id="c4",
        nodes=[
            GoalNode(node_id="s0", label="Start", kind="start"),
            GoalNode(node_id="b1", label="B1", kind="method"),
            GoalNode(node_id="b2", label="B2", kind="method"),
            GoalNode(node_id="b3", label="B3", kind="method"),
            GoalNode(node_id="c0", label="C0", kind="milestone"),
            GoalNode(node_id="c2", label="C2", kind="milestone"),
            GoalNode(node_id="c3", label="C3", kind="milestone"),
            GoalNode(node_id="c4", label="C4", kind="terminal"),
        ],
        transitions=[
            TransitionRule(rule_id="r_b1", target_node_id="c0", prerequisite_node_ids=["b1"], logic="OR"),
            TransitionRule(rule_id="r_b2", target_node_id="c0", prerequisite_node_ids=["b2"], logic="OR"),
            TransitionRule(rule_id="r_b3", target_node_id="c0", prerequisite_node_ids=["b3"], logic="OR"),
            TransitionRule(rule_id="r_c2", target_node_id="c2", prerequisite_node_ids=["c0"], logic="AND"),
            TransitionRule(rule_id="r_c3", target_node_id="c3", prerequisite_node_ids=["c2"], logic="AND"),
            TransitionRule(rule_id="r_c4", target_node_id="c4", prerequisite_node_ids=["c3", "c2"], logic="AND"),
        ],
    )
    attached = attach_root_entry_transitions(diamond)
    routes = enumerate_viable_routes(attached)
    # Must yield exactly 3 clean routes (one each for b1, b2, b3), NEVER redundant {b1, b2} mixes!
    assert len(routes) == 3
    for rt in routes:
        chosen_b = set(rt.ordered_nodes) & {"b1", "b2", "b3"}
        assert len(chosen_b) == 1
