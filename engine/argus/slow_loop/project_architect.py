"""Project Architect (consumer-side agent): 3-stage Diverge -> Recon -> Converge research architecture engine."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import yaml
from pydantic import BaseModel, Field

from argus.contracts import (
    AcquisitionTier,
    BackwardConstraint,
    ClarificationPlan,
    ClarifiedGoalBrief,
    FieldContract,
    GoalGraph,
    GoalNode,
    ProjectConfig,
    ProjectSubscriptions,
    SubscriptionEdge,
    TicketEnvelope,
    TicketPriority,
    TicketRequester,
    TicketType,
    TopicConfig,
    TopicRole,
    TransitionRule,
)
from argus.planning.goal_graph import (
    attach_root_entry_transitions,
    save_goal_graph,
    validate_goal_graph,
)
from argus.providers.llm import OpenAICompatLLM
from argus.providers.router import SearchBackend
from argus.providers.search import SearchHit
from argus.routing.sources import SourceRegistry
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.persona_miner import (
    HARD_SPAM_DOMAINS,
    OFFICIAL_EXCLUDE_DOMAINS,
    SOCIAL_PRECEDENT_DOMAINS,
    is_domain_in_set,
)
from argus.storage.receipts import ProviderRejectedError

_JSON_BLOCK_RE = re.compile(r"```(?:json)?\s*\n([\s\S]*?)```", re.IGNORECASE)

ReconAxis = Literal[
    "upstream_registry",
    "taxonomy",
    "asymmetric_proxy",
    "disqualifier",
    "entity_portal",
    "api_discovery",
    "achiever_persona",
]

CLARIFY_SYSTEM_PROMPT = """You are Argus Intake Strategist (Stage 0: High-VoI Ambiguity Triage).
Before launching web reconnaissance and building a multi-stage AND/OR GoalGraph, evaluate whether the user's goal statement is missing critical decision-branching variables.

Strict Rules:
1. Ask ONLY high-Value-of-Information (VoI) questions whose answers will DIRECTLY PRUNE branches, eliminate disqualifiers, or change which official registries/countries/tiers we monitor (e.g., end objective like return vs migrate, exact major/domain, annual budget ceiling, age/timeline constraints, hard geographic/risk preferences).
2. NEVER ask generic, trivial, or low-impact filler questions. Maximum 5 questions (prefer 3-4 crisp questions).
3. If the user's prompt ALREADY states concrete constraints across the key branching dimensions, set `"is_sufficient": true` and `"questions": []`.
4. Write every question, `why_it_matters`, `suggested_options`, and `default_assumption` in the SAME language as the user's goal.
5. Every `slot_key` MUST be `lowercase_snake_case` (ASCII letters, digits, underscores only).

Output ONLY a single valid ```json ... ``` object matching:
{
  "is_sufficient": false,
  "ambiguity_summary": "1-2 sentence diagnosis of what key branching constraints are missing and how clarifying them prunes the search space.",
  "known_facts": {"key": "fact already stated by user"},
  "questions": [
    {
      "slot_key": "end_objective",
      "question": "Crisp question for the user",
      "why_it_matters": "Concrete explanation of which GoalGraph branches or disqualifiers this answer prunes",
      "impacted_dimensions": ["route_pruning", "country_selection"],
      "suggested_options": ["Option A", "Option B", "Option C"],
      "default_assumption": "Explicit fallback assumption if the user skips this question",
      "priority": "critical"
    }
  ]
}
"""

DIVERGE_SYSTEM_PROMPT = """You are DeltaArgus Research Strategist (Stage 1: 4-Axis Divergent Ideation).
Your job: BEFORE choosing any Topics or webpages, dissect a broad, fuzzy user goal along FOUR orthogonal intelligence axes so the engine escapes superficial blog/listing search and uncovers institutional primary registries, insider taxonomies, asymmetric leverage, and fatal landmines.

Think like a top investigative researcher & domain strategist. Do NOT list generic downstream webpages yet. Instead, generate testable Recon Hypotheses along ALL FOUR axes:

1. **Axis 1 — Upstream Primary Registries (Money / Authority / Filing Ledgers)**
   Ask: "In this domain, where are grants, budgets, licenses, procurements, clinical trials, patents, or official approvals recorded BEFORE public job/scholarship/news ads ever appear? Which official government or institutional data portals, open APIs, or searchable registries hold that upstream ledger?"
   Provide concrete `recon_queries` targeting official portals/APIs/exports (using official local terminology).

2. **Axis 2 — Institutional Taxonomies & Insider Codes**
   Ask: "What official classification codes, ID naming conventions, scheme acronyms, or geographic/jurisdictional boundary lists do insiders use to query this system (instead of generic keywords)?"
   Provide `recon_queries` that retrieve the ACTUAL exact official code tables, scheme abbreviations, or boundary definitions.

3. **Axis 3 — Asymmetric Leverage & Proxy Signals**
   Ask: "Given the user's specific assets (strengths) and hard constraints (weaknesses/budget/timeline), what crowded mainstream path does everyone else chase? What lower-competition, higher-conversion indirect proxy signals or target roles/locations/channels give an unfair advantage?"
   Examples of general patterns (adapt strictly to the user's actual domain): secondary/co-investigator roles instead of saturated leads; designated regional/secondary jurisdictions or campuses instead of congested hubs; bulk-hiring consortiums/centers instead of single competitive fellowships; interdisciplinary funding pools.
   Provide `recon_queries` to verify the concrete entities, institutions, or structured portals behind those asymmetric edges.

4. **Axis 4 — Adversarial Disqualifiers (Silent Deal-Breakers)**
   Ask: "What hidden regulatory, visa/security, geographic-boundary, eligibility, contractual-clawback, or role-authority traps could silently invalidate the user's goal even if they get an initial offer?"
   For each disqualifier, propose a snake_case `detection_field` that downstream schemas must capture, plus `recon_queries` to verify official rules.

5. **Axis 5 — Downstream Achiever Reverse-Persona (Social & Community Precedent Mining)**
   Ask: "Who has ALREADY achieved the key downstream milestones (e.g., Stage C or D)? What social/community footprints (X/Twitter, Reddit, Zhihu, Xiaohongshu, LinkedIn, GitHub, 1point3acres) reveal their real-world profiles, actual paths taken, hidden cutoffs, timelines, and alternative methods that official brochures omit?"
   Provide concrete `social_queries` targeting real achiever timelines/post-mortems (strictly separated from official T1 rule queries).

6. **Autonomous Non-Linear AND/OR Goal Decomposition + Backward Chaining**
   Decompose the goal into a non-linear AND/OR milestone DAG (`stage_decomposition`, `candidate_transitions`, `backward_constraints`):
   - Model multiple alternative methods converging into the same milestone with `logic: "OR"` (e.g., `B1 / B2 / B3 -> C1`).
   - Model simultaneous hard prerequisites with `logic: "AND"` (e.g., `C1 AND C2 -> D`).
   - Explicitly backchain `backward_constraints` from downstream gates (D/E) onto earlier choices (B/C).

7. **Institution / Entity Portal Recon**
   Provide 1-3 `target_entity_recon_queries` to discover official institution-level structured portals (research repositories, funded-project directories, agency registries, state/local nomination lists) for cross-verification.

Output ONLY a single valid ```json ... ``` object matching:
{
  "domain_diagnosis": "Concise diagnosis of the user's assets, constraints, core bottleneck, and why naive search fails.",
  "upstream_registries": [
    {
      "name": "Registry or open-data portal concept",
      "why_upstream": "Why signals land here first and beat downstream listings",
      "preferred_domains": [".gov.xx", ".edu.xx"],
      "recon_queries": ["official data portal / API / grant search query"]
    }
  ],
  "institutional_taxonomies": [
    {
      "code_system": "Official code/classification/naming system",
      "why_it_matters": "How these codes sharpen precision",
      "recon_queries": ["query to retrieve exact official codes"]
    }
  ],
  "asymmetric_proxies": [
    {
      "conventional_crowd_path": "What most applicants/researchers naively do",
      "asymmetric_edge": "Higher-conversion, lower-competition proxy path tailored to this user",
      "recon_queries": ["query to locate concrete entities/portals for this edge"]
    }
  ],
  "adversarial_disqualifiers": [
    {
      "risk": "Specific fatal trap or silent disqualifier",
      "detection_field": "snake_case_field_name",
      "recon_queries": ["query to confirm official rule/boundary"]
    }
  ],
  "achiever_personas": [
    {
      "target_stage": "Downstream milestone or gate ID (e.g. stage_d_pr)",
      "who_achieved_it": "Profile of real individuals who already crossed this stage",
      "social_queries": ["timeline / experience / post-mortem query for social/community platforms"]
    }
  ],
  "stage_decomposition": [
    {"node_id": "start_state", "label": "Current user baseline", "kind": "start"},
    {"node_id": "b1_method", "label": "Alternative method B1", "kind": "method"},
    {"node_id": "c1_milestone", "label": "Intermediate milestone C1", "kind": "milestone"},
    {"node_id": "d_terminal", "label": "Final goal D", "kind": "terminal"}
  ],
  "candidate_transitions": [
    {
      "rule_id": "r_or_c1",
      "target_node_id": "c1_milestone",
      "prerequisite_node_ids": ["b1_method"],
      "logic": "OR",
      "method_label": "How B1 achieves C1"
    }
  ],
  "backward_constraints": [
    {
      "constraint_id": "bc_1",
      "origin_node_id": "d_terminal",
      "constrained_node_ids": ["b1_method"],
      "condition": "Hidden requirement backchained from D to B1",
      "severity": "hard_blocker"
    }
  ],
  "target_entity_recon_queries": ["query for structured institution/portal entrypoints"]
}
"""

CONVERGE_SYSTEM_PROMPT = """You are Argus Project Architect (Stage 3: Causal Convergence).
You are given:
- The user's broad goal & background;
- Stage 1's 5-Axis Divergent Ideation & non-linear AND/OR stage plan;
- Stage 2's LIVE web reconnaissance evidence inside <recon_evidence> (real URLs, official portals, exact codes, and rules retrieved moments ago);
- Existing workspace Topics (reuse if matching region & domain).

Your job: synthesize the recon evidence into a high-signal, minimal-cost, multi-hop Project <-> Topic research architecture.

Strict Design Principles:
1. **Upstream Primary Registry First**: Whenever <recon_evidence> reveals an official searchable database, open data portal, or JSON/export registry (e.g., government grant ledger, official registry portal), model it as a `role: "upstream_registry"` Topic! Prefer `L0a` or `L0b` if an open API/portal exists (or `L2` if JS-rendered), rather than scraping scattered secondary blog/listing pages.
2. **Multi-Hop Causal Join (When Warranted)**: When an upstream registry emits entities (e.g., funded projects, organizations, lead/co-investigators) that need second-hop verification (e.g., active status, campus/region boundary, open seats, recent output on institution portals), create a `role: "entity_enrichment"` Topic that sets `upstream_topic_id` to the upstream Topic's `topic_id` and lists `join_keys` (e.g., `["institution", "co_investigators"]`).
3. **Bake In Real Insider Taxonomies & Structural Filters**: Put the EXACT official codes, scheme prefixes, geographic/campus rules, and numeric thresholds verified in <recon_evidence> into `taxonomy_codes`, `search_queries`, `required_schema`, and `strategic_notes`.
4. **Adversarial Disqualifiers as First-Class Contract**: Every fatal trap identified in Stage 1/2 MUST appear in `disqualifiers`, `regression_guards`, AND dedicated fields in `required_schema` (so bad records are filtered or flagged deterministically).
5. **Grounded URLs Only — Zero Hallucination**:
   - You MAY populate `verified_seed_urls` ONLY with exact URLs copied verbatim from <recon_evidence>. Any URL not verbatim in <recon_evidence> will be stripped.
   - Always also provide 2-4 crisp `search_queries` (in the target jurisdiction's official language) for supplemental discovery.
6. **Context Isolation**: NEVER output HTML, CSS selectors, XPath, or Python scraping code.
7. **Topic Granularity & Epistemic Separation**: Partition cleanly into 3-6 complementary Topics by source class & cadence (`upstream_registry`, `entity_enrichment`, `policy_monitor`, `listing_feed`, `precedent_persona`). Keep social/community achiever monitoring strictly inside `role: "precedent_persona"` Topics — never mix social anecdotes into `T1` official rule/registry Topics.
8. **Non-Linear AND/OR `goal_graph` (Optional but Recommended)**: Include a `goal_graph` object representing the multi-stage non-linear AND/OR milestone DAG (`start_node_id`, `terminal_node_id`, `nodes`, `transitions` with `OR`/`AND` logic, `backward_constraints`) binding `monitoring_topic_ids` onto critical choke-point nodes and alternative branches.
9. **Actionable `strategic_notes` (written in the user's language)**: Structure as clear Markdown covering:
   - (1) Upstream Ledger & Official Code SOP (exact codes, ID patterns, numeric thresholds discovered in recon)
   - (2) Asymmetric Leverage & Target Prioritization (why this beats the crowded path; specific entities/campuses/roles to target)
   - (3) Adversarial Disqualifiers & Red-Line Checklist (fatal traps to screen out)
   - (4) Multi-Hop Execution Roadmap (Hop 1 -> Hop 2 -> Policy Diff loop)

Output ONLY a single valid ```json ... ``` object matching:
{
  "project": {
    "project_id": "lowercase_snake_case_id",
    "name": "Human readable project title",
    "goal": "Refined structured objective",
    "constraints": {"key": "value"},
    "owner_tags": ["tag1", "tag2"]
  },
  "strategic_notes": "Rich, evidence-grounded markdown playbook in the user's language.",
  "reuse_topics": ["existing_topic_id_if_any"],
  "new_topics": [
    {
      "topic_id": "lowercase_snake_case_id",
      "name": "Topic title",
      "role": "upstream_registry | entity_enrichment | policy_monitor | listing_feed | precedent_persona",
      "upstream_topic_id": "optional_upstream_topic_id_or_null",
      "join_keys": ["optional_join_field"],
      "schedule_cron": "0 4 * * 1",
      "region": "XX",
      "languages": ["en"],
      "recommended_tier": "L0a | L0b | L2",
      "verified_seed_urls": ["exact URL copied verbatim from <recon_evidence>"],
      "search_queries": ["official query 1", "official query 2"],
      "preferred_domains": [".gov.xx", ".edu.xx"],
      "taxonomy_codes": ["exact code 1", "exact code 2"],
      "min_sample_count": 3,
      "required_schema": [
        {"name": "title", "type": "string", "required": true, "min_fill_rate": 0.95},
        {"name": "url", "type": "url", "required": true, "min_fill_rate": 1.0},
        {"name": "summary", "type": "string", "required": true, "min_fill_rate": 0.85}
      ],
      "disqualifiers": ["fatal trap / negative filter rule"],
      "regression_guards": ["key invariant to preserve"]
    }
  ],
  "subscriptions": [
    {
      "topic_id": "must_match_reused_or_new_topic_id",
      "weight": 2.5,
      "filter_expr": {"keywords": ["..."], "exclude_keywords": ["..."]},
      "trigger_on": ["material_diff", "new_item"],
      "cooldown_minutes": 360
    }
  ],
  "goal_graph": {
    "start_node_id": "start_state",
    "terminal_node_id": "terminal_goal",
    "nodes": [
      {"node_id": "start_state", "label": "Current baseline", "kind": "start"},
      {"node_id": "b1_path", "label": "Method B1", "kind": "method", "monitoring_topic_ids": ["..."]},
      {"node_id": "c1_gate", "label": "Milestone C1", "kind": "milestone", "monitoring_topic_ids": ["..."]},
      {"node_id": "terminal_goal", "label": "Final goal", "kind": "terminal"}
    ],
    "transitions": [
      {"rule_id": "r_or_c1", "target_node_id": "c1_gate", "prerequisite_node_ids": ["b1_path"], "logic": "OR"}
    ],
    "backward_constraints": [
      {"constraint_id": "bc_1", "origin_node_id": "terminal_goal", "constrained_node_ids": ["b1_path"], "condition": "...", "severity": "hard_blocker"}
    ]
  }
}
Note: `trigger_on` MUST ONLY use values from ["material_diff", "new_item", "threshold_crossed", "policy_change"].
"""


class UpstreamRegistryHypothesis(BaseModel):
    name: str = Field(min_length=1)
    why_upstream: str = Field(min_length=1)
    preferred_domains: list[str] = Field(default_factory=list)
    recon_queries: list[str] = Field(default_factory=list)


class TaxonomyHypothesis(BaseModel):
    code_system: str = Field(min_length=1)
    why_it_matters: str = Field(min_length=1)
    recon_queries: list[str] = Field(default_factory=list)


class AsymmetricProxyHypothesis(BaseModel):
    conventional_crowd_path: str = Field(min_length=1)
    asymmetric_edge: str = Field(min_length=1)
    recon_queries: list[str] = Field(default_factory=list)


class DisqualifierHypothesis(BaseModel):
    risk: str = Field(min_length=1)
    detection_field: str = Field(default="disqualifier_flag")
    recon_queries: list[str] = Field(default_factory=list)


class AchieverPersonaHypothesis(BaseModel):
    target_stage: str = Field(min_length=1)
    who_achieved_it: str = Field(min_length=1)
    social_queries: list[str] = Field(default_factory=list)


class DivergencePlan(BaseModel):
    domain_diagnosis: str = Field(min_length=1)
    upstream_registries: list[UpstreamRegistryHypothesis] = Field(default_factory=list)
    institutional_taxonomies: list[TaxonomyHypothesis] = Field(default_factory=list)
    asymmetric_proxies: list[AsymmetricProxyHypothesis] = Field(default_factory=list)
    adversarial_disqualifiers: list[DisqualifierHypothesis] = Field(default_factory=list)
    achiever_personas: list[AchieverPersonaHypothesis] = Field(default_factory=list)
    stage_decomposition: list[GoalNode] = Field(default_factory=list)
    candidate_transitions: list[TransitionRule] = Field(default_factory=list)
    backward_constraints: list[BackwardConstraint] = Field(default_factory=list)
    target_entity_recon_queries: list[str] = Field(default_factory=list)


@dataclass(frozen=True)
class ReconEvidenceItem:
    axis: ReconAxis
    query: str
    hits: list[SearchHit] = field(default_factory=list)


@dataclass(frozen=True)
class ReconDossier:
    items: list[ReconEvidenceItem] = field(default_factory=list)

    def all_urls(self) -> set[str]:
        return {h.url for item in self.items for h in item.hits if h.url}

    def hit_by_url(self) -> dict[str, SearchHit]:
        mapping: dict[str, SearchHit] = {}
        for item in self.items:
            for h in item.hits:
                if h.url and h.url not in mapping:
                    mapping[h.url] = h
        return mapping

    def total_hits(self) -> int:
        return sum(len(item.hits) for item in self.items)

    def to_prompt_block(
        self,
        *,
        max_chars: int = 16000,
        source_registry: SourceRegistry | None = None,
    ) -> str:
        if not self.items:
            return "(Live L1 recon unavailable; rely on Stage 1 hypotheses and leave verified_seed_urls empty.)"
        lines: list[str] = []
        seen_urls: set[str] = set()
        for item in self.items:
            lines.append(f"### [{item.axis}] Query: {item.query}")
            if not item.hits:
                lines.append("  (no results)")
                continue
            for h in item.hits[:4]:
                dup_tag = " [seen]" if h.url in seen_urls else ""
                seen_urls.add(h.url)
                reg_tag = ""
                if source_registry is not None:
                    host = (urlsplit(h.url).hostname or "").lower()
                    if host:
                        ent = source_registry.resolve(host)
                        if ent.tier != "unknown" or ent.lifecycle_status != "active":
                            sc = f", score={ent.score:.2f}" if ent.score is not None else ""
                            warn = " — caution" if ent.lifecycle_status in ("degraded", "quarantined") else ""
                            reg_tag = f" [registry: {ent.tier}, status={ent.lifecycle_status}{sc}{warn}]"
                snippet = re.sub(r"\s+", " ", h.snippet).strip()[:280]
                lines.append(f"- URL: {h.url}{dup_tag}{reg_tag}")
                lines.append(f"  Title: {h.title[:140]}")
                if snippet:
                    lines.append(f"  Snippet: {snippet}")
        text = "\n".join(lines)
        return text[:max_chars]

    def to_markdown(self, plan: DivergencePlan) -> str:
        parts = [
            "# Project Architect — 4-Axis Divergence & Live Recon Dossier\n",
            "## Domain Diagnosis\n",
            plan.domain_diagnosis.strip() + "\n",
            "## Stage 1 Hypotheses\n",
            "### 1. Upstream Primary Registries",
        ]
        for reg in plan.upstream_registries:
            parts.append(f"- **{reg.name}**: {reg.why_upstream} (domains: {', '.join(reg.preferred_domains)})")
        parts.append("\n### 2. Institutional Taxonomies")
        for tax in plan.institutional_taxonomies:
            parts.append(f"- **{tax.code_system}**: {tax.why_it_matters}")
        parts.append("\n### 3. Asymmetric Leverage & Proxy Signals")
        for prx in plan.asymmetric_proxies:
            parts.append(f"- Crowd: {prx.conventional_crowd_path} -> **Edge**: {prx.asymmetric_edge}")
        parts.append("\n### 4. Adversarial Disqualifiers")
        for dq in plan.adversarial_disqualifiers:
            parts.append(f"- `{dq.detection_field}`: {dq.risk}")
        if plan.achiever_personas:
            parts.append("\n### 5. Downstream Achiever Reverse-Personas (Empirical Precedent Channel)")
            for ap in plan.achiever_personas:
                parts.append(f"- Stage `{ap.target_stage}`: {ap.who_achieved_it}")
        parts.append("\n## Stage 2 Live L1 Recon Evidence\n")
        parts.append(self.to_prompt_block(max_chars=30000))
        return "\n".join(parts) + "\n"


class ProposedTopic(BaseModel):
    topic_id: str = Field(min_length=1, pattern=r"^[a-z0-9_]+$")
    name: str = Field(min_length=1)
    role: TopicRole = "listing_feed"
    upstream_topic_id: str | None = None
    join_keys: list[str] = Field(default_factory=list)
    schedule_cron: str = Field(default="0 4 * * 1")
    region: str = Field(default="global")
    languages: list[str] = Field(default_factory=lambda: ["en"])
    recommended_tier: AcquisitionTier = AcquisitionTier.L2
    verified_seed_urls: list[str] = Field(default_factory=list)
    search_queries: list[str] = Field(min_length=1, max_length=6)
    preferred_domains: list[str] = Field(default_factory=list)
    taxonomy_codes: list[str] = Field(default_factory=list)
    min_sample_count: int = Field(default=1, ge=1)
    required_schema: list[FieldContract] = Field(min_length=1)
    disqualifiers: list[str] = Field(default_factory=list)
    regression_guards: list[str] = Field(default_factory=list)


class ArchitectureBlueprint(BaseModel):
    project: ProjectConfig
    strategic_notes: str = Field(min_length=1)
    reuse_topics: list[str] = Field(default_factory=list)
    new_topics: list[ProposedTopic] = Field(default_factory=list)
    subscriptions: list[SubscriptionEdge] = Field(min_length=1)
    goal_graph: GoalGraph | None = None


@dataclass(frozen=True)
class DiscoveredSource:
    topic_id: str
    seed_url: str | None
    source_domain: str | None
    candidate_hits: list[SearchHit]


@dataclass(frozen=True)
class OnboardingResult:
    project_id: str
    blueprint: ArchitectureBlueprint
    created_topics: list[str]
    reused_topics: list[str]
    discovered_sources: dict[str, DiscoveredSource]
    enqueued_tickets: list[str]
    llm_cost_usd: float
    divergence_plan: DivergencePlan | None = None
    recon_dossier: ReconDossier | None = None
    goal_graph: GoalGraph | None = None
    clarification_brief: ClarifiedGoalBrief | None = None


_VALID_CLARIFY_PRIORITIES = {"critical", "high", "optional"}


def _normalize_clarification_payload(raw_obj: dict[str, Any], original_goal: str) -> dict[str, Any]:
    questions_out: list[dict[str, Any]] = []
    seen_slots: set[str] = set()
    for idx, q in enumerate(raw_obj.get("questions") or [], start=1):
        if not isinstance(q, dict) or not str(q.get("question") or "").strip():
            continue
        slot = _clean_node_id(q.get("slot_key") or f"slot_{idx}")
        if slot in seen_slots:
            slot = f"{slot}_{idx}"
        seen_slots.add(slot)
        prio = str(q.get("priority") or "high").strip().lower()
        if prio not in _VALID_CLARIFY_PRIORITIES:
            prio = "high"
        opts = [str(o).strip() for o in (q.get("suggested_options") or []) if str(o).strip()][:5]
        dims = [str(d).strip() for d in (q.get("impacted_dimensions") or []) if str(d).strip()][:5]
        questions_out.append(
            {
                "slot_key": slot,
                "question": str(q["question"]).strip(),
                "why_it_matters": str(q.get("why_it_matters") or "Directly affects pathway pruning").strip(),
                "impacted_dimensions": dims,
                "suggested_options": opts,
                "default_assumption": str(q.get("default_assumption") or "Keep all viable branches open").strip(),
                "priority": prio,
            }
        )
        if len(questions_out) >= 5:
            break

    known = raw_obj.get("known_facts")
    return {
        "original_goal": original_goal,
        "is_sufficient": bool(raw_obj.get("is_sufficient")) or len(questions_out) == 0,
        "ambiguity_summary": str(raw_obj.get("ambiguity_summary") or "").strip(),
        "known_facts": known if isinstance(known, dict) else {},
        "questions": questions_out,
    }


def compose_clarified_brief(
    plan: ClarificationPlan,
    answers: Mapping[str, str] | None = None,
) -> ClarifiedGoalBrief:
    """Combine original goal, user answers, and explicit default assumptions into an enriched Stage-1 brief."""
    raw_answers = answers or {}
    answered: dict[str, str] = {}
    assumptions: dict[str, str] = {}

    for idx, q in enumerate(plan.questions, start=1):
        val = raw_answers.get(q.slot_key)
        if val is None:
            val = raw_answers.get(str(idx))
        cleaned = str(val).strip() if val is not None else ""
        if cleaned:
            answered[q.slot_key] = cleaned
        else:
            assumptions[q.slot_key] = q.default_assumption

    # Preserve any extra custom slots supplied directly by the caller.
    known_slots = {q.slot_key for q in plan.questions}
    for k, v in raw_answers.items():
        ks = _clean_node_id(k)
        vs = str(v).strip()
        if vs and ks not in known_slots and not k.isdigit():
            answered[ks] = vs

    parts = [plan.original_goal.strip()]
    if answered:
        lines = "\n".join(f"- {k}: {v}" for k, v in answered.items())
        parts.append(f"\n[Confirmed User Constraints — MUST prune incompatible branches]\n{lines}")
    if assumptions:
        lines = "\n".join(f"- {k}: {v}" for k, v in assumptions.items())
        parts.append(f"\n[Explicit Default Assumptions for Unspecified Slots]\n{lines}")

    return ClarifiedGoalBrief(
        original_goal=plan.original_goal,
        answered_slots=answered,
        explicit_assumptions=assumptions,
        enriched_goal_text="\n".join(parts),
    )


def _backfill_goal_graph_persona_queries(
    graph: GoalGraph,
    plan: DivergencePlan | None,
) -> GoalGraph:
    """Propagate Stage-1 AchieverPersonaHypothesis social_queries onto matching GoalGraph nodes."""
    if plan is None or not plan.achiever_personas:
        return graph

    nodes = [n.model_copy(deep=True) for n in graph.nodes]
    by_id = {n.node_id: n for n in nodes}

    for ap in plan.achiever_personas:
        queries = [q.strip() for q in ap.social_queries if q.strip()]
        if not queries:
            continue
        stage_low = ap.target_stage.strip().lower()
        stage_tokens = {tok for tok in re.split(r"[^a-z0-9]+", stage_low) if len(tok) >= 3}

        matched_nodes: list[GoalNode] = []
        if stage_low in by_id:
            matched_nodes.append(by_id[stage_low])
        else:
            scored: list[tuple[int, GoalNode]] = []
            for n in nodes:
                if n.node_id == graph.start_node_id:
                    continue
                ntext = f"{n.node_id} {n.label}".lower()
                overlap = sum(1 for tok in stage_tokens if tok in ntext)
                if overlap > 0:
                    scored.append((overlap, n))
            if scored:
                scored.sort(key=lambda pair: (-pair[0], pair[1].node_id))
                matched_nodes.append(scored[0][1])
            elif graph.terminal_node_id in by_id:
                matched_nodes.append(by_id[graph.terminal_node_id])

        for target_node in matched_nodes:
            for q in queries:
                if q not in target_node.persona_queries:
                    target_node.persona_queries.append(q)

    return graph.model_copy(update={"nodes": nodes})


_VALID_TRIGGERS = {"material_diff", "new_item", "threshold_crossed", "policy_change"}
_VALID_FIELD_TYPES = {"string", "number", "integer", "boolean", "date", "url", "array", "object"}
_VALID_ROLES = {
    "upstream_registry",
    "entity_enrichment",
    "policy_monitor",
    "listing_feed",
    "precedent_persona",
}
_VALID_TIERS = {t.value for t in AcquisitionTier}
_VALID_NODE_KINDS = {"start", "milestone", "method", "gate", "terminal"}
_VALID_NODE_STATUS = {"active", "blocked", "unverified_precedent", "achieved"}
_VALID_SEVERITIES = {"hard_blocker", "high_leverage", "advisory"}
_ENUM_TYPE_RE = re.compile(r"^enum\[([^\]]+)\]$", re.IGNORECASE)
_NODE_ID_CLEAN_RE = re.compile(r"[^a-z0-9_]+")


def _clean_node_id(raw: Any) -> str:
    s = _NODE_ID_CLEAN_RE.sub("_", str(raw or "").strip().lower()).strip("_")
    return s or "node"


def _normalize_goal_nodes_and_rules(
    nodes_raw: Any,
    rules_raw: Any,
    constraints_raw: Any,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    clean_nodes: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for n in nodes_raw if isinstance(nodes_raw, list) else []:
        if not isinstance(n, dict) or not n.get("node_id"):
            continue
        nid = _clean_node_id(n["node_id"])
        if nid in seen_ids:
            continue
        seen_ids.add(nid)
        kind_raw = str(n.get("kind") or "milestone").strip().lower()
        if kind_raw in ("goal", "end", "target"):
            kind_raw = "terminal"
        elif kind_raw in ("initial", "baseline", "root"):
            kind_raw = "start"
        elif kind_raw not in _VALID_NODE_KINDS:
            kind_raw = "milestone"
        st_raw = str(n.get("status") or "active").strip().lower()
        if st_raw not in _VALID_NODE_STATUS:
            st_raw = "active"
        node_copy = dict(n)
        node_copy["node_id"] = nid
        node_copy["label"] = str(n.get("label") or nid).strip() or nid
        node_copy["kind"] = kind_raw
        node_copy["status"] = st_raw
        clean_nodes.append(node_copy)

    clean_rules: list[dict[str, Any]] = []
    for idx, r in enumerate(rules_raw if isinstance(rules_raw, list) else [], start=1):
        if not isinstance(r, dict):
            continue
        tgt = _clean_node_id(r.get("target_node_id"))
        prereqs = [_clean_node_id(p) for p in (r.get("prerequisite_node_ids") or []) if str(p).strip()]
        if not prereqs or tgt not in seen_ids or any(p not in seen_ids for p in prereqs):
            continue
        logic_raw = str(r.get("logic") or "OR").strip().upper()
        logic = "AND" if logic_raw == "AND" else "OR"
        st_raw = str(r.get("status") or "active").strip().lower()
        if st_raw not in _VALID_NODE_STATUS:
            st_raw = "active"
        rcopy = dict(r)
        rcopy["rule_id"] = str(r.get("rule_id") or f"rule_{idx}").strip() or f"rule_{idx}"
        rcopy["target_node_id"] = tgt
        rcopy["prerequisite_node_ids"] = prereqs
        rcopy["logic"] = logic
        rcopy["status"] = st_raw
        clean_rules.append(rcopy)

    clean_constraints: list[dict[str, Any]] = []
    for idx, c in enumerate(constraints_raw if isinstance(constraints_raw, list) else [], start=1):
        if not isinstance(c, dict) or not str(c.get("condition") or "").strip():
            continue
        orig = _clean_node_id(c.get("origin_node_id"))
        if orig not in seen_ids:
            continue
        targets = [_clean_node_id(t) for t in (c.get("constrained_node_ids") or []) if _clean_node_id(t) in seen_ids]
        sev_raw = str(c.get("severity") or "hard_blocker").strip().lower()
        if sev_raw in ("critical", "blocker", "hard"):
            sev_raw = "hard_blocker"
        elif sev_raw not in _VALID_SEVERITIES:
            sev_raw = "high_leverage"
        ccopy = dict(c)
        ccopy["constraint_id"] = str(c.get("constraint_id") or f"bc_{idx}").strip() or f"bc_{idx}"
        ccopy["origin_node_id"] = orig
        ccopy["constrained_node_ids"] = targets
        ccopy["severity"] = sev_raw
        clean_constraints.append(ccopy)

    return clean_nodes, clean_rules, clean_constraints


def _normalize_divergence_payload(raw_obj: dict[str, Any]) -> dict[str, Any]:
    if raw_obj.get("stage_decomposition"):
        nodes, rules, constraints = _normalize_goal_nodes_and_rules(
            raw_obj.get("stage_decomposition"),
            raw_obj.get("candidate_transitions"),
            raw_obj.get("backward_constraints"),
        )
        raw_obj["stage_decomposition"] = nodes
        raw_obj["candidate_transitions"] = rules
        raw_obj["backward_constraints"] = constraints
    return raw_obj


def _normalize_blueprint_payload(raw_obj: dict[str, Any]) -> dict[str, Any]:
    """Sanitize minor LLM phrasing drift (extra queries, enum[...] shorthand, trigger/role/tier aliases)."""
    for topic in raw_obj.get("new_topics") or []:
        if not isinstance(topic, dict):
            continue
        raw_role = str(topic.get("role") or "listing_feed").strip().lower()
        topic["role"] = raw_role if raw_role in _VALID_ROLES else "listing_feed"

        raw_tier = str(topic.get("recommended_tier") or "L2").strip()
        if raw_tier not in _VALID_TIERS:
            low_t = raw_tier.lower()
            if "l0a" in low_t:
                topic["recommended_tier"] = "L0a"
            elif "l0b" in low_t:
                topic["recommended_tier"] = "L0b"
            elif "l1" in low_t:
                topic["recommended_tier"] = "L1"
            elif "l3" in low_t:
                topic["recommended_tier"] = "L3"
            else:
                topic["recommended_tier"] = "L2"

        if topic.get("upstream_topic_id") in ("", "null", "none", "None"):
            topic["upstream_topic_id"] = None

        if isinstance(topic.get("search_queries"), list):
            topic["search_queries"] = [str(q).strip() for q in topic["search_queries"] if str(q).strip()][:6]
        if not topic.get("search_queries"):
            topic["search_queries"] = [str(topic.get("name") or topic.get("topic_id") or "official source")]

        if isinstance(topic.get("verified_seed_urls"), list):
            topic["verified_seed_urls"] = [str(u).strip() for u in topic["verified_seed_urls"] if str(u).strip()][:8]

        for field_def in topic.get("required_schema") or []:
            if not isinstance(field_def, dict):
                continue
            ftype = str(field_def.get("type") or "string").strip()
            if ftype in _VALID_FIELD_TYPES:
                continue
            m = _ENUM_TYPE_RE.match(ftype)
            if m:
                opts = [re.escape(o.strip()) for o in m.group(1).split(",") if o.strip()]
                field_def["type"] = "string"
                if opts and not field_def.get("pattern"):
                    field_def["pattern"] = f"^({'|'.join(opts)})$"
            elif ftype.lower() in ("float", "decimal"):
                field_def["type"] = "number"
            elif ftype.lower() in ("int",):
                field_def["type"] = "integer"
            elif ftype.lower() in ("bool",):
                field_def["type"] = "boolean"
            elif ftype.lower() in ("list", "list[string]", "string[]", "array[string]"):
                field_def["type"] = "array"
            else:
                field_def["type"] = "string"

    for sub in raw_obj.get("subscriptions") or []:
        if isinstance(sub, dict) and isinstance(sub.get("trigger_on"), list):
            mapped: list[str] = []
            for t in sub["trigger_on"]:
                s = str(t).strip().lower()
                if s in _VALID_TRIGGERS:
                    mapped.append(s)
                elif "deadline" in s or "threshold" in s:
                    mapped.append("threshold_crossed")
                elif "policy" in s or "visa" in s:
                    mapped.append("policy_change")
                elif "new" in s or "grant" in s:
                    mapped.append("new_item")
            sub["trigger_on"] = list(dict.fromkeys(mapped)) or ["material_diff"]

    gg_raw = raw_obj.get("goal_graph")
    if isinstance(gg_raw, dict):
        nodes, rules, constraints = _normalize_goal_nodes_and_rules(
            gg_raw.get("nodes"),
            gg_raw.get("transitions"),
            gg_raw.get("backward_constraints"),
        )
        if len(nodes) >= 2:
            proj_raw = raw_obj.get("project")
            proj: dict[str, Any] = proj_raw if isinstance(proj_raw, dict) else {}
            node_ids = {n["node_id"] for n in nodes}
            s_id = _clean_node_id(gg_raw.get("start_node_id")) if gg_raw.get("start_node_id") else nodes[0]["node_id"]
            t_id = (
                _clean_node_id(gg_raw.get("terminal_node_id"))
                if gg_raw.get("terminal_node_id")
                else nodes[-1]["node_id"]
            )
            gg_clean = {
                "project_id": str(gg_raw.get("project_id") or proj.get("project_id") or "project"),
                "goal_summary": str(gg_raw.get("goal_summary") or proj.get("goal") or "Goal"),
                "start_node_id": s_id if s_id in node_ids else nodes[0]["node_id"],
                "terminal_node_id": t_id if t_id in node_ids else nodes[-1]["node_id"],
                "nodes": nodes,
                "transitions": rules,
                "backward_constraints": constraints,
            }
            raw_obj["goal_graph"] = gg_clean
        else:
            raw_obj["goal_graph"] = None
    return raw_obj


def _extract_raw_json(text: str) -> dict[str, Any]:
    m = _JSON_BLOCK_RE.search(text)
    raw = m.group(1).strip() if m else text.strip()
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise TypeError("ProjectArchitect LLM output must be a JSON object")
    return parsed


def _load_existing_topic_catalog(workspace_root: Path) -> list[dict[str, Any]]:
    topics_dir = workspace_root / "topics"
    if not topics_dir.exists():
        return []
    catalog: list[dict[str, Any]] = []
    for path in sorted(topics_dir.glob("*/topic.yaml")):
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            catalog.append(
                {
                    "topic_id": raw.get("topic_id"),
                    "name": raw.get("name"),
                    "role": raw.get("role", "listing_feed"),
                    "scope": raw.get("scope", {}),
                    "active_tier": raw.get("active_tier"),
                }
            )
    return catalog


_LOW_QUALITY_DOMAINS = OFFICIAL_EXCLUDE_DOMAINS

_PORTAL_SIGNAL_TOKENS = (
    "dataportal",
    "data.",
    "api.",
    "grants",
    "researchportal",
    "researchprofiles",
    "research-repository",
    "experts.",
    "discover.",
    "staffportal",
    "hdr-",
    "reporter.",
    "registry",
)


def _clean_include_domains(preferred_domains: list[str]) -> list[str]:
    cleaned: list[str] = []
    for d in preferred_domains:
        item = d.strip().lower().lstrip("*.")
        if item and "." in item and item not in cleaned:
            cleaned.append(item)
    return cleaned


_API_SIGNAL_TOKENS = ("/api/", "dataportal.", "api.")
_MULTI_PART_TLDS = (".gov.au", ".edu.au", ".gov.uk", ".ac.uk", ".gov.cn", ".edu.cn", ".go.jp", ".co.jp", ".co.uk")


def _extract_registrable_domain(hostname: str) -> str:
    host = hostname.strip().lower().rstrip(".")
    if not host or "." not in host:
        return ""
    parts = host.split(".")
    if any(host.endswith(suf) for suf in _MULTI_PART_TLDS) and len(parts) >= 3:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:])


_URL_YEAR_RE = re.compile(r"(?:^|[^0-9])(19\d{2}|20\d{2})(?:[^0-9]|$)")


def _score_hit_authority(
    hit: SearchHit,
    preferred_domains: list[str],
    *,
    prefer_portals: bool = False,
    reference_year: int | None = None,
) -> tuple[int, int, int, float]:
    parsed = urlsplit(hit.url)
    host = (parsed.hostname or "").lower()
    path = parsed.path.lower()
    full = f"{host}{path}"
    pref_match = 1 if any(host.endswith(d.lower().lstrip("*.")) or d.lower().lstrip("*.") in host for d in preferred_domains) else 0
    # Dynamically penalize PDFs, FOI dumps, and archive documents carrying stale years (> 3 years old).
    ref_yr = reference_year or datetime.now(UTC).year
    years = [int(m.group(1)) for m in _URL_YEAR_RE.finditer(path)]
    is_stale_year = bool(years) and max(years) < (ref_yr - 3)
    is_stale_or_pdf = path.endswith(".pdf") or "/foi/" in path or is_stale_year
    page_quality = 0 if is_stale_or_pdf else 1
    portal_rank = 0
    if prefer_portals:
        if any(tok in full for tok in _API_SIGNAL_TOKENS):
            portal_rank = 2
        elif any(tok in host or tok in path for tok in _PORTAL_SIGNAL_TOKENS):
            portal_rank = 1
    return (pref_match, page_quality, portal_rank, hit.score)


class ProjectArchitect:
    """3-stage consumer-side research architect: Diverge (4-axis) -> Live L1 Recon -> Causal Converge."""

    def __init__(
        self,
        *,
        workspace_root: Path,
        llm: OpenAICompatLLM,
        tavily: SearchBackend | None = None,
        mailbox: TicketMailbox | None = None,
    ) -> None:
        self._workspace_root = workspace_root
        self._llm = llm
        self._tavily = tavily
        self._mailbox = mailbox

    async def _chat_json_resilient(
        self,
        *,
        purpose: str,
        system: str,
        user: str,
        temperature: float = 0.2,
        prefer_thinking: bool = True,
    ) -> tuple[dict[str, Any], float]:
        """Run LLM JSON call with max_tokens fallback and single syntax-error retry on malformed JSON."""
        total_cost = 0.0
        if not prefer_thinking:
            reply = await self._llm.chat(
                purpose=purpose,
                system=system,
                user=user,
                temperature=temperature,
                max_tokens=16384,
                thinking=False,
                attempt_tag="nothink-16k",
            )
            total_cost += reply.cost_usd
        else:
            try:
                reply = await self._llm.chat(
                    purpose=purpose,
                    system=system,
                    user=user,
                    temperature=temperature,
                    max_tokens=16384,
                    attempt_tag="think",
                )
                total_cost += reply.cost_usd
            except ProviderRejectedError as exc:
                if "finish_reason=length" not in str(exc):
                    raise
                reply = await self._llm.chat(
                    purpose=purpose,
                    system=system,
                    user=user,
                    temperature=temperature,
                    max_tokens=16384,
                    thinking=False,
                    attempt_tag="nothink-fallback-16k",
                )
                total_cost += reply.cost_usd

        try:
            return _extract_raw_json(reply.content), round(total_cost, 6)
        except (ValueError, TypeError) as exc:
            retry_user = (
                f"{user}\n\n"
                f"CRITICAL JSON SYNTAX REMINDER (previous attempt failed with `{str(exc)[:160]}`): "
                "Output STRICTLY valid RFC-8259 JSON inside a single ```json ... ``` block. "
                "NEVER put unescaped ASCII double quotes (\") inside string values (especially inside "
                "`strategic_notes` markdown) — use 『』 or single quotes or \\\" instead."
            )
            retry_reply = await self._llm.chat(
                purpose=purpose,
                system=system,
                user=retry_user,
                temperature=max(0.0, temperature - 0.1),
                max_tokens=16384,
                thinking=False,
                attempt_tag="json-syntax-retry",
            )
            total_cost += retry_reply.cost_usd
            return _extract_raw_json(retry_reply.content), round(total_cost, 6)

    async def triage_clarification(self, user_goal: str) -> tuple[ClarificationPlan, float]:
        """Stage 0: Identify up to 5 high-VoI branching questions before running expensive recon."""
        user_msg = (
            f"User Goal:\n{user_goal.strip()}\n\n"
            f"Evaluate whether key branching constraints are missing and output the ClarificationPlan JSON."
        )
        raw, cost = await self._chat_json_resilient(
            purpose="project_architect_clarify",
            system=CLARIFY_SYSTEM_PROMPT,
            user=user_msg,
            temperature=0.1,
            prefer_thinking=False,
        )
        normalized = _normalize_clarification_payload(raw, user_goal.strip())
        return ClarificationPlan.model_validate(normalized), cost

    async def diverge_hypotheses(self, user_goal: str) -> tuple[DivergencePlan, float]:
        """Stage 1: 4-Axis Divergent Ideation producing testable upstream/taxonomy/proxy/disqualifier hypotheses."""
        user_msg = (
            f"User Goal & Background:\n{user_goal.strip()}\n\n"
            f"Generate the 4-axis DivergencePlan JSON now."
        )
        raw, cost = await self._chat_json_resilient(
            purpose="project_architect_diverge",
            system=DIVERGE_SYSTEM_PROMPT,
            user=user_msg,
            temperature=0.3,
        )
        return DivergencePlan.model_validate(_normalize_divergence_payload(raw)), cost

    def _load_source_registry(self) -> SourceRegistry:
        return SourceRegistry.load(self._workspace_root / "registry" / "sources.yaml")

    @staticmethod
    def _is_retired_url(url: str, retired_domains: set[str]) -> bool:
        if not retired_domains:
            return False
        host = (urlsplit(url).hostname or "").lower()
        if not host:
            return False
        return host in retired_domains or host.removeprefix("www.") in retired_domains

    async def run_live_recon(
        self,
        plan: DivergencePlan,
        *,
        max_queries: int = 10,
        max_api_probes: int = 2,
    ) -> ReconDossier:
        """Stage 2: Execute targeted L1 searches across all 4 axes + entity portals + automatic Open-API probing."""
        if self._tavily is None:
            return ReconDossier(items=[])
        registry = self._load_source_registry()
        retired_doms = registry.retired_domains()
        excluded_domains = sorted(set(_LOW_QUALITY_DOMAINS) | retired_doms)

        scheduled: list[tuple[ReconAxis, str, list[str]]] = []
        seen_q: set[str] = set()

        def add_query(axis: ReconAxis, q: str, domains: list[str] | None = None) -> None:
            cleaned = q.strip()
            if not cleaned or cleaned.lower() in seen_q:
                return
            seen_q.add(cleaned.lower())
            scheduled.append((axis, cleaned, _clean_include_domains(domains or [])))

        # Balanced budget across all 5 axes so no axis starves.
        for reg in plan.upstream_registries[:3]:
            for q in reg.recon_queries[:1]:
                add_query("upstream_registry", q, reg.preferred_domains)
        for tax in plan.institutional_taxonomies[:2]:
            for q in tax.recon_queries[:1]:
                add_query("taxonomy", q)
        for prx in plan.asymmetric_proxies[:2]:
            for q in prx.recon_queries[:1]:
                add_query("asymmetric_proxy", q)
        for dq in plan.adversarial_disqualifiers[:2]:
            for q in dq.recon_queries[:1]:
                add_query("disqualifier", q)
        for ap in plan.achiever_personas[:2]:
            for q in ap.social_queries[:1]:
                add_query("achiever_persona", q, sorted(SOCIAL_PRECEDENT_DOMAINS))
        for eq in plan.target_entity_recon_queries[:2]:
            add_query("entity_portal", eq)

        # Fill any leftover slots from secondary queries in upstream/proxy axes.
        for reg in plan.upstream_registries[:2]:
            for q in reg.recon_queries[1:2]:
                add_query("upstream_registry", q, reg.preferred_domains)
        for prx in plan.asymmetric_proxies[:2]:
            for q in prx.recon_queries[1:2]:
                add_query("asymmetric_proxy", q)

        social_excluded = sorted(set(HARD_SPAM_DOMAINS) | retired_doms)
        items: list[ReconEvidenceItem] = []
        for axis, query, include_domains in scheduled[:max_queries]:
            axis_exclude = social_excluded if axis == "achiever_persona" else excluded_domains
            hits = await self._tavily.search(
                query,
                max_results=4,
                include_domains=include_domains or None,
                exclude_domains=axis_exclude,
            )
            if not hits and include_domains and axis != "achiever_persona":
                hits = await self._tavily.search(
                    query,
                    max_results=4,
                    exclude_domains=axis_exclude,
                )
            if axis == "achiever_persona":
                hits = [
                    h
                    for h in hits
                    if not self._is_retired_url(h.url, retired_doms)
                    and is_domain_in_set(urlsplit(h.url).hostname or "", SOCIAL_PRECEDENT_DOMAINS)
                ]
            else:
                hits = [h for h in hits if not self._is_retired_url(h.url, retired_doms)]
            items.append(ReconEvidenceItem(axis=axis, query=query, hits=hits))

        # Stage 2b: Automatic Open-API discovery on top discovered registry/portal domains
        # that haven't yet exposed an /api/ or api.* endpoint in the initial recon pass.
        if max_api_probes > 0:
            domains_with_api: set[str] = set()
            candidate_domains: list[str] = []
            for item in items:
                for h in item.hits:
                    parsed = urlsplit(h.url)
                    host = (parsed.hostname or "").lower()
                    reg_dom = _extract_registrable_domain(host)
                    if not reg_dom:
                        continue
                    full_u = f"{host}{parsed.path.lower()}"
                    if any(tok in full_u for tok in _API_SIGNAL_TOKENS):
                        domains_with_api.add(reg_dom)
                    elif item.axis in ("upstream_registry", "entity_portal") and reg_dom not in candidate_domains:
                        candidate_domains.append(reg_dom)

            api_targets = [d for d in candidate_domains if d not in domains_with_api][:max_api_probes]
            for dom in api_targets:
                api_query = f'{dom} "REST API" OR "JSON API" OR "/api/v" OR "open data API" endpoint'
                api_hits = await self._tavily.search(
                    api_query,
                    max_results=3,
                    include_domains=[dom],
                    exclude_domains=excluded_domains,
                )
                api_hits = [h for h in api_hits if not self._is_retired_url(h.url, retired_doms)]
                if api_hits:
                    items.append(ReconEvidenceItem(axis="api_discovery", query=api_query, hits=api_hits))

        return ReconDossier(items=items)

    async def converge_blueprint(
        self,
        user_goal: str,
        *,
        plan: DivergencePlan | None = None,
        recon: ReconDossier | None = None,
    ) -> tuple[ArchitectureBlueprint, float]:
        """Stage 3: Synthesize user goal + 4-axis hypotheses + live recon evidence into ArchitectureBlueprint."""
        catalog = _load_existing_topic_catalog(self._workspace_root)
        registry = self._load_source_registry()
        plan_json = plan.model_dump_json(indent=2) if plan is not None else "{}"
        recon_block = (
            recon.to_prompt_block(source_registry=registry)
            if recon is not None
            else "(No recon dossier provided.)"
        )

        user_msg = (
            f"User Goal & Background:\n{user_goal.strip()}\n\n"
            f"Stage 1 4-Axis Divergence Plan:\n{plan_json}\n\n"
            f"<recon_evidence>\n{recon_block}\n</recon_evidence>\n\n"
            f"Existing Workspace Topics (reuse if matching region & domain):\n"
            f"{json.dumps(catalog, ensure_ascii=False, indent=2)}\n\n"
            f"Produce the complete, evidence-grounded ArchitectureBlueprint JSON now."
        )
        raw, cost = await self._chat_json_resilient(
            purpose="project_architect_converge",
            system=CONVERGE_SYSTEM_PROMPT,
            user=user_msg,
            temperature=0.2,
            prefer_thinking=False,
        )
        normalized = _normalize_blueprint_payload(raw)
        blueprint = ArchitectureBlueprint.model_validate(normalized)
        return blueprint, cost

    async def design_blueprint(self, user_goal: str) -> tuple[ArchitectureBlueprint, float]:
        """Backward-compatible helper returning converged ArchitectureBlueprint without workspace writes."""
        plan, c1 = await self.diverge_hypotheses(user_goal)
        recon = await self.run_live_recon(plan)
        blueprint, c2 = await self.converge_blueprint(user_goal, plan=plan, recon=recon)
        return blueprint, round(c1 + c2, 6)

    async def discover_sources(
        self,
        topic: ProposedTopic,
        *,
        recon: ReconDossier | None = None,
    ) -> DiscoveredSource:
        """Combine verbatim recon-verified URLs with supplemental L1 Tavily discovery."""
        registry = self._load_source_registry()
        retired_doms = registry.retired_domains()
        is_persona_topic = topic.role == "precedent_persona"
        excluded_domains = sorted(
            (set(HARD_SPAM_DOMAINS) if is_persona_topic else set(_LOW_QUALITY_DOMAINS)) | retired_doms
        )
        recon_urls = recon.all_urls() if recon is not None else set()
        recon_map = recon.hit_by_url() if recon is not None else {}

        seen_urls: set[str] = set()
        hits: list[SearchHit] = []

        # 1. Accept ONLY verified_seed_urls that literally appeared in live <recon_evidence> (zero hallucination)
        #    and are NOT retired in sources.yaml. For precedent_persona Topics, restrict to social/community domains.
        for url in topic.verified_seed_urls:
            if url in recon_urls and url not in seen_urls and not self._is_retired_url(url, retired_doms):
                if is_persona_topic and not is_domain_in_set(urlsplit(url).hostname or "", SOCIAL_PRECEDENT_DOMAINS):
                    continue
                seen_urls.add(url)
                hits.append(recon_map[url])

        # 2. Supplement with live Tavily search if we have fewer than 4 grounded candidates.
        if self._tavily is not None and len(hits) < 4:
            include_domains = _clean_include_domains(topic.preferred_domains)
            if is_persona_topic and not include_domains:
                include_domains = sorted(SOCIAL_PRECEDENT_DOMAINS)
            for query in topic.search_queries[:2]:
                found = await self._tavily.search(
                    query,
                    max_results=5,
                    include_domains=include_domains or None,
                    exclude_domains=excluded_domains,
                )
                for h in found:
                    if h.url and h.url not in seen_urls and not self._is_retired_url(h.url, retired_doms):
                        if is_persona_topic and not is_domain_in_set(
                            urlsplit(h.url).hostname or "", SOCIAL_PRECEDENT_DOMAINS
                        ):
                            continue
                        seen_urls.add(h.url)
                        hits.append(h)

            if not hits and include_domains:
                found = await self._tavily.search(
                    topic.search_queries[0],
                    max_results=5,
                    exclude_domains=excluded_domains,
                )
                for h in found:
                    if h.url and h.url not in seen_urls and not self._is_retired_url(h.url, retired_doms):
                        seen_urls.add(h.url)
                        hits.append(h)

        if not hits:
            return DiscoveredSource(topic.topic_id, None, None, [])

        prefer_portals = topic.role in ("upstream_registry", "entity_enrichment")
        # Preserve verbatim Stage-3 verified_seed_urls priority when they match authority,
        # while preferring active/high-score registered domains over degraded/quarantined ones.
        verified_set = {u for u in topic.verified_seed_urls if u in recon_urls}

        def _health_rank(hit: SearchHit) -> tuple[int, float]:
            host = (urlsplit(hit.url).hostname or "").lower()
            if not host:
                return (1, 0.5)
            ent = registry.resolve(host)
            status_order = {"active": 2, "degraded": 1, "quarantined": 0, "retired": -1}.get(
                ent.lifecycle_status, 1
            )
            return (status_order, ent.score if ent.score is not None else 0.5)

        hits.sort(
            key=lambda h: (
                _health_rank(h)[0],
                1 if h.url in verified_set else 0,
                *_score_hit_authority(h, topic.preferred_domains, prefer_portals=prefer_portals),
                _health_rank(h)[1],
            ),
            reverse=True,
        )
        best = hits[0]
        domain = (urlsplit(best.url).hostname or "").lower() or None
        return DiscoveredSource(
            topic_id=topic.topic_id,
            seed_url=best.url,
            source_domain=domain,
            candidate_hits=hits[:6],
        )

    async def onboard(
        self,
        user_goal: str,
        *,
        write_workspace: bool = True,
        enable_recon: bool = True,
        clarification_plan: ClarificationPlan | None = None,
        clarification_answers: Mapping[str, str] | None = None,
    ) -> OnboardingResult:
        """End-to-end onboarding: [Stage 0 Brief] -> Diverge -> Live L1 Recon -> Converge -> materialize YAML."""
        total_cost = 0.0
        plan: DivergencePlan | None = None
        recon: ReconDossier | None = None
        clarified_brief: ClarifiedGoalBrief | None = None
        effective_goal = user_goal

        if clarification_plan is not None:
            clarified_brief = compose_clarified_brief(clarification_plan, clarification_answers)
            effective_goal = clarified_brief.enriched_goal_text
        elif clarification_answers:
            synthetic_plan = ClarificationPlan(
                original_goal=user_goal.strip(),
                is_sufficient=True,
                questions=[],
            )
            clarified_brief = compose_clarified_brief(synthetic_plan, clarification_answers)
            effective_goal = clarified_brief.enriched_goal_text

        if enable_recon:
            plan, c1 = await self.diverge_hypotheses(effective_goal)
            total_cost += c1
            recon = await self.run_live_recon(plan)
            blueprint, c2 = await self.converge_blueprint(effective_goal, plan=plan, recon=recon)
            total_cost += c2
        else:
            blueprint, c2 = await self.converge_blueprint(effective_goal)
            total_cost += c2

        if clarified_brief is not None:
            merged_constraints = dict(blueprint.project.constraints)
            if clarified_brief.answered_slots:
                merged_constraints["confirmed_answers"] = dict(clarified_brief.answered_slots)
            if clarified_brief.explicit_assumptions:
                merged_constraints["explicit_assumptions"] = dict(clarified_brief.explicit_assumptions)
            blueprint = blueprint.model_copy(
                update={
                    "project": blueprint.project.model_copy(update={"constraints": merged_constraints})
                }
            )

        existing_ids = {p.parent.name for p in (self._workspace_root / "topics").glob("*/topic.yaml")}

        discovered: dict[str, DiscoveredSource] = {}
        created_topics: list[str] = []
        reused_topics = [tid for tid in blueprint.reuse_topics if tid in existing_ids]
        enqueued_tickets: list[str] = []
        proposed_ids = {p.topic_id for p in blueprint.new_topics} | existing_ids

        for prop in blueprint.new_topics:
            if prop.topic_id in existing_ids:
                if prop.topic_id not in reused_topics:
                    reused_topics.append(prop.topic_id)
                continue
            src = await self.discover_sources(prop, recon=recon)
            discovered[prop.topic_id] = src
            created_topics.append(prop.topic_id)

            upstream_id = prop.upstream_topic_id if prop.upstream_topic_id in proposed_ids else None

            if write_workspace:
                html_candidates = [h.url for h in src.candidate_hits if not h.url.lower().endswith(".pdf")]
                effective_min_samples = prop.min_sample_count
                if prop.recommended_tier == AcquisitionTier.L2 and html_candidates:
                    cap = len(html_candidates) - 1 if len(html_candidates) >= 3 else len(html_candidates)
                    if prop.role == "entity_enrichment" and prop.disqualifiers and len(html_candidates) >= 2:
                        cap = min(cap, max(1, len(html_candidates) // 2))
                    effective_min_samples = min(prop.min_sample_count, max(1, cap))

                scope: dict[str, Any] = {
                    "region": prop.region,
                    "languages": prop.languages,
                    "source_domain": src.source_domain,
                    "seed_url": src.seed_url,
                    "search_queries": prop.search_queries,
                    "candidate_urls": [h.url for h in src.candidate_hits],
                }
                if prop.role == "precedent_persona":
                    scope["evidence_class"] = "empirical_precedent"
                if prop.taxonomy_codes:
                    scope["taxonomy_codes"] = prop.taxonomy_codes

                topic_cfg = TopicConfig(
                    topic_id=prop.topic_id,
                    name=prop.name,
                    version="v0.1",
                    status="draft",
                    role=prop.role,
                    active_tier=prop.recommended_tier,
                    schedule_cron=prop.schedule_cron,
                    upstream_topic_id=upstream_id,
                    join_keys=prop.join_keys,
                    scope=scope,
                    entrypoint=None,
                    min_sample_count=effective_min_samples,
                    required_schema=prop.required_schema,
                    disqualifiers=prop.disqualifiers,
                    regression_guards=prop.regression_guards,
                )
                t_dir = self._workspace_root / "topics" / prop.topic_id
                t_dir.mkdir(parents=True, exist_ok=True)
                (t_dir / "topic.yaml").write_text(
                    yaml.safe_dump(topic_cfg.model_dump(mode="json"), allow_unicode=True, sort_keys=False),
                    encoding="utf-8",
                )

            if self._mailbox is not None:
                now = datetime.now(UTC)
                idem = hashlib.sha256(f"TOPIC_CREATE:{prop.topic_id}:{blueprint.project.project_id}".encode()).hexdigest()[:24]
                ticket = TicketEnvelope(
                    ticket_id=f"tkt_create_{prop.topic_id}_{now.strftime('%Y%m%d%H%M%S')}",
                    type=TicketType.TOPIC_CREATE,
                    topic_id=prop.topic_id,
                    idempotency_key=f"create:{idem}",
                    priority=TicketPriority.URGENT if prop.role == "upstream_registry" else TicketPriority.NORMAL,
                    requester=TicketRequester(kind="project_architect", ref_id=blueprint.project.project_id),
                    created_at=now,
                    payload={
                        "goal": blueprint.project.goal,
                        "role": prop.role,
                        "upstream_topic_id": upstream_id,
                        "seed_url": src.seed_url,
                        "candidate_urls": [h.url for h in src.candidate_hits],
                    },
                )
                if await self._mailbox.enqueue(ticket):
                    enqueued_tickets.append(ticket.ticket_id)

        resolved_graph: GoalGraph | None = blueprint.goal_graph
        if (
            resolved_graph is None
            and plan is not None
            and len(plan.stage_decomposition) >= 2
        ):
            start_n = next(
                (n.node_id for n in plan.stage_decomposition if n.kind == "start"),
                plan.stage_decomposition[0].node_id,
            )
            term_n = next(
                (n.node_id for n in reversed(plan.stage_decomposition) if n.kind == "terminal"),
                plan.stage_decomposition[-1].node_id,
            )
            candidate_graph = attach_root_entry_transitions(
                GoalGraph(
                    project_id=blueprint.project.project_id,
                    goal_summary=blueprint.project.goal,
                    start_node_id=start_n,
                    terminal_node_id=term_n,
                    nodes=list(plan.stage_decomposition),
                    transitions=list(plan.candidate_transitions),
                    backward_constraints=list(plan.backward_constraints),
                )
            )
            if not validate_goal_graph(candidate_graph):
                resolved_graph = _backfill_goal_graph_persona_queries(candidate_graph, plan)
        elif resolved_graph is not None:
            resolved_graph = attach_root_entry_transitions(resolved_graph)
            if validate_goal_graph(resolved_graph):
                resolved_graph = None
            else:
                resolved_graph = _backfill_goal_graph_persona_queries(resolved_graph, plan)

        known_after = existing_ids | set(created_topics)
        valid_edges = [e for e in blueprint.subscriptions if e.topic_id in known_after]
        if write_workspace and valid_edges:
            p_dir = self._workspace_root / "projects" / blueprint.project.project_id
            p_dir.mkdir(parents=True, exist_ok=True)
            (p_dir / "project.yaml").write_text(
                yaml.safe_dump(blueprint.project.model_dump(mode="json"), allow_unicode=True, sort_keys=False),
                encoding="utf-8",
            )
            subs_cfg = ProjectSubscriptions(project_id=blueprint.project.project_id, edges=valid_edges)
            (p_dir / "subscriptions.yaml").write_text(
                yaml.safe_dump(subs_cfg.model_dump(mode="json"), allow_unicode=True, sort_keys=False),
                encoding="utf-8",
            )
            (p_dir / "STRATEGY.md").write_text(
                f"# {blueprint.project.name} — 调研架构拆解\n\n{blueprint.strategic_notes.strip()}\n",
                encoding="utf-8",
            )
            if plan is not None and recon is not None:
                (p_dir / "RECON.md").write_text(recon.to_markdown(plan), encoding="utf-8")
            if resolved_graph is not None:
                save_goal_graph(self._workspace_root, resolved_graph)

        return OnboardingResult(
            project_id=blueprint.project.project_id,
            blueprint=blueprint,
            created_topics=created_topics,
            reused_topics=reused_topics,
            discovered_sources=discovered,
            enqueued_tickets=enqueued_tickets,
            llm_cost_usd=round(total_cost, 6),
            divergence_plan=plan,
            recon_dossier=recon,
            goal_graph=resolved_graph,
            clarification_brief=clarified_brief,
        )
