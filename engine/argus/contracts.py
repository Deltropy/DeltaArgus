"""Single source of truth for Argus V1 data contracts across fast loop, slow loop, and downstream RAG."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator


class AcquisitionTier(StrEnum):
    """Acquisition ladder from cheapest deterministic HTTP to full stateful browser."""

    L0A = "L0a"
    L0B = "L0b"
    L1 = "L1"
    L2 = "L2"
    L3 = "L3"


class PageBlockKind(StrEnum):
    """Deterministic HTTP response block classification (adapted from AIHOT web-page.ts)."""

    CAPTCHA = "captcha"
    WAF = "waf"
    LOGIN_REDIRECT = "login_redirect"
    GEO_BLOCK = "geo_block"
    SPA_SHELL = "spa_shell"


class TicketType(StrEnum):
    TOPIC_CREATE = "TOPIC_CREATE"
    TOPIC_EXTEND = "TOPIC_EXTEND"
    TOPIC_HEAL = "TOPIC_HEAL"


class TicketPriority(StrEnum):
    LOW = "low"
    NORMAL = "normal"
    URGENT = "urgent"


class TicketPhase(StrEnum):
    """Topic Engineer 7-state finite state machine."""

    DIAGNOSE = "DIAGNOSE"
    PROBE = "PROBE"
    PATCH = "PATCH"
    VERIFY = "VERIFY"
    COMMIT = "COMMIT"
    SUSPEND = "SUSPEND"
    FAIL = "FAIL"


class TicketOutcome(StrEnum):
    READY = "READY"
    SUSPENDED_NEEDS_HUMAN = "SUSPENDED_NEEDS_HUMAN"
    FAILED = "FAILED"


class HumanActionReason(StrEnum):
    CAPTCHA_OR_LOGIN = "CAPTCHA_OR_LOGIN"
    BUDGET_EXCEEDED = "BUDGET_EXCEEDED"
    AMBIGUOUS_CONTRACT = "AMBIGUOUS_CONTRACT"


class SourceProblemKind(StrEnum):
    """Fixable health problems that can dispatch TOPIC_HEAL (adapted from AIHOT health.ts)."""

    FAILING = "failing"
    UNSTABLE = "unstable"
    REVISIONS = "revisions"
    SCHEMA_DRIFT = "schema_drift"
    OVERDUE = "overdue"


class TicketRequester(BaseModel):
    kind: Literal[
        "project_architect",
        "fast_loop_monitor",
        "memory_curator",
        "decision_system",
        "delta_world",
    ]
    ref_id: str = Field(min_length=1)


class TicketBudget(BaseModel):
    max_steps: int = Field(default=8, ge=1, le=50)
    max_cost_usd: float = Field(default=0.30, gt=0.0, le=50.0)
    timeout_sec: int = Field(default=300, ge=30, le=3600)


class TicketEnvelope(BaseModel):
    """Structured cross-agent work order replacing free-form agent chat."""

    ticket_id: str = Field(min_length=1)
    type: TicketType
    topic_id: str = Field(min_length=1)
    idempotency_key: str = Field(min_length=1)
    priority: TicketPriority = TicketPriority.NORMAL
    requester: TicketRequester
    budget: TicketBudget = Field(default_factory=TicketBudget)
    created_at: datetime
    payload: dict[str, Any] = Field(default_factory=dict)


class HumanActionRequest(BaseModel):
    reason: HumanActionReason
    message: str = Field(min_length=1)
    resume_checkpoint: TicketPhase


class TicketMetrics(BaseModel):
    steps_used: int = Field(ge=0)
    cost_usd: float = Field(ge=0.0)
    sample_count: int = Field(ge=0)
    required_fill_rate: float = Field(ge=0.0, le=1.0)


class TicketReceipt(BaseModel):
    """Unified completion / suspension / failure event emitted by Topic Engineer."""

    ticket_id: str = Field(min_length=1)
    topic_id: str = Field(min_length=1)
    outcome: TicketOutcome
    new_version: str | None = None
    active_tier: AcquisitionTier | None = None
    metrics: TicketMetrics
    git_commit: str | None = None
    human_action_required: HumanActionRequest | None = None
    gap_id: str | None = None
    new_event_ids: list[str] = Field(default_factory=list)
    no_new_evidence: bool = False
    failure_reason: str | None = None

    @model_validator(mode="after")
    def validate_human_action(self) -> TicketReceipt:
        if self.outcome == TicketOutcome.SUSPENDED_NEEDS_HUMAN and self.human_action_required is None:
            raise ValueError("human_action_required is mandatory when outcome is SUSPENDED_NEEDS_HUMAN")
        return self


class GroundedCondition(BaseModel):
    """Verbatim applicability condition verified as an exact substring of the source text."""

    quote: str = Field(min_length=1, max_length=400)


class AtomicClaim(BaseModel):
    """Lightweight assertion emitted alongside snapshots for downstream RAG/graph ingestion."""

    subject: str = Field(min_length=1, max_length=120)
    predicate: str = Field(min_length=1, max_length=120)
    object_value: str = Field(min_length=1, max_length=300)
    effective_at: str | None = None
    evidence_quote: str = Field(min_length=1, max_length=600)
    conditions: list[GroundedCondition] = Field(default_factory=list, max_length=4)
    grounded_in: Literal["raw_artifact", "derived_payload"] = "derived_payload"
    artifact_id: str | None = None
    char_start: int | None = Field(default=None, ge=0)
    char_end: int | None = Field(default=None, ge=0)
    is_summary_or_inference: bool = False


AccessScope = Literal["public", "internal", "restricted"]
RetentionPolicy = Literal["keep_90d", "keep_30d", "ephemeral", "no_store_license"]


class ArtifactRef(BaseModel):
    """Controlled reference to a raw fetched response artifact (never stores secrets/credentials)."""

    artifact_id: str | None = None
    storage_uri: str | None = None
    digest_algorithm: Literal["sha256"] = "sha256"
    digest_value: str | None = None
    media_type: str | None = None
    byte_length: int | None = Field(default=None, ge=0)
    access_scope: AccessScope = "internal"
    retention_policy: RetentionPolicy = "keep_90d"
    verifiable: bool = True
    unverifiable_reason: str | None = None


class FieldProvenance(BaseModel):
    """Binds a structured field or text span back to a JSON Pointer / text offset and transform steps."""

    field_name: str = Field(min_length=1)
    source_layer: Literal["raw_artifact", "derived_payload", "summary"] = "derived_payload"
    artifact_id: str | None = None
    json_pointer: str | None = None
    text_version: str | None = None
    char_start: int | None = Field(default=None, ge=0)
    char_end: int | None = Field(default=None, ge=0)
    transform_steps: list[str] = Field(default_factory=list)


FieldStateKind = Literal[
    "present",
    "explicit_false",
    "not_provided",
    "parse_failed",
    "explicitly_cleared",
]


class FieldObservationState(BaseModel):
    """Explicit 4-state field absence/value semantics preventing silent false/missing conflation."""

    state: FieldStateKind
    raw_value: Any | None = None
    reason: str | None = None


ObservationStatus = Literal[
    "full_snapshot",
    "partial_list",
    "source_withdrawn",
    "fetch_failed",
    "unchanged",
    "dead_page_404",
]


class TemporalAnchor(BaseModel):
    """Preserves verbatim temporal string, precision, timezone, and provenance basis."""

    raw_value: str = Field(min_length=1)
    normalized_iso: str | None = None
    precision: Literal["year", "month", "day", "second", "unknown"] = "unknown"
    timezone: str | None = None
    basis: str = ""


EvidenceClass = Literal[
    "official_rule",
    "primary_registry",
    "empirical_precedent",
    "derived_analysis",
]


class SourceWeightMeta(BaseModel):
    """Domain-agnostic trust, provenance, and freshness metadata forwarded downstream."""

    source_id: str = Field(min_length=1)
    tier: Literal["T1", "T1_5", "T2", "unknown"] = "unknown"
    evidence_class: EvidenceClass = "primary_registry"
    owner_entity_id: str | None = None
    publisher: str | None = None
    original_source_id: str | None = None
    reprint_of: str | None = None
    tier_rationale: str | None = None
    registry_version: str | None = None
    update_cadence_hint: str | None = None
    consecutive_failures: int = Field(default=0, ge=0)
    source_score: float | None = Field(default=None, ge=0.0, le=1.0)
    lifecycle_status: Literal["active", "degraded", "quarantined", "retired"] = "active"
    domain_tags: list[str] = Field(default_factory=list)


class CadenceMeta(BaseModel):
    """Sampling regularity and 3-axis cadence metadata gating downstream time-series algorithms."""

    regularity: Literal["regular_interval", "irregular_event"] = "irregular_event"
    expected_interval_sec: int | None = Field(default=None, ge=1)
    planned_cron: str | None = None
    actual_success_interval_sec: float | None = Field(default=None, ge=0.0)
    change_event_interval_sec: float | None = Field(default=None, ge=0.0)


class SnapshotEvent(BaseModel):
    """Immutable append-only record written to data/streams/<topic_id>/YYYY-MM.jsonl."""

    schema_version: Literal["v1", "v2"] = "v2"
    producer_id: str = Field(default="delta-argus", min_length=1)
    run_id: str | None = None
    event_id: str = Field(min_length=1)
    topic_id: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    item_key: str | None = None
    identity_kind: Literal["stable", "provisional"] = "stable"
    identity_version: str | None = None
    migrated_from_item_key: str | None = None
    revision: int = Field(default=1, ge=1)
    previous_event_id: str | None = None
    sequence_no: int | None = Field(default=None, ge=1)
    fetcher_version: str | None = None
    contract_version: str | None = None
    url: str = Field(min_length=1)
    canonical_hash: str = Field(min_length=16)
    fetched_at: datetime
    published_at: datetime | None = None
    published_time: TemporalAnchor | None = None
    effective_time: TemporalAnchor | None = None
    expires_time: TemporalAnchor | None = None
    backfill_reason: Literal["first-import", "stale-on-discovery", "manual-backfill"] | None = None
    active_tier: AcquisitionTier
    observation_status: ObservationStatus = "full_snapshot"
    line_diff: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    field_states: dict[str, FieldObservationState] = Field(default_factory=dict)
    artifact_ref: ArtifactRef | None = None
    field_provenance: list[FieldProvenance] = Field(default_factory=list)
    claims: list[AtomicClaim] = Field(default_factory=list)
    source_meta: SourceWeightMeta
    cadence_meta: CadenceMeta = Field(default_factory=CadenceMeta)


class RunReceiptEvent(BaseModel):
    """Lightweight run-level observation receipt emitted even when content is unchanged or fetch fails."""

    schema_version: Literal["v2"] = "v2"
    producer_id: str = Field(default="delta-argus", min_length=1)
    run_id: str = Field(min_length=1)
    topic_id: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    fetcher_version: str = Field(default="v0.1", min_length=1)
    contract_version: str = Field(default="cv1", min_length=1)
    observed_at: datetime
    observation_status: ObservationStatus
    fetched_count: int = Field(default=0, ge=0)
    created_count: int = Field(default=0, ge=0)
    updated_count: int = Field(default=0, ge=0)
    unchanged_count: int = Field(default=0, ge=0)
    skipped_304: bool = False
    observed_item_keys: list[str] = Field(default_factory=list)
    error: str | None = None
    cadence_meta: CadenceMeta = Field(default_factory=CadenceMeta)


class FieldContract(BaseModel):
    """Protected schema field definition locked against silent relaxation by agents."""

    name: str = Field(min_length=1)
    type: Literal["string", "number", "integer", "boolean", "date", "url", "array", "object"]
    required: bool = True
    min_fill_rate: float = Field(default=0.90, ge=0.0, le=1.0)
    pattern: str | None = None


TopicRole = Literal[
    "upstream_registry",
    "entity_enrichment",
    "policy_monitor",
    "listing_feed",
    "precedent_persona",
]


class TopicConfig(BaseModel):
    """Declarative producer definition stored at workspace/topics/<topic_id>/topic.yaml."""

    topic_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    version: str = Field(default="v0.1")
    contract_version: str = Field(default="cv1")
    status: Literal["draft", "active", "paused", "healing"] = "draft"
    role: TopicRole = "listing_feed"
    active_tier: AcquisitionTier = AcquisitionTier.L0A
    downgrade_feasible: bool | None = None
    schedule_cron: str = Field(min_length=1)
    upstream_topic_id: str | None = None
    join_keys: list[str] = Field(default_factory=list)
    identity_fields: list[str] = Field(default_factory=list)
    identity_version: str = Field(default="idv1")
    identity_migrations: dict[str, str] = Field(default_factory=dict)
    scope: dict[str, Any] = Field(default_factory=dict)
    entrypoint: str | None = None
    min_sample_count: int = Field(default=5, ge=1)
    required_schema: list[FieldContract] = Field(min_length=1)
    disqualifiers: list[str] = Field(default_factory=list)
    regression_guards: list[str] = Field(default_factory=list)


TriggerEvent = Literal["material_diff", "new_item", "threshold_crossed", "policy_change"]


def _default_triggers() -> list[TriggerEvent]:
    return ["material_diff"]


class SubscriptionEdge(BaseModel):
    """Project -> Topic Pub/Sub edge with filter, weight, and wake-up trigger."""

    topic_id: str = Field(min_length=1)
    weight: float = Field(default=1.0, gt=0.0, le=10.0)
    filter_expr: dict[str, Any] = Field(default_factory=dict)
    trigger_on: list[TriggerEvent] = Field(default_factory=_default_triggers)
    cooldown_minutes: int = Field(default=60, ge=0)


class ProjectConfig(BaseModel):
    """Consumer container stored at workspace/projects/<project_id>/project.yaml."""

    project_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    goal: str = Field(min_length=1)
    constraints: dict[str, Any] = Field(default_factory=dict)
    owner_tags: list[str] = Field(default_factory=list)


class ProjectSubscriptions(BaseModel):
    """Stored at workspace/projects/<project_id>/subscriptions.yaml."""

    project_id: str = Field(min_length=1)
    edges: list[SubscriptionEdge] = Field(min_length=1)


ExternalSignalSource = Literal[
    "webhook",
    "rss_alert",
    "email_inbound",
    "delta_world",
    "delta_cassandra",
    "manual",
]

ExternalSignalKind = Literal[
    "refresh_topic",
    "knowledge_gap",
    "voi_backfill",
    "topic_extend",
    "topic_heal",
]


class ExternalSignal(BaseModel):
    """Standardized external trigger from webhooks, DeltaWorld knowledge-gaps, or DeltaCassandra VoI."""

    signal_id: str = Field(min_length=1)
    source: ExternalSignalSource = "webhook"
    kind: ExternalSignalKind
    topic_id: str | None = None
    project_id: str | None = None
    gap_id: str | None = None
    query: str | None = None
    voi_score: float | None = Field(default=None, ge=0.0)
    target_variables: list[str] = Field(default_factory=list)
    evidence_requirements: list[str] = Field(default_factory=list)
    existing_sources: list[str] = Field(default_factory=list)
    max_cost_usd: float = Field(default=0.30, gt=0.0, le=50.0)
    priority: TicketPriority = TicketPriority.NORMAL
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


# ---------------------------------------------------------------------------
# Phase III (A10–A11): Non-linear AND/OR Goal Hypergraph & Reverse-Persona Signals
# ---------------------------------------------------------------------------


GoalNodeKind = Literal["start", "milestone", "method", "gate", "terminal"]
GoalElementStatus = Literal["active", "blocked", "unverified_precedent", "achieved"]


class GoalNode(BaseModel):
    """A discrete milestone, state, gate, or method node in a project's non-linear GoalGraph."""

    node_id: str = Field(min_length=1, pattern=r"^[a-z0-9_]+$")
    label: str = Field(min_length=1)
    kind: GoalNodeKind = "milestone"
    status: GoalElementStatus = "active"
    description: str = ""
    evidence_class: EvidenceClass = "official_rule"
    monitoring_topic_ids: list[str] = Field(default_factory=list)
    persona_queries: list[str] = Field(default_factory=list)
    empirical_support_count: int = Field(default=0, ge=0)


class TransitionRule(BaseModel):
    """AND/OR hyperedge connecting prerequisite nodes to a target milestone node.

    - logic='OR': ANY prerequisite node in `prerequisite_node_ids` suffices to reach `target_node_id`
      (e.g., B1 / B2 / B3 -> C1).
    - logic='AND': ALL prerequisite nodes in `prerequisite_node_ids` must hold simultaneously
      (e.g., C1 AND C2 -> D).
    """

    rule_id: str = Field(min_length=1)
    target_node_id: str = Field(min_length=1)
    prerequisite_node_ids: list[str] = Field(min_length=1)
    logic: Literal["AND", "OR"] = "OR"
    method_label: str = ""
    tradeoffs: str = ""
    status: GoalElementStatus = "active"
    evidence_class: EvidenceClass = "official_rule"
    monitoring_topic_ids: list[str] = Field(default_factory=list)
    verification_queries: list[str] = Field(default_factory=list)
    empirical_support_count: int = Field(default=0, ge=0)


class BackwardConstraint(BaseModel):
    """Constraint propagated backward from a downstream gate (e.g. D) to earlier stages (e.g. B/C)."""

    constraint_id: str = Field(min_length=1)
    origin_node_id: str = Field(min_length=1)
    constrained_node_ids: list[str] = Field(default_factory=list)
    condition: str = Field(min_length=1)
    severity: Literal["hard_blocker", "high_leverage", "advisory"] = "hard_blocker"
    detection_field: str | None = None
    monitoring_topic_ids: list[str] = Field(default_factory=list)


class GoalGraph(BaseModel):
    """Autonomous non-linear AND/OR milestone DAG stored at workspace/projects/<project_id>/goal_graph.yaml."""

    project_id: str = Field(min_length=1)
    goal_summary: str = Field(min_length=1)
    start_node_id: str = Field(min_length=1)
    terminal_node_id: str = Field(min_length=1)
    nodes: list[GoalNode] = Field(min_length=2)
    transitions: list[TransitionRule] = Field(default_factory=list)
    backward_constraints: list[BackwardConstraint] = Field(default_factory=list)
    version: str = Field(default="gg-v1")


class AchieverPersonaSignal(BaseModel):
    """Epistemically isolated empirical precedent mined from people who achieved a downstream stage."""

    signal_id: str = Field(min_length=1)
    target_stage_id: str = Field(min_length=1)
    method_node_id: str | None = None
    observed_path: list[str] = Field(default_factory=list)
    platform: str = Field(min_length=1)
    author_id: str = Field(min_length=1)
    author_handle: str | None = None
    evidence_url: str = Field(min_length=1)
    title: str = ""
    excerpt: str = ""
    persona_attributes: dict[str, Any] = Field(default_factory=dict)
    observed_thresholds: list[str] = Field(default_factory=list)
    tacit_traps: list[str] = Field(default_factory=list)
    discovered_alternative_hint: str | None = None
    published_time: TemporalAnchor | None = None
    freshness_weight: float = Field(default=1.0, ge=0.0, le=1.0)
    evidence_class: Literal["empirical_precedent"] = "empirical_precedent"
    tier: Literal["T2", "unknown"] = "T2"


# ---------------------------------------------------------------------------
# Phase IV (A12): Stage-0 High-VoI Intake Clarification Gate
# ---------------------------------------------------------------------------


class ClarificationQuestion(BaseModel):
    """A single high-Value-of-Information question whose answer prunes or reshapes GoalGraph branches."""

    slot_key: str = Field(min_length=1, pattern=r"^[a-z0-9_]+$")
    question: str = Field(min_length=1)
    why_it_matters: str = Field(min_length=1)
    impacted_dimensions: list[str] = Field(default_factory=list)
    suggested_options: list[str] = Field(default_factory=list)
    default_assumption: str = Field(min_length=1)
    priority: Literal["critical", "high", "optional"] = "high"


class ClarificationPlan(BaseModel):
    """Result of Stage-0 ambiguity triage before launching expensive Stage 1-3 onboarding."""

    original_goal: str = Field(min_length=1)
    is_sufficient: bool = False
    ambiguity_summary: str = ""
    known_facts: dict[str, Any] = Field(default_factory=dict)
    questions: list[ClarificationQuestion] = Field(default_factory=list, max_length=5)


class ClarifiedGoalBrief(BaseModel):
    """Structured goal brief combining original goal, user-supplied answers, and explicit fallback assumptions."""

    original_goal: str = Field(min_length=1)
    answered_slots: dict[str, str] = Field(default_factory=dict)
    explicit_assumptions: dict[str, str] = Field(default_factory=dict)
    enriched_goal_text: str = Field(min_length=1)
