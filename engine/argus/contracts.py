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
    kind: Literal["project_architect", "fast_loop_monitor", "memory_curator", "decision_system"]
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


class SourceWeightMeta(BaseModel):
    """Domain-agnostic trust & freshness metadata forwarded to downstream retrieval/ranking."""

    source_id: str = Field(min_length=1)
    tier: Literal["T1", "T1_5", "T2"] = "T2"
    owner_entity_id: str | None = None
    update_cadence_hint: str | None = None
    consecutive_failures: int = Field(default=0, ge=0)
    domain_tags: list[str] = Field(default_factory=list)


class CadenceMeta(BaseModel):
    """Sampling regularity metadata gating downstream time-series/spectral algorithms."""

    regularity: Literal["regular_interval", "irregular_event"] = "irregular_event"
    expected_interval_sec: int | None = Field(default=None, ge=1)


class SnapshotEvent(BaseModel):
    """Immutable append-only record written to data/streams/<topic_id>/YYYY-MM.jsonl."""

    event_id: str = Field(min_length=1)
    topic_id: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    url: str = Field(min_length=1)
    canonical_hash: str = Field(min_length=16)
    fetched_at: datetime
    published_at: datetime | None = None
    backfill_reason: Literal["first-import", "stale-on-discovery", "manual-backfill"] | None = None
    active_tier: AcquisitionTier
    line_diff: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    claims: list[AtomicClaim] = Field(default_factory=list)
    source_meta: SourceWeightMeta
    cadence_meta: CadenceMeta = Field(default_factory=CadenceMeta)


class FieldContract(BaseModel):
    """Protected schema field definition locked against silent relaxation by agents."""

    name: str = Field(min_length=1)
    type: Literal["string", "number", "integer", "boolean", "date", "url", "array", "object"]
    required: bool = True
    min_fill_rate: float = Field(default=0.90, ge=0.0, le=1.0)
    pattern: str | None = None


TopicRole = Literal["upstream_registry", "entity_enrichment", "policy_monitor", "listing_feed"]


class TopicConfig(BaseModel):
    """Declarative producer definition stored at workspace/topics/<topic_id>/topic.yaml."""

    topic_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    version: str = Field(default="v0.1")
    status: Literal["draft", "active", "paused", "healing"] = "draft"
    role: TopicRole = "listing_feed"
    active_tier: AcquisitionTier = AcquisitionTier.L0A
    downgrade_feasible: bool | None = None
    schedule_cron: str = Field(min_length=1)
    upstream_topic_id: str | None = None
    join_keys: list[str] = Field(default_factory=list)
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
