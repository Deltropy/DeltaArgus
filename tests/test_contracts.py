"""Contract and workspace YAML integrity tests."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from argus.contracts import (
    AcquisitionTier,
    HumanActionReason,
    HumanActionRequest,
    ProjectConfig,
    ProjectSubscriptions,
    TicketEnvelope,
    TicketMetrics,
    TicketOutcome,
    TicketPhase,
    TicketReceipt,
    TicketRequester,
    TicketType,
    TopicConfig,
)

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"


def test_all_workspace_topics_valid() -> None:
    topic_files = sorted((WORKSPACE / "topics").glob("*/topic.yaml"))
    assert len(topic_files) >= 2
    topic_ids: set[str] = set()
    for path in topic_files:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        cfg = TopicConfig.model_validate(raw)
        assert cfg.topic_id == path.parent.name
        topic_ids.add(cfg.topic_id)
    assert {"de_ba_jobs", "de_daad_masters"}.issubset(topic_ids)


def test_all_workspace_projects_and_subscriptions_reference_known_topics() -> None:
    known_topics = {p.parent.name for p in (WORKSPACE / "topics").glob("*/topic.yaml")}
    project_dirs = sorted(p for p in (WORKSPACE / "projects").iterdir() if p.is_dir())
    assert len(project_dirs) >= 2

    for proj_dir in project_dirs:
        proj = ProjectConfig.model_validate(
            yaml.safe_load((proj_dir / "project.yaml").read_text(encoding="utf-8"))
        )
        subs = ProjectSubscriptions.model_validate(
            yaml.safe_load((proj_dir / "subscriptions.yaml").read_text(encoding="utf-8"))
        )
        assert proj.project_id == proj_dir.name
        assert subs.project_id == proj.project_id
        for edge in subs.edges:
            assert edge.topic_id in known_topics, f"Unknown topic {edge.topic_id} in {proj.project_id}"


def test_ticket_receipt_requires_human_action_when_suspended() -> None:
    metrics = TicketMetrics(steps_used=3, cost_usd=0.05, sample_count=0, required_fill_rate=0.0)
    with pytest.raises(ValidationError):
        TicketReceipt(
            ticket_id="tkt_01",
            topic_id="de_daad_masters",
            outcome=TicketOutcome.SUSPENDED_NEEDS_HUMAN,
            metrics=metrics,
        )

    receipt = TicketReceipt(
        ticket_id="tkt_01",
        topic_id="de_daad_masters",
        outcome=TicketOutcome.SUSPENDED_NEEDS_HUMAN,
        active_tier=AcquisitionTier.L3,
        metrics=metrics,
        human_action_required=HumanActionRequest(
            reason=HumanActionReason.CAPTCHA_OR_LOGIN,
            message="Complete SSO login once in local Chrome profile.",
            resume_checkpoint=TicketPhase.PROBE,
        ),
    )
    assert receipt.human_action_required is not None


def test_ticket_envelope_roundtrip() -> None:
    env = TicketEnvelope(
        ticket_id="tkt_20261220_daad_01",
        type=TicketType.TOPIC_CREATE,
        topic_id="de_daad_masters",
        idempotency_key="sha256:abc123",
        requester=TicketRequester(kind="project_architect", ref_id="de_migration_master"),
        created_at=datetime.now(UTC),
    )
    assert TicketEnvelope.model_validate_json(env.model_dump_json()) == env
