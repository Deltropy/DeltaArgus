"""ArgusBench: dual-denominator anti-gaming offline evaluation harness (ported from AIHOT SelectBench)."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from argus.contracts import RunReceiptEvent, SnapshotEvent
from argus.fast_loop.runner import load_topic_config
from argus.sandbox.ast_guard import validate_fetcher_ast
from argus.sandbox.verifier import verify_records_against_topic
from argus.storage.artifacts import ArtifactStore
from argus.storage.history import build_item_timelines, load_topic_events
from argus.storage.streams import load_latest_payloads

GoldDecision = Literal["accept", "reject", "either"]
PredictedDecision = Literal["accept", "reject"] | None


class BenchGoldCase(BaseModel):
    case_id: str = Field(min_length=1)
    split: Literal["development", "holdout"] = "development"
    stratum: str | None = None
    gold: GoldDecision
    input_data: dict[str, object] = Field(default_factory=dict)


@dataclass(frozen=True)
class BenchEvalRow:
    case_id: str
    gold: GoldDecision
    predicted: PredictedDecision
    stratum: str | None = None


@dataclass(frozen=True)
class DualDenominatorMetrics:
    total: int
    decisive_gold: int
    answered: int
    either_count: int
    decisive_errors: int
    either_errors: int
    tp: int
    fp: int
    fn: int
    tn: int
    coverage: float
    accuracy: float
    complete_accuracy: float
    precision: float
    recall: float
    f1: float


def parse_gold_jsonl(text: str) -> list[BenchGoldCase]:
    cases: list[BenchGoldCase] = []
    seen: set[str] = set()
    for lineno, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line:
            continue
        case = BenchGoldCase.model_validate(json.loads(line))
        if case.case_id in seen:
            raise ValueError(f"Line {lineno}: duplicate case_id '{case.case_id}'")
        seen.add(case.case_id)
        cases.append(case)
    return cases


def compute_dual_denominator_metrics(rows: Sequence[BenchEvalRow]) -> DualDenominatorMetrics:
    """Compute valid-output accuracy AND complete_accuracy so failures cannot be hidden."""
    decisive = [r for r in rows if r.gold != "either"]
    either_rows = [r for r in rows if r.gold == "either"]
    either_errors = sum(1 for r in either_rows if r.predicted is None)

    tp = fp = fn = tn = 0
    answered = 0
    for r in decisive:
        if r.predicted is None:
            continue
        answered += 1
        if r.gold == "accept" and r.predicted == "accept":
            tp += 1
        elif r.gold == "reject" and r.predicted == "accept":
            fp += 1
        elif r.gold == "accept" and r.predicted == "reject":
            fn += 1
        else:
            tn += 1

    decisive_total = len(decisive)
    decisive_errors = decisive_total - answered
    coverage = round(answered / decisive_total, 4) if decisive_total > 0 else 0.0
    accuracy = round((tp + tn) / answered, 4) if answered > 0 else 0.0
    complete_accuracy = round((tp + tn) / decisive_total, 4) if decisive_total > 0 else 0.0
    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0.0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0.0
    f1 = round((2 * precision * recall) / (precision + recall), 4) if (precision + recall) > 0 else 0.0

    return DualDenominatorMetrics(
        total=len(rows),
        decisive_gold=decisive_total,
        answered=answered,
        either_count=len(either_rows),
        decisive_errors=decisive_errors,
        either_errors=either_errors,
        tp=tp,
        fp=fp,
        fn=fn,
        tn=tn,
        coverage=coverage,
        accuracy=accuracy,
        complete_accuracy=complete_accuracy,
        precision=precision,
        recall=recall,
        f1=f1,
    )


def assert_consistent_multi_model_gold(runs_by_model: Mapping[str, Sequence[BenchEvalRow]]) -> None:
    """Reject side-by-side model comparisons if gold annotations disagree on any case_id."""
    gold_map: dict[str, GoldDecision] = {}
    for model, rows in runs_by_model.items():
        seen_local: set[str] = set()
        for row in rows:
            if row.case_id in seen_local:
                raise ValueError(f"{model}: duplicate case_id '{row.case_id}'")
            seen_local.add(row.case_id)
            prev = gold_map.get(row.case_id)
            if prev is not None and prev != row.gold:
                raise ValueError(f"{model}: conflicting gold for '{row.case_id}' ({row.gold} vs {prev})")
            gold_map[row.case_id] = row.gold


@dataclass(frozen=True)
class TopicBenchAudit:
    topic_id: str
    region: str
    role: str
    active_tier: str
    ast_ok: bool
    stream_records: int
    passed: bool
    required_fill_rate: float
    violations: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class TemporalHistoryAudit:
    """A9 offline audit of per-Topic temporal anchor coverage, version-chain integrity, and conflicts."""

    topic_id: str
    total_events: int
    unique_items: int
    multi_revision_items: int
    broken_chains: int
    version_chain_integrity: float
    temporal_anchor_coverage: float
    conflict_count: int


def audit_topic_history(streams_root: Path, topic_id: str) -> TemporalHistoryAudit:
    """Audit a Topic's immutable JSONL stream for version-chain integrity, temporal anchors, and conflicts."""
    events, conflicts = load_topic_events(streams_root, topic_id)
    timelines, _ = build_item_timelines(events)
    unique_items = len(timelines)
    multi_rev = sum(1 for tl in timelines.values() if tl.revision_count >= 2)
    broken = sum(1 for tl in timelines.values() if not tl.chain_intact)
    integrity = round((unique_items - broken) / unique_items, 4) if unique_items > 0 else 1.0

    anchored = 0
    for ev in events:
        if any(
            a is not None and a.normalized_iso is not None
            for a in (ev.published_time, ev.effective_time, ev.expires_time)
        ) or ev.published_at is not None:
            anchored += 1
    coverage = round(anchored / len(events), 4) if events else 0.0

    return TemporalHistoryAudit(
        topic_id=topic_id,
        total_events=len(events),
        unique_items=unique_items,
        multi_revision_items=multi_rev,
        broken_chains=broken,
        version_chain_integrity=integrity,
        temporal_anchor_coverage=coverage,
        conflict_count=len(conflicts),
    )


@dataclass(frozen=True)
class WorkspaceBenchReport:
    metrics: DualDenominatorMetrics
    by_region: dict[str, DualDenominatorMetrics]
    topics: list[TopicBenchAudit]
    temporal_audits: list[TemporalHistoryAudit] = field(default_factory=list)


def evaluate_workspace_streams(
    workspace_root: Path,
    streams_root: Path,
) -> WorkspaceBenchReport:
    """Offline zero-cost ArgusBench audit of all active Topics and their persisted JSONL streams."""
    topics_dir = workspace_root / "topics"
    audits: list[TopicBenchAudit] = []
    temporal_audits: list[TemporalHistoryAudit] = []
    rows: list[BenchEvalRow] = []
    rows_by_region: dict[str, list[BenchEvalRow]] = {}

    if topics_dir.exists():
        for p in sorted(topics_dir.glob("*/topic.yaml")):
            cfg = load_topic_config(workspace_root, p.parent.name)
            if cfg.status != "active" or not cfg.entrypoint:
                continue
            region = str(cfg.scope.get("region") or "global")
            fetcher_path = p.parent / cfg.entrypoint
            ast_res = (
                validate_fetcher_ast(fetcher_path.read_text(encoding="utf-8"))
                if fetcher_path.exists()
                else None
            )
            ast_ok = bool(ast_res and ast_res.ok)
            payloads = load_latest_payloads(streams_root, cfg.topic_id, limit=200)
            if not payloads:
                pred: PredictedDecision = None
                audits.append(
                    TopicBenchAudit(
                        topic_id=cfg.topic_id,
                        region=region,
                        role=cfg.role,
                        active_tier=cfg.active_tier.value,
                        ast_ok=ast_ok,
                        stream_records=0,
                        passed=False,
                        required_fill_rate=0.0,
                        violations=["no persisted JSONL stream records yet"],
                    )
                )
            else:
                ver = verify_records_against_topic(payloads, cfg)
                ok = ast_ok and ver.passed
                pred = "accept" if ok else "reject"
                viols = list(ver.violations)
                if ast_res and not ast_res.ok:
                    viols.extend(ast_res.violations)
                audits.append(
                    TopicBenchAudit(
                        topic_id=cfg.topic_id,
                        region=region,
                        role=cfg.role,
                        active_tier=cfg.active_tier.value,
                        ast_ok=ast_ok,
                        stream_records=len(payloads),
                        passed=ok,
                        required_fill_rate=ver.required_fill_rate,
                        violations=viols,
                    )
                )
            row = BenchEvalRow(case_id=cfg.topic_id, gold="accept", predicted=pred, stratum=region)
            rows.append(row)
            rows_by_region.setdefault(region, []).append(row)
            temporal_audits.append(audit_topic_history(streams_root, cfg.topic_id))

    return WorkspaceBenchReport(
        metrics=compute_dual_denominator_metrics(rows),
        by_region={reg: compute_dual_denominator_metrics(rlist) for reg, rlist in sorted(rows_by_region.items())},
        topics=audits,
        temporal_audits=temporal_audits,
    )


@dataclass(frozen=True)
class DeliveryGoldItem:
    """Gold benchmark expectation for a single record in ArgusBench delivery/provenance evaluation."""

    expected_id: str
    expected_item_key: str
    verify_field: str | None = None
    expected_value: Any | None = None


@dataclass(frozen=True)
class DeliveryAuditMetrics:
    """Full-denominator delivery, artifact-locatability, false-merge, and silent-loss metrics."""

    total_expected: int
    delivered_count: int
    complete_delivery_rate: float
    artifact_checked_count: int
    artifact_locatable_count: int
    artifact_locatable_rate: float
    false_merge_count: int
    silent_loss_count: int


async def evaluate_delivery_audit(
    expected_items: Sequence[DeliveryGoldItem],
    events: Sequence[SnapshotEvent],
    *,
    run_receipts: Sequence[RunReceiptEvent] = (),
    artifact_store: ArtifactStore | None = None,
    consumer_scopes: Collection[str] = ("public", "internal"),
) -> DeliveryAuditMetrics:
    """Evaluate complete delivery rate, artifact locatability, false merges, and silent losses."""
    total = len(expected_items)
    if total == 0:
        return DeliveryAuditMetrics(0, 0, 0.0, 0, 0, 0.0, 0, 0)

    by_key: dict[str, SnapshotEvent] = {}
    for ev in events:
        k = ev.item_key or ev.event_id
        prev = by_key.get(k)
        if prev is None or (ev.revision, ev.sequence_no or 0) >= (prev.revision, prev.sequence_no or 0):
            by_key[k] = ev

    explicit_failure_receipt = any(
        r.observation_status in ("fetch_failed", "dead_page_404") for r in run_receipts
    )

    delivered = 0
    artifact_checked = 0
    artifact_locatable = 0
    silent_losses = 0

    seen_expected_keys: dict[str, int] = {}
    for item in expected_items:
        seen_expected_keys[item.expected_item_key] = seen_expected_keys.get(item.expected_item_key, 0) + 1
        matched_ev = by_key.get(item.expected_item_key)
        if matched_ev is None:
            if not explicit_failure_receipt:
                silent_losses += 1
            continue
        delivered += 1
        if item.verify_field:
            artifact_checked += 1
            if artifact_store is not None:
                loc = await artifact_store.locate_field_in_artifact(
                    matched_ev,
                    item.verify_field,
                    consumer_scopes=consumer_scopes,
                )
                if loc.verified:
                    artifact_locatable += 1
            elif (
                matched_ev.artifact_ref is not None
                and matched_ev.artifact_ref.verifiable
                and any(
                    p.field_name == item.verify_field and p.source_layer == "raw_artifact"
                    for p in matched_ev.field_provenance
                )
            ):
                artifact_locatable += 1

    # False merges: multiple distinct expected_ids collapsed onto the same item_key.
    false_merges = sum(count - 1 for count in seen_expected_keys.values() if count > 1)
    # Also detect when delivered events have fewer unique keys than distinct expected items sharing a URL.
    if len(by_key) < len({i.expected_id for i in expected_items}) and false_merges == 0:
        # Check if multiple expected items matched the same single event via payload collision.
        key_hits = [by_key.get(i.expected_item_key) for i in expected_items if i.expected_item_key in by_key]
        unique_event_ids = {ev.event_id for ev in key_hits if ev is not None}
        if len(key_hits) > len(unique_event_ids):
            false_merges += len(key_hits) - len(unique_event_ids)

    return DeliveryAuditMetrics(
        total_expected=total,
        delivered_count=delivered,
        complete_delivery_rate=round(delivered / total, 4),
        artifact_checked_count=artifact_checked,
        artifact_locatable_count=artifact_locatable,
        artifact_locatable_rate=(
            round(artifact_locatable / artifact_checked, 4) if artifact_checked > 0 else 0.0
        ),
        false_merge_count=false_merges,
        silent_loss_count=silent_losses,
    )
