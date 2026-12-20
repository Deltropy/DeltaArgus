"""ArgusBench: dual-denominator anti-gaming offline evaluation harness (ported from AIHOT SelectBench)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, Field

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
