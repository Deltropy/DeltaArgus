"""Deterministic code-level schema & value sanity verifier for Topic Engineer VERIFY phase."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any
from urllib.parse import urlsplit

from argus.contracts import FieldContract, TopicConfig

_SOFT_404_TITLE_RE = re.compile(r"^(?:404|error\s*404|page\s+not\s+found|not\s+found)\b", re.IGNORECASE)
_SOFT_404_BODY_RE = re.compile(
    r"(?:page\s+not\s+found|requested\s+(?:item|page)\s+(?:was|could)\s+not\s+(?:be\s+)?found|"
    r"we\s+can['’]t\s+find\s+the\s+page\s+you['’]re\s+looking\s+for|"
    r"you\s+are\s+using\s+an\s+unsupported\s+browser)",
    re.IGNORECASE,
)
_RAW_DICT_LEAK_RE = re.compile(r"^\s*\{['\"][^'\"]+['\"]\s*:")


def _is_soft_404_record(rec: Mapping[str, Any]) -> bool:
    title = str(rec.get("title") or "").strip()
    if title and _SOFT_404_TITLE_RE.search(title):
        return True
    summary = str(rec.get("summary") or "").strip()
    return bool(summary and _SOFT_404_BODY_RE.search(summary))


def _is_raw_dict_string(value: Any) -> bool:
    return isinstance(value, str) and bool(_RAW_DICT_LEAK_RE.match(value))


@dataclass(frozen=True)
class FieldCheckSummary:
    field_name: str
    valid_count: int
    total_count: int
    fill_rate: float
    min_required_rate: float
    passed: bool


@dataclass(frozen=True)
class VerificationReport:
    passed: bool
    sample_count: int
    min_sample_count: int
    required_fill_rate: float
    field_summaries: list[FieldCheckSummary]
    violations: list[str]


def _is_valid_value(value: Any, field: FieldContract) -> bool:
    if value is None:
        return False
    ftype = field.type
    if ftype == "string":
        if not isinstance(value, str) or not value.strip():
            return False
        if _is_raw_dict_string(value):
            return False
        return field.pattern is None or bool(re.search(field.pattern, value))
    if ftype == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if ftype == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if ftype == "boolean":
        return isinstance(value, bool)
    if ftype == "array":
        return isinstance(value, list) and len(value) > 0
    if ftype == "object":
        return isinstance(value, dict) and len(value) > 0
    if ftype == "url":
        if not isinstance(value, str) or not value.strip():
            return False
        parts = urlsplit(value.strip())
        return parts.scheme in ("http", "https") and bool(parts.hostname)
    if ftype == "date":
        if isinstance(value, (date, datetime)):
            return True
        if not isinstance(value, str) or not value.strip():
            return False
        raw = value.strip().replace("Z", "+00:00")
        try:
            datetime.fromisoformat(raw)
            return True
        except ValueError:
            try:
                date.fromisoformat(raw[:10])
                return len(raw) == 10
            except ValueError:
                return False
    return False


def compute_field_fill_rates(
    records: Sequence[Mapping[str, Any]],
    topic: TopicConfig,
) -> dict[str, float]:
    """Compute per-field valid fill rates across a sample of records (used as regression baselines)."""
    total = len(records)
    if total == 0:
        return {}
    return {
        field.name: round(
            sum(1 for rec in records if _is_valid_value(rec.get(field.name), field)) / total,
            4,
        )
        for field in topic.required_schema
    }


def verify_records_against_topic(
    records: Sequence[Mapping[str, Any]],
    topic: TopicConfig,
    *,
    baseline_fill_rates: Mapping[str, float] | None = None,
) -> VerificationReport:
    """Enforce min_sample_count, field type/value sanity, and protected min_fill_rate contracts."""
    total = len(records)
    violations: list[str] = []
    if total < topic.min_sample_count:
        violations.append(f"sample_count {total} < min_sample_count {topic.min_sample_count}")

    soft_404_count = sum(1 for rec in records if _is_soft_404_record(rec))
    if soft_404_count > 0:
        violations.append(
            f"detected {soft_404_count} soft-404/dead-page record(s) (e.g. '404' or 'Page not found'); filter dead URLs before emitting"
        )

    summaries: list[FieldCheckSummary] = []
    required_rates: list[float] = []

    for field in topic.required_schema:
        valid = sum(1 for rec in records if _is_valid_value(rec.get(field.name), field))
        if field.type == "string":
            dict_leaks = sum(1 for rec in records if _is_raw_dict_string(rec.get(field.name)))
            if dict_leaks > 0:
                violations.append(
                    f"field '{field.name}' has {dict_leaks} raw dict stringification leak(s) (e.g. \"{{'key': ...}}\"); extract nested text instead of str(dict)"
                )
        rate = (valid / total) if total > 0 else 0.0
        ok = rate >= field.min_fill_rate if field.required else True
        if field.required:
            required_rates.append(rate)
        if not ok:
            violations.append(
                f"field '{field.name}' fill_rate {rate:.3f} < required {field.min_fill_rate:.3f} ({valid}/{total})"
            )
        elif (
            not field.required
            and baseline_fill_rates is not None
            and baseline_fill_rates.get(field.name, 0.0) >= 0.50
        ):
            base_rate = baseline_fill_rates[field.name]
            floor = max(0.20, round(base_rate * 0.5, 4))
            if rate < floor:
                ok = False
                violations.append(
                    f"optional field '{field.name}' regressed from baseline {base_rate:.3f} to {rate:.3f} "
                    f"(min {floor:.3f}); preserve existing field extraction"
                )
        summaries.append(
            FieldCheckSummary(
                field_name=field.name,
                valid_count=valid,
                total_count=total,
                fill_rate=round(rate, 4),
                min_required_rate=field.min_fill_rate,
                passed=ok,
            )
        )

    avg_required_fill = (sum(required_rates) / len(required_rates)) if required_rates else 1.0
    return VerificationReport(
        passed=len(violations) == 0,
        sample_count=total,
        min_sample_count=topic.min_sample_count,
        required_fill_rate=round(avg_required_fill, 4),
        field_summaries=summaries,
        violations=violations,
    )
