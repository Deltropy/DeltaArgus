"""Domain-agnostic time-decay heat, participant deduplication, and authority ranking (ported from AIHOT)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal


@dataclass(frozen=True)
class SignalObservation:
    source_id: str
    observed_at: datetime
    source_since: datetime
    weight: float = 1.0
    source_score: float | None = None
    owner_entity_id: str | None = None
    signal_group_id: str | None = None
    community_author: str | None = None
    original_source_id: str | None = None
    reprint_of: str | None = None


@dataclass(frozen=True)
class SourceClock:
    source_id: str
    last_ok_at: datetime | None
    interval_minutes: int


@dataclass(frozen=True)
class HeatScore:
    heat: float
    prev_heat: float
    trend_pct: float | None
    participant_count: int
    uncomparable_count: int


@dataclass(frozen=True)
class EvidenceCandidate:
    item_id: str
    source_tier: Literal["T1", "T1_5", "T2", "unknown"]
    owner_entity_id: str | None
    publisher_role: Literal["organization", "person"] | None
    fact_subjects: tuple[str, ...]
    has_full_text: bool
    score: float
    published_at: datetime
    lifecycle_status: Literal["active", "degraded", "quarantined", "retired"] = "active"
    source_score: float | None = None


def participant_key_for(
    obs: SignalObservation,
    *,
    canonical_origin_fn: Any | None = None,
) -> str:
    """Collapse company channels and reprint chains into 1 actor while splitting multi-author community feeds."""
    if obs.community_author:
        return f"author:{obs.source_id}:{obs.community_author.strip().lower()}"
    if obs.original_source_id or obs.reprint_of:
        root = (obs.original_source_id or obs.reprint_of or obs.source_id).strip().lower()
        if canonical_origin_fn is not None:
            root = str(canonical_origin_fn(root)).strip().lower()
        return f"source:{root}"
    if canonical_origin_fn is not None:
        resolved = str(canonical_origin_fn(obs.source_id)).strip().lower()
        if resolved and resolved != obs.source_id.strip().lower():
            return f"source:{resolved}"
    if obs.signal_group_id:
        return f"group:{obs.signal_group_id.strip().lower()}"
    if obs.owner_entity_id:
        return f"owner:{obs.owner_entity_id.strip().lower()}"
    return f"source:{obs.source_id.strip().lower()}"


def behind_source_ids(clocks: Sequence[SourceClock], *, at: datetime, grace: bool = True) -> set[str]:
    """Identify sources whose evidence up to `at` may be incomplete (lagging > max(3*interval, 90m))."""
    behind: set[str] = set()
    for c in clocks:
        grace_min = max(c.interval_minutes * 3, 90) if grace else 0
        cutoff = at - timedelta(minutes=grace_min)
        if c.last_ok_at is None or c.last_ok_at < cutoff:
            behind.add(c.source_id)
    return behind


def compute_time_decayed_heat(
    observations: Sequence[SignalObservation],
    *,
    at: datetime,
    behind_sources: set[str] | None = None,
    window_hours: float = 48.0,
    half_life_hours: float = 24.0,
    trend_lookback_hours: float = 6.0,
    canonical_origin_fn: Any | None = None,
) -> HeatScore:
    """Compute independent-participant half-life decayed heat with clock-completeness & reprint-chain guards."""
    behind = behind_sources or set()
    prev_at = at - timedelta(hours=trend_lookback_hours)
    now_from = at - timedelta(hours=window_hours)
    prev_from = prev_at - timedelta(hours=window_hours)

    by_participant: dict[str, list[SignalObservation]] = {}
    for obs in observations:
        if prev_from < obs.observed_at <= at:
            pkey = participant_key_for(obs, canonical_origin_fn=canonical_origin_fn)
            by_participant.setdefault(pkey, []).append(obs)

    heat = 0.0
    prev_heat = 0.0
    heat_obs = 0.0
    prev_heat_obs = 0.0
    participants = 0
    uncomparable = 0

    for group in by_participant.values():
        now_items = [o for o in group if o.observed_at > now_from]
        prev_items = [o for o in group if o.observed_at <= prev_at]
        is_behind = any(o.source_id in behind for o in group)
        is_late = any(o.source_since > prev_from for o in group)
        comparable = not is_behind and not is_late

        if now_items:
            latest = max(now_items, key=lambda o: o.observed_at)
            age_h = max(0.0, (at - latest.observed_at).total_seconds() / 3600.0)
            eff_weight = latest.weight * (
                max(0.0, latest.source_score) if latest.source_score is not None else 1.0
            )
            contrib = eff_weight * (0.5 ** (age_h / half_life_hours))
            heat += contrib
            participants += 1
            if comparable:
                heat_obs += contrib

        if prev_items:
            latest_prev = max(prev_items, key=lambda o: o.observed_at)
            age_prev_h = max(0.0, (prev_at - latest_prev.observed_at).total_seconds() / 3600.0)
            eff_prev_weight = latest_prev.weight * (
                max(0.0, latest_prev.source_score) if latest_prev.source_score is not None else 1.0
            )
            contrib_prev = eff_prev_weight * (0.5 ** (age_prev_h / half_life_hours))
            prev_heat += contrib_prev
            if comparable:
                prev_heat_obs += contrib_prev

        if (now_items or prev_items) and not comparable:
            uncomparable += 1

    cur_cmp, prev_cmp = (heat_obs, prev_heat_obs) if uncomparable > 0 else (heat, prev_heat)
    trend_pct = round(((cur_cmp - prev_cmp) / prev_cmp) * 100.0, 1) if prev_cmp > 0 else None

    return HeatScore(
        heat=round(heat * 10.0, 1),
        prev_heat=round(prev_heat * 10.0, 1),
        trend_pct=trend_pct,
        participant_count=participants,
        uncomparable_count=uncomparable,
    )


def authority_rank(cand: EvidenceCandidate) -> int:
    """Separate T1 first-party tier from verified subject-matching official accounts; unknown ranks last."""
    if cand.source_tier == "T1":
        return 0
    if cand.source_tier == "unknown":
        return 4
    owner = cand.owner_entity_id.strip().lower() if cand.owner_entity_id else None
    subjects = {s.strip().lower() for s in cand.fact_subjects if s.strip()}
    if not owner or owner not in subjects:
        return 3
    if cand.publisher_role == "organization":
        return 1
    if cand.publisher_role == "person":
        return 2
    return 3


def pick_representative(candidates: Sequence[EvidenceCandidate]) -> EvidenceCandidate:
    """Rank evidence: healthy lifecycle > authority tier > active > full-text > dynamic source_score > score > earliest."""
    if not candidates:
        raise ValueError("pick_representative requires at least one candidate")

    def _lifecycle_bucket(status: str) -> int:
        if status in ("active", "degraded"):
            return 0
        if status == "quarantined":
            return 1
        return 2  # retired

    return min(
        candidates,
        key=lambda c: (
            _lifecycle_bucket(c.lifecycle_status),
            authority_rank(c),
            0 if c.lifecycle_status == "active" else 1,
            0 if c.has_full_text else 1,
            -(c.source_score if c.source_score is not None else c.score),
            -c.score,
            c.published_at.timestamp(),
            c.item_id,
        ),
    )
