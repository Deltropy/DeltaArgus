"""Temporal version-chain history, point-in-time (as-of) time travel, and structured field-level diffing."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

from argus.contracts import SnapshotEvent, TemporalAnchor
from argus.fast_loop.diff import compute_line_diff, temporal_anchor_to_datetime
from argus.storage.stream_reader import (
    EventConflictAlarm,
    read_partition_with_recovery,
    replay_current_state,
)

TimeAxis = Literal["fetched_at", "published_at", "effective_at"]


@dataclass(frozen=True)
class VersionRecordSummary:
    event_id: str
    item_key: str
    revision: int
    previous_event_id: str | None
    fetched_at: str
    published_at: str | None
    published_time: dict[str, Any] | None
    effective_time: dict[str, Any] | None
    expires_time: dict[str, Any] | None
    fetcher_version: str | None
    contract_version: str | None
    canonical_hash: str
    observation_status: str
    artifact_digest: str | None
    line_diff: str | None
    payload: dict[str, Any]


@dataclass(frozen=True)
class FieldDiffEntry:
    field_name: str
    kind: Literal["added", "removed", "changed", "state_changed"]
    old_value: Any
    new_value: Any
    old_state: str | None = None
    new_state: str | None = None


@dataclass(frozen=True)
class VersionComparison:
    item_key: str
    from_revision: int
    to_revision: int
    from_event_id: str
    to_event_id: str
    from_fetched_at: str
    to_fetched_at: str
    elapsed_seconds: float
    same_content: bool
    field_diffs: list[FieldDiffEntry] = field(default_factory=list)
    line_diff: str = ""
    from_artifact_digest: str | None = None
    to_artifact_digest: str | None = None


@dataclass(frozen=True)
class ItemTimeline:
    item_key: str
    latest_revision: int
    revision_count: int
    first_seen_at: str
    last_changed_at: str
    versions: list[VersionRecordSummary] = field(default_factory=list)
    chain_intact: bool = True
    chain_issues: list[str] = field(default_factory=list)


def _anchor_dict(anchor: TemporalAnchor | None) -> dict[str, Any] | None:
    return anchor.model_dump(mode="json") if anchor is not None else None


def _summarize_event(ev: SnapshotEvent, canonical_key: str) -> VersionRecordSummary:
    return VersionRecordSummary(
        event_id=ev.event_id,
        item_key=canonical_key,
        revision=ev.revision,
        previous_event_id=ev.previous_event_id,
        fetched_at=ev.fetched_at.isoformat(),
        published_at=ev.published_at.isoformat() if ev.published_at else None,
        published_time=_anchor_dict(ev.published_time),
        effective_time=_anchor_dict(ev.effective_time),
        expires_time=_anchor_dict(ev.expires_time),
        fetcher_version=ev.fetcher_version,
        contract_version=ev.contract_version,
        canonical_hash=ev.canonical_hash,
        observation_status=ev.observation_status,
        artifact_digest=ev.artifact_ref.digest_value if ev.artifact_ref else None,
        line_diff=ev.line_diff,
        payload=dict(ev.payload),
    )


def load_topic_events(
    streams_root: Path,
    topic_id: str,
) -> tuple[list[SnapshotEvent], list[EventConflictAlarm]]:
    """Load all deduplicated V1/V2 SnapshotEvents for a Topic across monthly JSONL partitions."""
    topic_dir = streams_root / topic_id
    if not topic_dir.exists():
        return [], []

    seen_hashes: dict[str, str] = {}
    events: list[SnapshotEvent] = []
    conflicts: list[EventConflictAlarm] = []
    for part in sorted(topic_dir.glob("*.jsonl")):
        res = read_partition_with_recovery(part, seen_event_hashes=seen_hashes)
        events.extend(res.events)
        conflicts.extend(res.conflicts)
    return events, conflicts


def parse_as_of_timestamp(raw: str) -> datetime:
    """Parse ISO-8601 date or timestamp into UTC datetime (date-only expands to inclusive end-of-day UTC)."""
    text = raw.strip()
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        d = date.fromisoformat(text)
        return datetime(d.year, d.month, d.day, 23, 59, 59, 999999, tzinfo=UTC)
    dt = datetime.fromisoformat(text)
    return dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def _event_axis_datetime(ev: SnapshotEvent, axis: TimeAxis) -> datetime | None:
    if axis == "fetched_at":
        return ev.fetched_at.astimezone(UTC) if ev.fetched_at.tzinfo else ev.fetched_at.replace(tzinfo=UTC)
    if axis == "published_at":
        if ev.published_at is not None:
            return ev.published_at.astimezone(UTC) if ev.published_at.tzinfo else ev.published_at.replace(tzinfo=UTC)
        return temporal_anchor_to_datetime(ev.published_time)
    if axis == "effective_at":
        return temporal_anchor_to_datetime(ev.effective_time)
    return None


def snapshot_as_of(
    events: Sequence[SnapshotEvent],
    as_of: datetime,
    *,
    time_axis: TimeAxis = "fetched_at",
) -> tuple[dict[str, SnapshotEvent], list[EventConflictAlarm]]:
    """Reconstruct the exact knowledge snapshot as of `as_of` along the chosen time axis."""
    cutoff = as_of.astimezone(UTC) if as_of.tzinfo else as_of.replace(tzinfo=UTC)
    aliases = _build_canonical_key_resolver(events)
    eligible: list[SnapshotEvent] = []
    for ev in events:
        dt = _event_axis_datetime(ev, time_axis)
        if dt is not None and dt <= cutoff:
            eligible.append(ev)
    raw_state, conflicts = replay_current_state(eligible)
    canonical_state: dict[str, SnapshotEvent] = {}
    for ev in raw_state.values():
        ckey = _resolve_canonical_key(ev, aliases)
        prev = canonical_state.get(ckey)
        if prev is None or (ev.revision, ev.sequence_no or 0, ev.fetched_at) > (
            prev.revision,
            prev.sequence_no or 0,
            prev.fetched_at,
        ):
            canonical_state[ckey] = ev
    return canonical_state, conflicts


def _build_canonical_key_resolver(events: Sequence[SnapshotEvent]) -> dict[str, str]:
    aliases: dict[str, str] = {}
    for ev in events:
        if ev.item_key and ev.migrated_from_item_key:
            aliases[ev.migrated_from_item_key] = ev.item_key
    return aliases


def _resolve_canonical_key(ev: SnapshotEvent, aliases: dict[str, str]) -> str:
    if ev.identity_kind == "provisional":
        return ev.item_key or f"provisional:{ev.event_id}"
    key = ev.item_key or ev.event_id
    visited: set[str] = set()
    while key in aliases and key not in visited:
        visited.add(key)
        key = aliases[key]
    return key


def build_item_timelines(
    events: Sequence[SnapshotEvent],
) -> tuple[dict[str, ItemTimeline], dict[str, list[SnapshotEvent]]]:
    """Group deduplicated events by canonical item_key and validate per-item revision chain integrity."""
    seen_ids: set[str] = set()
    unique: list[SnapshotEvent] = []
    for ev in events:
        if ev.event_id in seen_ids:
            continue
        seen_ids.add(ev.event_id)
        unique.append(ev)

    aliases = _build_canonical_key_resolver(unique)
    grouped: dict[str, list[SnapshotEvent]] = {}
    for ev in unique:
        ckey = _resolve_canonical_key(ev, aliases)
        grouped.setdefault(ckey, []).append(ev)

    timelines: dict[str, ItemTimeline] = {}
    ordered_events_by_key: dict[str, list[SnapshotEvent]] = {}
    for ckey, evs in sorted(grouped.items()):
        ordered = sorted(evs, key=lambda e: (e.revision, e.sequence_no or 0, e.fetched_at))
        ordered_events_by_key[ckey] = ordered
        issues: list[str] = []
        seen_revs: set[int] = set()
        for idx, cur in enumerate(ordered):
            if cur.revision in seen_revs:
                issues.append(f"duplicate_revision:{cur.revision}")
            seen_revs.add(cur.revision)
            if idx > 0:
                prev = ordered[idx - 1]
                if cur.revision != prev.revision + 1:
                    issues.append(f"revision_gap:{prev.revision}->{cur.revision}")
                if cur.previous_event_id is not None and cur.previous_event_id != prev.event_id:
                    issues.append(
                        f"broken_previous_link:rev{cur.revision} expected {prev.event_id} got {cur.previous_event_id}"
                    )
        timelines[ckey] = ItemTimeline(
            item_key=ckey,
            latest_revision=ordered[-1].revision,
            revision_count=len(ordered),
            first_seen_at=ordered[0].fetched_at.isoformat(),
            last_changed_at=ordered[-1].fetched_at.isoformat(),
            versions=[_summarize_event(e, ckey) for e in ordered],
            chain_intact=len(issues) == 0,
            chain_issues=issues,
        )
    return timelines, ordered_events_by_key


def diff_item_versions(v_old: SnapshotEvent, v_new: SnapshotEvent) -> VersionComparison:
    """Compute structured field-level and canonical line diff between any two revisions of an item."""
    all_fields = sorted(
        set(v_old.payload.keys())
        | set(v_new.payload.keys())
        | set(v_old.field_states.keys())
        | set(v_new.field_states.keys())
    )
    diffs: list[FieldDiffEntry] = []
    for fname in all_fields:
        in_old = fname in v_old.payload
        in_new = fname in v_new.payload
        old_val = v_old.payload.get(fname)
        new_val = v_new.payload.get(fname)
        old_st = v_old.field_states[fname].state if fname in v_old.field_states else None
        new_st = v_new.field_states[fname].state if fname in v_new.field_states else None

        if not in_old and in_new:
            diffs.append(
                FieldDiffEntry(
                    field_name=fname,
                    kind="added",
                    old_value=None,
                    new_value=new_val,
                    old_state=old_st,
                    new_state=new_st,
                )
            )
        elif in_old and not in_new:
            diffs.append(
                FieldDiffEntry(
                    field_name=fname,
                    kind="removed",
                    old_value=old_val,
                    new_value=None,
                    old_state=old_st,
                    new_state=new_st,
                )
            )
        elif old_val != new_val:
            diffs.append(
                FieldDiffEntry(
                    field_name=fname,
                    kind="changed",
                    old_value=old_val,
                    new_value=new_val,
                    old_state=old_st,
                    new_state=new_st,
                )
            )
        elif old_st != new_st:
            diffs.append(
                FieldDiffEntry(
                    field_name=fname,
                    kind="state_changed",
                    old_value=old_val,
                    new_value=new_val,
                    old_state=old_st,
                    new_state=new_st,
                )
            )

    old_json = json.dumps(v_old.payload, ensure_ascii=False, sort_keys=True, indent=2)
    new_json = json.dumps(v_new.payload, ensure_ascii=False, sort_keys=True, indent=2)
    ldiff = compute_line_diff(old_json, new_json)
    t_old = v_old.fetched_at.astimezone(UTC) if v_old.fetched_at.tzinfo else v_old.fetched_at.replace(tzinfo=UTC)
    t_new = v_new.fetched_at.astimezone(UTC) if v_new.fetched_at.tzinfo else v_new.fetched_at.replace(tzinfo=UTC)
    return VersionComparison(
        item_key=v_new.item_key or v_old.item_key or v_new.event_id,
        from_revision=v_old.revision,
        to_revision=v_new.revision,
        from_event_id=v_old.event_id,
        to_event_id=v_new.event_id,
        from_fetched_at=t_old.isoformat(),
        to_fetched_at=t_new.isoformat(),
        elapsed_seconds=round((t_new - t_old).total_seconds(), 2),
        same_content=(v_old.canonical_hash == v_new.canonical_hash and not diffs),
        field_diffs=diffs,
        line_diff=ldiff,
        from_artifact_digest=v_old.artifact_ref.digest_value if v_old.artifact_ref else None,
        to_artifact_digest=v_new.artifact_ref.digest_value if v_new.artifact_ref else None,
    )


def query_topic_history(
    streams_root: Path,
    topic_id: str,
    *,
    item_key: str | None = None,
    as_of: str | None = None,
    time_axis: TimeAxis = "fetched_at",
    from_rev: int | None = None,
    to_rev: int | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Unified query helper for CLI (`argus history`) and HTTP (`GET /v1/topics/<topic_id>/history`)."""
    events, conflicts = load_topic_events(streams_root, topic_id)
    if as_of:
        cutoff = parse_as_of_timestamp(as_of)
        state, snap_conflicts = snapshot_as_of(events, cutoff, time_axis=time_axis)
        if item_key:
            state = {k: v for k, v in state.items() if k == item_key or item_key in k}
        ordered_items = sorted(state.items(), key=lambda kv: kv[1].fetched_at, reverse=True)[: max(1, limit)]
        return {
            "topic_id": topic_id,
            "mode": "as_of",
            "as_of": cutoff.isoformat(),
            "time_axis": time_axis,
            "item_count": len(state),
            "conflicts": [asdict(c) for c in (conflicts + snap_conflicts)],
            "snapshot": [asdict(_summarize_event(ev, k)) for k, ev in ordered_items],
        }

    timelines, ordered_events = build_item_timelines(events)
    if item_key:
        matched_keys = [k for k in timelines if k == item_key or item_key in k]
    else:
        matched_keys = sorted(
            timelines.keys(),
            key=lambda k: (timelines[k].last_changed_at, timelines[k].latest_revision),
            reverse=True,
        )[: max(1, limit)]

    comparison: dict[str, Any] | None = None
    if from_rev is not None and to_rev is not None:
        if len(matched_keys) == 1:
            ckey = matched_keys[0]
            by_rev = {e.revision: e for e in ordered_events.get(ckey, [])}
            if from_rev in by_rev and to_rev in by_rev:
                comparison = asdict(diff_item_versions(by_rev[from_rev], by_rev[to_rev]))
            else:
                comparison = {
                    "error": f"Requested revisions {from_rev}->{to_rev} not found for item '{ckey}'",
                    "available_revisions": sorted(by_rev.keys()),
                }
        else:
            comparison = {
                "error": (
                    f"--from-rev/--to-rev requires matching exactly 1 item_key (matched {len(matched_keys)})"
                )
            }

    return {
        "topic_id": topic_id,
        "mode": "timeline",
        "total_items": len(timelines),
        "returned_items": len(matched_keys),
        "conflicts": [asdict(c) for c in conflicts],
        "comparison": comparison,
        "timelines": [asdict(timelines[k]) for k in matched_keys],
    }
