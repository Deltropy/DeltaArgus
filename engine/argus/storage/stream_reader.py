"""Partition cursor recovery, tail half-line handling, bad-line quarantine, V1/V2 dual-read, and deterministic replay."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from argus.contracts import SnapshotEvent


@dataclass(frozen=True)
class EventConflictAlarm:
    """Raised/reported when the same event_id arrives with different canonical_hash content."""

    event_id: str
    existing_hash: str
    conflicting_hash: str
    byte_offset: int | None = None


@dataclass(frozen=True)
class QuarantinedLine:
    partition_path: str
    byte_offset: int
    raw_text: str
    error: str


@dataclass(frozen=True)
class PartitionReadResult:
    events: list[SnapshotEvent]
    next_byte_offset: int
    tail_incomplete: bool = False
    quarantined: list[QuarantinedLine] = field(default_factory=list)
    conflicts: list[EventConflictAlarm] = field(default_factory=list)
    missing_sequences: list[int] = field(default_factory=list)


def adapt_raw_snapshot_event(raw_obj: dict[str, Any]) -> SnapshotEvent:
    """Dual-read V1/V2 adapter: V1 events without schema_version use legacy adapter and never guess predecessors."""
    normalized = dict(raw_obj)
    if "schema_version" not in normalized:
        normalized["schema_version"] = "v1"
        normalized.setdefault("previous_event_id", None)
        normalized.setdefault("revision", 1)
    return SnapshotEvent.model_validate(normalized)


def read_partition_with_recovery(
    stream_path: Path,
    *,
    byte_offset: int = 0,
    quarantine_dir: Path | None = None,
    seen_event_hashes: dict[str, str] | None = None,
) -> PartitionReadResult:
    """Read a JSONL partition from `byte_offset` with half-line safety, bad-line quarantine, and gap detection."""
    if not stream_path.exists():
        return PartitionReadResult(events=[], next_byte_offset=byte_offset)

    raw_bytes = stream_path.read_bytes()
    if byte_offset >= len(raw_bytes):
        return PartitionReadResult(events=[], next_byte_offset=len(raw_bytes))

    slice_bytes = raw_bytes[byte_offset:]
    events: list[SnapshotEvent] = []
    quarantined: list[QuarantinedLine] = []
    conflicts: list[EventConflictAlarm] = []
    seen = seen_event_hashes if seen_event_hashes is not None else {}
    sequences: set[int] = set()

    cursor = 0
    total = len(slice_bytes)
    tail_incomplete = False

    while cursor < total:
        nl = slice_bytes.find(b"\n", cursor)
        has_newline = nl != -1
        line_end = nl + 1 if has_newline else total
        line_bytes = slice_bytes[cursor : (nl if has_newline else total)]
        abs_offset = byte_offset + cursor
        line_text = line_bytes.decode("utf-8", errors="replace")

        if not line_text.strip():
            cursor = line_end
            continue

        try:
            obj = json.loads(line_text)
            if not isinstance(obj, dict):
                raise TypeError("JSONL line must decode to a JSON object")
            event = adapt_raw_snapshot_event(obj)
        except (TypeError, ValueError, ValidationError) as exc:
            # Incomplete trailing line without terminating newline -> pause cursor before it for next read!
            if not has_newline:
                tail_incomplete = True
                break
            q_item = QuarantinedLine(
                partition_path=str(stream_path),
                byte_offset=abs_offset,
                raw_text=line_text[:2000],
                error=str(exc)[:300],
            )
            quarantined.append(q_item)
            if quarantine_dir is not None:
                quarantine_dir.mkdir(parents=True, exist_ok=True)
                q_file = quarantine_dir / f"{stream_path.stem}.bad.jsonl"
                with q_file.open("a", encoding="utf-8") as qfh:
                    qfh.write(
                        json.dumps(
                            {
                                "partition": str(stream_path),
                                "byte_offset": abs_offset,
                                "error": q_item.error,
                                "raw": q_item.raw_text,
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
            cursor = line_end
            continue

        prev_hash = seen.get(event.event_id)
        if prev_hash is not None and prev_hash != event.canonical_hash:
            conflicts.append(
                EventConflictAlarm(
                    event_id=event.event_id,
                    existing_hash=prev_hash,
                    conflicting_hash=event.canonical_hash,
                    byte_offset=abs_offset,
                )
            )
        else:
            seen[event.event_id] = event.canonical_hash
            events.append(event)
            if event.sequence_no is not None:
                sequences.add(event.sequence_no)

        cursor = line_end

    missing_sequences: list[int] = []
    if sequences:
        max_seq = max(sequences)
        missing_sequences = [s for s in range(1, max_seq + 1) if s not in sequences]

    return PartitionReadResult(
        events=events,
        next_byte_offset=byte_offset + cursor,
        tail_incomplete=tail_incomplete,
        quarantined=quarantined,
        conflicts=conflicts,
        missing_sequences=missing_sequences,
    )


def replay_current_state(
    events: Sequence[SnapshotEvent],
) -> tuple[dict[str, SnapshotEvent], list[EventConflictAlarm]]:
    """Deterministically reconstruct current state per record key from duplicate / out-of-order streams.

    - Same event_id + same canonical_hash -> idempotently deduplicated.
    - Same event_id + different canonical_hash -> recorded as an EventConflictAlarm and rejected.
    - Stable keys resolve strictly by highest `(revision, sequence_no, fetched_at)` along the revision chain.
    - Provisional records never overwrite prior records.
    """
    seen_hashes: dict[str, str] = {}
    unique_events: list[SnapshotEvent] = []
    conflicts: list[EventConflictAlarm] = []

    for ev in events:
        prev_hash = seen_hashes.get(ev.event_id)
        if prev_hash is not None:
            if prev_hash != ev.canonical_hash:
                conflicts.append(
                    EventConflictAlarm(
                        event_id=ev.event_id,
                        existing_hash=prev_hash,
                        conflicting_hash=ev.canonical_hash,
                    )
                )
            continue
        seen_hashes[ev.event_id] = ev.canonical_hash
        unique_events.append(ev)

    # Track migration aliases so older keys resolve cleanly onto migrated keys.
    alias_to_canonical: dict[str, str] = {}
    for ev in unique_events:
        if ev.item_key and ev.migrated_from_item_key:
            alias_to_canonical[ev.migrated_from_item_key] = ev.item_key

    def _resolve_key(ev: SnapshotEvent) -> str:
        if ev.identity_kind == "provisional":
            return ev.item_key or f"provisional:{ev.event_id}"
        key = ev.item_key or ev.event_id
        visited: set[str] = set()
        while key in alias_to_canonical and key not in visited:
            visited.add(key)
            key = alias_to_canonical[key]
        return key

    state: dict[str, SnapshotEvent] = {}
    for ev in unique_events:
        k = _resolve_key(ev)
        existing = state.get(k)
        if existing is None:
            state[k] = ev
            continue
        new_rank = (ev.revision, ev.sequence_no or 0, ev.fetched_at)
        old_rank = (existing.revision, existing.sequence_no or 0, existing.fetched_at)
        if new_rank > old_rank:
            state[k] = ev

    return state, conflicts
