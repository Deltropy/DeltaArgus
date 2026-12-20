"""Append-only JSONL snapshot stream store with deduplication and first-import/48h backfill guards."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import aiosqlite

from argus.contracts import SnapshotEvent
from argus.fast_loop.diff import compute_line_diff

STALE_ON_DISCOVERY_HOURS = 48
BackfillReason = Literal["first-import", "stale-on-discovery", "manual-backfill"] | None


def decide_backfill_reason(
    *,
    first_import: bool,
    fetched_at: datetime,
    published_at: datetime | None,
    manual_backfill: bool = False,
) -> BackfillReason:
    """Prevent initial backfills or >48h old items from flooding live downstream triggers."""
    if manual_backfill:
        return "manual-backfill"
    if first_import:
        return "first-import"
    if published_at is not None and (fetched_at - published_at) > timedelta(hours=STALE_ON_DISCOVERY_HOURS):
        return "stale-on-discovery"
    return None


@dataclass(frozen=True)
class AppendResult:
    written: bool
    change_kind: Literal["created", "updated", "unchanged"]
    stream_file: Path | None
    line_diff: str | None


class AppendOnlyStreamStore:
    """Writes immutable SnapshotEvent JSONL streams decoupled from downstream WorldRAG."""

    def __init__(self, db: aiosqlite.Connection, streams_root: Path) -> None:
        self._db = db
        self._streams_root = streams_root

    def _stream_path(self, topic_id: str, fetched_at: datetime) -> Path:
        ym = fetched_at.strftime("%Y-%m")
        return self._streams_root / topic_id / f"{ym}.jsonl"

    async def append_if_changed(
        self,
        *,
        item_key: str,
        canonical_text: str,
        event: SnapshotEvent,
    ) -> AppendResult:
        """Persist event to JSONL only when new or canonical_hash actually changed."""
        async with self._db.execute(
            "SELECT last_hash, last_text FROM snapshot_index WHERE topic_id=? AND item_key=?",
            (event.topic_id, item_key),
        ) as cur:
            prev = await cur.fetchone()

        if prev is not None and str(prev["last_hash"]) == event.canonical_hash:
            return AppendResult(written=False, change_kind="unchanged", stream_file=None, line_diff=None)

        change_kind: Literal["created", "updated"] = "created" if prev is None else "updated"
        line_diff = (
            compute_line_diff(str(prev["last_text"]), canonical_text) if prev is not None else None
        )
        final_event = event.model_copy(update={"line_diff": line_diff or None})

        stream_file = self._stream_path(event.topic_id, event.fetched_at)
        stream_file.parent.mkdir(parents=True, exist_ok=True)
        with stream_file.open("a", encoding="utf-8") as fh:
            fh.write(final_event.model_dump_json() + "\n")

        now_iso = event.fetched_at.isoformat()
        await self._db.execute(
            """
            INSERT INTO snapshot_index (topic_id, item_key, last_hash, last_text, first_seen_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(topic_id, item_key) DO UPDATE SET
                last_hash=excluded.last_hash,
                last_text=excluded.last_text,
                updated_at=excluded.updated_at
            """,
            (event.topic_id, item_key, event.canonical_hash, canonical_text, now_iso, now_iso),
        )
        await self._db.commit()
        return AppendResult(written=True, change_kind=change_kind, stream_file=stream_file, line_diff=line_diff)


def load_latest_payloads(
    streams_root: Path,
    topic_id: str,
    *,
    limit: int = 200,
) -> list[dict[str, Any]]:
    """Read the latest deduplicated payloads from an upstream Topic's JSONL stream for 2-hop enrichment."""
    topic_dir = streams_root / topic_id
    if not topic_dir.exists():
        return []
    files = sorted(topic_dir.glob("*.jsonl"), reverse=True)
    seen_urls: set[str] = set()
    results: list[dict[str, Any]] = []
    for path in files:
        lines = path.read_text(encoding="utf-8").splitlines()
        for raw in reversed(lines):
            if not raw.strip():
                continue
            try:
                evt = json.loads(raw)
            except ValueError:
                continue
            payload = evt.get("payload")
            if not isinstance(payload, dict):
                continue
            dedup_key = str(evt.get("url") or payload.get("grant_id") or payload.get("url") or evt.get("event_id") or "")
            if dedup_key and dedup_key in seen_urls:
                continue
            if dedup_key:
                seen_urls.add(dedup_key)
            results.append(payload)
            if len(results) >= limit:
                return results
    return results
