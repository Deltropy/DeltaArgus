"""Append-only JSONL snapshot stream store with SQLite transactional outbox, versioned identity, and 2-hop reads."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import aiosqlite

from argus.contracts import RunReceiptEvent, SnapshotEvent, TopicConfig
from argus.fast_loop.diff import compute_line_diff

STALE_ON_DISCOVERY_HOURS = 48
DEFAULT_PRODUCER_ID = "delta-argus"
BackfillReason = Literal["first-import", "stale-on-discovery", "manual-backfill"] | None


@dataclass(frozen=True)
class RecordIdentity:
    """Scoped record identity bound to (producer_id, topic_id, source_id)."""

    item_key: str
    identity_kind: Literal["stable", "provisional"]
    identity_version: str
    migrated_from_item_key: str | None = None


def _norm_id_part(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return " ".join(str(value).strip().split())


def compute_record_identity(
    record: Mapping[str, Any],
    topic: TopicConfig,
    *,
    source_id: str,
    producer_id: str = DEFAULT_PRODUCER_ID,
    run_id: str = "run",
    record_index: int = 0,
) -> RecordIdentity:
    """Compute a producer+topic+source-scoped versioned record identity.

    - If `topic.identity_fields` are declared and all present -> stable scoped key.
    - If `topic.identity_fields` are declared and any is missing -> provisional (never auto-overwrites).
    - If `topic.identity_fields` are empty (legacy topic) -> uses first required field if non-empty,
      otherwise provisional (never auto-overwrites).
    - Applies `topic.identity_migrations` when key rules change across versions.
    """
    scope_prefix = f"{producer_id}:{topic.topic_id}:{source_id}:{topic.identity_version}"

    if topic.identity_fields:
        parts: list[str] = []
        missing = False
        for field_name in topic.identity_fields:
            norm = _norm_id_part(record.get(field_name))
            if not norm:
                missing = True
                break
            parts.append(f"{field_name}={norm}")
        if not missing:
            raw_key = f"{scope_prefix}:{'|'.join(parts)}"
            migrated_from: str | None = None
            if raw_key in topic.identity_migrations:
                migrated_from = raw_key
                raw_key = topic.identity_migrations[raw_key]
            else:
                for old_k, new_k in topic.identity_migrations.items():
                    if new_k == raw_key:
                        migrated_from = old_k
                        break
            return RecordIdentity(
                item_key=raw_key,
                identity_kind="stable",
                identity_version=topic.identity_version,
                migrated_from_item_key=migrated_from,
            )
    else:
        first_field = topic.required_schema[0].name
        first_val = _norm_id_part(record.get(first_field))
        if first_val:
            raw_key = f"{scope_prefix}:{first_field}={first_val}"
            migrated_from = None
            if raw_key in topic.identity_migrations:
                migrated_from = raw_key
                raw_key = topic.identity_migrations[raw_key]
            else:
                for old_k, new_k in topic.identity_migrations.items():
                    if new_k == raw_key:
                        migrated_from = old_k
                        break
            return RecordIdentity(
                item_key=raw_key,
                identity_kind="stable",
                identity_version=topic.identity_version,
                migrated_from_item_key=migrated_from,
            )

    digest = hashlib.sha256(
        json.dumps(dict(record), sort_keys=True, ensure_ascii=False, default=str).encode("utf-8")
    ).hexdigest()[:12]
    provisional_key = f"provisional:{scope_prefix}:{run_id}:{record_index}:{digest}"
    return RecordIdentity(
        item_key=provisional_key,
        identity_kind="provisional",
        identity_version=topic.identity_version,
        migrated_from_item_key=None,
    )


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
    revision: int = 1
    previous_event_id: str | None = None
    sequence_no: int | None = None
    event_id: str | None = None


class AppendOnlyStreamStore:
    """Writes immutable SnapshotEvent JSONL streams via a transactional SQLite outbox."""

    def __init__(self, db: aiosqlite.Connection, streams_root: Path) -> None:
        self._db = db
        self._streams_root = streams_root

    def _partition_key(self, fetched_at: datetime) -> str:
        return fetched_at.strftime("%Y-%m")

    def _stream_path(self, topic_id: str, partition_key: str) -> Path:
        return self._streams_root / topic_id / f"{partition_key}.jsonl"

    async def append_if_changed(
        self,
        *,
        item_key: str,
        canonical_text: str,
        event: SnapshotEvent,
        identity_kind: Literal["stable", "provisional"] = "stable",
        migrated_from_item_key: str | None = None,
        auto_flush: bool = True,
    ) -> AppendResult:
        """Atomically commit snapshot_index + stream_outbox in SQLite, then flush to JSONL.

        - `canonical_hash` checks content equivalence only, so A -> B -> A writes 3 revisions.
        - Provisional identities NEVER overwrite prior records (`revision=1`, `previous_event_id=None`).
        - Setting `auto_flush=False` leaves the event queued in `stream_outbox` for deferred/retryable flush.
        """
        now_iso = event.fetched_at.isoformat()
        partition_key = self._partition_key(event.fetched_at)
        prev = None

        if identity_kind == "stable":
            async with self._db.execute(
                """
                SELECT item_key, last_hash, last_text, revision, last_event_id
                FROM snapshot_index
                WHERE topic_id=? AND item_key=?
                """,
                (event.topic_id, item_key),
            ) as cur:
                prev = await cur.fetchone()

            if prev is None and migrated_from_item_key:
                async with self._db.execute(
                    """
                    SELECT item_key, last_hash, last_text, revision, last_event_id
                    FROM snapshot_index
                    WHERE topic_id=? AND item_key=?
                    """,
                    (event.topic_id, migrated_from_item_key),
                ) as cur:
                    prev = await cur.fetchone()

            if prev is not None and str(prev["last_hash"]) == event.canonical_hash:
                await self._db.execute(
                    "UPDATE snapshot_index SET last_seen_run_id=? WHERE topic_id=? AND item_key=?",
                    (event.run_id, event.topic_id, str(prev["item_key"])),
                )
                await self._db.commit()
                return AppendResult(
                    written=False,
                    change_kind="unchanged",
                    stream_file=None,
                    line_diff=None,
                    revision=int(prev["revision"]),
                    previous_event_id=str(prev["last_event_id"]) if prev["last_event_id"] else None,
                    event_id=str(prev["last_event_id"]) if prev["last_event_id"] else None,
                )

        change_kind: Literal["created", "updated"] = "created" if prev is None else "updated"
        next_revision = (int(prev["revision"]) + 1) if prev is not None else 1
        previous_event_id = (
            str(prev["last_event_id"])
            if prev is not None and prev["last_event_id"]
            else None
        )
        line_diff = (
            compute_line_diff(str(prev["last_text"]), canonical_text) if prev is not None else None
        )

        async with self._db.execute(
            """
            SELECT COALESCE(MAX(sequence_no), 0) AS max_seq
            FROM stream_outbox
            WHERE topic_id=? AND partition_key=?
            """,
            (event.topic_id, partition_key),
        ) as cur:
            seq_row = await cur.fetchone()
        next_seq = int(seq_row["max_seq"]) + 1 if seq_row is not None else 1

        final_event = event.model_copy(
            update={
                "item_key": item_key,
                "identity_kind": identity_kind,
                "migrated_from_item_key": migrated_from_item_key or event.migrated_from_item_key,
                "revision": next_revision,
                "previous_event_id": previous_event_id,
                "sequence_no": next_seq,
                "line_diff": line_diff or None,
            }
        )
        event_json = final_event.model_dump_json()

        # Single atomic SQLite transaction committing both snapshot_index and stream_outbox.
        await self._db.execute(
            """
            INSERT INTO snapshot_index
                (topic_id, item_key, last_hash, last_text, first_seen_at, updated_at,
                 revision, last_event_id, identity_kind, last_seen_run_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(topic_id, item_key) DO UPDATE SET
                last_hash=excluded.last_hash,
                last_text=excluded.last_text,
                updated_at=excluded.updated_at,
                revision=excluded.revision,
                last_event_id=excluded.last_event_id,
                identity_kind=excluded.identity_kind,
                last_seen_run_id=excluded.last_seen_run_id
            """,
            (
                event.topic_id,
                item_key,
                final_event.canonical_hash,
                canonical_text,
                now_iso,
                now_iso,
                next_revision,
                final_event.event_id,
                identity_kind,
                final_event.run_id,
            ),
        )
        await self._db.execute(
            """
            INSERT INTO stream_outbox
                (topic_id, partition_key, sequence_no, event_id, item_key, revision,
                 canonical_hash, event_json, delivered_at, delivery_attempts, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 0, ?)
            """,
            (
                final_event.topic_id,
                partition_key,
                next_seq,
                final_event.event_id,
                item_key,
                next_revision,
                final_event.canonical_hash,
                event_json,
                now_iso,
            ),
        )
        await self._db.commit()

        stream_file = self._stream_path(final_event.topic_id, partition_key)
        if auto_flush:
            await self.flush_outbox(topic_id=final_event.topic_id)

        return AppendResult(
            written=True,
            change_kind=change_kind,
            stream_file=stream_file,
            line_diff=line_diff,
            revision=next_revision,
            previous_event_id=previous_event_id,
            sequence_no=next_seq,
            event_id=final_event.event_id,
        )

    async def flush_outbox(self, *, topic_id: str | None = None) -> int:
        """Retryably append undelivered SQLite outbox events to partition JSONL files."""
        if topic_id is not None:
            query = """
                SELECT id, topic_id, partition_key, event_json
                FROM stream_outbox
                WHERE delivered_at IS NULL AND topic_id=?
                ORDER BY partition_key ASC, sequence_no ASC
            """
            params: tuple[Any, ...] = (topic_id,)
        else:
            query = """
                SELECT id, topic_id, partition_key, event_json
                FROM stream_outbox
                WHERE delivered_at IS NULL
                ORDER BY topic_id ASC, partition_key ASC, sequence_no ASC
            """
            params = ()

        async with self._db.execute(query, params) as cur:
            rows = await cur.fetchall()
        if not rows:
            return 0

        now_iso = datetime.now(UTC).isoformat()
        flushed = 0
        for row in rows:
            stream_file = self._stream_path(str(row["topic_id"]), str(row["partition_key"]))
            stream_file.parent.mkdir(parents=True, exist_ok=True)
            with stream_file.open("a", encoding="utf-8") as fh:
                fh.write(str(row["event_json"]) + "\n")
                fh.flush()
            await self._db.execute(
                """
                UPDATE stream_outbox
                SET delivered_at=?, delivery_attempts=delivery_attempts + 1
                WHERE id=?
                """,
                (now_iso, int(row["id"])),
            )
            flushed += 1
        await self._db.commit()
        return flushed

    async def redeliver_sequences(
        self,
        *,
        topic_id: str,
        partition_key: str,
        sequences: Sequence[int],
    ) -> int:
        """Re-append missing sequence numbers from SQLite outbox (gap backfill reusing original event_id)."""
        if not sequences:
            return 0
        placeholders = ",".join("?" for _ in sequences)
        async with self._db.execute(
            f"""
            SELECT id, event_json
            FROM stream_outbox
            WHERE topic_id=? AND partition_key=? AND sequence_no IN ({placeholders})
            ORDER BY sequence_no ASC
            """,
            (topic_id, partition_key, *[int(s) for s in sequences]),
        ) as cur:
            rows = list(await cur.fetchall())
        if not rows:
            return 0

        stream_file = self._stream_path(topic_id, partition_key)
        stream_file.parent.mkdir(parents=True, exist_ok=True)
        now_iso = datetime.now(UTC).isoformat()
        with stream_file.open("a", encoding="utf-8") as fh:
            for row in rows:
                fh.write(str(row["event_json"]) + "\n")
            fh.flush()
        for row in rows:
            await self._db.execute(
                "UPDATE stream_outbox SET delivered_at=?, delivery_attempts=delivery_attempts + 1 WHERE id=?",
                (now_iso, int(row["id"])),
            )
        await self._db.commit()
        return len(rows)

    async def record_run_receipt(self, receipt: RunReceiptEvent) -> Path:
        """Persist a lightweight run-level receipt to SQLite and append to run_receipts.jsonl."""
        receipt_json = receipt.model_dump_json()
        await self._db.execute(
            """
            INSERT OR REPLACE INTO run_receipts
                (run_id, topic_id, producer_id, observed_at, observation_status,
                 fetched_count, created_count, updated_count, unchanged_count, skipped_304, receipt_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                receipt.run_id,
                receipt.topic_id,
                receipt.producer_id,
                receipt.observed_at.isoformat(),
                receipt.observation_status,
                receipt.fetched_count,
                receipt.created_count,
                receipt.updated_count,
                receipt.unchanged_count,
                1 if receipt.skipped_304 else 0,
                receipt_json,
            ),
        )
        await self._db.commit()

        receipt_file = self._streams_root / receipt.topic_id / "receipts" / "runs.jsonl"
        receipt_file.parent.mkdir(parents=True, exist_ok=True)
        with receipt_file.open("a", encoding="utf-8") as fh:
            fh.write(receipt_json + "\n")
            fh.flush()
        return receipt_file


def load_latest_payloads(
    streams_root: Path,
    topic_id: str,
    *,
    limit: int = 200,
) -> list[dict[str, Any]]:
    """Read the latest deduplicated payloads from an upstream Topic's JSONL stream for 2-hop enrichment.

    Shares the exact `item_key` record identity with writes (so multiple rules sharing the same URL
    all enter Hop-2 without colliding), resolving the highest revision per key. Legacy V1 lines
    without `item_key` fall back cleanly to `grant_id` / `rule_identifier` / `event_id` (never
    silently dropping distinct items on the same URL).
    """
    topic_dir = streams_root / topic_id
    if not topic_dir.exists():
        return []
    files = sorted(
        (p for p in topic_dir.glob("*.jsonl") if p.name != "run_receipts.jsonl"),
        reverse=True,
    )
    best_by_key: dict[str, tuple[int, str, dict[str, Any]]] = {}
    order_keys: list[str] = []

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

            item_key = evt.get("item_key")
            if isinstance(item_key, str) and item_key.strip():
                dedup_key = item_key.strip()
            else:
                # Legacy V1 stream compatibility: prefer explicit identifier before URL/event_id.
                dedup_key = str(
                    payload.get("grant_id")
                    or payload.get("rule_identifier")
                    or evt.get("event_id")
                    or evt.get("url")
                    or ""
                )
            if not dedup_key:
                continue

            rev = int(evt.get("revision") or 1)
            fetched_at = str(evt.get("fetched_at") or "")
            existing = best_by_key.get(dedup_key)
            if existing is None:
                best_by_key[dedup_key] = (rev, fetched_at, payload)
                order_keys.append(dedup_key)
            elif (rev, fetched_at) > (existing[0], existing[1]):
                best_by_key[dedup_key] = (rev, fetched_at, payload)

            if len(order_keys) >= limit and existing is None:
                break
        if len(order_keys) >= limit:
            break

    return [best_by_key[k][2] for k in order_keys[:limit]]
