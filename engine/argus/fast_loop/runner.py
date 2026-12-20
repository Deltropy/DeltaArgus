"""Deterministic fast-loop runner for a single Topic (zero LLM calls)."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiosqlite
import yaml

from argus.contracts import CadenceMeta, SnapshotEvent, SourceWeightMeta, TopicConfig
from argus.fast_loop.diff import canonicalize_page_text
from argus.fast_loop.event_bus import PubSubEventBus
from argus.routing.http_client import GuardedHttpClient
from argus.sandbox.ast_guard import validate_fetcher_ast
from argus.sandbox.verifier import VerificationReport, verify_records_against_topic
from argus.storage.streams import (
    AppendOnlyStreamStore,
    decide_backfill_reason,
    load_latest_payloads,
)


@dataclass(frozen=True)
class FastLoopRunSummary:
    topic_id: str
    fetched_count: int
    created_count: int
    updated_count: int
    unchanged_count: int
    first_import: bool
    verification: VerificationReport
    woken_projects: tuple[str, ...] = ()
    upstream_records_loaded: int = 0


def load_topic_config(workspace_root: Path, topic_id: str) -> TopicConfig:
    path = workspace_root / "topics" / topic_id / "topic.yaml"
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return TopicConfig.model_validate(raw)


def _load_validated_fetcher(fetcher_path: Path) -> Callable[[Any], Awaitable[list[dict[str, Any]]]]:
    source = fetcher_path.read_text(encoding="utf-8")
    ast_check = validate_fetcher_ast(source)
    if not ast_check.ok:
        raise ValueError(f"AST guard rejected {fetcher_path}: {'; '.join(ast_check.violations)}")
    namespace: dict[str, Any] = {}
    exec(compile(source, str(fetcher_path), "exec"), namespace)  # noqa: S102 - gated by AST validator above
    fn = namespace.get("fetch")
    if not callable(fn):
        raise TypeError(f"Fetcher {fetcher_path} must define async def fetch(http_client)")
    return fn  # type: ignore[no-any-return]


def _parse_published_at(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(raw)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _item_key_for(record: dict[str, Any], topic: TopicConfig) -> str:
    first_field = topic.required_schema[0].name
    if record.get(first_field):
        return f"{first_field}:{record[first_field]}"
    if record.get("url"):
        return f"url:{record['url']}"
    digest = hashlib.sha256(json.dumps(record, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:16]
    return f"hash:{digest}"


async def run_topic_fast_loop(
    *,
    workspace_root: Path,
    streams_root: Path,
    db: aiosqlite.Connection,
    topic_id: str,
    http_client: GuardedHttpClient | None = None,
) -> FastLoopRunSummary:
    """Execute a Topic's L0 script, enforce schema contract lock, and append diffs to JSONL."""
    topic = load_topic_config(workspace_root, topic_id)
    if not topic.entrypoint:
        raise ValueError(f"Topic {topic_id} has no entrypoint script configured")

    fetcher_path = workspace_root / "topics" / topic_id / topic.entrypoint
    fetch_fn = _load_validated_fetcher(fetcher_path)
    client = http_client or GuardedHttpClient()

    upstream_loaded = 0
    if topic.upstream_topic_id:
        upstream_payloads = load_latest_payloads(streams_root, topic.upstream_topic_id)
        client.upstream_records = upstream_payloads
        upstream_loaded = len(upstream_payloads)

    async with db.execute(
        "SELECT initialized_at FROM topic_state WHERE topic_id=?", (topic_id,)
    ) as cur:
        state_row = await cur.fetchone()
    first_import = state_row is None or state_row["initialized_at"] is None

    fetched_at = datetime.now(UTC)
    records = await fetch_fn(client)
    report = verify_records_against_topic(records, topic)
    if not report.passed:
        now_iso = fetched_at.isoformat()
        err_text = "; ".join(report.violations)[:1000]
        await db.execute(
            """
            INSERT INTO topic_state (topic_id, last_fetch_at, fail_count, last_error)
            VALUES (?, ?, 1, ?)
            ON CONFLICT(topic_id) DO UPDATE SET
                last_fetch_at=excluded.last_fetch_at,
                fail_count=topic_state.fail_count + 1,
                last_error=excluded.last_error
            """,
            (topic_id, now_iso, err_text),
        )
        await db.commit()
        return FastLoopRunSummary(
            topic_id=topic_id,
            fetched_count=len(records),
            created_count=0,
            updated_count=0,
            unchanged_count=0,
            first_import=first_import,
            verification=report,
        )

    store = AppendOnlyStreamStore(db, streams_root)
    bus = PubSubEventBus(db, workspace_root)
    created = 0
    updated = 0
    unchanged = 0
    woken: set[str] = set()
    source_domain = str(topic.scope.get("source_domain") or topic_id)

    for rec in records:
        item_key = _item_key_for(rec, topic)
        canonical_src = json.dumps(rec, ensure_ascii=False, sort_keys=True, indent=2)
        snap = canonicalize_page_text(canonical_src, is_markdown=True)
        published_at = _parse_published_at(rec.get("published_at"))
        backfill = decide_backfill_reason(
            first_import=first_import,
            fetched_at=fetched_at,
            published_at=published_at,
        )
        event = SnapshotEvent(
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            topic_id=topic_id,
            source_id=source_domain,
            url=str(rec.get("url") or rec.get("detail_url") or f"topic://{topic_id}/{item_key}"),
            canonical_hash=snap.sha256_hash,
            fetched_at=fetched_at,
            published_at=published_at,
            backfill_reason=backfill,
            active_tier=topic.active_tier,
            payload=rec,
            source_meta=SourceWeightMeta(
                source_id=source_domain,
                tier="T1",
                domain_tags=[str(topic.scope.get("region", "global"))],
            ),
            cadence_meta=CadenceMeta(regularity="irregular_event"),
        )
        res = await store.append_if_changed(
            item_key=item_key,
            canonical_text=snap.text,
            event=event,
        )
        if res.change_kind == "created":
            created += 1
        elif res.change_kind == "updated":
            updated += 1
        else:
            unchanged += 1

        if res.written and res.change_kind in ("created", "updated"):
            routed_event = event.model_copy(update={"line_diff": res.line_diff or None})
            for w in await bus.route_snapshot(routed_event, change_kind=res.change_kind, now=fetched_at):
                woken.add(w.project_id)

    now_iso = fetched_at.isoformat()
    init_iso = now_iso if first_import else str(state_row["initialized_at"])  # type: ignore[index]
    await db.execute(
        """
        INSERT INTO topic_state (topic_id, initialized_at, last_ok_at, last_fetch_at, fail_count, last_error)
        VALUES (?, ?, ?, ?, 0, NULL)
        ON CONFLICT(topic_id) DO UPDATE SET
            initialized_at=COALESCE(topic_state.initialized_at, excluded.initialized_at),
            last_ok_at=excluded.last_ok_at,
            last_fetch_at=excluded.last_fetch_at,
            fail_count=0,
            last_error=NULL
        """,
        (topic_id, init_iso, now_iso, now_iso),
    )
    await db.commit()

    return FastLoopRunSummary(
        topic_id=topic_id,
        fetched_count=len(records),
        created_count=created,
        updated_count=updated,
        unchanged_count=unchanged,
        first_import=first_import,
        verification=report,
        woken_projects=tuple(sorted(woken)),
        upstream_records_loaded=upstream_loaded,
    )
