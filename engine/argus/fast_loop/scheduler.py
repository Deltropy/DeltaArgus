"""Topological fast-loop batch orchestrator and autonomous TOPIC_HEAL self-healing dispatcher."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiosqlite

from argus.contracts import TicketOutcome, TopicConfig
from argus.fast_loop.health import (
    OutputEventStamp,
    TopicHealthSnapshot,
    build_heal_ticket,
    compute_source_rhythm,
)
from argus.fast_loop.runner import FastLoopRunSummary, load_topic_config, run_topic_fast_loop
from argus.routing.http_client import GuardedHttpClient
from argus.slow_loop.mailbox import TicketMailbox


@dataclass(frozen=True)
class TopicRunOutcome:
    topic_id: str
    ok: bool
    fetched_count: int = 0
    created_count: int = 0
    updated_count: int = 0
    unchanged_count: int = 0
    upstream_records_loaded: int = 0
    woken_projects: tuple[str, ...] = ()
    error: str | None = None
    heal_ticket_id: str | None = None
    healed_version: str | None = None


@dataclass(frozen=True)
class BatchRunReport:
    total_active: int
    succeeded: int
    failed: int
    heal_tickets_enqueued: list[str] = field(default_factory=list)
    healed_topics: list[str] = field(default_factory=list)
    outcomes: list[TopicRunOutcome] = field(default_factory=list)


def topological_active_topics(workspace_root: Path) -> list[TopicConfig]:
    """Return active Topics with entrypoints ordered so upstream_topic_id runs before dependents."""
    topics_dir = workspace_root / "topics"
    if not topics_dir.exists():
        return []
    active: dict[str, TopicConfig] = {}
    for p in sorted(topics_dir.glob("*/topic.yaml")):
        cfg = load_topic_config(workspace_root, p.parent.name)
        if cfg.status == "active" and cfg.entrypoint:
            active[cfg.topic_id] = cfg

    ordered: list[TopicConfig] = []
    visited: set[str] = set()
    visiting: set[str] = set()

    def visit(tid: str) -> None:
        if tid in visited or tid in visiting or tid not in active:
            return
        visiting.add(tid)
        up = active[tid].upstream_topic_id
        if up and up in active:
            visit(up)
        visiting.discard(tid)
        visited.add(tid)
        ordered.append(active[tid])

    for tid in sorted(active):
        visit(tid)
    return ordered


def _load_stream_stamps(streams_root: Path, topic_id: str) -> list[OutputEventStamp]:
    topic_dir = streams_root / topic_id
    if not topic_dir.exists():
        return []
    stamps: list[OutputEventStamp] = []
    for path in sorted(topic_dir.glob("*.jsonl")):
        for raw in path.read_text(encoding="utf-8").splitlines():
            if not raw.strip():
                continue
            try:
                evt = json.loads(raw)
                fetched_raw = str(evt.get("fetched_at") or "")
                fetched_dt = datetime.fromisoformat(fetched_raw)
                pub_raw = evt.get("published_at")
                pub_dt = (
                    datetime.fromisoformat(pub_raw)
                    if isinstance(pub_raw, str) and pub_raw.strip()
                    else fetched_dt
                )
                stamps.append(
                    OutputEventStamp(
                        occurred_date=pub_dt.date(),
                        discovered_date=fetched_dt.date(),
                        is_first_import=evt.get("backfill_reason") == "first-import",
                    )
                )
            except (ValueError, TypeError):
                continue
    return stamps


async def _evaluate_and_enqueue_heal(
    *,
    db: aiosqlite.Connection,
    streams_root: Path,
    mailbox: TicketMailbox | None,
    topic_id: str,
    schema_drift: bool,
    last_error: str | None,
    now: datetime,
) -> str | None:
    if mailbox is None:
        return None
    async with db.execute(
        "SELECT fail_count, last_error FROM topic_state WHERE topic_id=?",
        (topic_id,),
    ) as cur:
        row = await cur.fetchone()
    fail_count = int(row["fail_count"]) if row is not None else 0
    err = last_error or (str(row["last_error"]) if row is not None and row["last_error"] else None)

    stamps = _load_stream_stamps(streams_root, topic_id)
    rhythm = compute_source_rhythm(stamps, today=now.date())
    snap = TopicHealthSnapshot(
        topic_id=topic_id,
        consecutive_source_failures=fail_count,
        runs_7d=0,
        zero_item_ok_runs_7d=0,
        noisy_revision_items_7d=0,
        schema_drift_detected=schema_drift,
        last_error=err,
        rhythm=rhythm,
    )
    ticket = build_heal_ticket(snap, now=now)
    if ticket is None:
        return None
    enqueued = await mailbox.enqueue(ticket)
    return ticket.ticket_id if enqueued else None


async def run_all_active_topics(
    *,
    workspace_root: Path,
    streams_root: Path,
    db: aiosqlite.Connection,
    http_client: GuardedHttpClient | None = None,
    mailbox: TicketMailbox | None = None,
    engineer: Any | None = None,
    auto_heal: bool = False,
    now: datetime | None = None,
) -> BatchRunReport:
    """Execute all active Topics in Hop-1 -> Hop-2 topological order with optional TOPIC_HEAL loop."""
    ts = now or datetime.now(UTC)
    topics = topological_active_topics(workspace_root)
    client = http_client or GuardedHttpClient()

    outcomes: list[TopicRunOutcome] = []
    heal_tickets: list[str] = []
    healed_topics: list[str] = []
    succeeded = 0
    failed = 0

    for cfg in topics:
        tid = cfg.topic_id
        summary: FastLoopRunSummary | None = None
        err_msg: str | None = None
        schema_drift = False

        try:
            summary = await run_topic_fast_loop(
                workspace_root=workspace_root,
                streams_root=streams_root,
                db=db,
                topic_id=tid,
                http_client=client,
            )
            if not summary.verification.passed:
                schema_drift = True
                err_msg = "; ".join(summary.verification.violations)
        except Exception as exc:  # noqa: BLE001 - isolate topic failure and feed into health monitor
            err_msg = str(exc)[:500]
            schema_drift = True
            await db.execute(
                """
                INSERT INTO topic_state (topic_id, last_fetch_at, fail_count, last_error)
                VALUES (?, ?, 1, ?)
                ON CONFLICT(topic_id) DO UPDATE SET
                    last_fetch_at=excluded.last_fetch_at,
                    fail_count=topic_state.fail_count + 1,
                    last_error=excluded.last_error
                """,
                (tid, ts.isoformat(), err_msg),
            )
            await db.commit()

        heal_tid = await _evaluate_and_enqueue_heal(
            db=db,
            streams_root=streams_root,
            mailbox=mailbox,
            topic_id=tid,
            schema_drift=schema_drift,
            last_error=err_msg,
            now=ts,
        )
        if heal_tid:
            heal_tickets.append(heal_tid)

        healed_ver: str | None = None
        if auto_heal and heal_tid and mailbox is not None and engineer is not None:
            claimed = await mailbox.claim_next(topic_id=tid)
            if claimed is not None:
                receipt, cp = await engineer.execute_ticket(claimed.envelope, checkpoint=claimed.checkpoint)
                await mailbox.settle(receipt, checkpoint=cp)
                if receipt.outcome == TicketOutcome.READY:
                    healed_ver = receipt.new_version
                    healed_topics.append(tid)

        if summary is not None and summary.verification.passed:
            succeeded += 1
            outcomes.append(
                TopicRunOutcome(
                    topic_id=tid,
                    ok=True,
                    fetched_count=summary.fetched_count,
                    created_count=summary.created_count,
                    updated_count=summary.updated_count,
                    unchanged_count=summary.unchanged_count,
                    upstream_records_loaded=summary.upstream_records_loaded,
                    woken_projects=summary.woken_projects,
                    heal_ticket_id=heal_tid,
                    healed_version=healed_ver,
                )
            )
        else:
            failed += 1
            outcomes.append(
                TopicRunOutcome(
                    topic_id=tid,
                    ok=False,
                    fetched_count=summary.fetched_count if summary else 0,
                    error=err_msg,
                    heal_ticket_id=heal_tid,
                    healed_version=healed_ver,
                )
            )

    return BatchRunReport(
        total_active=len(topics),
        succeeded=succeeded,
        failed=failed,
        heal_tickets_enqueued=heal_tickets,
        healed_topics=healed_topics,
        outcomes=outcomes,
    )
