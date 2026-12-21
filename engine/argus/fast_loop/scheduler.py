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
    classify_failure_cause,
    compute_source_rhythm,
    query_health_window_7d,
)
from argus.fast_loop.runner import FastLoopRunSummary, load_topic_config, run_topic_fast_loop
from argus.routing.http_client import GuardedHttpClient
from argus.routing.source_scoring import SourceLifecycleManager, retire_dead_topic_if_needed
from argus.routing.sources import SourceRegistry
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
    skipped_backoff: list[str] = field(default_factory=list)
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
    win7 = await query_health_window_7d(db, topic_id, now=now)
    snap = TopicHealthSnapshot(
        topic_id=topic_id,
        consecutive_source_failures=fail_count,
        runs_7d=win7.runs_7d,
        zero_item_ok_runs_7d=win7.zero_item_ok_runs_7d,
        noisy_revision_items_7d=win7.noisy_revision_items_7d,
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
    scout: Any | None = None,
    auto_heal: bool = False,
    respect_backoff: bool = True,
    now: datetime | None = None,
) -> BatchRunReport:
    """Execute all active Topics in Hop-1 -> Hop-2 topological order with health triage, heal, and retirement."""
    ts = now or datetime.now(UTC)
    topics = topological_active_topics(workspace_root)
    client = http_client or GuardedHttpClient()
    source_registry = SourceRegistry.load(workspace_root / "registry" / "sources.yaml")
    lifecycle = SourceLifecycleManager(db)

    outcomes: list[TopicRunOutcome] = []
    heal_tickets: list[str] = []
    healed_topics: list[str] = []
    skipped_backoff: list[str] = []
    succeeded = 0
    failed = 0

    for cfg in topics:
        tid = cfg.topic_id
        if respect_backoff:
            async with db.execute(
                "SELECT next_allowed_fetch_at FROM topic_state WHERE topic_id=?",
                (tid,),
            ) as cur:
                st_row = await cur.fetchone()
            if st_row is not None and st_row["next_allowed_fetch_at"]:
                try:
                    backoff_until = datetime.fromisoformat(str(st_row["next_allowed_fetch_at"]))
                    if ts < backoff_until:
                        skipped_backoff.append(tid)
                        continue
                except ValueError:
                    pass
        source_domain = str(cfg.scope.get("source_domain") or tid)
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
        except Exception as exc:  # noqa: BLE001 - isolate topic failure and feed into 3-way health monitor
            err_msg = str(exc)[:500]
            cause = classify_failure_cause(exc)
            schema_drift = cause == "source"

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
                healed_ok = receipt.outcome == TicketOutcome.READY
                card = await lifecycle.record_heal_outcome(
                    source_id=source_domain,
                    registry=source_registry,
                    healed=healed_ok,
                    now=ts,
                    sync_registry=True,
                )
                if healed_ok:
                    healed_ver = receipt.new_version
                    healed_topics.append(tid)
                    # Clear stale failure backoff so the newly healed collector can run immediately.
                    await db.execute(
                        "UPDATE topic_state SET fail_count=0, last_error=NULL, next_allowed_fetch_at=NULL WHERE topic_id=?",
                        (tid,),
                    )
                    await db.commit()
                elif card.lifecycle_status == "retired":
                    retired = retire_dead_topic_if_needed(
                        workspace_root=workspace_root,
                        topic_id=tid,
                        scorecard=card,
                        registry=source_registry,
                        now=ts,
                    )
                    if retired and scout is not None:
                        await scout.scout_for_topic(
                            cfg,
                            promote=True,
                            replace_retired_source=source_domain,
                            now=ts,
                        )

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
        skipped_backoff=skipped_backoff,
        outcomes=outcomes,
    )
