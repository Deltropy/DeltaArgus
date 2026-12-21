"""Hybrid trigger daemon: per-Topic Cron scheduler, external Signal/VoI dispatcher, and local HTTP webhook."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qs, unquote

import aiosqlite
from pydantic import ValidationError

from argus.contracts import (
    ExternalSignal,
    TicketBudget,
    TicketEnvelope,
    TicketOutcome,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.fast_loop.downgrade import DowngradeScanReport, run_downgrade_scan
from argus.fast_loop.health import classify_failure_cause
from argus.fast_loop.runner import FastLoopRunSummary, load_topic_config, run_topic_fast_loop
from argus.fast_loop.scheduler import (
    TopicRunOutcome,
    _evaluate_and_enqueue_heal,
    topological_active_topics,
)
from argus.planning.goal_graph import load_goal_graph, summarize_goal_graph
from argus.routing.http_client import GuardedHttpClient
from argus.routing.source_scoring import SourceLifecycleManager, retire_dead_topic_if_needed
from argus.routing.sources import SourceRegistry
from argus.slow_loop.gap_governance import GapGovernanceGuard
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.memory_curator import promote_to_strategies
from argus.storage.history import TimeAxis, query_topic_history

logger = logging.getLogger(__name__)


def _parse_cron_field(token: str, min_val: int, max_val: int, *, wrap_seven: bool = False) -> set[int]:
    values: set[int] = set()
    for part in token.split(","):
        piece = part.strip()
        if not piece:
            raise ValueError(f"Empty cron token in '{token}'")
        step = 1
        if "/" in piece:
            base, step_str = piece.split("/", 1)
            if not step_str.isdigit() or int(step_str) <= 0:
                raise ValueError(f"Invalid cron step '{piece}'")
            step = int(step_str)
        else:
            base = piece

        if base == "*":
            start, end = min_val, max_val
        elif "-" in base:
            lo_s, hi_s = base.split("-", 1)
            if not (lo_s.isdigit() and hi_s.isdigit()):
                raise ValueError(f"Invalid cron range '{piece}'")
            start, end = int(lo_s), int(hi_s)
        else:
            if not base.isdigit():
                raise ValueError(f"Invalid cron value '{piece}'")
            start = end = int(base)

        if start > end or start < min_val or end > (7 if wrap_seven else max_val):
            raise ValueError(f"Cron value out of range in '{piece}'")

        for val in range(start, end + 1, step):
            values.add(0 if (wrap_seven and val == 7) else val)
    return values


def cron_matches(expr: str, dt: datetime) -> bool:
    """Evaluate a standard 5-field cron expression (`minute hour dom month dow`) against `dt`."""
    fields = expr.strip().split()
    if len(fields) != 5:
        raise ValueError(f"Cron expression must have 5 fields, got: '{expr}'")
    minutes = _parse_cron_field(fields[0], 0, 59)
    hours = _parse_cron_field(fields[1], 0, 23)
    doms = _parse_cron_field(fields[2], 1, 31)
    months = _parse_cron_field(fields[3], 1, 12)
    dows = _parse_cron_field(fields[4], 0, 6, wrap_seven=True)

    # Convert Python weekday (Mon=0..Sun=6) to POSIX cron dow (Sun=0, Mon=1..Sat=6).
    cron_dow = (dt.weekday() + 1) % 7
    dom_wild = fields[2].strip() == "*"
    dow_wild = fields[4].strip() == "*"

    if dt.minute not in minutes or dt.hour not in hours or dt.month not in months:
        return False
    if not dom_wild and not dow_wild:
        return (dt.day in doms) or (cron_dow in dows)
    return (dt.day in doms) and (cron_dow in dows)


def is_topic_due(
    topic: TopicConfig,
    *,
    now: datetime,
    last_fetch_at: datetime | None,
) -> bool:
    """True when `topic.schedule_cron` matches `now` and the topic has not yet run this minute."""
    now_utc = now.astimezone(UTC) if now.tzinfo else now.replace(tzinfo=UTC)
    if not cron_matches(topic.schedule_cron, now_utc):
        return False
    if last_fetch_at is None:
        return True
    last_utc = last_fetch_at.astimezone(UTC) if last_fetch_at.tzinfo else last_fetch_at.replace(tzinfo=UTC)
    return last_utc.replace(second=0, microsecond=0) < now_utc.replace(second=0, microsecond=0)


@dataclass(frozen=True)
class SignalDispatchResult:
    signal_id: str
    source: str
    kind: str
    action: Literal["ran_fast_loop", "enqueued_ticket", "deduplicated", "ignored"]
    topic_id: str | None = None
    ticket_id: str | None = None
    detail: str = ""


def _resolve_signal_topic(workspace_root: Path, signal: ExternalSignal) -> TopicConfig | None:
    if signal.topic_id:
        topic_yaml = workspace_root / "topics" / signal.topic_id / "topic.yaml"
        if topic_yaml.exists():
            return load_topic_config(workspace_root, signal.topic_id)
    return None


async def dispatch_external_signal(
    signal: ExternalSignal,
    *,
    workspace_root: Path,
    streams_root: Path,
    db: aiosqlite.Connection,
    mailbox: TicketMailbox,
    http_client: GuardedHttpClient | None = None,
    execute_fast_loop: bool = True,
) -> SignalDispatchResult:
    """Ingest a standardized external signal (Webhook / DeltaWorld / DeltaCassandra VoI) idempotently."""
    async with db.execute(
        "SELECT action, topic_id, ticket_id FROM external_signals WHERE signal_id=?",
        (signal.signal_id,),
    ) as cur:
        existing = await cur.fetchone()
    if existing is not None:
        return SignalDispatchResult(
            signal_id=signal.signal_id,
            source=signal.source,
            kind=signal.kind,
            action="deduplicated",
            topic_id=str(existing["topic_id"]) if existing["topic_id"] else None,
            ticket_id=str(existing["ticket_id"]) if existing["ticket_id"] else None,
            detail="Signal already processed",
        )

    now_iso = datetime.now(UTC).isoformat()
    topic_cfg = _resolve_signal_topic(workspace_root, signal)

    async def _record(action: str, topic_id: str | None, ticket_id: str | None) -> None:
        await db.execute(
            """
            INSERT OR IGNORE INTO external_signals
                (signal_id, source, kind, topic_id, action, ticket_id, payload_json, received_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                signal.signal_id,
                signal.source,
                signal.kind,
                topic_id,
                action,
                ticket_id,
                signal.model_dump_json(),
                now_iso,
            ),
        )
        await db.commit()

    if signal.kind == "refresh_topic":
        if topic_cfg is None or not topic_cfg.entrypoint:
            await _record("ignored", signal.topic_id, None)
            return SignalDispatchResult(
                signal_id=signal.signal_id,
                source=signal.source,
                kind=signal.kind,
                action="ignored",
                topic_id=signal.topic_id,
                detail="Unknown or uninitialized topic_id for refresh_topic signal",
            )
        if execute_fast_loop:
            summary = await run_topic_fast_loop(
                workspace_root=workspace_root,
                streams_root=streams_root,
                db=db,
                topic_id=topic_cfg.topic_id,
                http_client=http_client,
            )
            await _record("ran_fast_loop", topic_cfg.topic_id, None)
            return SignalDispatchResult(
                signal_id=signal.signal_id,
                source=signal.source,
                kind=signal.kind,
                action="ran_fast_loop",
                topic_id=topic_cfg.topic_id,
                detail=(
                    f"fetched={summary.fetched_count} created={summary.created_count} "
                    f"updated={summary.updated_count} woken={list(summary.woken_projects)}"
                ),
            )

    # Ticket-backed signals: knowledge_gap (DeltaWorld), voi_backfill (DeltaCassandra), topic_extend, topic_heal.
    target_topic_id = signal.topic_id or (
        f"gap_{hashlib.sha256((signal.query or signal.signal_id).encode()).hexdigest()[:10]}"
    )
    if signal.kind == "topic_heal":
        ticket_type = TicketType.TOPIC_HEAL
    elif signal.kind in ("voi_backfill", "knowledge_gap") and (topic_cfg is None or topic_cfg.status == "draft"):
        ticket_type = TicketType.TOPIC_CREATE
    else:
        ticket_type = TicketType.TOPIC_EXTEND

    is_world_gap = signal.source == "delta_world" or signal.kind == "knowledge_gap"
    if signal.kind == "topic_heal":
        requester_kind: Literal[
            "project_architect",
            "fast_loop_monitor",
            "memory_curator",
            "decision_system",
            "delta_world",
        ] = "fast_loop_monitor"
    elif is_world_gap:
        requester_kind = "delta_world"
    elif signal.source == "delta_cassandra" or signal.kind == "voi_backfill":
        requester_kind = "decision_system"
    else:
        requester_kind = "fast_loop_monitor"
    requester_ref = signal.project_id or signal.source

    ticket_id = f"tkt_sig_{target_topic_id}_{signal.created_at.strftime('%Y%m%d%H%M%S')}"
    gap_id = signal.gap_id or str(signal.payload.get("gap_id") or "") or (
        f"gap_{signal.signal_id}" if is_world_gap else None
    )
    gap_fingerprint: str | None = None
    if is_world_gap:
        question_text = str(signal.query or signal.payload.get("question") or signal.signal_id)
        guard = GapGovernanceGuard(db)
        decision = await guard.admit_gap(
            gap_id=gap_id or f"gap_{signal.signal_id}",
            scope_key=target_topic_id,
            question=question_text,
            ticket_id=ticket_id,
            planned_cost_usd=signal.max_cost_usd,
            now=signal.created_at,
        )
        gap_fingerprint = decision.gap_fingerprint
        if not decision.allowed:
            action_blocked: Literal["deduplicated", "ignored"] = (
                "deduplicated" if decision.reason == "cooldown_active" else "ignored"
            )
            await _record(action_blocked, target_topic_id, decision.last_ticket_id)
            return SignalDispatchResult(
                signal_id=signal.signal_id,
                source=signal.source,
                kind=signal.kind,
                action=action_blocked,
                topic_id=target_topic_id,
                ticket_id=decision.last_ticket_id,
                detail=f"Gap governance stopped dispatch: {decision.reason} (attempts={decision.attempts_so_far}, cost=${decision.cumulative_cost_usd:.4f})",
            )

    ticket_payload: dict[str, Any] = dict(signal.payload)
    ticket_payload["signal_id"] = signal.signal_id
    ticket_payload["signal_source"] = signal.source
    ticket_payload["signal_kind"] = signal.kind
    if gap_id:
        ticket_payload["gap_id"] = gap_id
    if gap_fingerprint:
        ticket_payload["gap_fingerprint"] = gap_fingerprint
    if signal.query:
        ticket_payload.setdefault("instruction", signal.query)
        ticket_payload.setdefault("question", signal.query)
        ticket_payload["query"] = signal.query
    if signal.voi_score is not None:
        ticket_payload["voi_score"] = signal.voi_score
    if signal.target_variables:
        ticket_payload["target_variables"] = list(signal.target_variables)
        ticket_payload.setdefault("target_identifiers", list(signal.target_variables))
    if signal.evidence_requirements:
        ticket_payload["evidence_requirements"] = list(signal.evidence_requirements)
    if signal.existing_sources:
        ticket_payload["existing_sources"] = list(signal.existing_sources)

    envelope = TicketEnvelope(
        ticket_id=ticket_id,
        type=ticket_type,
        topic_id=target_topic_id,
        idempotency_key=f"signal:{signal.signal_id}",
        priority=signal.priority,
        requester=TicketRequester(kind=requester_kind, ref_id=requester_ref),
        budget=TicketBudget(max_cost_usd=signal.max_cost_usd),
        created_at=signal.created_at,
        payload=ticket_payload,
    )
    enqueued = await mailbox.enqueue(envelope)
    action: Literal["enqueued_ticket", "deduplicated"] = "enqueued_ticket" if enqueued else "deduplicated"
    await _record(action, target_topic_id, envelope.ticket_id)
    return SignalDispatchResult(
        signal_id=signal.signal_id,
        source=signal.source,
        kind=signal.kind,
        action=action,
        topic_id=target_topic_id,
        ticket_id=envelope.ticket_id,
        detail=f"{ticket_type.value} queued for {target_topic_id}",
    )


@dataclass(frozen=True)
class DaemonTickReport:
    tick_at: str
    due_topics: list[str]
    succeeded: int
    failed: int
    heal_tickets_enqueued: list[str] = field(default_factory=list)
    healed_topics: list[str] = field(default_factory=list)
    retired_topics: list[str] = field(default_factory=list)
    scouted_candidates: int = 0
    outcomes: list[TopicRunOutcome] = field(default_factory=list)
    downgrade_scan: DowngradeScanReport | None = None


async def run_daemon_tick(
    *,
    workspace_root: Path,
    streams_root: Path,
    db: aiosqlite.Connection,
    http_client: GuardedHttpClient | None = None,
    mailbox: TicketMailbox | None = None,
    engineer: Any | None = None,
    scout: Any | None = None,
    auto_heal: bool = False,
    run_downgrade: bool = False,
    run_scout: bool = False,
    now: datetime | None = None,
) -> DaemonTickReport:
    """Execute one scheduling tick: run all due active topics by schedule_cron in topological order."""
    ts = now or datetime.now(UTC)
    active = topological_active_topics(workspace_root)
    source_registry = SourceRegistry.load(workspace_root / "registry" / "sources.yaml")
    lifecycle = SourceLifecycleManager(db)
    due: list[TopicConfig] = []

    for cfg in active:
        async with db.execute(
            "SELECT last_fetch_at, next_allowed_fetch_at FROM topic_state WHERE topic_id=?",
            (cfg.topic_id,),
        ) as cur:
            row = await cur.fetchone()
        last_fetch: datetime | None = None
        if row is not None and row["next_allowed_fetch_at"]:
            try:
                backoff_until = datetime.fromisoformat(str(row["next_allowed_fetch_at"]))
                if ts < backoff_until:
                    continue
            except ValueError:
                pass
        if row is not None and row["last_fetch_at"]:
            try:
                last_fetch = datetime.fromisoformat(str(row["last_fetch_at"]))
            except ValueError:
                last_fetch = None
        if is_topic_due(cfg, now=ts, last_fetch_at=last_fetch):
            due.append(cfg)

    client = http_client or GuardedHttpClient()
    outcomes: list[TopicRunOutcome] = []
    heal_tickets: list[str] = []
    healed_topics: list[str] = []
    retired_topics: list[str] = []
    scouted_candidates = 0
    succeeded = 0
    failed = 0

    for cfg in due:
        tid = cfg.topic_id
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
        except Exception as exc:  # noqa: BLE001
            err_msg = str(exc)[:500]
            schema_drift = classify_failure_cause(exc) == "source"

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
                    if retired:
                        retired_topics.append(tid)
                        if scout is not None:
                            srep = await scout.scout_for_topic(
                                cfg,
                                promote=True,
                                replace_retired_source=source_domain,
                                now=ts,
                            )
                            scouted_candidates += int(getattr(srep, "candidates_found", 0))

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

    downgrade_rep: DowngradeScanReport | None = None
    if run_downgrade:
        downgrade_rep = await run_downgrade_scan(
            workspace_root=workspace_root,
            http_client=client,
            mailbox=mailbox,
            engineer=engineer,
            execute=False,
            now=ts,
        )

    if run_scout and scout is not None:
        topics_dir = workspace_root / "topics"
        if topics_dir.exists():
            retired_doms = source_registry.retired_domains()
            for p in sorted(topics_dir.glob("*/topic.yaml")):
                cfg = load_topic_config(workspace_root, p.parent.name)
                if cfg.status not in ("active", "paused"):
                    continue
                dom = str(cfg.scope.get("source_domain") or "").strip().lower()
                is_retired_src = bool(dom and (dom in retired_doms or dom.removeprefix("www.") in retired_doms))
                srep = await scout.scout_for_topic(
                    cfg,
                    max_candidates=3,
                    promote=is_retired_src,
                    replace_retired_source=dom if is_retired_src else None,
                    now=ts,
                )
                scouted_candidates += int(getattr(srep, "candidates_found", 0))

    return DaemonTickReport(
        tick_at=ts.isoformat(),
        due_topics=[c.topic_id for c in due],
        succeeded=succeeded,
        failed=failed,
        heal_tickets_enqueued=heal_tickets,
        healed_topics=healed_topics,
        retired_topics=retired_topics,
        scouted_candidates=scouted_candidates,
        outcomes=outcomes,
        downgrade_scan=downgrade_rep,
    )


class SignalWebhookServer:
    """Zero-dependency local asyncio HTTP/1.1 webhook server for external signals and health checks."""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 8787,
        workspace_root: Path,
        streams_root: Path,
        db: aiosqlite.Connection,
        mailbox: TicketMailbox,
        http_client: GuardedHttpClient | None = None,
        clarifier: Any | None = None,
        bearer_token: str | None = None,
    ) -> None:
        self._host = host
        self._port = port
        self._workspace_root = workspace_root
        self._streams_root = streams_root
        self._db = db
        self._mailbox = mailbox
        self._http_client = http_client
        self._clarifier = clarifier
        self._bearer_token = bearer_token
        self._server: asyncio.Server | None = None

    @property
    def bound_port(self) -> int:
        if self._server is None or not self._server.sockets:
            return self._port
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, self._host, self._port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _send_json(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        reason: str,
        payload: dict[str, Any],
    ) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        head = (
            f"HTTP/1.1 {status} {reason}\r\n"
            "Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("ascii")
        writer.write(head + body)
        await writer.drain()

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
            lines = raw_head.decode("iso-8859-1", errors="replace").split("\r\n")
            if not lines or len(lines[0].split(" ")) < 2:
                await self._send_json(writer, 400, "Bad Request", {"error": "Malformed HTTP request"})
                return
            method, raw_target = lines[0].split(" ", 2)[:2]
            if "?" in raw_target:
                path, query_str = raw_target.split("?", 1)
                query_params = parse_qs(query_str)
            else:
                path = raw_target
                query_params = {}
            headers: dict[str, str] = {}
            for header_line in lines[1:]:
                if ":" in header_line:
                    k, v = header_line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            if self._bearer_token and path != "/health":
                auth = headers.get("authorization", "")
                if auth != f"Bearer {self._bearer_token}":
                    await self._send_json(writer, 401, "Unauthorized", {"error": "Invalid bearer token"})
                    return

            if method == "GET" and path == "/health":
                await self._send_json(
                    writer,
                    200,
                    "OK",
                    {"status": "ok", "service": "argus", "time": datetime.now(UTC).isoformat()},
                )
                return

            if method == "GET" and path == "/v1/sources/scores":
                registry = SourceRegistry.load(self._workspace_root / "registry" / "sources.yaml")
                cards = await SourceLifecycleManager(self._db).list_scorecards(registry)
                await self._send_json(
                    writer,
                    200,
                    "OK",
                    {"count": len(cards), "sources": [asdict(c) for c in cards]},
                )
                return

            if method == "GET" and path == "/v1/candidates":
                async with self._db.execute(
                    """
                    SELECT candidate_id, topic_id, domain, url, title, discovered_via,
                           l0_probe_ok, recommended_tier, initial_score, status, discovered_at, promoted_at
                    FROM source_candidates
                    ORDER BY initial_score DESC, discovered_at DESC
                    LIMIT 50
                    """
                ) as cur:
                    rows = await cur.fetchall()
                cands = [
                    {
                        "candidate_id": str(r["candidate_id"]),
                        "topic_id": str(r["topic_id"]),
                        "domain": str(r["domain"]),
                        "url": str(r["url"]),
                        "title": str(r["title"]),
                        "discovered_via": str(r["discovered_via"]),
                        "l0_probe_ok": bool(r["l0_probe_ok"]),
                        "recommended_tier": str(r["recommended_tier"]),
                        "initial_score": float(r["initial_score"]),
                        "status": str(r["status"]),
                        "discovered_at": str(r["discovered_at"]),
                        "promoted_at": str(r["promoted_at"]) if r["promoted_at"] else None,
                    }
                    for r in rows
                ]
                await self._send_json(writer, 200, "OK", {"count": len(cands), "candidates": cands})
                return

            if method == "GET" and path.startswith("/v1/topics/") and path.endswith("/history"):
                raw_tid = path[len("/v1/topics/") : -len("/history")].strip("/")
                topic_id = unquote(raw_tid)
                if not topic_id or "/" in topic_id or ".." in topic_id:
                    await self._send_json(writer, 400, "Bad Request", {"error": "Invalid topic_id"})
                    return
                def _qfirst(name: str) -> str | None:
                    vals = query_params.get(name)
                    return vals[0] if vals else None

                axis_raw = _qfirst("time_axis") or "fetched_at"
                axis: TimeAxis = (
                    axis_raw  # type: ignore[assignment]
                    if axis_raw in ("fetched_at", "published_at", "effective_at")
                    else "fetched_at"
                )
                item_key_q = _qfirst("item_key")
                as_of_q = _qfirst("as_of")
                from_rev_q = _qfirst("from_rev")
                to_rev_q = _qfirst("to_rev")
                limit_q = _qfirst("limit") or "20"
                try:
                    from_rev_i = int(from_rev_q) if from_rev_q is not None else None
                    to_rev_i = int(to_rev_q) if to_rev_q is not None else None
                    limit_i = max(1, min(200, int(limit_q)))
                    payload = query_topic_history(
                        self._streams_root,
                        topic_id,
                        item_key=item_key_q,
                        as_of=as_of_q,
                        time_axis=axis,
                        from_rev=from_rev_i,
                        to_rev=to_rev_i,
                        limit=limit_i,
                    )
                except ValueError as exc:
                    await self._send_json(writer, 400, "Bad Request", {"error": str(exc)[:300]})
                    return
                await self._send_json(writer, 200, "OK", payload)
                return

            if method == "GET" and path.startswith("/v1/projects/") and path.endswith("/goal-graph"):
                raw_pid = path[len("/v1/projects/") : -len("/goal-graph")].strip("/")
                project_id = unquote(raw_pid)
                if not project_id or "/" in project_id or ".." in project_id:
                    await self._send_json(writer, 400, "Bad Request", {"error": "Invalid project_id"})
                    return
                graph = load_goal_graph(self._workspace_root, project_id)
                if graph is None:
                    await self._send_json(
                        writer,
                        404,
                        "Not Found",
                        {"error": f"No goal_graph.yaml found for project '{project_id}'"},
                    )
                    return
                bc_vals = query_params.get("backchain")
                bc_target = bc_vals[0] if bc_vals else None
                sim_vals = query_params.get("simulate_block") or []
                sim_targets = [
                    tok.strip()
                    for item in sim_vals
                    for tok in item.split(",")
                    if tok.strip()
                ]
                await self._send_json(
                    writer,
                    200,
                    "OK",
                    summarize_goal_graph(graph, backchain_target=bc_target, simulate_block=sim_targets),
                )
                return

            if method == "GET" and path == "/v1/tickets":
                async with self._db.execute(
                    "SELECT ticket_id, topic_id, type, priority, status, updated_at FROM tickets ORDER BY updated_at DESC LIMIT 50"
                ) as cur:
                    rows = await cur.fetchall()
                tickets = [
                    {
                        "ticket_id": str(r["ticket_id"]),
                        "topic_id": str(r["topic_id"]),
                        "type": str(r["type"]),
                        "priority": str(r["priority"]),
                        "status": str(r["status"]),
                        "updated_at": str(r["updated_at"]),
                    }
                    for r in rows
                ]
                await self._send_json(writer, 200, "OK", {"tickets": tickets})
                return

            if method == "POST" and path == "/v1/clarify":
                if self._clarifier is None:
                    await self._send_json(
                        writer,
                        503,
                        "Service Unavailable",
                        {"error": "Stage-0 clarifier is not configured (missing LLM_API_KEY)"},
                    )
                    return
                content_len = int(headers.get("content-length", "0"))
                if content_len <= 0 or content_len > 200_000:
                    await self._send_json(writer, 400, "Bad Request", {"error": "Invalid Content-Length"})
                    return
                body_bytes = await asyncio.wait_for(reader.readexactly(content_len), timeout=10.0)
                try:
                    raw_req = json.loads(body_bytes.decode("utf-8"))
                    goal_text = str(raw_req.get("goal") or "").strip() if isinstance(raw_req, dict) else ""
                except ValueError as exc:
                    await self._send_json(writer, 422, "Unprocessable Entity", {"error": str(exc)[:300]})
                    return
                if not goal_text:
                    await self._send_json(writer, 422, "Unprocessable Entity", {"error": "Field 'goal' is required"})
                    return
                plan, cost_usd = await self._clarifier.triage_clarification(goal_text)
                await self._send_json(
                    writer,
                    200,
                    "OK",
                    {
                        "status": "sufficient" if plan.is_sufficient else "needs_clarification",
                        "llm_cost_usd": round(float(cost_usd), 6),
                        "plan": plan.model_dump(mode="json"),
                    },
                )
                return

            if method == "POST" and path in ("/v1/signals", "/signals"):
                content_len = int(headers.get("content-length", "0"))
                if content_len <= 0 or content_len > 1_000_000:
                    await self._send_json(writer, 400, "Bad Request", {"error": "Invalid Content-Length"})
                    return
                body_bytes = await asyncio.wait_for(reader.readexactly(content_len), timeout=10.0)
                try:
                    raw_obj = json.loads(body_bytes.decode("utf-8"))
                    if isinstance(raw_obj, dict) and "created_at" not in raw_obj:
                        raw_obj["created_at"] = datetime.now(UTC).isoformat()
                    signal = ExternalSignal.model_validate(raw_obj)
                except (ValueError, ValidationError) as exc:
                    await self._send_json(writer, 422, "Unprocessable Entity", {"error": str(exc)[:400]})
                    return

                res = await dispatch_external_signal(
                    signal,
                    workspace_root=self._workspace_root,
                    streams_root=self._streams_root,
                    db=self._db,
                    mailbox=self._mailbox,
                    http_client=self._http_client,
                )
                code = 200 if res.action in ("ran_fast_loop", "deduplicated") else 202
                reason = "OK" if code == 200 else "Accepted"
                await self._send_json(
                    writer,
                    code,
                    reason,
                    {
                        "signal_id": res.signal_id,
                        "action": res.action,
                        "topic_id": res.topic_id,
                        "ticket_id": res.ticket_id,
                        "detail": res.detail,
                    },
                )
                return

            await self._send_json(writer, 404, "Not Found", {"error": f"Unknown route {method} {path}"})
        except Exception as exc:  # noqa: BLE001
            logger.debug("Webhook request failed: %s", exc)
            try:
                await self._send_json(writer, 500, "Internal Server Error", {"error": str(exc)[:200]})
            except Exception:  # noqa: BLE001, S110
                pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:  # noqa: BLE001, S110
                pass


class ArgusDaemon:
    """Long-running hybrid scheduler combining per-Topic Cron ticks, health checks, and local webhook."""

    def __init__(
        self,
        *,
        workspace_root: Path,
        streams_root: Path,
        db: aiosqlite.Connection,
        mailbox: TicketMailbox,
        http_client: GuardedHttpClient | None = None,
        engineer: Any | None = None,
        scout: Any | None = None,
        clarifier: Any | None = None,
        auto_heal: bool = False,
        poll_interval_sec: float = 30.0,
        downgrade_interval_hours: float = 24.0,
        scout_interval_hours: float = 24.0,
        webhook_host: str = "127.0.0.1",
        webhook_port: int | None = 8787,
        webhook_token: str | None = None,
    ) -> None:
        self._workspace_root = workspace_root
        self._streams_root = streams_root
        self._db = db
        self._mailbox = mailbox
        self._http_client = http_client
        self._engineer = engineer
        self._scout = scout
        self._auto_heal = auto_heal
        self._poll_interval_sec = max(1.0, poll_interval_sec)
        self._downgrade_interval = timedelta(hours=max(1.0, downgrade_interval_hours))
        self._scout_interval = timedelta(hours=max(1.0, scout_interval_hours))
        self._last_downgrade_at: datetime | None = None
        self._last_scout_at: datetime | None = None
        self.webhook: SignalWebhookServer | None = (
            SignalWebhookServer(
                host=webhook_host,
                port=webhook_port,
                workspace_root=workspace_root,
                streams_root=streams_root,
                db=db,
                mailbox=mailbox,
                http_client=http_client,
                clarifier=clarifier,
                bearer_token=webhook_token,
            )
            if webhook_port is not None
            else None
        )

    async def run_forever(self, *, stop_event: asyncio.Event | None = None) -> None:
        stopper = stop_event or asyncio.Event()
        if self.webhook is not None:
            await self.webhook.start()
        try:
            while not stopper.is_set():
                now = datetime.now(UTC)
                should_downgrade = (
                    self._last_downgrade_at is None
                    or (now - self._last_downgrade_at) >= self._downgrade_interval
                )
                should_scout = self._scout is not None and (
                    self._last_scout_at is None
                    or (now - self._last_scout_at) >= self._scout_interval
                )
                await run_daemon_tick(
                    workspace_root=self._workspace_root,
                    streams_root=self._streams_root,
                    db=self._db,
                    http_client=self._http_client,
                    mailbox=self._mailbox,
                    engineer=self._engineer,
                    scout=self._scout,
                    auto_heal=self._auto_heal,
                    run_downgrade=should_downgrade,
                    run_scout=should_scout,
                    now=now,
                )
                if should_downgrade:
                    self._last_downgrade_at = now
                    promote_to_strategies(self._workspace_root, dry_run=False)
                if should_scout:
                    self._last_scout_at = now
                try:
                    await asyncio.wait_for(stopper.wait(), timeout=self._poll_interval_sec)
                except TimeoutError:
                    continue
        finally:
            if self.webhook is not None:
                await self.webhook.stop()
