"""Per-Topic serial Actor mailbox backed by SQLite WAL."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiosqlite

from argus.contracts import (
    TicketEnvelope,
    TicketOutcome,
    TicketPhase,
    TicketPriority,
    TicketReceipt,
)
from argus.slow_loop.gap_governance import GapGovernanceGuard

_PRIORITY_RANK: dict[TicketPriority, int] = {
    TicketPriority.URGENT: 0,
    TicketPriority.NORMAL: 1,
    TicketPriority.LOW: 2,
}


@dataclass(frozen=True)
class ClaimedTicket:
    envelope: TicketEnvelope
    checkpoint: dict[str, Any] | None


@dataclass(frozen=True)
class TicketSummary:
    ticket_id: str
    topic_id: str
    type: str
    priority: str
    status: str
    created_at: str
    updated_at: str
    checkpoint: dict[str, Any] | None = None
    human_action_required: dict[str, Any] | None = None
    outcome: str | None = None


class TicketMailbox:
    """Enforces Per-Topic single-writer Actor semantics and idempotent ticket queueing."""

    def __init__(self, db: aiosqlite.Connection, tickets_archive_dir: Path | None = None) -> None:
        self._db = db
        self._archive_dir = tickets_archive_dir
        self._lock = asyncio.Lock()

    async def enqueue(self, envelope: TicketEnvelope) -> bool:
        """Enqueue a ticket idempotently; returns False if idempotency_key already exists."""
        now_iso = datetime.now(UTC).isoformat()
        rank = _PRIORITY_RANK[envelope.priority]
        async with self._lock:
            cur = await self._db.execute(
                """
                INSERT OR IGNORE INTO tickets
                    (ticket_id, topic_id, type, idempotency_key, priority, priority_rank, status, envelope_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?)
                """,
                (
                    envelope.ticket_id,
                    envelope.topic_id,
                    envelope.type.value,
                    envelope.idempotency_key,
                    envelope.priority.value,
                    rank,
                    envelope.model_dump_json(),
                    envelope.created_at.isoformat(),
                    now_iso,
                ),
            )
            await self._db.commit()
            return cur.rowcount > 0

    async def claim_next(self, *, topic_id: str | None = None) -> ClaimedTicket | None:
        """Atomically claim the highest-priority queued ticket whose topic has no running Actor."""
        now_iso = datetime.now(UTC).isoformat()
        async with self._lock:
            if topic_id is not None:
                query = """
                    SELECT ticket_id, envelope_json, checkpoint_json
                    FROM tickets t
                    WHERE t.status = 'queued'
                      AND t.topic_id = ?
                      AND NOT EXISTS (
                          SELECT 1 FROM tickets r WHERE r.topic_id = t.topic_id AND r.status = 'running'
                      )
                    ORDER BY t.priority_rank ASC, t.created_at ASC
                    LIMIT 1
                """
                params: tuple[Any, ...] = (topic_id,)
            else:
                query = """
                    SELECT ticket_id, envelope_json, checkpoint_json
                    FROM tickets t
                    WHERE t.status = 'queued'
                      AND NOT EXISTS (
                          SELECT 1 FROM tickets r WHERE r.topic_id = t.topic_id AND r.status = 'running'
                      )
                    ORDER BY t.priority_rank ASC, t.created_at ASC
                    LIMIT 1
                """
                params = ()

            async with self._db.execute(query, params) as cur:
                row = await cur.fetchone()
            if row is None:
                return None

            tid = str(row["ticket_id"])
            upd = await self._db.execute(
                "UPDATE tickets SET status='running', updated_at=? WHERE ticket_id=? AND status='queued'",
                (now_iso, tid),
            )
            await self._db.commit()
            if upd.rowcount == 0:
                return None

            env = TicketEnvelope.model_validate_json(str(row["envelope_json"]))
            cp_raw = row["checkpoint_json"]
            checkpoint = json.loads(str(cp_raw)) if cp_raw else None
            return ClaimedTicket(envelope=env, checkpoint=checkpoint)

    async def settle(
        self,
        receipt: TicketReceipt,
        *,
        checkpoint: dict[str, Any] | None = None,
    ) -> None:
        """Transition a running ticket to ready / suspended / failed and optionally archive receipt."""
        status_map = {
            TicketOutcome.READY: "ready",
            TicketOutcome.SUSPENDED_NEEDS_HUMAN: "suspended",
            TicketOutcome.FAILED: "failed",
        }
        new_status = status_map[receipt.outcome]
        now_iso = datetime.now(UTC).isoformat()
        cp_json = json.dumps(checkpoint, ensure_ascii=False) if checkpoint is not None else None

        gap_fp: str | None = None
        async with self._lock:
            async with self._db.execute(
                "SELECT envelope_json FROM tickets WHERE ticket_id=?",
                (receipt.ticket_id,),
            ) as cur:
                env_row = await cur.fetchone()
            if env_row is not None and env_row["envelope_json"]:
                try:
                    env_dict = json.loads(str(env_row["envelope_json"]))
                    payload = env_dict.get("payload") if isinstance(env_dict, dict) else None
                    if isinstance(payload, dict) and isinstance(payload.get("gap_fingerprint"), str):
                        gap_fp = payload["gap_fingerprint"]
                except ValueError:
                    gap_fp = None

            await self._db.execute(
                """
                UPDATE tickets
                SET status=?, receipt_json=?, checkpoint_json=?, updated_at=?
                WHERE ticket_id=?
                """,
                (new_status, receipt.model_dump_json(), cp_json, now_iso, receipt.ticket_id),
            )
            await self._db.commit()

        if gap_fp:
            await GapGovernanceGuard(self._db).record_receipt(
                gap_fingerprint=gap_fp,
                receipt=receipt,
            )

        if self._archive_dir is not None:
            self._archive_dir.mkdir(parents=True, exist_ok=True)
            archive_path = self._archive_dir / f"{receipt.ticket_id}.receipt.json"
            archive_path.write_text(receipt.model_dump_json(indent=2), encoding="utf-8")

    async def resume_suspended(
        self,
        ticket_id: str,
        *,
        human_note: str | None = None,
        override_phase: TicketPhase | None = None,
    ) -> bool:
        """Re-queue a suspended ticket from its saved checkpoint after human intervention."""
        now_iso = datetime.now(UTC).isoformat()
        async with self._lock:
            async with self._db.execute(
                "SELECT status, checkpoint_json FROM tickets WHERE ticket_id=?",
                (ticket_id,),
            ) as cur:
                row = await cur.fetchone()
            if row is None or str(row["status"]) != "suspended":
                return False

            cp: dict[str, Any] = json.loads(str(row["checkpoint_json"])) if row["checkpoint_json"] else {}
            if override_phase is not None:
                cp["resume_phase"] = override_phase.value
            if human_note:
                cp["human_note"] = human_note
            cp["human_resumed_at"] = now_iso

            await self._db.execute(
                "UPDATE tickets SET status='queued', checkpoint_json=?, updated_at=? WHERE ticket_id=?",
                (json.dumps(cp, ensure_ascii=False), now_iso, ticket_id),
            )
            await self._db.commit()
            return True

    async def get_status(self, ticket_id: str) -> str | None:
        async with self._db.execute("SELECT status FROM tickets WHERE ticket_id=?", (ticket_id,)) as cur:
            row = await cur.fetchone()
        return str(row["status"]) if row else None

    async def list_tickets(
        self,
        *,
        status: str | None = None,
        topic_id: str | None = None,
        limit: int = 50,
    ) -> list[TicketSummary]:
        """List tickets filtered by optional status and/or topic_id, newest updated first."""
        clauses: list[str] = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status)
        if topic_id:
            clauses.append("topic_id = ?")
            params.append(topic_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = (
            f"SELECT ticket_id, topic_id, type, priority, status, created_at, updated_at, "
            f"checkpoint_json, receipt_json FROM tickets {where} "
            f"ORDER BY updated_at DESC, priority_rank ASC LIMIT ?"
        )
        params.append(max(1, min(500, limit)))
        async with self._db.execute(query, tuple(params)) as cur:
            rows = await cur.fetchall()

        summaries: list[TicketSummary] = []
        for row in rows:
            cp = json.loads(str(row["checkpoint_json"])) if row["checkpoint_json"] else None
            human_req: dict[str, Any] | None = None
            outcome: str | None = None
            if row["receipt_json"]:
                try:
                    rec = json.loads(str(row["receipt_json"]))
                    outcome = str(rec.get("outcome")) if rec.get("outcome") else None
                    if isinstance(rec.get("human_action_required"), dict):
                        human_req = rec["human_action_required"]
                except ValueError:
                    pass
            summaries.append(
                TicketSummary(
                    ticket_id=str(row["ticket_id"]),
                    topic_id=str(row["topic_id"]),
                    type=str(row["type"]),
                    priority=str(row["priority"]),
                    status=str(row["status"]),
                    created_at=str(row["created_at"]),
                    updated_at=str(row["updated_at"]),
                    checkpoint=cp,
                    human_action_required=human_req,
                    outcome=outcome,
                )
            )
        return summaries

    async def claim_ticket(self, ticket_id: str) -> ClaimedTicket | None:
        """Atomically claim a specific queued ticket if its topic has no running Actor."""
        now_iso = datetime.now(UTC).isoformat()
        async with self._lock:
            query = """
                SELECT ticket_id, envelope_json, checkpoint_json
                FROM tickets t
                WHERE t.ticket_id = ?
                  AND t.status = 'queued'
                  AND NOT EXISTS (
                      SELECT 1 FROM tickets r WHERE r.topic_id = t.topic_id AND r.status = 'running'
                  )
                LIMIT 1
            """
            async with self._db.execute(query, (ticket_id,)) as cur:
                row = await cur.fetchone()
            if row is None:
                return None

            upd = await self._db.execute(
                "UPDATE tickets SET status='running', updated_at=? WHERE ticket_id=? AND status='queued'",
                (now_iso, ticket_id),
            )
            await self._db.commit()
            if upd.rowcount == 0:
                return None

            env = TicketEnvelope.model_validate_json(str(row["envelope_json"]))
            cp_raw = row["checkpoint_json"]
            checkpoint = json.loads(str(cp_raw)) if cp_raw else None
            return ClaimedTicket(envelope=env, checkpoint=checkpoint)
