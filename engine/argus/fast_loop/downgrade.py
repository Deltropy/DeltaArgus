"""Periodic L2/L3 -> L0a/L0b downgrade scanner respecting RECIPES.md cooldowns."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

from argus.contracts import (
    AcquisitionTier,
    TicketEnvelope,
    TicketOutcome,
    TicketPriority,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.fast_loop.scheduler import topological_active_topics
from argus.routing.classifier import classify_response
from argus.routing.http_client import DEFAULT_L0B_IMPERSONATE, GuardedHttpClient
from argus.routing.recipes import (
    is_in_downgrade_cooldown,
    lookup_recipe,
    update_recipes_md,
)
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.topic_engineer import DOWNGRADE_COOLDOWN_DAYS

DowngradeStatus = Literal[
    "skipped_cooldown",
    "skipped_no_seed",
    "viable_enqueued",
    "viable_dry_run",
    "downgraded",
    "blocked_cooldown_set",
]


@dataclass(frozen=True)
class DowngradeScanItem:
    topic_id: str
    domain: str
    current_tier: str
    status: DowngradeStatus
    recommended_tier: str | None = None
    ticket_id: str | None = None
    new_version: str | None = None
    detail: str = ""


@dataclass(frozen=True)
class DowngradeScanReport:
    scanned_at: str
    total_candidates: int
    skipped_cooldown: int
    viable_count: int
    downgraded_count: int
    cooldowns_recorded: int
    items: list[DowngradeScanItem] = field(default_factory=list)


def _seed_url_of(topic: TopicConfig) -> str:
    return str(topic.scope.get("api_endpoint") or topic.scope.get("seed_url") or "").strip()


def _domain_of(topic: TopicConfig) -> str:
    dom = topic.scope.get("source_domain")
    if isinstance(dom, str) and dom.strip():
        return dom.strip().lower()
    seed = _seed_url_of(topic)
    if seed:
        host = urlsplit(seed).hostname
        if host:
            return host.lower()
    return topic.topic_id


async def _probe_l0_viability(
    http_client: GuardedHttpClient,
    url: str,
) -> tuple[AcquisitionTier | None, str]:
    """Cheap zero-LLM probe checking whether L0a (httpx) or L0b (curl_cffi) can fetch cleanly."""
    last_reason = "blocked"
    for tier, imp in (
        (AcquisitionTier.L0A, None),
        (AcquisitionTier.L0B, DEFAULT_L0B_IMPERSONATE),
    ):
        try:
            resp = await http_client.get(url, impersonate=imp)
        except Exception as exc:  # noqa: BLE001
            last_reason = f"{tier.value} error: {str(exc)[:120]}"
            continue
        cls = classify_response(
            body=resp.text(),
            content_type=resp.headers.get("content-type", ""),
            asked_url=url,
            landed_url=resp.url,
            http_status=resp.status_code,
        )
        if cls.status == "ok":
            return tier, f"{tier.value} HTTP {resp.status_code} ok"
        last_reason = f"{tier.value} {cls.block_kind or cls.status}: {cls.reason}"
    return None, last_reason


async def run_downgrade_scan(
    *,
    workspace_root: Path,
    http_client: GuardedHttpClient | None = None,
    mailbox: TicketMailbox | None = None,
    engineer: Any | None = None,
    execute: bool = False,
    dry_run: bool = False,
    now: datetime | None = None,
) -> DowngradeScanReport:
    """Inspect active L2/L3 topics for L0a/L0b downgrade viability while honoring 30-day cooldowns."""
    ts = now or datetime.now(UTC)
    today: date = ts.date()
    client = http_client or GuardedHttpClient()
    active_topics = topological_active_topics(workspace_root)
    heavy_topics = [
        t for t in active_topics if t.active_tier in (AcquisitionTier.L2, AcquisitionTier.L3)
    ]

    items: list[DowngradeScanItem] = []
    skipped_cooldown = 0
    viable_count = 0
    downgraded_count = 0
    cooldowns_recorded = 0

    for topic in heavy_topics:
        domain = _domain_of(topic)
        recipe = lookup_recipe(workspace_root, domain)
        if is_in_downgrade_cooldown(recipe, today=today):
            skipped_cooldown += 1
            until = recipe.cooldown_until.isoformat() if recipe and recipe.cooldown_until else "active"
            items.append(
                DowngradeScanItem(
                    topic_id=topic.topic_id,
                    domain=domain,
                    current_tier=topic.active_tier.value,
                    status="skipped_cooldown",
                    detail=f"In RECIPES.md cooldown until {until}",
                )
            )
            continue

        seed_url = _seed_url_of(topic)
        if not seed_url:
            items.append(
                DowngradeScanItem(
                    topic_id=topic.topic_id,
                    domain=domain,
                    current_tier=topic.active_tier.value,
                    status="skipped_no_seed",
                    detail="No seed_url or api_endpoint configured",
                )
            )
            continue

        candidate_tier, detail = await _probe_l0_viability(client, seed_url)
        if candidate_tier is None:
            cooldown_until = (today + timedelta(days=DOWNGRADE_COOLDOWN_DAYS)).isoformat()
            if not dry_run:
                update_recipes_md(
                    workspace_root,
                    domain=domain,
                    active_tier=topic.active_tier,
                    downgrade_feasible=False,
                    notes=f"Downgrade scan blocked ({detail[:100]}); keep on {topic.active_tier.value}",
                    cooldown_until=cooldown_until,
                )
            cooldowns_recorded += 1
            items.append(
                DowngradeScanItem(
                    topic_id=topic.topic_id,
                    domain=domain,
                    current_tier=topic.active_tier.value,
                    status="blocked_cooldown_set",
                    detail=f"{detail}; cooldown until {cooldown_until}",
                )
            )
            continue

        viable_count += 1
        if dry_run or mailbox is None:
            items.append(
                DowngradeScanItem(
                    topic_id=topic.topic_id,
                    domain=domain,
                    current_tier=topic.active_tier.value,
                    status="viable_dry_run",
                    recommended_tier=candidate_tier.value,
                    detail=detail,
                )
            )
            continue

        day_bucket = today.isoformat()
        idem = hashlib.sha256(
            f"DOWNGRADE:{topic.topic_id}:{candidate_tier.value}:{day_bucket}".encode()
        ).hexdigest()[:20]
        ticket = TicketEnvelope(
            ticket_id=f"tkt_downgrade_{topic.topic_id}_{ts.strftime('%Y%m%d%H%M%S')}",
            type=TicketType.TOPIC_EXTEND,
            topic_id=topic.topic_id,
            idempotency_key=f"downgrade:{idem}",
            priority=TicketPriority.LOW,
            requester=TicketRequester(kind="fast_loop_monitor", ref_id="downgrade_scanner"),
            created_at=ts,
            payload={
                "downgrade_attempt": True,
                "force_tier": candidate_tier.value,
                "instruction": (
                    f"Downgrade acquisition from {topic.active_tier.value} to {candidate_tier.value} "
                    f"using direct HTTP (`http_client.get`) and verify via Detached Replay while "
                    "preserving all required_schema fields and fill rates."
                ),
            },
        )
        await mailbox.enqueue(ticket)

        new_ver: str | None = None
        status: DowngradeStatus = "viable_enqueued"
        if execute and engineer is not None:
            claimed = await mailbox.claim_next(topic_id=topic.topic_id)
            if claimed is not None:
                receipt, cp = await engineer.execute_ticket(claimed.envelope, checkpoint=claimed.checkpoint)
                await mailbox.settle(receipt, checkpoint=cp)
                if receipt.outcome == TicketOutcome.READY:
                    status = "downgraded"
                    new_ver = receipt.new_version
                    downgraded_count += 1
                else:
                    detail = f"{detail}; downgrade execution outcome={receipt.outcome.value}"

        items.append(
            DowngradeScanItem(
                topic_id=topic.topic_id,
                domain=domain,
                current_tier=topic.active_tier.value,
                status=status,
                recommended_tier=candidate_tier.value,
                ticket_id=ticket.ticket_id,
                new_version=new_ver,
                detail=detail,
            )
        )

    return DowngradeScanReport(
        scanned_at=ts.isoformat(),
        total_candidates=len(heavy_topics),
        skipped_cooldown=skipped_cooldown,
        viable_count=viable_count,
        downgraded_count=downgraded_count,
        cooldowns_recorded=cooldowns_recorded,
        items=items,
    )
