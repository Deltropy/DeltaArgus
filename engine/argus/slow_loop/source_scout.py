"""A6 Proactive Source Scout: discovers, L0-probes, scores, and promotes new/replacement sources."""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

import aiosqlite

from argus.contracts import (
    AcquisitionTier,
    PageBlockKind,
    TicketEnvelope,
    TicketPriority,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.providers.router import SearchBackend
from argus.providers.search import SearchHit
from argus.routing.classifier import classify_response
from argus.routing.http_client import GuardedHttpClient
from argus.routing.sources import SourceRegistry, SourceRegistryEntry, SourceTier
from argus.slow_loop.mailbox import TicketMailbox

_LOW_QUALITY_DOMAINS = frozenset(
    {
        "facebook.com",
        "instagram.com",
        "tiktok.com",
        "x.com",
        "twitter.com",
        "reddit.com",
        "quora.com",
        "youtube.com",
        "pinterest.com",
        "zhihu.com",
        "xiaohongshu.com",
        "collegedunia.com",
    }
)
_GOV_SUFFIXES = (".gov", ".gov.au", ".gov.uk", ".gov.cn", ".go.jp", ".europa.eu", ".bund.de")
_EDU_SUFFIXES = (".edu", ".edu.au", ".ac.uk", ".edu.cn", ".ac.jp")
_API_HINTS = ("/api/", "api.", "dataportal.", "data.", "rss", "feed", ".json", "registry")
logger = logging.getLogger(__name__)


def _infer_candidate_tier(domain: str) -> tuple[SourceTier, str]:
    low = domain.lower()
    if any(low.endswith(suf) for suf in _GOV_SUFFIXES):
        return "T1", "Scout-discovered official government domain"
    if any(low.endswith(suf) for suf in _EDU_SUFFIXES):
        return "T1_5", "Scout-discovered official academic institution domain"
    return "T2", "Scout-discovered third-party or community source"


def _score_candidate(hit: SearchHit, domain: str, *, l0_ok: bool) -> float:
    low_dom = domain.lower()
    low_url = hit.url.lower()
    score = 0.45
    if any(low_dom.endswith(suf) for suf in _GOV_SUFFIXES):
        score += 0.25
    elif any(low_dom.endswith(suf) for suf in _EDU_SUFFIXES):
        score += 0.18
    if any(tok in low_url for tok in _API_HINTS):
        score += 0.12
    if l0_ok:
        score += 0.10
    score += min(0.08, max(0.0, hit.score) * 0.08)
    return round(min(1.0, score), 4)


@dataclass(frozen=True)
class ScoutCandidate:
    candidate_id: str
    topic_id: str
    domain: str
    url: str
    title: str
    snippet: str
    l0_probe_ok: bool
    recommended_tier: str
    initial_score: float
    status: Literal["discovered", "verified", "promoted", "rejected"]
    ticket_id: str | None = None


@dataclass(frozen=True)
class ScoutReport:
    topic_id: str
    scouted_at: str
    queries_run: int
    candidates_found: int
    promoted_count: int
    candidates: list[ScoutCandidate] = field(default_factory=list)


class SourceScout:
    """Proactively discovers new or replacement sources for active/degraded/retired Topics."""

    def __init__(
        self,
        *,
        db: aiosqlite.Connection,
        workspace_root: Path,
        search_backend: SearchBackend,
        http_client: GuardedHttpClient | None = None,
        mailbox: TicketMailbox | None = None,
        source_registry: SourceRegistry | None = None,
    ) -> None:
        self._db = db
        self._workspace_root = workspace_root
        self._search = search_backend
        self._http = http_client or GuardedHttpClient()
        self._mailbox = mailbox
        self._registry = source_registry or SourceRegistry.load(
            workspace_root / "registry" / "sources.yaml"
        )

    async def _probe_candidate(self, url: str) -> tuple[bool, AcquisitionTier]:
        try:
            resp = await self._http.get(url)
            cls = classify_response(
                body=resp.text(),
                content_type=resp.headers.get("content-type", ""),
                asked_url=url,
                landed_url=resp.url,
                http_status=resp.status_code,
            )
            if cls.status == "ok":
                return True, AcquisitionTier.L0A
            if cls.block_kind == PageBlockKind.WAF:
                return False, AcquisitionTier.L0B
            if cls.block_kind == PageBlockKind.SPA_SHELL:
                return False, AcquisitionTier.L2
            if cls.block_kind in (PageBlockKind.CAPTCHA, PageBlockKind.LOGIN_REDIRECT):
                return False, AcquisitionTier.L3
        except Exception as exc:  # noqa: BLE001
            logger.debug("SourceScout L0 probe failed for %s: %s", url, exc)
        return False, AcquisitionTier.L2

    async def scout_for_topic(
        self,
        topic: TopicConfig,
        *,
        max_candidates: int = 5,
        promote: bool = False,
        promote_min_score: float = 0.70,
        replace_retired_source: str | None = None,
        now: datetime | None = None,
    ) -> ScoutReport:
        """Search L1 for new candidate sources, filter retired/known domains, L0-probe, and optionally promote."""
        ts = now or datetime.now(UTC)
        queries_raw = topic.scope.get("search_queries")
        queries = [str(q).strip() for q in queries_raw if str(q).strip()] if isinstance(queries_raw, list) else []
        if not queries:
            queries = [f"{topic.name} official API OR portal OR registry"]

        known_urls: set[str] = set()
        for k in ("seed_url", "api_endpoint"):
            v = topic.scope.get(k)
            if isinstance(v, str) and v.strip():
                known_urls.add(v.strip())
        for u in topic.scope.get("candidate_urls") or []:
            if isinstance(u, str) and u.strip():
                known_urls.add(u.strip())

        retired_doms = self._registry.retired_domains()
        if replace_retired_source:
            rd = replace_retired_source.strip().lower()
            retired_doms.add(rd)
            retired_doms.add(rd.removeprefix("www."))

        existing_dom = str(topic.scope.get("source_domain") or "").strip().lower()
        seen_urls: set[str] = set(known_urls)
        raw_hits: list[SearchHit] = []
        queries_run = 0

        for q in queries[:2]:
            queries_run += 1
            try:
                hits = await self._search.search(
                    q,
                    max_results=max(4, max_candidates * 2),
                    exclude_domains=sorted(_LOW_QUALITY_DOMAINS),
                )
            except Exception as exc:  # noqa: BLE001
                logger.debug("SourceScout search query failed (%s): %s", q, exc)
                continue
            for hit in hits:
                url = hit.url.strip()
                if not url or url in seen_urls or url.lower().endswith(".pdf"):
                    continue
                host = (urlsplit(url).hostname or "").lower()
                if not host:
                    continue
                bare = host.removeprefix("www.")
                if bare in _LOW_QUALITY_DOMAINS or host in retired_doms or bare in retired_doms:
                    continue
                if replace_retired_source and existing_dom and bare == existing_dom.removeprefix("www."):
                    continue
                seen_urls.add(url)
                raw_hits.append(hit)

        candidates: list[ScoutCandidate] = []
        promoted_count = 0
        for hit in raw_hits[: max(1, max_candidates)]:
            host = (urlsplit(hit.url).hostname or "").lower()
            l0_ok, rec_tier = await self._probe_candidate(hit.url)
            score = _score_candidate(hit, host, l0_ok=l0_ok)
            cid = f"cand_{hashlib.sha256(f'{topic.topic_id}:{hit.url}'.encode()).hexdigest()[:14]}"
            status: Literal["discovered", "verified", "promoted", "rejected"] = (
                "verified" if l0_ok else "discovered"
            )
            ticket_id: str | None = None
            promoted_at: str | None = None

            if promote and score >= promote_min_score:
                inferred_tier, rationale = _infer_candidate_tier(host)
                existing_entry = self._registry.resolve(host)
                if existing_entry.tier == "unknown":
                    self._registry.upsert_entry(
                        SourceRegistryEntry(
                            source_id=host,
                            domain=host,
                            publisher=hit.title[:80] or host,
                            tier=inferred_tier,
                            tier_rationale=rationale,
                            version="1.0",
                            access_scope="public" if inferred_tier == "T1" else "internal",
                            retention_policy="keep_90d",
                            lifecycle_status="active",
                            score=score,
                        ),
                        persist=True,
                    )
                status = "promoted"
                promoted_at = ts.isoformat()
                promoted_count += 1

                if self._mailbox is not None:
                    day_bucket = ts.strftime("%Y-%m-%d")
                    idem = hashlib.sha256(
                        f"SCOUT:{topic.topic_id}:{hit.url}:{day_bucket}".encode()
                    ).hexdigest()[:20]
                    action_verb = (
                        f"Replace retired source `{replace_retired_source}` with"
                        if replace_retired_source
                        else "Integrate newly discovered high-authority source"
                    )
                    tkt = TicketEnvelope(
                        ticket_id=f"tkt_scout_{topic.topic_id}_{ts.strftime('%Y%m%d%H%M%S')}_{promoted_count}",
                        type=TicketType.TOPIC_EXTEND,
                        topic_id=topic.topic_id,
                        idempotency_key=f"scout:{idem}",
                        priority=TicketPriority.URGENT if replace_retired_source else TicketPriority.LOW,
                        requester=TicketRequester(kind="fast_loop_monitor", ref_id="source_scout"),
                        created_at=ts,
                        payload={
                            "instruction": (
                                f"{action_verb} `{hit.url}` (domain={host}, recommended_tier={rec_tier.value}, "
                                f"score={score}). Preserve existing required_schema and verify via Detached Replay."
                            ),
                            "candidate_url": hit.url,
                            "candidate_domain": host,
                            "replaced_source": replace_retired_source,
                        },
                    )
                    if await self._mailbox.enqueue(tkt):
                        ticket_id = tkt.ticket_id

            await self._db.execute(
                """
                INSERT INTO source_candidates
                    (candidate_id, topic_id, domain, url, title, snippet, discovered_via,
                     l0_probe_ok, recommended_tier, initial_score, status, discovered_at, promoted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(topic_id, url) DO UPDATE SET
                    l0_probe_ok=excluded.l0_probe_ok,
                    recommended_tier=excluded.recommended_tier,
                    initial_score=excluded.initial_score,
                    status=excluded.status,
                    promoted_at=COALESCE(excluded.promoted_at, source_candidates.promoted_at)
                """,
                (
                    cid,
                    topic.topic_id,
                    host,
                    hit.url,
                    hit.title[:200],
                    hit.snippet[:400],
                    "replacement_scout" if replace_retired_source else "periodic_scout",
                    1 if l0_ok else 0,
                    rec_tier.value,
                    score,
                    status,
                    ts.isoformat(),
                    promoted_at,
                ),
            )
            candidates.append(
                ScoutCandidate(
                    candidate_id=cid,
                    topic_id=topic.topic_id,
                    domain=host,
                    url=hit.url,
                    title=hit.title[:200],
                    snippet=hit.snippet[:400],
                    l0_probe_ok=l0_ok,
                    recommended_tier=rec_tier.value,
                    initial_score=score,
                    status=status,
                    ticket_id=ticket_id,
                )
            )

        await self._db.commit()
        candidates.sort(key=lambda c: (-c.initial_score, c.domain))
        return ScoutReport(
            topic_id=topic.topic_id,
            scouted_at=ts.isoformat(),
            queries_run=queries_run,
            candidates_found=len(candidates),
            promoted_count=promoted_count,
            candidates=candidates,
        )
