"""Unified on-demand SearchRouter + AIHotSearchClient + Exa keyless parser.

Routes search queries on demand across:
- `TavilySearchClient` (primary L1 web search with domain filters)
- `ExaKeylessClient` (zero-key semantic search fallback)
- `AIHotSearchClient` (zero-key AIHOT `/api/v1/items` JSON API covering X, WeChat, and AI labs)
- `SocialDataXClient` (optional paid X/Twitter real-time search & X Articles)
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any, Literal, Protocol
from urllib.parse import urlencode

import httpx

from argus.contracts import AcquisitionTier
from argus.providers.search import ExaKeylessClient, SearchHit, TavilySearchClient
from argus.providers.socialdata import SocialDataXClient
from argus.routing.capabilities import CapabilityRegistry
from argus.storage.receipts import ProviderRejectedError

logger = logging.getLogger(__name__)

SearchChannel = Literal["auto", "web", "social_x", "aihot"]

_X_INTENT_RE = re.compile(
    r"(?:\bsite:(?:x|twitter)\.com\b|\bfrom:@?[A-Za-z0-9_]+\b|\btweet\b|\bx\.com\b|\btwitter\b)",
    re.IGNORECASE,
)
_AIHOT_INTENT_RE = re.compile(
    r"(?:\baihot\b|\b(?:openai|anthropic|claude|deepseek|gemini|qwen|llama|grok|mistral|nvidia|hugging\s*face|"
    r"llm|agentic|mcp|vllm|sora|codex|cursor|minimax)\b|大模型|智能体|人工智能|公众号)",
    re.IGNORECASE,
)
_EXA_URL_RE = re.compile(r"URL:\s*(https?://\S+)")
_EXA_TITLE_RE = re.compile(r"Title:\s*(.+)")


class SearchBackend(Protocol):
    async def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        search_depth: str = "basic",
        include_domains: list[str] | None = None,
        exclude_domains: list[str] | None = None,
    ) -> list[SearchHit]: ...


def parse_exa_keyless_hits(raw_text: str, *, max_results: int = 5) -> list[SearchHit]:
    """Parse Exa keyless MCP SSE / JSON-RPC response text into structured SearchHit objects."""
    if not raw_text.strip():
        return []
    combined_text = raw_text
    for line in raw_text.splitlines():
        if line.startswith("data:"):
            payload_str = line[5:].strip()
            try:
                obj = json.loads(payload_str)
            except ValueError:
                continue
            res = obj.get("result") if isinstance(obj, dict) else None
            content = res.get("content") if isinstance(res, dict) else None
            if isinstance(content, list):
                parts = [str(c.get("text") or "") for c in content if isinstance(c, dict)]
                if parts:
                    combined_text = "\n".join(parts)
                    break

    hits: list[SearchHit] = []
    seen: set[str] = set()
    blocks = re.split(r"\n(?=Title:\s*)", combined_text)
    for block in blocks:
        url_m = _EXA_URL_RE.search(block)
        if not url_m:
            continue
        url = url_m.group(1).strip().rstrip(".,)")
        if url in seen:
            continue
        seen.add(url)
        title_m = _EXA_TITLE_RE.search(block)
        title = title_m.group(1).strip() if title_m else url
        snippet = re.sub(r"\s+", " ", block).strip()[:400]
        hits.append(SearchHit(title=title[:180], url=url, snippet=snippet, score=0.75))
        if len(hits) >= max_results:
            break
    return hits


class AIHotSearchClient:
    """Zero-key client for AIHOT's official programmatic JSON API (`/api/v1/items`, `/api/v1/hot-topics`).

    Covers X(Twitter), WeChat Official Accounts, RSS, and official AI/tech lab sources curated by AIHOT.
    Uses `User-Agent: aihot-api/2.0.0` and gzip compression as required by AIHOT's API policy.
    """

    def __init__(
        self,
        *,
        base_url: str = "https://aihot.news",
        timeout_sec: float = 20.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout_sec = timeout_sec
        self._transport = transport

    def _headers(self) -> dict[str, str]:
        return {
            "User-Agent": "aihot-api/2.0.0",
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
        }

    async def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        mode: Literal["selected", "all"] = "all",
        window: Literal["24h", "7d"] = "7d",
        lang: Literal["zh", "en"] = "zh",
    ) -> list[SearchHit]:
        params = urlencode(
            {
                "q": query,
                "mode": mode,
                "window": window,
                "limit": max(1, min(30, max_results)),
                "lang": lang,
            }
        )
        async with httpx.AsyncClient(timeout=self._timeout_sec, transport=self._transport) as client:
            resp = await client.get(f"{self._base_url}/api/v1/items?{params}", headers=self._headers())
        if resp.status_code < 200 or resp.status_code >= 300:
            raise ProviderRejectedError(
                f"aihot HTTP {resp.status_code}: {resp.text[:240]}",
                status_code=resp.status_code,
                retryable=resp.status_code >= 500 or resp.status_code == 429,
            )
        data = resp.json()
        raw_items = data.get("items") if isinstance(data, dict) else []
        if not isinstance(raw_items, list):
            return []

        hits: list[SearchHit] = []
        for item in raw_items[:max_results]:
            if not isinstance(item, dict):
                continue
            links_raw = item.get("links")
            links: dict[str, Any] = links_raw if isinstance(links_raw, dict) else {}
            url = str(links.get("original") or links.get("aihot") or "").strip()
            if not url:
                continue
            source_raw = item.get("source")
            source_name = str(source_raw.get("name") or "") if isinstance(source_raw, dict) else ""
            title = str(item.get("title") or item.get("originalTitle") or url).strip()
            summary = str(item.get("summary") or item.get("reason") or "").strip()
            if source_name:
                summary = f"[{source_name}] {summary}".strip()
            raw_score = item.get("score")
            norm_score = min(1.0, max(0.1, float(raw_score) / 100.0)) if isinstance(raw_score, (int, float)) else 0.7
            hits.append(SearchHit(title=title[:200], url=url, snippet=summary[:420], score=round(norm_score, 4)))
        return hits

    async def get_hot_topics(self, *, limit: int = 10) -> list[dict[str, Any]]:
        async with httpx.AsyncClient(timeout=self._timeout_sec, transport=self._transport) as client:
            resp = await client.get(f"{self._base_url}/api/v1/hot-topics", headers=self._headers())
        if resp.status_code < 200 or resp.status_code >= 300:
            raise ProviderRejectedError(
                f"aihot hot-topics HTTP {resp.status_code}: {resp.text[:240]}",
                status_code=resp.status_code,
                retryable=resp.status_code >= 500 or resp.status_code == 429,
            )
        data = resp.json()
        items = data.get("topics") or data.get("items") or []
        return [x for x in items[:limit] if isinstance(x, dict)] if isinstance(items, list) else []


class SearchRouter:
    """On-demand multi-engine search router combining Tavily, Exa keyless, AIHOT, and SocialData (X)."""

    def __init__(
        self,
        *,
        tavily: TavilySearchClient | None = None,
        exa: ExaKeylessClient | None = None,
        aihot: AIHotSearchClient | None = None,
        socialdata: SocialDataXClient | None = None,
        registry: CapabilityRegistry | None = None,
    ) -> None:
        self._tavily = tavily
        self._exa = exa
        self._aihot = aihot
        self._socialdata = socialdata
        self._registry = registry

    def _record_outcome(self, cap_id: str, *, success: bool, started_at: float) -> None:
        if self._registry is None:
            return
        latency_ms = max(1.0, (time.perf_counter() - started_at) * 1000.0)
        self._registry.record_outcome(cap_id, success=success, latency_ms=latency_ms)

    def _ordered_web_engines(self, *, domain_hint: str | None, needs_domain_filter: bool) -> list[str]:
        available: list[str] = []
        if self._tavily is not None:
            available.append("tavily_search")
        if self._exa is not None:
            available.append("exa_keyless_search")
        if not available or self._registry is None:
            return available
        ranked = [
            e.id
            for e in self._registry.rank_for_tier(
                AcquisitionTier.L1,
                domain=domain_hint,
                available_ids=set(available),
            )
        ]
        for cid in available:
            if cid not in ranked:
                ranked.append(cid)
        if needs_domain_filter and "tavily_search" in ranked:
            tavily_entry = self._registry.get("tavily_search")
            if tavily_entry is None or tavily_entry.health.success_rate_7d >= 0.4:
                ranked.remove("tavily_search")
                ranked.insert(0, "tavily_search")
        return ranked

    def _merge_dedup(self, groups: list[list[SearchHit]], max_results: int) -> list[SearchHit]:
        seen: set[str] = set()
        merged: list[SearchHit] = []
        for group in groups:
            for h in group:
                if h.url and h.url not in seen:
                    seen.add(h.url)
                    merged.append(h)
                    if len(merged) >= max_results:
                        return merged
        return merged

    async def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        search_depth: str = "basic",
        include_domains: list[str] | None = None,
        exclude_domains: list[str] | None = None,
        channel: SearchChannel = "auto",
    ) -> list[SearchHit]:
        """Dispatch query on demand to the highest-signal available engine(s) with automatic failover."""
        groups: list[list[SearchHit]] = []

        want_x = channel == "social_x" or (channel == "auto" and bool(_X_INTENT_RE.search(query)))
        want_aihot = channel == "aihot" or (
            channel == "auto" and not include_domains and bool(_AIHOT_INTENT_RE.search(query))
        )

        # 1. On-demand X/Twitter search via SocialData (when X intent detected & key configured)
        if want_x and self._socialdata is not None and not self._socialdata.bucket_in_storm("search"):
            t0 = time.perf_counter()
            try:
                x_hits = await self._socialdata.search_as_hits(query, max_results=max_results)
                self._record_outcome("socialdata_x", success=bool(x_hits), started_at=t0)
                if x_hits:
                    groups.append(x_hits)
                    if channel == "social_x":
                        return self._merge_dedup(groups, max_results)
            except Exception as exc:  # noqa: BLE001 - degrade gracefully to web search
                self._record_outcome("socialdata_x", success=False, started_at=t0)
                logger.debug("SocialData X search failed, falling back to web: %s", exc)

        # 2. On-demand AIHOT curated search (X + WeChat + AI labs, zero-key)
        if want_aihot and self._aihot is not None:
            t0 = time.perf_counter()
            try:
                ah_hits = await self._aihot.search(query, max_results=min(3, max_results))
                self._record_outcome("aihot_api", success=bool(ah_hits), started_at=t0)
                if ah_hits:
                    groups.append(ah_hits)
                    if channel == "aihot":
                        return self._merge_dedup(groups, max_results)
            except Exception as exc:  # noqa: BLE001 - degrade gracefully to web search
                self._record_outcome("aihot_api", success=False, started_at=t0)
                logger.debug("AIHOT search failed, falling back to web: %s", exc)

        # 3. Dynamically ranked L1 web search engines (Tavily / Exa keyless) with health feedback
        domain_hint = include_domains[0] if include_domains else None
        needs_domain_filter = bool(include_domains or exclude_domains)
        web_hits: list[SearchHit] = []
        for engine_id in self._ordered_web_engines(
            domain_hint=domain_hint,
            needs_domain_filter=needs_domain_filter,
        ):
            if web_hits:
                break
            t0 = time.perf_counter()
            if engine_id == "tavily_search" and self._tavily is not None:
                try:
                    web_hits = await self._tavily.search(
                        query,
                        max_results=max_results,
                        search_depth=search_depth,
                        include_domains=include_domains,
                        exclude_domains=exclude_domains,
                    )
                    self._record_outcome("tavily_search", success=bool(web_hits), started_at=t0)
                except Exception as exc:  # noqa: BLE001 - failover to next L1 engine
                    self._record_outcome("tavily_search", success=False, started_at=t0)
                    logger.debug("Tavily search failed, failing over: %s", exc)
            elif engine_id == "exa_keyless_search" and self._exa is not None:
                try:
                    raw_exa = await self._exa.search(query, num_results=max_results)
                    web_hits = parse_exa_keyless_hits(raw_exa, max_results=max_results)
                    self._record_outcome("exa_keyless_search", success=bool(web_hits), started_at=t0)
                except Exception as exc:  # noqa: BLE001 - best-effort fallback
                    self._record_outcome("exa_keyless_search", success=False, started_at=t0)
                    logger.debug("Exa keyless fallback failed: %s", exc)

        if web_hits:
            groups.append(web_hits)
        return self._merge_dedup(groups, max_results)
