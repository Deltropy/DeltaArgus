"""L1 Search (Tavily, Exa keyless) and L2 JS Rendering (Firecrawl) adapters with receipt billing."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx

from argus.storage.receipts import (
    CallOutcome,
    PaidReceiptLedger,
    ProviderRejectedError,
    ReceiptRequest,
)


@dataclass(frozen=True)
class SearchHit:
    title: str
    url: str
    snippet: str
    score: float = 0.0


@dataclass(frozen=True)
class FirecrawlScrapeResult:
    url: str
    markdown: str
    title: str | None
    status_code: int
    cost_usd: float
    reused: bool


class TavilySearchClient:
    """L1 Web Search adapter via Tavily REST API."""

    def __init__(
        self,
        *,
        api_key: str,
        ledger: PaidReceiptLedger | None = None,
        timeout_sec: float = 25.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._api_key = api_key
        self._ledger = ledger
        self._timeout_sec = timeout_sec
        self._transport = transport

    async def search(
        self,
        query: str,
        *,
        max_results: int = 5,
        search_depth: str = "basic",
        include_domains: list[str] | None = None,
        exclude_domains: list[str] | None = None,
    ) -> list[SearchHit]:
        req_body: dict[str, Any] = {
            "api_key": self._api_key,
            "query": query,
            "max_results": max_results,
            "search_depth": search_depth,
        }
        if include_domains:
            req_body["include_domains"] = include_domains
        if exclude_domains:
            req_body["exclude_domains"] = exclude_domains

        async def _raw_call() -> CallOutcome:
            async with httpx.AsyncClient(timeout=self._timeout_sec, transport=self._transport) as client:
                resp = await client.post("https://api.tavily.com/search", json=req_body)
            if resp.status_code < 200 or resp.status_code >= 300:
                spending = resp.status_code in (402, 429) and "limit" in resp.text.lower()
                raise ProviderRejectedError(
                    f"tavily HTTP {resp.status_code}: {resp.text[:300]}",
                    status_code=resp.status_code,
                    retryable=resp.status_code >= 500 or (resp.status_code == 429 and not spending),
                    spending_refused=spending,
                )
            data = resp.json()
            cost = 0.016 if search_depth == "advanced" else 0.008
            return CallOutcome(response=data, cost_usd=cost)

        if self._ledger is None:
            data = (await _raw_call()).response
        else:
            res = await self._ledger.execute(
                ReceiptRequest(
                    service="tavily",
                    purpose="l1_search",
                    identity={
                        "q": query,
                        "n": max_results,
                        "depth": search_depth,
                        "domains": include_domains or [],
                        "exclude": exclude_domains or [],
                    },
                ),
                _raw_call,
            )
            data = res.response

        hits: list[SearchHit] = []
        for item in data.get("results") or []:
            if not isinstance(item, dict):
                continue
            hits.append(
                SearchHit(
                    title=str(item.get("title") or ""),
                    url=str(item.get("url") or ""),
                    snippet=str(item.get("content") or ""),
                    score=float(item.get("score") or 0.0),
                )
            )
        return hits


class ExaKeylessClient:
    """L1 semantic search via Exa public keyless MCP endpoint (zero API key required)."""

    ENDPOINT = "https://mcp.exa.ai/mcp"

    def __init__(
        self,
        *,
        timeout_sec: float = 25.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._timeout_sec = timeout_sec
        self._transport = transport

    async def search(self, query: str, *, num_results: int = 5) -> str:
        rpc_payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "web_search_exa",
                "arguments": {"query": query, "numResults": num_results},
            },
        }
        async with httpx.AsyncClient(timeout=self._timeout_sec, transport=self._transport) as client:
            resp = await client.post(
                self.ENDPOINT,
                headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
                json=rpc_payload,
            )
        if resp.status_code < 200 or resp.status_code >= 300:
            raise ProviderRejectedError(
                f"exa_keyless HTTP {resp.status_code}: {resp.text[:300]}",
                status_code=resp.status_code,
                retryable=resp.status_code >= 500 or resp.status_code == 429,
            )
        return resp.text


class FirecrawlScrapeClient:
    """L2 JS-rendering Markdown scraper via Firecrawl REST API."""

    def __init__(
        self,
        *,
        api_key: str,
        ledger: PaidReceiptLedger | None = None,
        timeout_sec: float = 45.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._api_key = api_key
        self._ledger = ledger
        self._timeout_sec = timeout_sec
        self._transport = transport

    async def scrape(self, url: str, *, only_main_content: bool = True) -> FirecrawlScrapeResult:
        req_body = {
            "url": url,
            "formats": ["markdown"],
            "onlyMainContent": only_main_content,
        }

        async def _raw_call() -> CallOutcome:
            async with httpx.AsyncClient(timeout=self._timeout_sec, transport=self._transport) as client:
                resp = await client.post(
                    "https://api.firecrawl.dev/v2/scrape",
                    headers={
                        "Authorization": f"Bearer {self._api_key}",
                        "Content-Type": "application/json",
                    },
                    json=req_body,
                )
            if resp.status_code < 200 or resp.status_code >= 300:
                spending = resp.status_code == 402 or (resp.status_code == 429 and "credit" in resp.text.lower())
                raise ProviderRejectedError(
                    f"firecrawl HTTP {resp.status_code}: {resp.text[:300]}",
                    status_code=resp.status_code,
                    retryable=resp.status_code >= 500 or (resp.status_code == 429 and not spending),
                    spending_refused=spending,
                )
            return CallOutcome(response=resp.json(), cost_usd=0.004)

        if self._ledger is None:
            out = await _raw_call()
            data = out.response
            reused = False
            cost = out.cost_usd
        else:
            res = await self._ledger.execute(
                ReceiptRequest(
                    service="firecrawl",
                    purpose="l2_scrape",
                    identity={"url": url, "main": only_main_content},
                ),
                _raw_call,
            )
            data = res.response
            reused = res.reused
            cost = 0.0 if reused else 0.004

        inner = data.get("data") or {}
        meta = inner.get("metadata") or {}
        return FirecrawlScrapeResult(
            url=str(meta.get("sourceURL") or url),
            markdown=str(inner.get("markdown") or ""),
            title=str(meta["title"]) if meta.get("title") else None,
            status_code=int(meta.get("statusCode") or 200),
            cost_usd=cost,
            reused=reused,
        )
