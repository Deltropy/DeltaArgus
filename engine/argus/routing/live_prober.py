"""Live ProbeBackend combining L0a direct HTTP, L1 Tavily clue search, and L2 Firecrawl rendering."""

from __future__ import annotations

from typing import Any

from argus.contracts import AcquisitionTier, TopicConfig
from argus.providers.search import FirecrawlScrapeClient, TavilySearchClient
from argus.routing.classifier import classify_response
from argus.routing.http_client import GuardedHttpClient
from argus.routing.probe import ProbeOutcome


class LiveProbeBackend:
    """Implements TopicEngineer's ProbeBackend using configured L0/L1/L2 clients."""

    def __init__(
        self,
        *,
        http_client: GuardedHttpClient | None = None,
        tavily: TavilySearchClient | None = None,
        firecrawl: FirecrawlScrapeClient | None = None,
    ) -> None:
        self._http = http_client or GuardedHttpClient()
        self._tavily = tavily
        self._firecrawl = firecrawl

    async def probe(
        self,
        topic: TopicConfig,
        *,
        target_tier: AcquisitionTier,
        context: dict[str, Any],
    ) -> ProbeOutcome:
        seed_url = str(topic.scope.get("api_endpoint") or topic.scope.get("seed_url") or "").strip()
        total_cost = 0.0

        # If no seed URL is declared, use L1 Tavily to discover the primary URL first.
        if not seed_url and self._tavily is not None:
            hits = await self._tavily.search(f"{topic.name} official", max_results=3)
            total_cost += 0.008
            if hits:
                seed_url = hits[0].url

        if not seed_url:
            return ProbeOutcome(
                status="error",
                tier_used=target_tier,
                reason="No seed_url/api_endpoint configured and L1 search unavailable or empty",
                cost_usd=total_cost,
            )

        if target_tier in (AcquisitionTier.L0A, AcquisitionTier.L0B):
            resp = await self._http.get(seed_url)
            body = resp.text()
            cls = classify_response(
                body=body,
                content_type=resp.headers.get("content-type", ""),
                asked_url=seed_url,
                landed_url=resp.url,
                http_status=resp.status_code,
            )
            if cls.status != "ok":
                return ProbeOutcome(
                    status=cls.status,
                    tier_used=target_tier,
                    block_kind=cls.block_kind,
                    reason=cls.reason,
                    cost_usd=total_cost,
                )
            return ProbeOutcome(
                status="ok",
                tier_used=target_tier,
                sample_records=[{"url": resp.url, "preview": body[:1200]}],
                cost_usd=total_cost,
            )

        if target_tier == AcquisitionTier.L2:
            if self._firecrawl is None:
                return ProbeOutcome(
                    status="error",
                    tier_used=AcquisitionTier.L2,
                    reason="Firecrawl API key not configured for L2 probing",
                    cost_usd=total_cost,
                )
            scraped = await self._firecrawl.scrape(seed_url)
            total_cost += scraped.cost_usd
            if not scraped.markdown.strip():
                return ProbeOutcome(
                    status="error",
                    tier_used=AcquisitionTier.L2,
                    reason="Firecrawl returned empty markdown",
                    cost_usd=total_cost,
                )
            return ProbeOutcome(
                status="ok",
                tier_used=AcquisitionTier.L2,
                sample_records=[{"url": scraped.url, "title": scraped.title, "markdown": scraped.markdown[:1800]}],
                cost_usd=total_cost,
            )

        return ProbeOutcome(
            status="error",
            tier_used=target_tier,
            reason=f"Tier {target_tier.value} requires local Patchright browser session",
            cost_usd=total_cost,
        )
