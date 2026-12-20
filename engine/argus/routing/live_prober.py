"""Live ProbeBackend combining L0a direct HTTP (with smart JSON schema sampling), L1 Tavily, and L2 Firecrawl."""

from __future__ import annotations

import json
from typing import Any

from argus.contracts import AcquisitionTier, TopicConfig
from argus.providers.router import SearchBackend
from argus.providers.search import FirecrawlScrapeClient, JinaReaderClient
from argus.routing.classifier import classify_response
from argus.routing.http_client import GuardedHttpClient
from argus.routing.probe import CapturedXhrCall, ProbeOutcome


def _compact_sample(value: Any, *, max_str: int = 140, max_items: int = 2, depth: int = 0) -> Any:
    """Shrink huge JSON payloads while preserving every key name and value type for LLM codegen."""
    if depth > 4:
        return "..."
    if isinstance(value, str):
        return value if len(value) <= max_str else value[:max_str] + "..."
    if isinstance(value, list):
        return [_compact_sample(v, max_str=max_str, max_items=max_items, depth=depth + 1) for v in value[:max_items]]
    if isinstance(value, dict):
        return {
            str(k): _compact_sample(v, max_str=max_str, max_items=max_items, depth=depth + 1)
            for k, v in list(value.items())[:25]
        }
    return value


class LiveProbeBackend:
    """Implements TopicEngineer's ProbeBackend using configured L0/L1/L2 clients."""

    def __init__(
        self,
        *,
        http_client: GuardedHttpClient | None = None,
        tavily: SearchBackend | None = None,
        firecrawl: FirecrawlScrapeClient | None = None,
        jina: JinaReaderClient | None = None,
    ) -> None:
        self._http = http_client or GuardedHttpClient()
        self._tavily = tavily
        self._firecrawl = firecrawl
        self._jina = jina

    async def probe(
        self,
        topic: TopicConfig,
        *,
        target_tier: AcquisitionTier,
        context: dict[str, Any],
    ) -> ProbeOutcome:
        seed_url = str(topic.scope.get("api_endpoint") or topic.scope.get("seed_url") or "").strip()
        total_cost = 0.0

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
            ctype = resp.headers.get("content-type", "")
            cls = classify_response(
                body=body,
                content_type=ctype,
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

            xhr_calls: list[CapturedXhrCall] = []
            sample_records: list[dict[str, Any]] = []
            if "json" in ctype.lower() or body.lstrip().startswith(("{", "[")):
                try:
                    parsed = json.loads(body)
                    compact = _compact_sample(parsed)
                    keys = list(parsed.keys())[:15] if isinstance(parsed, dict) else ["<list>"]
                    compact_str = json.dumps(compact, ensure_ascii=False)
                    xhr_calls.append(
                        CapturedXhrCall(
                            url=resp.url,
                            method="GET",
                            status_code=resp.status_code,
                            content_type=ctype,
                            request_headers={},
                            sample_json_keys=keys,
                            sample_preview=compact_str[:1600],
                        )
                    )
                    sample_records.append({"url": resp.url, "json_sample": compact})
                except json.JSONDecodeError:
                    sample_records.append({"url": resp.url, "preview": body[:1600]})
            else:
                sample_records.append({"url": resp.url, "preview": body[:1600]})

            return ProbeOutcome(
                status="ok",
                tier_used=target_tier,
                xhr_calls=xhr_calls,
                sample_records=sample_records,
                cost_usd=total_cost,
            )

        if target_tier == AcquisitionTier.L2:
            scrapers = [s for s in (self._firecrawl, self._jina) if s is not None]
            if not scrapers:
                return ProbeOutcome(
                    status="error",
                    tier_used=AcquisitionTier.L2,
                    reason="No L2 renderer (Firecrawl / Jina) configured for L2 probing",
                    cost_usd=total_cost,
                )
            last_err = "L2 renderer returned empty markdown"
            for scraper in scrapers:
                try:
                    scraped = await scraper.scrape(seed_url)
                    total_cost += scraped.cost_usd
                    if scraped.markdown.strip():
                        return ProbeOutcome(
                            status="ok",
                            tier_used=AcquisitionTier.L2,
                            sample_records=[{"url": scraped.url, "title": scraped.title, "markdown": scraped.markdown[:4000]}],
                            cost_usd=total_cost,
                        )
                except Exception as exc:  # noqa: BLE001 - failover from Firecrawl to Jina cleanly
                    last_err = str(exc)[:240]
            return ProbeOutcome(
                status="error",
                tier_used=AcquisitionTier.L2,
                reason=last_err,
                cost_usd=total_cost,
            )

        return ProbeOutcome(
            status="error",
            tier_used=target_tier,
            reason=f"Tier {target_tier.value} requires local Patchright browser session",
            cost_usd=total_cost,
        )
