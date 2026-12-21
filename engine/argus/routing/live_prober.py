"""Live ProbeBackend combining L0a httpx, L0b curl_cffi TLS, L1 Search, L2 renderers, and L3 Patchright XHR."""

from __future__ import annotations

import json
import time
from typing import Any, Protocol
from urllib.parse import urlsplit

from argus.contracts import AcquisitionTier, TopicConfig
from argus.providers.router import SearchBackend
from argus.providers.search import FirecrawlScrapeClient, JinaReaderClient
from argus.routing.classifier import classify_response
from argus.routing.http_client import DEFAULT_L0B_IMPERSONATE, GuardedHttpClient
from argus.routing.probe import CapturedXhrCall, ProbeOutcome


class XhrSniffer(Protocol):
    async def sniff_json_xhr(self, url: str) -> list[CapturedXhrCall]: ...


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
    """Implements TopicEngineer's ProbeBackend using L0a/L0b/L1/L2/L3 clients and optional CapabilityRegistry."""

    def __init__(
        self,
        *,
        http_client: GuardedHttpClient | None = None,
        tavily: SearchBackend | None = None,
        firecrawl: FirecrawlScrapeClient | None = None,
        jina: JinaReaderClient | None = None,
        l3_sniffer: XhrSniffer | None = None,
        registry: Any | None = None,
    ) -> None:
        self._http = http_client or GuardedHttpClient()
        self._tavily = tavily
        self._firecrawl = firecrawl
        self._jina = jina
        self._l3_sniffer = l3_sniffer
        self._registry = registry

    def _record_capability(self, cap_id: str, *, success: bool, started_at: float) -> None:
        if self._registry is None:
            return
        latency_ms = max(1.0, (time.perf_counter() - started_at) * 1000.0)
        self._registry.record_outcome(cap_id, success=success, latency_ms=latency_ms)

    def _ordered_l2_scrapers(self, domain: str | None) -> list[tuple[str, Any]]:
        available: dict[str, Any] = {}
        if self._firecrawl is not None:
            available["firecrawl_cloud"] = self._firecrawl
        if self._jina is not None:
            available["jina_reader"] = self._jina
        if not available:
            return []
        if self._registry is not None:
            ranked = self._registry.rank_for_tier(
                AcquisitionTier.L2,
                domain=domain,
                available_ids=set(available),
            )
            ordered = [(entry.id, available[entry.id]) for entry in ranked if entry.id in available]
            for cap_id, scraper in available.items():
                if all(cid != cap_id for cid, _ in ordered):
                    ordered.append((cap_id, scraper))
            return ordered
        return list(available.items())

    async def probe(
        self,
        topic: TopicConfig,
        *,
        target_tier: AcquisitionTier,
        context: dict[str, Any],
    ) -> ProbeOutcome:
        candidate_override = str(context.get("candidate_url") or "").strip()
        seed_url = candidate_override or str(
            topic.scope.get("api_endpoint") or topic.scope.get("seed_url") or ""
        ).strip()
        candidate_dom = str(context.get("candidate_domain") or "").strip().lower()
        domain = (
            candidate_dom
            or ((urlsplit(candidate_override).hostname or "").lower() if candidate_override else "")
            or str(topic.scope.get("source_domain") or "").strip().lower()
            or None
        )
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
            cap_id = "http_impersonate_adaptive" if target_tier == AcquisitionTier.L0B else "http_direct"
            t0 = time.perf_counter()
            try:
                resp = await self._http.get(
                    seed_url,
                    impersonate=DEFAULT_L0B_IMPERSONATE if target_tier == AcquisitionTier.L0B else None,
                )
            except Exception as exc:  # noqa: BLE001
                self._record_capability(cap_id, success=False, started_at=t0)
                return ProbeOutcome(
                    status="error",
                    tier_used=target_tier,
                    reason=str(exc)[:240],
                    cost_usd=total_cost,
                )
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
                self._record_capability(cap_id, success=False, started_at=t0)
                return ProbeOutcome(
                    status=cls.status,
                    tier_used=target_tier,
                    block_kind=cls.block_kind,
                    reason=cls.reason,
                    cost_usd=total_cost,
                )

            self._record_capability(cap_id, success=True, started_at=t0)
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
            scrapers = self._ordered_l2_scrapers(domain)
            if not scrapers:
                return ProbeOutcome(
                    status="error",
                    tier_used=AcquisitionTier.L2,
                    reason="No L2 renderer (Firecrawl / Jina) configured for L2 probing",
                    cost_usd=total_cost,
                )
            fresh_urls: list[str] = []
            if str(context.get("ticket_type") or "").upper() == "TOPIC_HEAL" and self._tavily is not None:
                queries = topic.scope.get("search_queries")
                if isinstance(queries, list) and queries:
                    existing = set(topic.scope.get("candidate_urls") or [])
                    src_dom = str(topic.scope.get("source_domain") or "").lower()
                    include_doms: list[str] | None = None
                    for suffix in (".edu.au", ".gov.au", ".gov.uk", ".gov", ".edu"):
                        if src_dom.endswith(suffix):
                            include_doms = [suffix.lstrip(".")]
                            break
                    try:
                        hits = await self._tavily.search(
                            str(queries[0]),
                            max_results=6,
                            include_domains=include_doms,
                        )
                        total_cost += 0.008
                        fresh_urls = [
                            h.url
                            for h in hits
                            if h.url
                            and h.url not in existing
                            and not h.url.lower().endswith(".pdf")
                        ][:5]
                    except Exception:  # noqa: BLE001, S110 - best-effort replacement discovery
                        pass

            last_err = "L2 renderer returned empty markdown"
            for cap_id, scraper in scrapers:
                t0 = time.perf_counter()
                try:
                    scraped = await scraper.scrape(seed_url)
                    total_cost += scraped.cost_usd
                    if scraped.markdown.strip():
                        self._record_capability(cap_id, success=True, started_at=t0)
                        samples: list[dict[str, Any]] = [
                            {"url": scraped.url, "title": scraped.title, "markdown": scraped.markdown[:4000]}
                        ]
                        if fresh_urls:
                            samples.append(
                                {
                                    "note": "Fresh replacement URLs discovered during TOPIC_HEAL (use these to replace any 404/dead candidate_urls)",
                                    "fresh_replacement_urls": fresh_urls,
                                }
                            )
                        return ProbeOutcome(
                            status="ok",
                            tier_used=AcquisitionTier.L2,
                            sample_records=samples,
                            cost_usd=total_cost,
                        )
                    self._record_capability(cap_id, success=False, started_at=t0)
                except Exception as exc:  # noqa: BLE001 - failover cleanly to next L2 renderer
                    self._record_capability(cap_id, success=False, started_at=t0)
                    last_err = str(exc)[:240]
            return ProbeOutcome(
                status="error",
                tier_used=AcquisitionTier.L2,
                reason=last_err,
                cost_usd=total_cost,
            )

        if target_tier == AcquisitionTier.L3:
            if self._l3_sniffer is None:
                return ProbeOutcome(
                    status="error",
                    tier_used=AcquisitionTier.L3,
                    reason="No L3 PatchrightXhrSniffer configured for L3 probing",
                    cost_usd=total_cost,
                )
            t0 = time.perf_counter()
            try:
                captured = await self._l3_sniffer.sniff_json_xhr(seed_url)
            except Exception as exc:  # noqa: BLE001
                self._record_capability("patchright_local_cdp", success=False, started_at=t0)
                return ProbeOutcome(
                    status="error",
                    tier_used=AcquisitionTier.L3,
                    reason=f"L3 XHR sniff failed: {str(exc)[:220]}",
                    cost_usd=total_cost,
                )
            if not captured:
                self._record_capability("patchright_local_cdp", success=False, started_at=t0)
                return ProbeOutcome(
                    status="error",
                    tier_used=AcquisitionTier.L3,
                    reason="L3 browser session loaded page but captured 0 JSON XHR endpoints",
                    cost_usd=total_cost,
                )
            self._record_capability("patchright_local_cdp", success=True, started_at=t0)
            l3_samples = [
                {
                    "url": call.url,
                    "method": call.method,
                    "status_code": call.status_code,
                    "keys": call.sample_json_keys,
                    "preview": call.sample_preview,
                }
                for call in captured[:5]
            ]
            return ProbeOutcome(
                status="ok",
                tier_used=AcquisitionTier.L3,
                xhr_calls=captured,
                sample_records=l3_samples,
                cost_usd=total_cost,
            )

        return ProbeOutcome(
            status="error",
            tier_used=target_tier,
            reason=f"Unsupported probe tier {target_tier.value}",
            cost_usd=total_cost,
        )
