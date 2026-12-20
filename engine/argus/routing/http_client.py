"""SSRF-guarded async HTTP client with conditional 304 support and same-origin credential protection."""

from __future__ import annotations

import logging
import os
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx

from argus.routing.classifier import classify_response
from argus.routing.ssrf import SSRFBlockedError, assert_public_url

DEFAULT_USER_AGENT = "Mozilla/5.0 (compatible; DeltaArgus/0.1; +https://github.com/delta-argus)"
_PUBLIC_HEADERS = {
    "accept",
    "accept-language",
    "accept-encoding",
    "user-agent",
    "cache-control",
    "if-modified-since",
    "if-none-match",
    "range",
    "if-range",
}


@dataclass(frozen=True)
class ConditionalCache:
    etag: str | None = None
    last_modified: str | None = None


@dataclass(frozen=True)
class GuardedHttpResponse:
    status_code: int
    url: str
    headers: dict[str, str]
    body: bytes
    not_modified: bool
    cache: ConditionalCache

    def text(self) -> str:
        ctype = self.headers.get("content-type", "")
        encoding = "utf-8"
        if "charset=" in ctype.lower():
            part = ctype.lower().split("charset=", 1)[1].split(";", 1)[0].strip().strip('"')
            if part:
                encoding = "gbk" if part == "gb2312" else part
        try:
            decoded = self.body.decode(encoding, errors="replace")
        except LookupError:
            decoded = self.body.decode("utf-8", errors="replace")
        return decoded.replace("\x00", "\ufffd")


class GuardedHttpClient:
    """Per-hop SSRF-guarded HTTP fetcher with single timeout budget and conditional 304 caching."""

    def __init__(
        self,
        *,
        timeout_sec: float = 20.0,
        max_bytes: int = 8 * 1024 * 1024,
        max_redirects: int = 5,
        allow_private: bool = False,
        private_hosts: Sequence[str] = (),
        transport: httpx.AsyncBaseTransport | None = None,
        l2_scraper: Any | None = None,
        l2_fallback_scraper: Any | None = None,
    ) -> None:
        self._timeout_sec = timeout_sec
        self._max_bytes = max_bytes
        self._max_redirects = max_redirects
        self._allow_private = allow_private
        self._private_hosts = tuple(private_hosts)
        self._transport = transport
        self._l2_scraper = l2_scraper
        self._l2_fallback_scraper = l2_fallback_scraper
        self.upstream_records: list[dict[str, Any]] = []

    async def scrape_markdown(self, url: str) -> tuple[str, str]:
        """Fetch clean page text/markdown with automatic L2 primary -> fallback failover (e.g. Firecrawl -> Jina)."""
        assert_public_url(
            url,
            allow_private=self._allow_private,
            private_hosts=self._private_hosts,
            via_egress_proxy=bool(
                os.environ.get("HTTPS_PROXY")
                or os.environ.get("https_proxy")
                or os.environ.get("HTTP_PROXY")
                or os.environ.get("http_proxy")
            )
            and self._transport is None,
        )
        for scraper in (self._l2_scraper, self._l2_fallback_scraper):
            if scraper is None:
                continue
            try:
                scraped = await scraper.scrape(url)
                if scraped.markdown.strip():
                    return str(scraped.markdown), "L2"
            except Exception as exc:  # noqa: BLE001 - failover cleanly to fallback L2 renderer or direct L0a
                logging.getLogger(__name__).debug("L2 scraper failed for %s: %s", url, exc)
                continue

        resp = await self.get(url)
        body = resp.text()
        cls = classify_response(
            body=body,
            content_type=resp.headers.get("content-type", ""),
            asked_url=url,
            landed_url=resp.url,
            http_status=resp.status_code,
        )
        if cls.status == "ok":
            return body, "L0a"
        raise RuntimeError(f"Page blocked ({cls.block_kind or cls.status}): {cls.reason}")

    async def get(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        cache: ConditionalCache | None = None,
        same_origin_redirects: bool = False,
    ) -> GuardedHttpResponse:
        req_headers = {
            "User-Agent": DEFAULT_USER_AGENT,
            "Accept": "text/markdown, application/json;q=0.95, text/html;q=0.9, */*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9,de;q=0.8,zh-CN;q=0.7",
        }
        if cache and cache.etag:
            req_headers["If-None-Match"] = cache.etag
        if cache and cache.last_modified:
            req_headers["If-Modified-Since"] = cache.last_modified
        if headers:
            req_headers.update(headers)

        origin_bound = same_origin_redirects or any(
            k.lower() not in _PUBLIC_HEADERS for k in (headers or {})
        )
        initial_parts = urlsplit(url)
        initial_origin = (initial_parts.scheme, initial_parts.netloc)

        has_proxy = bool(os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or os.environ.get("HTTP_PROXY") or os.environ.get("http_proxy"))
        current_url = url
        async with httpx.AsyncClient(
            timeout=self._timeout_sec,
            follow_redirects=False,
            transport=self._transport,
        ) as client:
            for hop in range(self._max_redirects + 1):
                assert_public_url(
                    current_url,
                    allow_private=self._allow_private,
                    private_hosts=self._private_hosts,
                    via_egress_proxy=has_proxy and self._transport is None,
                )
                async with client.stream("GET", current_url, headers=req_headers) as resp:
                    if resp.status_code in (301, 302, 303, 307, 308) and resp.headers.get("location"):
                        if hop >= self._max_redirects:
                            raise ValueError(f"Too many redirects (> {self._max_redirects}) for {url}")
                        next_url = urljoin(current_url, resp.headers["location"])
                        next_parts = urlsplit(next_url)
                        if origin_bound and (next_parts.scheme, next_parts.netloc) != initial_origin:
                            raise SSRFBlockedError("Blocked cross-origin redirect for credentialed request")
                        current_url = next_url
                        continue

                    chunks: list[bytes] = []
                    total = 0
                    async for chunk in resp.aiter_bytes():
                        total += len(chunk)
                        if total > self._max_bytes:
                            raise ValueError(f"Response exceeded {self._max_bytes} bytes from {current_url}")
                        chunks.append(chunk)

                    resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                    not_modified = resp.status_code == 304
                    next_cache = ConditionalCache(
                        etag=resp_headers.get("etag") or (cache.etag if not_modified and cache else None),
                        last_modified=resp_headers.get("last-modified")
                        or (cache.last_modified if not_modified and cache else None),
                    )
                    return GuardedHttpResponse(
                        status_code=resp.status_code,
                        url=str(resp.url),
                        headers=resp_headers,
                        body=b"".join(chunks),
                        not_modified=not_modified,
                        cache=next_cache,
                    )

        raise ValueError(f"Redirect loop terminated unexpectedly for {url}")
