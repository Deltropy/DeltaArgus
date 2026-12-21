"""SSRF-guarded async HTTP client with L0b curl_cffi TLS impersonation, 304 cache, and same-origin locks."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import urljoin, urlsplit

import httpx

from argus.contracts import PageBlockKind
from argus.routing.classifier import classify_response
from argus.routing.ssrf import SSRFBlockedError, assert_public_url

DEFAULT_USER_AGENT = "Mozilla/5.0 (compatible; DeltaArgus/0.1; +https://github.com/delta-argus)"
DEFAULT_L0B_IMPERSONATE = "chrome"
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
class CachedHttpEntry:
    etag: str | None = None
    last_modified: str | None = None
    headers: dict[str, str] | None = None
    body: bytes | None = None


class HttpCacheStore(Protocol):
    async def get(self, url: str) -> CachedHttpEntry | None: ...

    async def put(
        self,
        url: str,
        *,
        etag: str | None,
        last_modified: str | None,
        status_code: int,
        headers: dict[str, str],
        body: bytes,
    ) -> None: ...


@dataclass(frozen=True)
class CapturedRawResponse:
    url: str
    status_code: int
    media_type: str
    body: bytes
    headers: dict[str, str]


@dataclass(frozen=True)
class GuardedHttpResponse:
    status_code: int
    url: str
    headers: dict[str, str]
    body: bytes
    not_modified: bool
    cache: ConditionalCache
    impersonated: str | None = None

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


def _default_cffi_session_factory(impersonate: str) -> Any:
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        raise RuntimeError(
            "curl_cffi is not installed; install `curl-cffi` to enable L0b TLS impersonation."
        ) from exc
    return AsyncSession(impersonate=impersonate)


class GuardedHttpClient:
    """Per-hop SSRF-guarded HTTP fetcher with L0a httpx, L0b curl_cffi TLS, and persistent 304 cache."""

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
        default_impersonate: str | None = None,
        cffi_session_factory: Callable[[str], Any] | None = None,
        cache_store: HttpCacheStore | None = None,
        transparent_304_cache: bool = False,
        max_concurrency_per_origin: int = 8,
    ) -> None:
        self._timeout_sec = timeout_sec
        self._max_bytes = max_bytes
        self._max_redirects = max_redirects
        self._allow_private = allow_private
        self._private_hosts = tuple(private_hosts)
        self._transport = transport
        self._l2_scraper = l2_scraper
        self._l2_fallback_scraper = l2_fallback_scraper
        self._default_impersonate = default_impersonate
        self._cffi_session_factory = cffi_session_factory
        self._cache_store = cache_store
        self._transparent_304_cache = transparent_304_cache
        self._max_concurrency_per_origin = max(1, max_concurrency_per_origin)
        self._origin_semaphores: dict[str, asyncio.Semaphore] = {}
        self.upstream_records: list[dict[str, Any]] = []
        self.requests_total: int = 0
        self.not_modified_hits: int = 0
        self.captured_responses: list[CapturedRawResponse] = []
        self.observed_statuses: list[int] = []

    def _semaphore_for_origin(self, origin: str) -> asyncio.Semaphore:
        sem = self._origin_semaphores.get(origin)
        if sem is None:
            sem = asyncio.Semaphore(self._max_concurrency_per_origin)
            self._origin_semaphores[origin] = sem
        return sem

    def reset_stats(self) -> None:
        self.requests_total = 0
        self.not_modified_hits = 0
        self.captured_responses.clear()
        self.observed_statuses.clear()

    def with_cache_store(
        self,
        cache_store: HttpCacheStore | None,
        *,
        transparent_304_cache: bool = False,
        default_impersonate: str | None = None,
    ) -> GuardedHttpClient:
        """Clone client settings with a topic-scoped SQLite HTTP 304 cache store."""
        cloned = GuardedHttpClient(
            timeout_sec=self._timeout_sec,
            max_bytes=self._max_bytes,
            max_redirects=self._max_redirects,
            allow_private=self._allow_private,
            private_hosts=self._private_hosts,
            transport=self._transport,
            l2_scraper=self._l2_scraper,
            l2_fallback_scraper=self._l2_fallback_scraper,
            default_impersonate=default_impersonate or self._default_impersonate,
            cffi_session_factory=self._cffi_session_factory,
            cache_store=cache_store,
            transparent_304_cache=transparent_304_cache,
            max_concurrency_per_origin=self._max_concurrency_per_origin,
        )
        cloned.upstream_records = list(self.upstream_records)
        return cloned

    async def scrape_markdown(self, url: str) -> tuple[str, str]:
        """Fetch clean page text/markdown with automatic L2 primary -> fallback -> L0a -> L0b failover."""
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
                    md_str = str(scraped.markdown)
                    self.observed_statuses.append(int(getattr(scraped, "status_code", 200) or 200))
                    self.captured_responses.append(
                        CapturedRawResponse(
                            url=str(getattr(scraped, "url", url) or url),
                            status_code=int(getattr(scraped, "status_code", 200) or 200),
                            media_type="text/markdown",
                            body=md_str.encode("utf-8"),
                            headers={"content-type": "text/markdown"},
                        )
                    )
                    return md_str, "L2"
            except Exception as exc:  # noqa: BLE001 - failover cleanly to fallback L2 renderer or direct L0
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
        if cls.block_kind == PageBlockKind.WAF and self._transport is None:
            resp_l0b = await self.get_l0b(url)
            body_l0b = resp_l0b.text()
            cls_l0b = classify_response(
                body=body_l0b,
                content_type=resp_l0b.headers.get("content-type", ""),
                asked_url=url,
                landed_url=resp_l0b.url,
                http_status=resp_l0b.status_code,
            )
            if cls_l0b.status == "ok":
                return body_l0b, "L0b"
        raise RuntimeError(f"Page blocked ({cls.block_kind or cls.status}): {cls.reason}")

    async def get_l0b(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        cache: ConditionalCache | None = None,
        impersonate: str = DEFAULT_L0B_IMPERSONATE,
        same_origin_redirects: bool = False,
    ) -> GuardedHttpResponse:
        """L0b TLS-impersonated GET via curl_cffi (Chrome/Safari JA3/JA4 profile)."""
        return await self.get(
            url,
            headers=headers,
            cache=cache,
            same_origin_redirects=same_origin_redirects,
            impersonate=impersonate,
        )

    async def get(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        cache: ConditionalCache | None = None,
        same_origin_redirects: bool = False,
        impersonate: str | None = None,
    ) -> GuardedHttpResponse:
        stored_entry: CachedHttpEntry | None = None
        effective_cache = cache
        if effective_cache is None and self._cache_store is not None:
            stored_entry = await self._cache_store.get(url)
            if stored_entry is not None and (stored_entry.etag or stored_entry.last_modified):
                effective_cache = ConditionalCache(
                    etag=stored_entry.etag,
                    last_modified=stored_entry.last_modified,
                )

        effective_impersonate = impersonate or self._default_impersonate
        req_headers = {
            "Accept": "text/markdown, application/json;q=0.95, text/html;q=0.9, */*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9,de;q=0.8,zh-CN;q=0.7",
        }
        if not effective_impersonate:
            req_headers["User-Agent"] = DEFAULT_USER_AGENT
        if effective_cache and effective_cache.etag:
            req_headers["If-None-Match"] = effective_cache.etag
        if effective_cache and effective_cache.last_modified:
            req_headers["If-Modified-Since"] = effective_cache.last_modified
        if headers:
            req_headers.update(headers)

        origin_bound = same_origin_redirects or any(
            k.lower() not in _PUBLIC_HEADERS for k in (headers or {})
        )
        initial_parts = urlsplit(url)
        initial_origin = (initial_parts.scheme, initial_parts.netloc)
        has_proxy = bool(
            os.environ.get("HTTPS_PROXY")
            or os.environ.get("https_proxy")
            or os.environ.get("HTTP_PROXY")
            or os.environ.get("http_proxy")
        )

        use_cffi = bool(effective_impersonate) and (
            self._cffi_session_factory is not None or self._transport is None
        )
        origin_key = f"{initial_origin[0]}://{initial_origin[1]}".lower()
        async with self._semaphore_for_origin(origin_key):
            if use_cffi:
                resp = await self._get_via_curl_cffi(
                    url=url,
                    req_headers=req_headers,
                    effective_cache=effective_cache,
                    origin_bound=origin_bound,
                    initial_origin=initial_origin,
                    has_proxy=has_proxy,
                    impersonate=str(effective_impersonate),
                )
            else:
                resp = await self._get_via_httpx(
                    url=url,
                    req_headers=req_headers,
                    effective_cache=effective_cache,
                    origin_bound=origin_bound,
                    initial_origin=initial_origin,
                    has_proxy=has_proxy,
                )

        self.requests_total += 1
        self.observed_statuses.append(resp.status_code)
        safe_resp_headers = {
            k: v
            for k, v in resp.headers.items()
            if k.lower() not in ("set-cookie", "authorization", "cookie", "x-api-key")
        }
        if resp.body:
            self.captured_responses.append(
                CapturedRawResponse(
                    url=resp.url,
                    status_code=resp.status_code,
                    media_type=resp.headers.get("content-type", "application/octet-stream").split(";", 1)[0].strip().lower(),
                    body=resp.body,
                    headers=safe_resp_headers,
                )
            )
        if resp.not_modified:
            self.not_modified_hits += 1
            if self._cache_store is not None and stored_entry is not None:
                merged_headers = dict(stored_entry.headers or {})
                merged_headers.update(resp.headers)
                merged_headers["x-argus-cache"] = "304-not-modified"
                if self._transparent_304_cache and stored_entry.body is not None:
                    self.captured_responses.append(
                        CapturedRawResponse(
                            url=resp.url,
                            status_code=200,
                            media_type=merged_headers.get("content-type", "application/octet-stream").split(";", 1)[0].strip().lower(),
                            body=stored_entry.body,
                            headers={
                                k: v
                                for k, v in merged_headers.items()
                                if k.lower() not in ("set-cookie", "authorization", "cookie", "x-api-key")
                            },
                        )
                    )
                    return GuardedHttpResponse(
                        status_code=200,
                        url=resp.url,
                        headers=merged_headers,
                        body=stored_entry.body,
                        not_modified=True,
                        cache=resp.cache,
                        impersonated=resp.impersonated,
                    )
                return GuardedHttpResponse(
                    status_code=304,
                    url=resp.url,
                    headers=merged_headers,
                    body=b"",
                    not_modified=True,
                    cache=resp.cache,
                    impersonated=resp.impersonated,
                )
        elif (
            self._cache_store is not None
            and resp.status_code == 200
            and (resp.cache.etag or resp.cache.last_modified)
        ):
            await self._cache_store.put(
                url,
                etag=resp.cache.etag,
                last_modified=resp.cache.last_modified,
                status_code=resp.status_code,
                headers=resp.headers,
                body=resp.body,
            )
        return resp

    async def _get_via_httpx(
        self,
        *,
        url: str,
        req_headers: dict[str, str],
        effective_cache: ConditionalCache | None,
        origin_bound: bool,
        initial_origin: tuple[str, str],
        has_proxy: bool,
    ) -> GuardedHttpResponse:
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
                        etag=resp_headers.get("etag")
                        or (effective_cache.etag if not_modified and effective_cache else None),
                        last_modified=resp_headers.get("last-modified")
                        or (effective_cache.last_modified if not_modified and effective_cache else None),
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

    async def _get_via_curl_cffi(
        self,
        *,
        url: str,
        req_headers: dict[str, str],
        effective_cache: ConditionalCache | None,
        origin_bound: bool,
        initial_origin: tuple[str, str],
        has_proxy: bool,
        impersonate: str,
    ) -> GuardedHttpResponse:
        factory = self._cffi_session_factory or _default_cffi_session_factory
        current_url = url
        async with factory(impersonate) as session:
            for hop in range(self._max_redirects + 1):
                assert_public_url(
                    current_url,
                    allow_private=self._allow_private,
                    private_hosts=self._private_hosts,
                    via_egress_proxy=has_proxy and self._cffi_session_factory is None,
                )
                resp = await session.get(
                    current_url,
                    headers=req_headers,
                    allow_redirects=False,
                    timeout=self._timeout_sec,
                )
                status = int(resp.status_code)
                resp_headers = {str(k).lower(): str(v) for k, v in dict(resp.headers).items()}
                location = resp_headers.get("location")
                if status in (301, 302, 303, 307, 308) and location:
                    if hop >= self._max_redirects:
                        raise ValueError(f"Too many redirects (> {self._max_redirects}) for {url}")
                    next_url = urljoin(current_url, location)
                    next_parts = urlsplit(next_url)
                    if origin_bound and (next_parts.scheme, next_parts.netloc) != initial_origin:
                        raise SSRFBlockedError("Blocked cross-origin redirect for credentialed request")
                    current_url = next_url
                    continue

                raw_body = bytes(resp.content or b"")
                if len(raw_body) > self._max_bytes:
                    raise ValueError(f"Response exceeded {self._max_bytes} bytes from {current_url}")
                not_modified = status == 304
                next_cache = ConditionalCache(
                    etag=resp_headers.get("etag")
                    or (effective_cache.etag if not_modified and effective_cache else None),
                    last_modified=resp_headers.get("last-modified")
                    or (effective_cache.last_modified if not_modified and effective_cache else None),
                )
                return GuardedHttpResponse(
                    status_code=status,
                    url=str(getattr(resp, "url", current_url) or current_url),
                    headers=resp_headers,
                    body=raw_body,
                    not_modified=not_modified,
                    cache=next_cache,
                    impersonated=impersonate,
                )

        raise ValueError(f"Redirect loop terminated unexpectedly for {url}")
