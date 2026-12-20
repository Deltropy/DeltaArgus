"""L3 browser XHR capture protocol and Detached Replay verification for L3->L0 downgrades."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from argus.contracts import AcquisitionTier, PageBlockKind, TopicConfig
from argus.routing.http_client import ConditionalCache, GuardedHttpClient, GuardedHttpResponse
from argus.sandbox.ast_guard import validate_fetcher_ast
from argus.sandbox.verifier import VerificationReport, verify_records_against_topic


class _EmptySourceStubClient:
    """Zero-network stub returning empty payloads to catch hardcoded/fabricated fallback records."""

    def __init__(self) -> None:
        self.upstream_records: list[dict[str, Any]] = []

    async def get(self, url: str, **_kwargs: Any) -> GuardedHttpResponse:
        return GuardedHttpResponse(
            status_code=200,
            url=url,
            headers={},
            body=b"",
            not_modified=False,
            cache=ConditionalCache(),
        )

    async def scrape_markdown(self, url: str, **_kwargs: Any) -> tuple[str, AcquisitionTier]:
        return ("", AcquisitionTier.L2)


@dataclass(frozen=True)
class CapturedXhrCall:
    url: str
    method: str
    status_code: int
    content_type: str
    request_headers: dict[str, str]
    sample_json_keys: list[str]
    sample_preview: str


@dataclass(frozen=True)
class ProbeOutcome:
    status: str  # "ok" | "blocked" | "error"
    tier_used: AcquisitionTier
    block_kind: PageBlockKind | None = None
    reason: str = ""
    xhr_calls: list[CapturedXhrCall] = field(default_factory=list)
    sample_records: list[dict[str, Any]] = field(default_factory=list)
    cost_usd: float = 0.0


@dataclass(frozen=True)
class DetachedReplayResult:
    passed: bool
    downgrade_feasible: bool
    ast_violations: list[str]
    verification: VerificationReport | None
    error: str | None = None
    sample_records: list[dict[str, Any]] = field(default_factory=list)


class ProbeBackend(Protocol):
    async def probe(
        self,
        topic: TopicConfig,
        *,
        target_tier: AcquisitionTier,
        context: dict[str, Any],
    ) -> ProbeOutcome: ...


async def run_detached_replay(
    *,
    fetcher_source: str,
    topic: TopicConfig,
    http_client: GuardedHttpClient | None = None,
    double_check_delay_sec: float = 0.0,
    baseline_fill_rates: Mapping[str, float] | None = None,
) -> DetachedReplayResult:
    """Validate candidate L0 script completely detached from browser cookies/session.

    If execution fails with auth/401/403/block errors, marks `downgrade_feasible=False`
    so Topic Engineer records a cooldown instead of thrashing on short-lived tokens.
    """
    ast_res = validate_fetcher_ast(fetcher_source)
    if not ast_res.ok:
        return DetachedReplayResult(
            passed=False,
            downgrade_feasible=False,
            ast_violations=ast_res.violations,
            verification=None,
            error="AST validation failed",
        )

    namespace: dict[str, Any] = {}
    try:
        exec(compile(fetcher_source, "<candidate_fetcher>", "exec"), namespace)  # noqa: S102
        fn = namespace.get("fetch")
        if not callable(fn):
            return DetachedReplayResult(
                passed=False,
                downgrade_feasible=False,
                ast_violations=[],
                verification=None,
                error="Candidate script must define async def fetch(http_client)",
            )
    except Exception as exc:  # noqa: BLE001 - sandbox boundary for untrusted candidate scripts
        return DetachedReplayResult(
            passed=False,
            downgrade_feasible=False,
            ast_violations=[],
            verification=None,
            error=f"Script compile/load error: {exc}",
        )

    client = http_client or GuardedHttpClient()
    passes = 2 if double_check_delay_sec > 0 else 1
    last_records: list[dict[str, Any]] = []
    last_report: VerificationReport | None = None

    for attempt in range(passes):
        if attempt > 0:
            await asyncio.sleep(double_check_delay_sec)
        try:
            raw_records = await fn(client)
        except Exception as exc:  # noqa: BLE001 - sandbox boundary for untrusted candidate scripts
            msg = str(exc)
            blocked = any(code in msg for code in ("401", "403", "429", "captcha", "turnstile", "login"))
            return DetachedReplayResult(
                passed=False,
                downgrade_feasible=not blocked,
                ast_violations=[],
                verification=None,
                error=f"Detached replay pass {attempt + 1} failed: {msg}",
            )

        if not isinstance(raw_records, list):
            return DetachedReplayResult(
                passed=False,
                downgrade_feasible=True,
                ast_violations=[],
                verification=None,
                error="fetch(http_client) must return a list of dicts",
            )
        last_records = [r for r in raw_records if isinstance(r, dict)]
        last_report = verify_records_against_topic(
            last_records,
            topic,
            baseline_fill_rates=baseline_fill_rates,
        )
        if not last_report.passed:
            return DetachedReplayResult(
                passed=False,
                downgrade_feasible=True,
                ast_violations=[],
                verification=last_report,
                error="; ".join(last_report.violations),
                sample_records=last_records,
            )

    # Anti-hardcoding grounding gate: if live sources return empty content, a real parser
    # must either raise or return 0 records (never emit hardcoded fallback records).
    try:
        stub_records = await fn(_EmptySourceStubClient())
    except Exception:  # noqa: BLE001 - failing loud on empty input is expected and desired
        stub_records = []
    if isinstance(stub_records, list):
        fabricated = [r for r in stub_records if isinstance(r, dict)]
        if fabricated:
            return DetachedReplayResult(
                passed=False,
                downgrade_feasible=True,
                ast_violations=[],
                verification=last_report,
                error=(
                    f"Anti-hardcoding check failed: fetch() returned {len(fabricated)} record(s) when "
                    "HTTP/scrape returned empty content. Never emit hardcoded fallback records; skip "
                    "empty/failed URLs and parse every record strictly from live fetched content."
                ),
                sample_records=last_records,
            )

    return DetachedReplayResult(
        passed=True,
        downgrade_feasible=True,
        ast_violations=[],
        verification=last_report,
        sample_records=last_records,
    )


class PatchrightXhrSniffer:
    """Optional L3 browser XHR/Fetch JSON sniffer backed by Patchright persistent Chrome profile."""

    def __init__(self, *, user_data_dir: Path, headless: bool = True, wait_ms: int = 4000) -> None:
        self._user_data_dir = user_data_dir
        self._headless = headless
        self._wait_ms = wait_ms

    async def sniff_json_xhr(self, url: str) -> list[CapturedXhrCall]:
        try:
            from patchright.async_api import async_playwright  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "Patchright is not installed. Run `uv sync --extra l3` to enable L3 browser probing."
            ) from exc

        captured: list[CapturedXhrCall] = []
        self._user_data_dir.mkdir(parents=True, exist_ok=True)
        async with async_playwright() as p:
            ctx = await p.chromium.launch_persistent_context(
                user_data_dir=str(self._user_data_dir),
                headless=self._headless,
            )
            try:
                page = ctx.pages[0] if ctx.pages else await ctx.new_page()

                async def on_response(resp: Any) -> None:
                    ctype = str(resp.headers.get("content-type", "")).lower()
                    if "application/json" not in ctype:
                        return
                    try:
                        data = await resp.json()
                    except Exception:  # noqa: BLE001 - ignore non-JSON or closed browser responses
                        return
                    keys = list(data.keys())[:10] if isinstance(data, dict) else ["<list>"]
                    req_headers = {
                        k: v
                        for k, v in dict(resp.request.headers).items()
                        if k.lower() not in ("cookie", "authorization")
                    }
                    captured.append(
                        CapturedXhrCall(
                            url=str(resp.url),
                            method=str(resp.request.method),
                            status_code=int(resp.status),
                            content_type=ctype,
                            request_headers=req_headers,
                            sample_json_keys=keys,
                            sample_preview=str(data)[:400],
                        )
                    )

                page.on("response", lambda r: asyncio.create_task(on_response(r)))
                await page.goto(url, wait_until="domcontentloaded", timeout=30_000)
                await page.wait_for_timeout(self._wait_ms)
            finally:
                await ctx.close()
        return captured
