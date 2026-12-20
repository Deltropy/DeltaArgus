"""Isolated subprocess worker executing AST-validated fetcher scripts via JSON-RPC over stdio."""

from __future__ import annotations

import asyncio
import base64
import json
import resource
import sys
from typing import Any

from argus.routing.http_client import ConditionalCache, GuardedHttpResponse
from argus.sandbox.ast_guard import validate_fetcher_ast


def _apply_resource_limits(*, memory_limit_mb: int, timeout_sec: float) -> None:
    """Apply OS-level CPU & memory caps where supported by the host kernel."""
    cpu_cap = max(2, int(timeout_sec) + 2)
    try:
        soft_cpu, hard_cpu = resource.getrlimit(resource.RLIMIT_CPU)
        target_cpu = min(cpu_cap, hard_cpu) if hard_cpu != resource.RLIM_INFINITY else cpu_cap
        if soft_cpu == resource.RLIM_INFINITY or target_cpu < soft_cpu:
            resource.setrlimit(resource.RLIMIT_CPU, (target_cpu, hard_cpu))
    except (OSError, ValueError):
        pass

    if sys.platform != "darwin" and memory_limit_mb > 0:
        mem_bytes = memory_limit_mb * 1024 * 1024
        for lim_name in ("RLIMIT_AS", "RLIMIT_DATA"):
            lim_const = getattr(resource, lim_name, None)
            if lim_const is None:
                continue
            try:
                _soft, hard = resource.getrlimit(lim_const)
                target = min(mem_bytes, hard) if hard != resource.RLIM_INFINITY else mem_bytes
                resource.setrlimit(lim_const, (target, hard))
                break
            except (OSError, ValueError):
                continue


def _current_rss_bytes() -> int:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports ru_maxrss in bytes; Linux reports kilobytes.
    return int(usage) if sys.platform == "darwin" else int(usage) * 1024


class _SandboxHttpClientProxy:
    """Proxies allowed HTTP/scrape methods back to parent's GuardedHttpClient over stdio JSON-RPC."""

    def __init__(
        self,
        *,
        proto_in: Any,
        proto_out: Any,
        upstream_records: list[dict[str, Any]],
        memory_limit_bytes: int,
    ) -> None:
        self._in = proto_in
        self._out = proto_out
        self.upstream_records: list[dict[str, Any]] = upstream_records
        self._memory_limit_bytes = memory_limit_bytes
        self._next_id = 1
        self._rpc_lock = asyncio.Lock()

    def _check_memory(self) -> None:
        if self._memory_limit_bytes > 0 and _current_rss_bytes() > self._memory_limit_bytes:
            raise MemoryError(
                f"Sandbox memory limit exceeded ({_current_rss_bytes()} > {self._memory_limit_bytes} bytes)"
            )

    async def _call_rpc(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        self._check_memory()
        async with self._rpc_lock:
            req_id = self._next_id
            self._next_id += 1
            frame = json.dumps({"rpc": method, "id": req_id, "params": params}, ensure_ascii=False)
            self._out.write(frame + "\n")
            self._out.flush()
            raw_line = await asyncio.to_thread(self._in.readline)
            if not raw_line:
                raise RuntimeError("Parent sandbox RPC channel closed unexpectedly")
            reply: dict[str, Any] = json.loads(raw_line)
            if reply.get("error"):
                raise RuntimeError(str(reply["error"]))
            res = reply.get("result")
            return res if isinstance(res, dict) else {}

    async def get(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        cache: ConditionalCache | None = None,
        same_origin_redirects: bool = False,
        impersonate: str | None = None,
    ) -> GuardedHttpResponse:
        cache_dict = (
            {"etag": cache.etag, "last_modified": cache.last_modified}
            if cache is not None
            else None
        )
        data = await self._call_rpc(
            "get",
            {
                "url": url,
                "headers": headers,
                "cache": cache_dict,
                "same_origin_redirects": same_origin_redirects,
                "impersonate": impersonate,
            },
        )
        raw_body = base64.b64decode(str(data.get("body_b64") or ""))
        cache_out = data.get("cache") or {}
        return GuardedHttpResponse(
            status_code=int(data.get("status_code", 200)),
            url=str(data.get("url", url)),
            headers={str(k): str(v) for k, v in dict(data.get("headers") or {}).items()},
            body=raw_body,
            not_modified=bool(data.get("not_modified", False)),
            cache=ConditionalCache(
                etag=cache_out.get("etag"),
                last_modified=cache_out.get("last_modified"),
            ),
            impersonated=data.get("impersonated"),
        )

    async def get_l0b(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        cache: ConditionalCache | None = None,
        impersonate: str = "chrome",
        same_origin_redirects: bool = False,
    ) -> GuardedHttpResponse:
        return await self.get(
            url,
            headers=headers,
            cache=cache,
            same_origin_redirects=same_origin_redirects,
            impersonate=impersonate,
        )

    async def scrape_markdown(self, url: str) -> tuple[str, str]:
        data = await self._call_rpc("scrape_markdown", {"url": url})
        return str(data.get("markdown") or ""), str(data.get("tier") or "L2")


async def _run_worker() -> int:
    proto_in = sys.stdin
    proto_out = sys.stdout
    # Redirect fetcher prints to stderr so untrusted code cannot corrupt JSON-RPC framing.
    sys.stdout = sys.stderr

    init_line = proto_in.readline()
    if not init_line:
        return 1
    init_msg: dict[str, Any] = json.loads(init_line)
    source = str(init_msg.get("source") or "")
    filename = str(init_msg.get("filename") or "<sandbox_fetcher>")
    upstream_records = init_msg.get("upstream_records") or []
    memory_limit_mb = int(init_msg.get("memory_limit_mb") or 512)
    timeout_sec = float(init_msg.get("timeout_sec") or 30.0)

    _apply_resource_limits(memory_limit_mb=memory_limit_mb, timeout_sec=timeout_sec)

    ast_res = validate_fetcher_ast(source)
    if not ast_res.ok:
        proto_out.write(
            json.dumps(
                {
                    "error": f"AST validation failed: {'; '.join(ast_res.violations)}",
                    "error_type": "ASTViolationError",
                },
                ensure_ascii=False,
            )
            + "\n"
        )
        proto_out.flush()
        return 0

    try:
        namespace: dict[str, Any] = {}
        exec(compile(source, filename, "exec"), namespace)  # noqa: S102 - isolated subprocess + AST gated
        fn = namespace.get("fetch")
        if not callable(fn):
            raise TypeError(f"Fetcher {filename} must define async def fetch(http_client)")

        proxy = _SandboxHttpClientProxy(
            proto_in=proto_in,
            proto_out=proto_out,
            upstream_records=list(upstream_records),
            memory_limit_bytes=max(0, memory_limit_mb) * 1024 * 1024,
        )
        records = await fn(proxy)
        proxy._check_memory()
        proto_out.write(
            json.dumps({"result": records}, ensure_ascii=False, default=str) + "\n"
        )
        proto_out.flush()
        return 0
    except Exception as exc:  # noqa: BLE001
        proto_out.write(
            json.dumps(
                {"error": str(exc), "error_type": type(exc).__name__},
                ensure_ascii=False,
            )
            + "\n"
        )
        proto_out.flush()
        return 0


def main() -> int:
    return asyncio.run(_run_worker())


if __name__ == "__main__":
    raise SystemExit(main())
