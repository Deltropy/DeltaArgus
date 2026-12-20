"""Subprocess sandbox executor for untrusted fetcher.py scripts with timeout, memory cap, and zero-secret env."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from argus.routing.http_client import ConditionalCache
from argus.sandbox.ast_guard import validate_fetcher_ast

DEFAULT_SANDBOX_TIMEOUT_SEC = 30.0
DEFAULT_SANDBOX_MEMORY_MB = 512
_ENGINE_ROOT = Path(__file__).resolve().parents[2]


class SandboxTimeoutError(TimeoutError):
    """Raised when a sandboxed fetcher exceeds its wall-clock deadline."""


class SandboxExecutionError(RuntimeError):
    """Raised when a sandboxed fetcher fails, crashes, or violates sandbox rules."""


def _sanitized_env() -> dict[str, str]:
    """Build a minimal environment stripped of all API keys and host secrets."""
    env: dict[str, str] = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "PYTHONPATH": str(_ENGINE_ROOT),
        "PYTHONNOUSERSITE": "1",
        "PYTHONUNBUFFERED": "1",
        "LC_ALL": os.environ.get("LC_ALL", "C.UTF-8"),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
    }
    if "VIRTUAL_ENV" in os.environ:
        env["VIRTUAL_ENV"] = os.environ["VIRTUAL_ENV"]
    return env


async def _handle_rpc(http_client: Any, method: str, params: dict[str, Any]) -> dict[str, Any]:
    if method == "get":
        raw_cache = params.get("cache")
        cache = (
            ConditionalCache(
                etag=raw_cache.get("etag"),
                last_modified=raw_cache.get("last_modified"),
            )
            if isinstance(raw_cache, dict)
            else None
        )
        kwargs: dict[str, Any] = {}
        if params.get("headers") is not None:
            kwargs["headers"] = params["headers"]
        if cache is not None:
            kwargs["cache"] = cache
        if params.get("same_origin_redirects"):
            kwargs["same_origin_redirects"] = True
        if params.get("impersonate") is not None:
            kwargs["impersonate"] = params["impersonate"]
        resp = await http_client.get(str(params["url"]), **kwargs)
        return {
            "status_code": int(resp.status_code),
            "url": str(resp.url),
            "headers": dict(resp.headers),
            "body_b64": base64.b64encode(bytes(resp.body)).decode("ascii"),
            "not_modified": bool(resp.not_modified),
            "cache": {
                "etag": resp.cache.etag if resp.cache else None,
                "last_modified": resp.cache.last_modified if resp.cache else None,
            },
            "impersonated": getattr(resp, "impersonated", None),
        }

    if method == "scrape_markdown":
        md, tier = await http_client.scrape_markdown(str(params["url"]))
        return {"markdown": str(md), "tier": str(tier)}

    raise SandboxExecutionError(f"Unsupported sandbox RPC method: {method}")


async def execute_fetcher_in_sandbox(
    fetcher_source: str,
    *,
    http_client: Any,
    filename: str = "<sandbox_fetcher>",
    timeout_sec: float = DEFAULT_SANDBOX_TIMEOUT_SEC,
    memory_limit_mb: int = DEFAULT_SANDBOX_MEMORY_MB,
) -> Any:
    """Execute untrusted fetcher source in an isolated subprocess with hard timeout & memory cap."""
    ast_res = validate_fetcher_ast(fetcher_source)
    if not ast_res.ok:
        raise ValueError(f"AST guard rejected {filename}: {'; '.join(ast_res.violations)}")

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "argus.sandbox.worker",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=_sanitized_env(),
        limit=16 * 1024 * 1024,
    )
    assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None

    deadline = time.monotonic() + max(0.2, timeout_sec)
    upstream_records = getattr(http_client, "upstream_records", [])
    init_frame = json.dumps(
        {
            "source": fetcher_source,
            "filename": filename,
            "upstream_records": list(upstream_records) if isinstance(upstream_records, list) else [],
            "memory_limit_mb": memory_limit_mb,
            "timeout_sec": timeout_sec,
        },
        ensure_ascii=False,
        default=str,
    )

    try:
        proc.stdin.write((init_frame + "\n").encode("utf-8"))
        await proc.stdin.drain()

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SandboxTimeoutError(
                    f"Sandbox fetcher '{filename}' exceeded {timeout_sec:.1f}s timeout"
                )
            try:
                raw_line = await asyncio.wait_for(proc.stdout.readline(), timeout=remaining)
            except TimeoutError as exc:
                raise SandboxTimeoutError(
                    f"Sandbox fetcher '{filename}' exceeded {timeout_sec:.1f}s timeout"
                ) from exc

            if not raw_line:
                stderr_bytes = await proc.stderr.read()
                await proc.wait()
                stderr_txt = stderr_bytes.decode("utf-8", errors="replace").strip()
                raise SandboxExecutionError(
                    f"Sandbox worker exited unexpectedly (code={proc.returncode}): {stderr_txt[:400]}"
                )

            msg: dict[str, Any] = json.loads(raw_line.decode("utf-8"))
            if "rpc" in msg:
                req_id = msg.get("id")
                method = str(msg["rpc"])
                raw_params = msg.get("params")
                params: dict[str, Any] = raw_params if isinstance(raw_params, dict) else {}
                remaining_rpc = deadline - time.monotonic()
                if remaining_rpc <= 0:
                    raise SandboxTimeoutError(
                        f"Sandbox fetcher '{filename}' exceeded {timeout_sec:.1f}s timeout during RPC"
                    )
                try:
                    rpc_result = await asyncio.wait_for(
                        _handle_rpc(http_client, method, params),
                        timeout=remaining_rpc,
                    )
                    reply = {"id": req_id, "result": rpc_result}
                except TimeoutError as exc:
                    raise SandboxTimeoutError(
                        f"Sandbox fetcher '{filename}' exceeded {timeout_sec:.1f}s timeout during RPC"
                    ) from exc
                except Exception as exc:  # noqa: BLE001
                    reply = {"id": req_id, "error": str(exc)}
                proc.stdin.write((json.dumps(reply, ensure_ascii=False) + "\n").encode("utf-8"))
                await proc.stdin.drain()
                continue

            if "error" in msg:
                err_type = str(msg.get("error_type") or "RuntimeError")
                err_text = str(msg["error"])
                if err_type == "MemoryError":
                    raise MemoryError(err_text)
                if err_type == "TypeError":
                    raise TypeError(err_text)
                raise SandboxExecutionError(f"{err_type}: {err_text}")

            if "result" in msg:
                await proc.wait()
                return msg["result"]

            raise SandboxExecutionError(f"Malformed sandbox frame: {msg}")
    finally:
        if proc.returncode is None:
            proc.kill()
            try:
                await proc.wait()
            except Exception:  # noqa: BLE001, S110
                pass
