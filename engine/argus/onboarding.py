"""First-run onboarding (`argus init`) and environment diagnostics (`argus doctor`) for out-of-the-box UX."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

from argus.config import ArgusSettings
from argus.fast_loop.runner import load_topic_config
from argus.planning.goal_graph import load_goal_graph
from argus.routing.source_scoring import SourceLifecycleManager
from argus.routing.sources import SourceRegistry
from argus.storage.db import open_db

LLM_PRESETS: dict[str, tuple[str, str]] = {
    "deepseek": ("https://api.deepseek.com/v1", "deepseek-flash"),
    "openai": ("https://api.openai.com/v1", "gpt-4o-mini"),
    "openrouter": ("https://openrouter.ai/api/v1", "deepseek/deepseek-chat"),
    "ollama": ("http://127.0.0.1:11434/v1", "qwen2.5:14b"),
}


def _upsert_env_file(env_path: Path, updates: dict[str, str]) -> None:
    """Safely create or update key=value pairs in `.env` while preserving comments and untouched keys."""
    lines = env_path.read_text(encoding="utf-8").splitlines() if env_path.exists() else []
    remaining = {k: v for k, v in updates.items() if v is not None}
    out_lines: list[str] = []
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            out_lines.append(line)
            continue
        key = stripped.split("=", 1)[0].strip()
        if key in remaining:
            out_lines.append(f"{key}={remaining.pop(key)}")
        else:
            out_lines.append(line)
    for k, v in remaining.items():
        out_lines.append(f"{k}={v}")
    env_path.write_text("\n".join(out_lines).rstrip() + "\n", encoding="utf-8")


async def run_doctor(repo_root: Path) -> dict[str, Any]:
    """Run zero-cost local readiness checks across Python, .env, SQLite, Workspace, and Source Health."""
    env_path = repo_root / ".env"
    settings = ArgusSettings.from_env(repo_root)
    ws = repo_root / "workspace"
    db_path = repo_root / "data" / "argus.db"

    checks: list[dict[str, Any]] = []
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    checks.append(
        {
            "name": "python",
            "status": "ok" if sys.version_info >= (3, 12) else "error",
            "detail": f"Python {py_ver}",
        }
    )
    checks.append(
        {
            "name": "env_file",
            "status": "ok" if env_path.exists() else "warn",
            "detail": str(env_path) if env_path.exists() else "Missing .env — run `uv run argus init`",
        }
    )
    checks.append(
        {
            "name": "llm_provider",
            "status": "ok" if bool(settings.llm_api_key) else "warn",
            "detail": (
                f"Configured ({settings.llm_model} @ {settings.llm_base_url})"
                if settings.llm_api_key
                else "LLM_API_KEY not set (required for clarify / onboard-project / create-topic)"
            ),
        }
    )

    search_ready = ["exa_keyless", "jina_reader_keyless", "aihot_api"]
    if settings.tavily_api_key:
        search_ready.insert(0, "tavily")
    if settings.firecrawl_api_key:
        search_ready.append("firecrawl")
    if settings.socialdata_api_key:
        search_ready.append("socialdata_x")
    checks.append(
        {
            "name": "acquisition_providers",
            "status": "ok",
            "detail": f"Ready: {', '.join(search_ready)}",
        }
    )

    topics_dir = ws / "topics"
    topic_counts = {"active": 0, "draft": 0, "paused": 0, "healing": 0, "invalid": 0}
    if topics_dir.exists():
        for p in sorted(topics_dir.glob("*/topic.yaml")):
            try:
                cfg = load_topic_config(ws, p.parent.name)
                topic_counts[cfg.status] = topic_counts.get(cfg.status, 0) + 1
            except Exception:  # noqa: BLE001
                topic_counts["invalid"] += 1

    projects_dir = ws / "projects"
    project_count = 0
    goal_graph_count = 0
    if projects_dir.exists():
        for p in sorted(projects_dir.glob("*/project.yaml")):
            project_count += 1
            if load_goal_graph(ws, p.parent.name) is not None:
                goal_graph_count += 1

    checks.append(
        {
            "name": "workspace",
            "status": "ok" if topic_counts["invalid"] == 0 else "warn",
            "detail": (
                f"projects={project_count} (goal_graphs={goal_graph_count}), "
                f"topics={sum(topic_counts.values())} "
                f"(active={topic_counts['active']}, draft={topic_counts['draft']}, paused={topic_counts['paused']})"
            ),
        }
    )

    suspended_tickets = 0
    source_summary: dict[str, Any] = {}
    if db_path.exists():
        db = await open_db(db_path)
        try:
            async with db.execute("SELECT COUNT(*) AS cnt FROM tickets WHERE status='suspended'") as cur:
                row = await cur.fetchone()
                suspended_tickets = int(row["cnt"]) if row is not None else 0
            reg = SourceRegistry.load(ws / "registry" / "sources.yaml")
            cards = await SourceLifecycleManager(db).list_scorecards(reg)
            by_st = {"active": 0, "degraded": 0, "quarantined": 0, "retired": 0}
            for c in cards:
                by_st[c.lifecycle_status] = by_st.get(c.lifecycle_status, 0) + 1
            source_summary = {
                "total": len(cards),
                "by_status": by_st,
                "avg_score": round(sum(c.score for c in cards) / len(cards), 4) if cards else 0.0,
            }
        finally:
            await db.close()
        checks.append(
            {
                "name": "database",
                "status": "ok",
                "detail": f"SQLite ready ({db_path.name}), suspended_tickets={suspended_tickets}",
            }
        )
    else:
        checks.append(
            {
                "name": "database",
                "status": "warn",
                "detail": "SQLite not initialized yet — run `uv run argus init`",
            }
        )

    overall = "ok"
    if any(c["status"] == "error" for c in checks):
        overall = "error"
    elif any(c["status"] == "warn" for c in checks):
        overall = "warn"

    next_steps: list[str] = []
    if not env_path.exists() or not settings.llm_api_key:
        next_steps.append("Run `uv run argus init` to configure LLM_API_KEY and initialize data/argus.db")
    next_steps.append("Clarify & onboard a goal: `uv run argus onboard-project \"Your research goal\" --interactive`")
    next_steps.append("Check live providers: `uv run argus check-providers`")
    if suspended_tickets > 0:
        next_steps.append(f"Review {suspended_tickets} suspended ticket(s): `uv run argus list-tickets --status suspended`")

    return {
        "overall_status": overall,
        "checks": checks,
        "source_health": source_summary,
        "next_steps": next_steps,
    }


async def run_init(
    repo_root: Path,
    *,
    non_interactive: bool = False,
    preset: str | None = None,
    llm_base_url: str | None = None,
    llm_model: str | None = None,
    llm_api_key: str | None = None,
    tavily_api_key: str | None = None,
) -> dict[str, Any]:
    """Bootstrap `.env`, workspace directories, and SQLite schema cleanly for first-time users."""
    env_path = repo_root / ".env"
    example_path = repo_root / ".env.example"
    created_env = False
    if not env_path.exists():
        if example_path.exists():
            env_path.write_text(example_path.read_text(encoding="utf-8"), encoding="utf-8")
        else:
            env_path.write_text(
                "LLM_BASE_URL=https://api.deepseek.com/v1\nLLM_API_KEY=\nLLM_MODEL=deepseek-flash\nEXA_MODE=keyless\n",
                encoding="utf-8",
            )
        created_env = True

    updates: dict[str, str] = {}
    if preset and preset.lower() in LLM_PRESETS:
        p_url, p_model = LLM_PRESETS[preset.lower()]
        updates["LLM_BASE_URL"] = p_url
        updates["LLM_MODEL"] = p_model
    if llm_base_url:
        updates["LLM_BASE_URL"] = llm_base_url.strip()
    if llm_model:
        updates["LLM_MODEL"] = llm_model.strip()
    if llm_api_key:
        updates["LLM_API_KEY"] = llm_api_key.strip()
    if tavily_api_key:
        updates["TAVILY_API_KEY"] = tavily_api_key.strip()

    if not non_interactive and not updates:
        existing = ArgusSettings.from_env(repo_root)
        print("\n=== Argus First-Run Setup Wizard ===", file=sys.stderr)
        print(
            "Presets: [1] deepseek (default)  [2] openai  [3] openrouter  [4] ollama (local)",
            file=sys.stderr,
        )
        try:
            choice = input("Choose LLM provider preset [Enter to keep current]: ").strip().lower()
        except EOFError:
            choice = ""
        preset_map = {"1": "deepseek", "2": "openai", "3": "openrouter", "4": "ollama"}
        picked = preset_map.get(choice, choice)
        if picked in LLM_PRESETS:
            updates["LLM_BASE_URL"], updates["LLM_MODEL"] = LLM_PRESETS[picked]

        if not existing.llm_api_key:
            try:
                key_in = input("Enter LLM_API_KEY (press Enter to skip for now): ").strip()
            except EOFError:
                key_in = ""
            if key_in:
                updates["LLM_API_KEY"] = key_in

        if not existing.tavily_api_key:
            try:
                tav_in = input("Optional TAVILY_API_KEY (Enter to use keyless Exa/Jina/AIHOT): ").strip()
            except EOFError:
                tav_in = ""
            if tav_in:
                updates["TAVILY_API_KEY"] = tav_in

    if updates:
        _upsert_env_file(env_path, updates)

    # Ensure core workspace directories & SQLite DB exist.
    for rel in ("workspace/topics", "workspace/projects", "workspace/registry", "workspace/memory/runs", "data/streams"):
        (repo_root / rel).mkdir(parents=True, exist_ok=True)
    db = await open_db(repo_root / "data" / "argus.db")
    await db.close()

    diag = await run_doctor(repo_root)
    return {
        "initialized": True,
        "env_created": created_env,
        "env_updated_keys": sorted(updates.keys()),
        "doctor": diag,
    }
