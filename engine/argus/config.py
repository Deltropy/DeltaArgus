"""Environment and .env configuration loader (never logs or exposes raw secrets)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def load_dotenv(env_path: Path) -> None:
    """Load KEY=VALUE pairs from a local .env file into os.environ without overriding existing vars."""
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


@dataclass(frozen=True)
class ArgusSettings:
    llm_base_url: str
    llm_api_key: str | None
    llm_model: str
    tavily_api_key: str | None
    exa_mode: str
    exa_api_key: str | None
    firecrawl_api_key: str | None
    jina_api_key: str | None = None
    jina_base_url: str = "https://r.jina.ai"
    socialdata_api_key: str | None = None
    socialdata_base_url: str = "https://api.socialdata.tools"
    aihot_base_url: str = "https://aihot.news"

    @classmethod
    def from_env(cls, repo_root: Path | None = None) -> ArgusSettings:
        if repo_root is not None:
            load_dotenv(repo_root / ".env")
        return cls(
            llm_base_url=os.environ.get("LLM_BASE_URL", "https://api.deepseek.com/v1").rstrip("/"),
            llm_api_key=os.environ.get("LLM_API_KEY") or None,
            llm_model=os.environ.get("LLM_MODEL", "deepseek-flash"),
            tavily_api_key=os.environ.get("TAVILY_API_KEY") or None,
            exa_mode=os.environ.get("EXA_MODE", "keyless"),
            exa_api_key=os.environ.get("EXA_API_KEY") or None,
            firecrawl_api_key=os.environ.get("FIRECRAWL_API_KEY") or None,
            jina_api_key=os.environ.get("JINA_API_KEY") or None,
            jina_base_url=os.environ.get("JINA_BASE_URL", "https://r.jina.ai").rstrip("/"),
            socialdata_api_key=os.environ.get("SOCIALDATA_API_KEY") or None,
            socialdata_base_url=os.environ.get("SOCIALDATA_BASE_URL", "https://api.socialdata.tools").rstrip("/"),
            aihot_base_url=os.environ.get("AIHOT_BASE_URL", "https://aihot.news").rstrip("/"),
        )
