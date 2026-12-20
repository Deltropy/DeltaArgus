"""Project Architect (consumer-side agent): decomposes broad goals into Topics, L1-verified seeds, Subscriptions, and Tickets."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml
from pydantic import BaseModel, Field

from argus.contracts import (
    AcquisitionTier,
    FieldContract,
    ProjectConfig,
    ProjectSubscriptions,
    SubscriptionEdge,
    TicketEnvelope,
    TicketPriority,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.providers.llm import OpenAICompatLLM
from argus.providers.search import SearchHit, TavilySearchClient
from argus.slow_loop.mailbox import TicketMailbox

_JSON_BLOCK_RE = re.compile(r"```(?:json)?\s*\n([\s\S]*?)```", re.IGNORECASE)

ARCHITECT_SYSTEM_PROMPT = """You are DeltaArgus Project Architect (consumer-side research architect).
Your job: take a broad, ambiguous user goal and decompose it into a reusable Project <-> Topic Pub/Sub research architecture.

Strict Design Principles:
1. Context Isolation: NEVER output HTML, CSS selectors, XPath, or scraping code. Focus strictly on research decomposition, authoritative information domains, schema contracts, and optimal L1 search queries.
2. Topic Granularity Rule: Partition Topics by "same core authoritative sources + similar update cadence" (typically 3 to 5 Topics: e.g., shared policy/visa base, scholarship/funding channels, live PhD/job listings, eligibility/admissions requirements).
3. Reuse First: Check existing workspace topics; reuse any that already fit instead of duplicating.
4. No Hallucinated URLs: NEVER invent URLs from memory. Instead, provide 1-2 crisp, high-precision `search_queries` (in the target country's official language, e.g., English for Australia) so our L1 Search engine discovers live authoritative URLs.
5. Realistic Schema & Sample Counts:
   - For single official policy/guideline pages (diff monitoring), set `min_sample_count: 1` and `recommended_tier: "L2"`.
   - For multi-item listing boards (scholarships, PhD vacancies, jobs), set `min_sample_count: 5` (or 3-10) and include `title`, `url` (type: url), and key domain fields.
6. Output ONLY a single valid ```json ... ``` object matching this exact schema:
{
  "project": {
    "project_id": "lowercase_snake_case_id",
    "name": "Human readable project title",
    "goal": "Refined structured objective",
    "constraints": {"key": "value"},
    "owner_tags": ["tag1", "tag2"]
  },
  "strategic_notes": "Concise markdown analysis of key leverage points, hidden risks, and optimal research tracks tailored to the user's background.",
  "reuse_topics": ["existing_topic_id_if_any"],
  "new_topics": [
    {
      "topic_id": "lowercase_snake_case_id",
      "name": "Topic title",
      "schedule_cron": "0 4 * * 1",
      "region": "AU",
      "languages": ["en"],
      "recommended_tier": "L2",
      "search_queries": ["official query 1", "official query 2"],
      "preferred_domains": [".gov.au", ".edu.au"],
      "min_sample_count": 3,
      "required_schema": [
        {"name": "title", "type": "string", "required": true, "min_fill_rate": 0.95},
        {"name": "url", "type": "url", "required": true, "min_fill_rate": 1.0},
        {"name": "summary", "type": "string", "required": true, "min_fill_rate": 0.85}
      ],
      "regression_guards": ["key invariant to preserve"]
    }
  ],
  "subscriptions": [
    {
      "topic_id": "must_match_reused_or_new_topic_id",
      "weight": 2.0,
      "filter_expr": {"keywords": ["PhD", "Computer Science"]},
      "trigger_on": ["material_diff", "new_item"],
      "cooldown_minutes": 360
    }
  ]
}
"""


class ProposedTopic(BaseModel):
    topic_id: str = Field(min_length=1, pattern=r"^[a-z0-9_]+$")
    name: str = Field(min_length=1)
    schedule_cron: str = Field(default="0 4 * * 1")
    region: str = Field(default="global")
    languages: list[str] = Field(default_factory=lambda: ["en"])
    recommended_tier: AcquisitionTier = AcquisitionTier.L2
    search_queries: list[str] = Field(min_length=1, max_length=3)
    preferred_domains: list[str] = Field(default_factory=list)
    min_sample_count: int = Field(default=1, ge=1)
    required_schema: list[FieldContract] = Field(min_length=1)
    regression_guards: list[str] = Field(default_factory=list)


class ArchitectureBlueprint(BaseModel):
    project: ProjectConfig
    strategic_notes: str = Field(min_length=1)
    reuse_topics: list[str] = Field(default_factory=list)
    new_topics: list[ProposedTopic] = Field(default_factory=list)
    subscriptions: list[SubscriptionEdge] = Field(min_length=1)


@dataclass(frozen=True)
class DiscoveredSource:
    topic_id: str
    seed_url: str | None
    source_domain: str | None
    candidate_hits: list[SearchHit]


@dataclass(frozen=True)
class OnboardingResult:
    project_id: str
    blueprint: ArchitectureBlueprint
    created_topics: list[str]
    reused_topics: list[str]
    discovered_sources: dict[str, DiscoveredSource]
    enqueued_tickets: list[str]
    llm_cost_usd: float


def _extract_json_block(text: str) -> dict[str, Any]:
    m = _JSON_BLOCK_RE.search(text)
    raw = m.group(1).strip() if m else text.strip()
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise TypeError("ProjectArchitect blueprint must be a JSON object")
    return parsed


def _load_existing_topic_catalog(workspace_root: Path) -> list[dict[str, Any]]:
    topics_dir = workspace_root / "topics"
    if not topics_dir.exists():
        return []
    catalog: list[dict[str, Any]] = []
    for path in sorted(topics_dir.glob("*/topic.yaml")):
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            catalog.append(
                {
                    "topic_id": raw.get("topic_id"),
                    "name": raw.get("name"),
                    "scope": raw.get("scope", {}),
                    "active_tier": raw.get("active_tier"),
                }
            )
    return catalog


def _score_hit_authority(hit: SearchHit, preferred_domains: list[str]) -> tuple[int, float]:
    host = (urlsplit(hit.url).hostname or "").lower()
    pref_match = 1 if any(host.endswith(d.lower().lstrip("*")) or d.lower() in host for d in preferred_domains) else 0
    return (pref_match, hit.score)


class ProjectArchitect:
    """Decomposes fuzzy user goals into verified Topics, Subscriptions, and TOPIC_CREATE tickets."""

    def __init__(
        self,
        *,
        workspace_root: Path,
        llm: OpenAICompatLLM,
        tavily: TavilySearchClient | None = None,
        mailbox: TicketMailbox | None = None,
    ) -> None:
        self._workspace_root = workspace_root
        self._llm = llm
        self._tavily = tavily
        self._mailbox = mailbox

    async def design_blueprint(self, user_goal: str) -> tuple[ArchitectureBlueprint, float]:
        catalog = _load_existing_topic_catalog(self._workspace_root)
        user_msg = (
            f"User Goal & Background:\n{user_goal.strip()}\n\n"
            f"Existing Workspace Topics (reuse if matching region & domain):\n"
            f"{json.dumps(catalog, ensure_ascii=False, indent=2)}\n\n"
            f"Produce the complete ArchitectureBlueprint JSON now."
        )
        reply = await self._llm.chat(
            purpose="project_architect_decompose",
            system=ARCHITECT_SYSTEM_PROMPT,
            user=user_msg,
            temperature=0.2,
            max_tokens=8192,
        )
        raw_obj = _extract_json_block(reply.content)
        blueprint = ArchitectureBlueprint.model_validate(raw_obj)
        return blueprint, reply.cost_usd

    async def discover_sources(self, topic: ProposedTopic) -> DiscoveredSource:
        """Execute L1 Tavily queries and rank authoritative official URLs for a proposed Topic."""
        if self._tavily is None:
            return DiscoveredSource(topic.topic_id, None, None, [])

        seen_urls: set[str] = set()
        hits: list[SearchHit] = []
        for query in topic.search_queries[:2]:
            found = await self._tavily.search(query, max_results=4)
            for h in found:
                if h.url and h.url not in seen_urls:
                    seen_urls.add(h.url)
                    hits.append(h)

        if not hits:
            return DiscoveredSource(topic.topic_id, None, None, [])

        hits.sort(key=lambda h: _score_hit_authority(h, topic.preferred_domains), reverse=True)
        best = hits[0]
        domain = (urlsplit(best.url).hostname or "").lower() or None
        return DiscoveredSource(
            topic_id=topic.topic_id,
            seed_url=best.url,
            source_domain=domain,
            candidate_hits=hits[:5],
        )

    async def onboard(self, user_goal: str, *, write_workspace: bool = True) -> OnboardingResult:
        """End-to-end onboarding: decompose goal -> discover live URLs -> materialize YAML -> enqueue tickets."""
        blueprint, llm_cost = await self.design_blueprint(user_goal)
        existing_ids = {p.parent.name for p in (self._workspace_root / "topics").glob("*/topic.yaml")}

        discovered: dict[str, DiscoveredSource] = {}
        created_topics: list[str] = []
        reused_topics = [tid for tid in blueprint.reuse_topics if tid in existing_ids]
        enqueued_tickets: list[str] = []

        for prop in blueprint.new_topics:
            if prop.topic_id in existing_ids:
                if prop.topic_id not in reused_topics:
                    reused_topics.append(prop.topic_id)
                continue
            src = await self.discover_sources(prop)
            discovered[prop.topic_id] = src
            created_topics.append(prop.topic_id)

            if write_workspace:
                topic_cfg = TopicConfig(
                    topic_id=prop.topic_id,
                    name=prop.name,
                    version="v0.1",
                    status="draft",
                    active_tier=prop.recommended_tier,
                    schedule_cron=prop.schedule_cron,
                    scope={
                        "region": prop.region,
                        "languages": prop.languages,
                        "source_domain": src.source_domain,
                        "seed_url": src.seed_url,
                        "search_queries": prop.search_queries,
                        "candidate_urls": [h.url for h in src.candidate_hits],
                    },
                    entrypoint=None,
                    min_sample_count=prop.min_sample_count,
                    required_schema=prop.required_schema,
                    regression_guards=prop.regression_guards,
                )
                t_dir = self._workspace_root / "topics" / prop.topic_id
                t_dir.mkdir(parents=True, exist_ok=True)
                (t_dir / "topic.yaml").write_text(
                    yaml.safe_dump(topic_cfg.model_dump(mode="json"), allow_unicode=True, sort_keys=False),
                    encoding="utf-8",
                )

            if self._mailbox is not None:
                now = datetime.now(UTC)
                idem = hashlib.sha256(f"TOPIC_CREATE:{prop.topic_id}:{blueprint.project.project_id}".encode()).hexdigest()[:24]
                ticket = TicketEnvelope(
                    ticket_id=f"tkt_create_{prop.topic_id}_{now.strftime('%Y%m%d%H%M%S')}",
                    type=TicketType.TOPIC_CREATE,
                    topic_id=prop.topic_id,
                    idempotency_key=f"create:{idem}",
                    priority=TicketPriority.NORMAL,
                    requester=TicketRequester(kind="project_architect", ref_id=blueprint.project.project_id),
                    created_at=now,
                    payload={
                        "goal": blueprint.project.goal,
                        "seed_url": src.seed_url,
                        "candidate_urls": [h.url for h in src.candidate_hits],
                    },
                )
                if await self._mailbox.enqueue(ticket):
                    enqueued_tickets.append(ticket.ticket_id)

        known_after = existing_ids | set(created_topics)
        valid_edges = [e for e in blueprint.subscriptions if e.topic_id in known_after]
        if write_workspace and valid_edges:
            p_dir = self._workspace_root / "projects" / blueprint.project.project_id
            p_dir.mkdir(parents=True, exist_ok=True)
            (p_dir / "project.yaml").write_text(
                yaml.safe_dump(blueprint.project.model_dump(mode="json"), allow_unicode=True, sort_keys=False),
                encoding="utf-8",
            )
            subs_cfg = ProjectSubscriptions(project_id=blueprint.project.project_id, edges=valid_edges)
            (p_dir / "subscriptions.yaml").write_text(
                yaml.safe_dump(subs_cfg.model_dump(mode="json"), allow_unicode=True, sort_keys=False),
                encoding="utf-8",
            )
            (p_dir / "STRATEGY.md").write_text(
                f"# {blueprint.project.name} — 调研架构拆解\n\n{blueprint.strategic_notes.strip()}\n",
                encoding="utf-8",
            )

        return OnboardingResult(
            project_id=blueprint.project.project_id,
            blueprint=blueprint,
            created_topics=created_topics,
            reused_topics=reused_topics,
            discovered_sources=discovered,
            enqueued_tickets=enqueued_tickets,
            llm_cost_usd=llm_cost,
        )
