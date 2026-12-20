"""Tests for ProjectArchitect goal decomposition, L1 authority ranking, and L2 scrape_markdown."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import httpx

from argus.providers.llm import OpenAICompatLLM
from argus.providers.search import FirecrawlScrapeClient, TavilySearchClient
from argus.routing.http_client import GuardedHttpClient
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.project_architect import ProjectArchitect
from argus.storage.db import open_db

REPO_ROOT = Path(__file__).resolve().parent.parent


async def test_project_architect_decomposes_ranks_gov_au_and_enqueues_tickets(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    shutil.copytree(REPO_ROOT / "workspace", ws)
    db = await open_db(tmp_path / "argus.db")

    blueprint_json = {
        "project": {
            "project_id": "au_cs_phd_migration",
            "name": "澳洲低成本 CS 读博移民",
            "goal": "以全奖读博方式低成本赴澳并满足技术移民/创新签证条件",
            "constraints": {"undergrad": "mainland_non_985_211", "paper": "top_cs_first_author", "budget": "minimal"},
            "owner_tags": ["australia", "phd", "cs", "rtp"],
        },
        "strategic_notes": "优先申 RTP 全额学费减免 + 生活费津贴，结合 189/190/491 STEM 博士加分与 858 通道。",
        "reuse_topics": [],
        "new_topics": [
            {
                "topic_id": "au_rtp_scholarships",
                "name": "澳洲政府 RTP 全额博士奖学金政策",
                "schedule_cron": "0 4 * * 1",
                "region": "AU",
                "languages": ["en"],
                "recommended_tier": "L2",
                "search_queries": ["Research Training Program scholarship Australia education.gov.au"],
                "preferred_domains": [".gov.au", ".edu.au"],
                "min_sample_count": 1,
                "required_schema": [
                    {"name": "title", "type": "string", "required": True, "min_fill_rate": 1.0},
                    {"name": "url", "type": "url", "required": True, "min_fill_rate": 1.0},
                    {"name": "summary", "type": "string", "required": True, "min_fill_rate": 0.9},
                ],
                "regression_guards": ["preserve stipend rate and eligibility notes"],
            }
        ],
        "subscriptions": [
            {
                "topic_id": "au_rtp_scholarships",
                "weight": 2.5,
                "filter_expr": {"keywords": ["RTP", "stipend", "PhD"]},
                "trigger_on": ["material_diff", "new_item"],
                "cooldown_minutes": 360,
            }
        ],
    }

    def llm_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "model": "deepseek-flash",
                "choices": [
                    {
                        "message": {"content": f"```json\n{json.dumps(blueprint_json, ensure_ascii=False)}\n```"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 500, "completion_tokens": 300},
            },
        )

    def tavily_handler(request: httpx.Request) -> httpx.Response:
        # Non-gov blog has slightly higher raw score, but preferred_domains=['.gov.au'] MUST pick education.gov.au!
        return httpx.Response(
            200,
            json={
                "results": [
                    {"title": "Blog guide", "url": "https://randomblog.com/au-phd", "content": "...", "score": 0.99},
                    {
                        "title": "Research Training Program",
                        "url": "https://www.education.gov.au/research-block-grants/research-training-program",
                        "content": "Official RTP info",
                        "score": 0.85,
                    },
                ]
            },
        )

    try:
        llm = OpenAICompatLLM(
            base_url="https://api.deepseek.com/v1",
            api_key="test",
            model="deepseek-flash",
            transport=httpx.MockTransport(llm_handler),
        )
        tavily = TavilySearchClient(api_key="tvly-test", transport=httpx.MockTransport(tavily_handler))
        mailbox = TicketMailbox(db, tickets_archive_dir=ws / "tickets")
        arch = ProjectArchitect(workspace_root=ws, llm=llm, tavily=tavily, mailbox=mailbox)

        res = await arch.onboard("澳洲低成本CS读博移民", write_workspace=True)
        assert res.project_id == "au_cs_phd_migration"
        assert res.created_topics == ["au_rtp_scholarships"]
        assert res.discovered_sources["au_rtp_scholarships"].seed_url == (
            "https://www.education.gov.au/research-block-grants/research-training-program"
        )
        assert len(res.enqueued_tickets) == 1
        assert (ws / "projects" / "au_cs_phd_migration" / "STRATEGY.md").exists()
        assert (ws / "topics" / "au_rtp_scholarships" / "topic.yaml").exists()

        claimed = await mailbox.claim_next(topic_id="au_rtp_scholarships")
        assert claimed is not None and claimed.envelope.ticket_id == res.enqueued_tickets[0]
    finally:
        await db.close()


async def test_guarded_http_client_scrape_markdown_uses_l2_firecrawl() -> None:
    def fc_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "markdown": "# Skilled Independent visa (subclass 189)\nPoints tested stream.",
                    "metadata": {"title": "189 Visa", "sourceURL": "https://immi.homeaffairs.gov.au/189", "statusCode": 200},
                },
            },
        )

    fc = FirecrawlScrapeClient(api_key="fc-test", transport=httpx.MockTransport(fc_handler))
    client = GuardedHttpClient(allow_private=True, l2_scraper=fc)
    md, tier = await client.scrape_markdown("https://immi.homeaffairs.gov.au/189")
    assert tier == "L2"
    assert "subclass 189" in md
