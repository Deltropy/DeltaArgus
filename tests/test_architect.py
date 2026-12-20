"""Tests for 3-stage ProjectArchitect (Diverge -> Recon -> Converge), URL grounding, and L2 scrape_markdown."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import httpx
import yaml

from argus.providers.llm import OpenAICompatLLM
from argus.providers.search import FirecrawlScrapeClient, TavilySearchClient
from argus.routing.http_client import GuardedHttpClient
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.project_architect import ProjectArchitect
from argus.storage.db import open_db

REPO_ROOT = Path(__file__).resolve().parent.parent


async def test_project_architect_three_stage_diverge_recon_converge(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    shutil.copytree(REPO_ROOT / "workspace", ws)
    db = await open_db(tmp_path / "argus.db")

    diverge_json = {
        "domain_diagnosis": "Need upstream grant registry + regional campus filter + Co-CI outreach.",
        "upstream_registries": [
            {
                "name": "National Research Grants Data Portal",
                "why_upstream": "Funding awards land here months before university job ads.",
                "preferred_domains": [".gov.au"],
                "recon_queries": ["national research grants data portal JSON API Australia"],
            }
        ],
        "institutional_taxonomies": [
            {
                "code_system": "Field of Research (FoR 2020)",
                "why_it_matters": "Exact subject filtering avoids noisy keyword search.",
                "recon_queries": ["FoR 2020 codes computer science artificial intelligence Australia"],
            }
        ],
        "asymmetric_proxies": [
            {
                "conventional_crowd_path": "Cold emailing Lead CIs on public scholarship pages",
                "asymmetric_edge": "Target Co-CIs at regional campuses with active multi-year grants",
                "recon_queries": ["regional university HDR funded projects portal Australia"],
            }
        ],
        "adversarial_disqualifiers": [
            {
                "risk": "Defence-funded grants trigger visa security clearance delays",
                "detection_field": "funder_agency",
                "recon_queries": ["Australia student visa security check defence grant PhD"],
            }
        ],
        "target_entity_recon_queries": ["university research portal funded projects Australia .edu.au"],
    }

    blueprint_json = {
        "project": {
            "project_id": "au_cs_phd_v2_test",
            "name": "澳洲低成本 CS 读博移民（三阶段测试）",
            "goal": "通过上游经费账本与偏远校区二跳核验，低成本赴澳读博并拿 PR",
            "constraints": {"undergrad": "non_985", "paper": "top_cs_first_author"},
            "owner_tags": ["australia", "phd", "cs"],
        },
        "strategic_notes": "## 上游账本 SOP\n先查 Grants Portal 再二跳查高校研究门户。",
        "reuse_topics": [],
        "new_topics": [
            {
                "topic_id": "au_grants_ledger_test",
                "name": "上游科研经费注册库",
                "role": "upstream_registry",
                "upstream_topic_id": None,
                "join_keys": [],
                "schedule_cron": "0 4 * * 1",
                "region": "AU",
                "languages": ["en"],
                "recommended_tier": "L0a",
                "verified_seed_urls": [
                    "https://dataportal.arc.gov.au/RGS/Web/Grants",
                    "https://hallucinated.example.gov.au/not-in-recon",
                ],
                "search_queries": ["ARC Grants Data Portal RGS"],
                "preferred_domains": [".gov.au"],
                "taxonomy_codes": ["FoR20:4602", "FoR20:4605", "FoR20:4611"],
                "min_sample_count": 5,
                "required_schema": [
                    {"name": "grant_id", "type": "string", "required": True, "min_fill_rate": 1.0},
                    {"name": "url", "type": "url", "required": True, "min_fill_rate": 1.0},
                    {"name": "funder_agency", "type": "string", "required": True, "min_fill_rate": 0.95},
                    {"name": "co_investigators", "type": "array", "required": False, "min_fill_rate": 0.7},
                ],
                "disqualifiers": ["Exclude Department of Defence and ONI funded projects"],
                "regression_guards": ["preserve grant_id and funder_agency"],
            },
            {
                "topic_id": "au_portal_enrichment_test",
                "name": "高校研究门户二跳核验",
                "role": "entity_enrichment",
                "upstream_topic_id": "au_grants_ledger_test",
                "join_keys": ["co_investigators"],
                "schedule_cron": "0 5 * * 2",
                "region": "AU",
                "languages": ["en"],
                "recommended_tier": "L2",
                "verified_seed_urls": ["https://experts.griffith.edu.au/"],
                "search_queries": ["university research portal HDR projects .edu.au"],
                "preferred_domains": [".edu.au"],
                "min_sample_count": 2,
                "required_schema": [
                    {"name": "title", "type": "string", "required": True, "min_fill_rate": 1.0},
                    {"name": "url", "type": "url", "required": True, "min_fill_rate": 1.0},
                    {"name": "campus_location", "type": "string", "required": True, "min_fill_rate": 0.9},
                ],
                "disqualifiers": ["Exclude Honorary-only staff and metro-only campuses"],
                "regression_guards": ["verify campus_location explicitly"],
            },
        ],
        "subscriptions": [
            {
                "topic_id": "au_grants_ledger_test",
                "weight": 3.0,
                "filter_expr": {"keywords": ["4605", "4611"]},
                "trigger_on": ["new_item", "material_diff"],
                "cooldown_minutes": 360,
            },
            {
                "topic_id": "au_portal_enrichment_test",
                "weight": 2.5,
                "filter_expr": {"keywords": ["PhD", "International"]},
                "trigger_on": ["new_item"],
                "cooldown_minutes": 360,
            },
        ],
    }

    llm_calls = 0

    def llm_handler(request: httpx.Request) -> httpx.Response:
        nonlocal llm_calls
        llm_calls += 1
        payload = diverge_json if llm_calls == 1 else blueprint_json
        return httpx.Response(
            200,
            json={
                "model": "deepseek-flash",
                "choices": [
                    {
                        "message": {"content": f"```json\n{json.dumps(payload, ensure_ascii=False)}\n```"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 600, "completion_tokens": 400},
            },
        )

    def tavily_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        q = str(body.get("query") or "").lower()
        if "grants" in q or "arc" in q:
            results = [
                {
                    "title": "ARC Grants Search Data Portal",
                    "url": "https://dataportal.arc.gov.au/RGS/Web/Grants",
                    "content": "Search ARC DP, LP, DECRA, IC grants with JSON API and Excel export.",
                    "score": 0.92,
                },
                {
                    "title": "Random Blog",
                    "url": "https://randomblog.com/au-phd",
                    "content": "Unverified blog",
                    "score": 0.99,
                },
            ]
        else:
            results = [
                {
                    "title": "Griffith Experts Research Portal",
                    "url": "https://experts.griffith.edu.au/",
                    "content": "Official funded research and researcher directory.",
                    "score": 0.88,
                }
            ]
        return httpx.Response(200, json={"results": results})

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
        assert llm_calls == 2  # Stage 1 (diverge) + Stage 3 (converge)
        assert res.divergence_plan is not None
        assert res.recon_dossier is not None and res.recon_dossier.total_hits() >= 2
        assert res.project_id == "au_cs_phd_v2_test"
        assert res.created_topics == ["au_grants_ledger_test", "au_portal_enrichment_test"]

        # Grounding guarantee: verbatim recon URL accepted, hallucinated URL stripped!
        ledger_src = res.discovered_sources["au_grants_ledger_test"]
        assert ledger_src.seed_url == "https://dataportal.arc.gov.au/RGS/Web/Grants"
        assert all("hallucinated" not in h.url for h in ledger_src.candidate_hits)

        # Verify persisted 2-hop topology, taxonomy codes, disqualifiers, and RECON.md
        assert (ws / "projects" / "au_cs_phd_v2_test" / "STRATEGY.md").exists()
        assert (ws / "projects" / "au_cs_phd_v2_test" / "RECON.md").exists()

        ledger_yaml = yaml.safe_load((ws / "topics" / "au_grants_ledger_test" / "topic.yaml").read_text())
        assert ledger_yaml["role"] == "upstream_registry"
        assert "FoR20:4605" in ledger_yaml["scope"]["taxonomy_codes"]
        assert ledger_yaml["disqualifiers"]

        enrich_yaml = yaml.safe_load((ws / "topics" / "au_portal_enrichment_test" / "topic.yaml").read_text())
        assert enrich_yaml["role"] == "entity_enrichment"
        assert enrich_yaml["upstream_topic_id"] == "au_grants_ledger_test"
        assert enrich_yaml["join_keys"] == ["co_investigators"]

        # Upstream registry ticket gets URGENT priority
        claimed = await mailbox.claim_next(topic_id="au_grants_ledger_test")
        assert claimed is not None and claimed.envelope.priority.value == "urgent"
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


async def test_stage2_automatic_open_api_discovery_probes_registry_domains(tmp_path: Path) -> None:
    from argus.slow_loop.project_architect import DivergencePlan, UpstreamRegistryHypothesis

    seen_queries: list[tuple[str, list[str] | None]] = []

    def tavily_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        q = str(body.get("query") or "")
        seen_queries.append((q, body.get("include_domains")))
        if "REST API" in q:
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "title": "openFDA 510(k) API",
                            "url": "https://api.fda.gov/device/510k.json",
                            "content": "JSON endpoint for FDA 510(k) clearances.",
                            "score": 0.95,
                        }
                    ]
                },
            )
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "title": "FDA Product Classification OEB",
                        "url": "https://www.accessdata.fda.gov/scripts/cdrh/cfdocs/cfPCD/classification.cfm?ID=OEB",
                        "content": "Lung CT CAD product code OEB.",
                        "score": 0.90,
                    }
                ]
            },
        )

    plan = DivergencePlan(
        domain_diagnosis="MedTech US market entry",
        upstream_registries=[
            UpstreamRegistryHypothesis(
                name="FDA 510(k) Registry",
                why_upstream="Primary clearance ledger",
                preferred_domains=[".fda.gov"],
                recon_queries=["FDA product classification lung CT CAD OEB"],
            )
        ],
    )
    llm = OpenAICompatLLM(base_url="https://api.deepseek.com/v1", api_key="test", model="deepseek-flash")
    tavily = TavilySearchClient(api_key="tvly-test", transport=httpx.MockTransport(tavily_handler))
    arch = ProjectArchitect(workspace_root=tmp_path, llm=llm, tavily=tavily)

    dossier = await arch.run_live_recon(plan, max_api_probes=2)
    axes = [item.axis for item in dossier.items]
    assert "api_discovery" in axes
    assert "https://api.fda.gov/device/510k.json" in dossier.all_urls()
    assert any(doms == ["fda.gov"] for _, doms in seen_queries)
