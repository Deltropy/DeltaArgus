"""CLI entrypoint for DeltaArgus (`python -m argus ...`)."""

from __future__ import annotations

import argparse
import asyncio
import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from argus.config import ArgusSettings
from argus.contracts import TicketEnvelope, TicketPriority, TicketRequester, TicketType
from argus.eval.bench import evaluate_workspace_streams
from argus.fast_loop.event_bus import load_all_subscriptions
from argus.fast_loop.runner import load_topic_config, run_topic_fast_loop
from argus.fast_loop.scheduler import run_all_active_topics
from argus.providers.llm import LLMPatchGenerator, OpenAICompatLLM
from argus.providers.router import AIHotSearchClient, SearchRouter
from argus.providers.search import (
    ExaKeylessClient,
    FirecrawlScrapeClient,
    JinaReaderClient,
    TavilySearchClient,
)
from argus.providers.socialdata import SocialDataXClient
from argus.routing.http_client import GuardedHttpClient
from argus.routing.live_prober import LiveProbeBackend
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.memory_curator import promote_to_strategies
from argus.slow_loop.project_architect import ProjectArchitect
from argus.slow_loop.topic_engineer import TopicEngineer
from argus.storage.db import open_db
from argus.storage.receipts import PaidReceiptLedger
from argus.storage.streams import load_latest_payloads


def _build_search_router(settings: ArgusSettings, ledger: PaidReceiptLedger) -> SearchRouter:
    tavily = TavilySearchClient(api_key=settings.tavily_api_key, ledger=ledger) if settings.tavily_api_key else None
    exa = ExaKeylessClient()
    aihot = AIHotSearchClient(base_url=settings.aihot_base_url)
    socialdata = (
        SocialDataXClient(
            api_key=settings.socialdata_api_key,
            base_url=settings.socialdata_base_url,
            ledger=ledger,
        )
        if settings.socialdata_api_key
        else None
    )
    return SearchRouter(tavily=tavily, exa=exa, aihot=aihot, socialdata=socialdata)


def _build_l2_clients(
    settings: ArgusSettings,
    ledger: PaidReceiptLedger,
) -> tuple[FirecrawlScrapeClient | None, JinaReaderClient]:
    firecrawl = (
        FirecrawlScrapeClient(api_key=settings.firecrawl_api_key, ledger=ledger)
        if settings.firecrawl_api_key
        else None
    )
    jina = JinaReaderClient(
        api_key=settings.jina_api_key,
        base_url=settings.jina_base_url,
        ledger=ledger if settings.jina_api_key else None,
    )
    return firecrawl, jina


def _default_repo_root() -> Path:
    return Path.cwd()


async def _cmd_run_topic(repo_root: Path, topic_id: str) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        summary = await run_topic_fast_loop(
            workspace_root=repo_root / "workspace",
            streams_root=repo_root / "data" / "streams",
            db=db,
            topic_id=topic_id,
            http_client=http_client,
        )
        print(json.dumps(asdict(summary), ensure_ascii=False, indent=2, default=str))
        return 0 if summary.verification.passed else 2
    finally:
        await db.close()


def _cmd_list_workspace(repo_root: Path) -> int:
    ws = repo_root / "workspace"
    topics = [
        load_topic_config(ws, p.parent.name).model_dump(mode="json")
        for p in sorted((ws / "topics").glob("*/topic.yaml"))
    ]
    subs = [s.model_dump(mode="json") for s in load_all_subscriptions(ws)]
    print(json.dumps({"topics": topics, "subscriptions": subs}, ensure_ascii=False, indent=2))
    return 0


def _cmd_curate_memory(repo_root: Path, *, min_occurrences: int, apply: bool) -> int:
    promoted = promote_to_strategies(
        repo_root / "workspace",
        min_occurrences=min_occurrences,
        dry_run=not apply,
    )
    print(
        json.dumps(
            {"applied": apply, "candidates": [asdict(c) for c in promoted]},
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


async def _cmd_check_providers(repo_root: Path) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    results: dict[str, object] = {}
    try:
        ledger = PaidReceiptLedger(db)
        if settings.llm_api_key:
            try:
                llm = OpenAICompatLLM(
                    base_url=settings.llm_base_url,
                    api_key=settings.llm_api_key,
                    model=settings.llm_model,
                    ledger=ledger,
                )
                r = await llm.chat(
                    purpose="provider_smoke",
                    system="Reply with exactly OK.",
                    user="ping",
                    max_tokens=32,
                    thinking=False,
                    attempt_tag="v3",
                )
                results["llm"] = {"ok": True, "model": r.model, "reply": r.content.strip(), "reused": r.reused}
            except Exception as exc:  # noqa: BLE001
                results["llm"] = {"ok": False, "error": str(exc)[:180]}
        else:
            results["llm"] = {"ok": False, "error": "LLM_API_KEY missing"}

        if settings.tavily_api_key:
            try:
                tavily = TavilySearchClient(api_key=settings.tavily_api_key, ledger=ledger)
                hits = await tavily.search("DAAD international programmes Germany", max_results=2)
                results["tavily"] = {"ok": True, "hits": len(hits), "top_url": hits[0].url if hits else None}
            except Exception as exc:  # noqa: BLE001
                results["tavily"] = {"ok": False, "error": str(exc)[:180]}
        else:
            results["tavily"] = {"ok": False, "error": "TAVILY_API_KEY missing"}

        if settings.firecrawl_api_key:
            try:
                fc = FirecrawlScrapeClient(api_key=settings.firecrawl_api_key, ledger=ledger)
                scraped = await fc.scrape("https://example.com")
                results["firecrawl"] = {
                    "ok": bool(scraped.markdown.strip()),
                    "title": scraped.title,
                    "chars": len(scraped.markdown),
                    "reused": scraped.reused,
                }
            except Exception as exc:  # noqa: BLE001
                results["firecrawl"] = {"ok": False, "error": str(exc)[:180]}
        else:
            results["firecrawl"] = {"ok": False, "error": "FIRECRAWL_API_KEY missing"}

        try:
            exa = ExaKeylessClient()
            raw = await exa.search("Germany EU Blue Card 2026", num_results=1)
            results["exa_keyless"] = {"ok": len(raw) > 0, "chars": len(raw)}
        except Exception as exc:  # noqa: BLE001
            results["exa_keyless"] = {"ok": False, "error": str(exc)[:160]}

        try:
            aihot = AIHotSearchClient(base_url=settings.aihot_base_url)
            ah_hits = await aihot.search("AI", max_results=2)
            results["aihot"] = {
                "ok": len(ah_hits) > 0,
                "hits": len(ah_hits),
                "top_title": ah_hits[0].title[:80] if ah_hits else None,
            }
        except Exception as exc:  # noqa: BLE001
            results["aihot"] = {"ok": False, "error": str(exc)[:160]}

        results["jina_reader"] = {
            "configured": bool(settings.jina_api_key),
            "mode": "keyed" if settings.jina_api_key else "keyless_fallback",
            "base_url": settings.jina_base_url,
        }
        results["socialdata_x"] = {
            "configured": bool(settings.socialdata_api_key),
            "note": "ready for on-demand X/Twitter search & X Articles"
            if settings.socialdata_api_key
            else "optional — set SOCIALDATA_API_KEY in .env to unlock X/Twitter search",
        }

        print(json.dumps(results, ensure_ascii=False, indent=2))
        return 0
    finally:
        await db.close()


async def _cmd_create_topic(
    repo_root: Path,
    topic_id: str,
    *,
    ticket_type: TicketType = TicketType.TOPIC_CREATE,
    instruction: str | None = None,
) -> int:
    settings = ArgusSettings.from_env(repo_root)
    if not settings.llm_api_key:
        raise RuntimeError("LLM_API_KEY is required in .env to run Topic Engineer")
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        llm = OpenAICompatLLM(
            base_url=settings.llm_base_url,
            api_key=settings.llm_api_key,
            model=settings.llm_model,
            ledger=ledger,
        )
        search_router = _build_search_router(settings, ledger)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        topic_cfg = load_topic_config(repo_root / "workspace", topic_id)
        if topic_cfg.upstream_topic_id:
            http_client.upstream_records = load_latest_payloads(
                repo_root / "data" / "streams", topic_cfg.upstream_topic_id
            )
        prober = LiveProbeBackend(http_client=http_client, tavily=search_router, firecrawl=firecrawl, jina=jina)
        patcher = LLMPatchGenerator(llm)
        engineer = TopicEngineer(
            repo_root=repo_root,
            prober=prober,
            patcher=patcher,
            http_client=http_client,
        )
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")

        now = datetime.now(UTC)
        prefix = "extend" if ticket_type == TicketType.TOPIC_EXTEND else "create"
        # Avoid stacking duplicate TOPIC_CREATE tickets when onboard-project already queued one.
        should_enqueue = True
        if ticket_type == TicketType.TOPIC_CREATE:
            async with db.execute(
                "SELECT 1 FROM tickets WHERE topic_id=? AND type=? AND status='queued' LIMIT 1",
                (topic_id, TicketType.TOPIC_CREATE.value),
            ) as cur:
                if await cur.fetchone() is not None:
                    should_enqueue = False

        if should_enqueue:
            ticket = TicketEnvelope(
                ticket_id=f"tkt_{prefix}_{topic_id}_{now.strftime('%Y%m%d%H%M%S')}",
                type=ticket_type,
                topic_id=topic_id,
                idempotency_key=f"{prefix}:{topic_id}:{now.strftime('%Y%m%d%H%M%S')}",
                priority=(
                    TicketPriority.URGENT
                    if ticket_type in (TicketType.TOPIC_EXTEND, TicketType.TOPIC_HEAL)
                    else TicketPriority.NORMAL
                ),
                requester=TicketRequester(kind="project_architect", ref_id="cli"),
                created_at=now,
                payload={"instruction": instruction} if instruction else {},
            )
            await mailbox.enqueue(ticket)
        claimed = await mailbox.claim_next(topic_id=topic_id)
        if claimed is None:
            print(json.dumps({"error": f"Topic {topic_id} actor is currently busy"}, ensure_ascii=False))
            return 1
        receipt, checkpoint = await engineer.execute_ticket(claimed.envelope, checkpoint=claimed.checkpoint)
        await mailbox.settle(receipt, checkpoint=checkpoint)
        print(receipt.model_dump_json(indent=2))
        return 0 if receipt.outcome.value == "READY" else 2
    finally:
        await db.close()


async def _cmd_onboard_project(repo_root: Path, goal: str) -> int:
    settings = ArgusSettings.from_env(repo_root)
    if not settings.llm_api_key:
        raise RuntimeError("LLM_API_KEY is required in .env to run Project Architect")
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        llm = OpenAICompatLLM(
            base_url=settings.llm_base_url,
            api_key=settings.llm_api_key,
            model=settings.llm_model,
            ledger=ledger,
        )
        search_router = _build_search_router(settings, ledger)
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        architect = ProjectArchitect(
            workspace_root=repo_root / "workspace",
            llm=llm,
            tavily=search_router,
            mailbox=mailbox,
        )
        res = await architect.onboard(goal, write_workspace=True)
        role_map = {t.topic_id: (t.role, t.upstream_topic_id) for t in res.blueprint.new_topics}
        out = {
            "project_id": res.project_id,
            "name": res.blueprint.project.name,
            "recon_queries_run": len(res.recon_dossier.items) if res.recon_dossier else 0,
            "recon_hits_count": res.recon_dossier.total_hits() if res.recon_dossier else 0,
            "reused_topics": res.reused_topics,
            "created_topics": res.created_topics,
            "enqueued_tickets": res.enqueued_tickets,
            "llm_cost_usd": res.llm_cost_usd,
            "discovered_sources": {
                tid: {
                    "role": role_map.get(tid, ("listing_feed", None))[0],
                    "upstream_topic_id": role_map.get(tid, ("listing_feed", None))[1],
                    "seed_url": src.seed_url,
                    "source_domain": src.source_domain,
                    "candidates": [h.url for h in src.candidate_hits],
                }
                for tid, src in res.discovered_sources.items()
            },
        }
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    finally:
        await db.close()


async def _cmd_run_all(repo_root: Path, *, auto_heal: bool = False) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        engineer = None
        if auto_heal and settings.llm_api_key:
            llm = OpenAICompatLLM(
                base_url=settings.llm_base_url,
                api_key=settings.llm_api_key,
                model=settings.llm_model,
                ledger=ledger,
            )
            search_router = _build_search_router(settings, ledger)
            prober = LiveProbeBackend(http_client=http_client, tavily=search_router, firecrawl=firecrawl, jina=jina)
            engineer = TopicEngineer(
                repo_root=repo_root,
                prober=prober,
                patcher=LLMPatchGenerator(llm),
                http_client=http_client,
            )
        report = await run_all_active_topics(
            workspace_root=repo_root / "workspace",
            streams_root=repo_root / "data" / "streams",
            db=db,
            http_client=http_client,
            mailbox=mailbox,
            engineer=engineer,
            auto_heal=auto_heal,
        )
        print(json.dumps(asdict(report), ensure_ascii=False, indent=2, default=str))
        return 0 if report.failed == 0 else 2
    finally:
        await db.close()


async def _cmd_bench(repo_root: Path) -> int:
    report = evaluate_workspace_streams(repo_root / "workspace", repo_root / "data" / "streams")
    spend_by_service: dict[str, dict[str, object]] = {}
    db_path = repo_root / "data" / "argus.db"
    if db_path.exists():
        db = await open_db(db_path)
        try:
            async with db.execute(
                "SELECT service, COUNT(*) AS calls, ROUND(COALESCE(SUM(cost_usd), 0.0), 6) AS total_usd "
                "FROM receipts WHERE status IN ('received', 'completed') GROUP BY service ORDER BY service"
            ) as cur:
                for row in await cur.fetchall():
                    spend_by_service[str(row["service"])] = {
                        "calls": int(row["calls"]),
                        "total_usd": float(row["total_usd"]),
                    }
        finally:
            await db.close()
    payload = {
        "metrics": asdict(report.metrics),
        "by_region": {k: asdict(v) for k, v in report.by_region.items()},
        "topics": [asdict(t) for t in report.topics],
        "spend_by_service": spend_by_service,
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="argus", description="DeltaArgus Adaptive Research Engine CLI")
    parser.add_argument("--root", type=Path, default=_default_repo_root(), help="Repository root directory")
    sub = parser.add_subparsers(dest="command", required=True)

    p_onboard = sub.add_parser("onboard-project", help="Run Project Architect to decompose a broad goal into Topics & Tickets")
    p_onboard.add_argument("goal", help="Natural-language research goal and user background")

    p_run = sub.add_parser("run-topic", help="Execute a Topic's deterministic L0 fast loop")
    p_run.add_argument("topic_id", help="Topic ID under workspace/topics/")

    p_run_all = sub.add_parser("run-all", help="Run all active Topics in Hop-1->Hop-2 topological order with health monitoring")
    p_run_all.add_argument("--auto-heal", action="store_true", help="Automatically execute enqueued TOPIC_HEAL tickets via Topic Engineer")

    p_create = sub.add_parser("create-topic", help="Run Topic Engineer slow loop to probe, generate, verify, and commit fetcher.py")
    p_create.add_argument("topic_id", help="Topic ID under workspace/topics/")

    p_extend = sub.add_parser("extend-topic", help="Run Topic Engineer on a TOPIC_EXTEND ticket with precision tuning instructions")
    p_extend.add_argument("topic_id", help="Topic ID under workspace/topics/")
    p_extend.add_argument("instruction", help="Refinement / filter / enrichment instruction for Topic Engineer")

    p_heal = sub.add_parser("heal-topic", help="Run Topic Engineer on an urgent TOPIC_HEAL ticket to repair a degraded Topic")
    p_heal.add_argument("topic_id", help="Topic ID under workspace/topics/")
    p_heal.add_argument("--reason", default="Manual TOPIC_HEAL requested", help="Observed error or drift reason")

    sub.add_parser("list-workspace", help="Validate and list configured Topics and Project subscriptions")
    sub.add_parser("check-providers", help="Verify DeepSeek LLM, Tavily, Firecrawl, and Exa keyless connectivity")

    p_mem = sub.add_parser("curate-memory", help="Scan run logs and promote recurring heuristics")
    p_mem.add_argument("--min-occurrences", type=int, default=3)
    p_mem.add_argument("--apply", action="store_true", help="Write promotions into workspace/memory/STRATEGIES.md")

    sub.add_parser("bench", help="Run zero-cost ArgusBench dual-denominator audit across all active workspace streams")

    args = parser.parse_args(argv)
    root = args.root.resolve()
    if args.command == "onboard-project":
        return asyncio.run(_cmd_onboard_project(root, args.goal))
    if args.command == "run-topic":
        return asyncio.run(_cmd_run_topic(root, args.topic_id))
    if args.command == "run-all":
        return asyncio.run(_cmd_run_all(root, auto_heal=args.auto_heal))
    if args.command == "create-topic":
        return asyncio.run(_cmd_create_topic(root, args.topic_id))
    if args.command == "extend-topic":
        return asyncio.run(
            _cmd_create_topic(
                root,
                args.topic_id,
                ticket_type=TicketType.TOPIC_EXTEND,
                instruction=args.instruction,
            )
        )
    if args.command == "heal-topic":
        return asyncio.run(
            _cmd_create_topic(
                root,
                args.topic_id,
                ticket_type=TicketType.TOPIC_HEAL,
                instruction=args.reason,
            )
        )
    if args.command == "list-workspace":
        return _cmd_list_workspace(root)
    if args.command == "check-providers":
        return asyncio.run(_cmd_check_providers(root))
    if args.command == "curate-memory":
        return _cmd_curate_memory(root, min_occurrences=args.min_occurrences, apply=args.apply)
    if args.command == "bench":
        return asyncio.run(_cmd_bench(root))
    return 1
