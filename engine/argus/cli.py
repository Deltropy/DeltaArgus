"""CLI entrypoint for DeltaArgus (`python -m argus ...`)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from argus.config import ArgusSettings
from argus.contracts import (
    ExternalSignal,
    TicketEnvelope,
    TicketPhase,
    TicketPriority,
    TicketRequester,
    TicketType,
)
from argus.eval.bench import evaluate_workspace_streams
from argus.fast_loop.daemon import ArgusDaemon, dispatch_external_signal, run_daemon_tick
from argus.fast_loop.downgrade import run_downgrade_scan
from argus.fast_loop.event_bus import load_all_subscriptions
from argus.fast_loop.runner import load_topic_config, run_topic_fast_loop
from argus.fast_loop.scheduler import run_all_active_topics
from argus.onboarding import run_doctor, run_init
from argus.planning.goal_graph import (
    load_goal_graph,
    merge_precedent_signals_into_graph,
    save_goal_graph,
    summarize_goal_graph,
)
from argus.providers.llm import LLMPatchGenerator, OpenAICompatLLM
from argus.providers.router import AIHotSearchClient, SearchRouter
from argus.providers.search import (
    ExaKeylessClient,
    FirecrawlScrapeClient,
    JinaReaderClient,
    TavilySearchClient,
)
from argus.providers.socialdata import SocialDataXClient
from argus.routing.capabilities import CapabilityRegistry
from argus.routing.http_client import GuardedHttpClient
from argus.routing.live_prober import LiveProbeBackend
from argus.routing.probe import PatchrightXhrSniffer
from argus.routing.source_scoring import SourceLifecycleManager, retire_dead_topic_if_needed
from argus.routing.sources import SourceRegistry
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.memory_curator import promote_to_strategies
from argus.slow_loop.persona_miner import PersonaPrecedentMiner, cohort_report_to_dict
from argus.slow_loop.project_architect import ProjectArchitect
from argus.slow_loop.source_scout import SourceScout
from argus.slow_loop.topic_engineer import TopicEngineer
from argus.storage.artifacts import ArtifactAccessDeniedError, ArtifactStore
from argus.storage.db import open_db
from argus.storage.history import TimeAxis, query_topic_history
from argus.storage.receipts import PaidReceiptLedger
from argus.storage.stream_reader import read_partition_with_recovery, replay_current_state
from argus.storage.streams import AppendOnlyStreamStore, load_latest_payloads


def _load_capability_registry(repo_root: Path) -> CapabilityRegistry:
    return CapabilityRegistry.load(repo_root / "workspace" / "registry" / "capabilities.yaml")


def _build_search_router(
    settings: ArgusSettings,
    ledger: PaidReceiptLedger,
    *,
    registry: CapabilityRegistry | None = None,
) -> SearchRouter:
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
    return SearchRouter(
        tavily=tavily,
        exa=exa,
        aihot=aihot,
        socialdata=socialdata,
        registry=registry,
    )


def _build_live_prober(
    repo_root: Path,
    *,
    http_client: GuardedHttpClient,
    search_router: SearchRouter,
    firecrawl: FirecrawlScrapeClient | None,
    jina: JinaReaderClient | None,
    registry: CapabilityRegistry | None,
) -> LiveProbeBackend:
    sniffer = PatchrightXhrSniffer(user_data_dir=repo_root / "data" / "chrome_profile")
    return LiveProbeBackend(
        http_client=http_client,
        tavily=search_router,
        firecrawl=firecrawl,
        jina=jina,
        l3_sniffer=sniffer,
        registry=registry,
    )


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
        registry = _load_capability_registry(repo_root)
        search_router = _build_search_router(settings, ledger, registry=registry)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        topic_cfg = load_topic_config(repo_root / "workspace", topic_id)
        if topic_cfg.upstream_topic_id:
            http_client.upstream_records = load_latest_payloads(
                repo_root / "data" / "streams", topic_cfg.upstream_topic_id
            )
        prober = _build_live_prober(
            repo_root,
            http_client=http_client,
            search_router=search_router,
            firecrawl=firecrawl,
            jina=jina,
            registry=registry,
        )
        patcher = LLMPatchGenerator(llm, workspace_root=repo_root / "workspace")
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


async def _cmd_clarify(repo_root: Path, goal: str) -> int:
    settings = ArgusSettings.from_env(repo_root)
    if not settings.llm_api_key:
        raise RuntimeError("LLM_API_KEY is required in .env to run Stage-0 Clarification")
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        llm = OpenAICompatLLM(
            base_url=settings.llm_base_url,
            api_key=settings.llm_api_key,
            model=settings.llm_model,
            ledger=ledger,
        )
        architect = ProjectArchitect(workspace_root=repo_root / "workspace", llm=llm)
        plan, cost = await architect.triage_clarification(goal)
        out = {
            "status": "sufficient" if plan.is_sufficient else "needs_clarification",
            "llm_cost_usd": round(cost, 6),
            "plan": plan.model_dump(mode="json"),
        }
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    finally:
        await db.close()


async def _cmd_onboard_project(
    repo_root: Path,
    goal: str,
    *,
    interactive: bool = False,
    answers: dict[str, str] | None = None,
) -> int:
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
        registry = _load_capability_registry(repo_root)
        search_router = _build_search_router(settings, ledger, registry=registry)
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        architect = ProjectArchitect(
            workspace_root=repo_root / "workspace",
            llm=llm,
            tavily=search_router,
            mailbox=mailbox,
        )

        clarify_plan = None
        clarify_cost = 0.0
        collected_answers: dict[str, str] = dict(answers or {})
        if interactive:
            clarify_plan, clarify_cost = await architect.triage_clarification(goal)
            if not clarify_plan.is_sufficient and clarify_plan.questions:
                print(
                    f"\n[Argus Stage-0 Clarification] {clarify_plan.ambiguity_summary}\n"
                    "Press Enter on any question to accept its explicit default assumption.\n",
                    file=sys.stderr,
                )
                for idx, q in enumerate(clarify_plan.questions, start=1):
                    if q.slot_key in collected_answers:
                        continue
                    print(f"{idx}. [{q.priority}] {q.question}", file=sys.stderr)
                    print(f"   Why: {q.why_it_matters}", file=sys.stderr)
                    if q.suggested_options:
                        print(f"   Options: {' | '.join(q.suggested_options)}", file=sys.stderr)
                    print(f"   Default if skipped: {q.default_assumption}", file=sys.stderr)
                    try:
                        raw_ans = input("   Your answer: ").strip()
                    except EOFError:
                        raw_ans = ""
                    if raw_ans:
                        collected_answers[q.slot_key] = raw_ans

        res = await architect.onboard(
            goal,
            write_workspace=True,
            clarification_plan=clarify_plan,
            clarification_answers=collected_answers or None,
        )
        role_map = {t.topic_id: (t.role, t.upstream_topic_id) for t in res.blueprint.new_topics}
        out = {
            "project_id": res.project_id,
            "name": res.blueprint.project.name,
            "clarification": (
                res.clarification_brief.model_dump(mode="json")
                if res.clarification_brief is not None
                else None
            ),
            "recon_queries_run": len(res.recon_dossier.items) if res.recon_dossier else 0,
            "recon_hits_count": res.recon_dossier.total_hits() if res.recon_dossier else 0,
            "reused_topics": res.reused_topics,
            "created_topics": res.created_topics,
            "enqueued_tickets": res.enqueued_tickets,
            "llm_cost_usd": round(res.llm_cost_usd + clarify_cost, 6),
            "goal_graph": (
                summarize_goal_graph(res.goal_graph)
                if res.goal_graph is not None
                else None
            ),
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


async def _cmd_run_all(repo_root: Path, *, auto_heal: bool = False, force: bool = False) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        registry = _load_capability_registry(repo_root)
        search_router = _build_search_router(settings, ledger, registry=registry)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        scout = (
            SourceScout(
                db=db,
                workspace_root=repo_root / "workspace",
                search_backend=search_router,
                http_client=http_client,
                mailbox=mailbox,
            )
            if search_router is not None
            else None
        )
        engineer = None
        if auto_heal and settings.llm_api_key:
            llm_shared = OpenAICompatLLM(
                base_url=settings.llm_base_url,
                api_key=settings.llm_api_key,
                model=settings.llm_model,
                ledger=ledger,
            )
            prober = _build_live_prober(
                repo_root,
                http_client=http_client,
                search_router=search_router,
                firecrawl=firecrawl,
                jina=jina,
                registry=registry,
            )
            engineer = TopicEngineer(
                repo_root=repo_root,
                prober=prober,
                patcher=LLMPatchGenerator(llm_shared, workspace_root=repo_root / "workspace"),
                http_client=http_client,
            )
        report = await run_all_active_topics(
            workspace_root=repo_root / "workspace",
            streams_root=repo_root / "data" / "streams",
            db=db,
            http_client=http_client,
            mailbox=mailbox,
            engineer=engineer,
            scout=scout,
            auto_heal=auto_heal,
            respect_backoff=not force,
        )
        print(json.dumps(asdict(report), ensure_ascii=False, indent=2, default=str))
        return 0 if report.failed == 0 else 2
    finally:
        await db.close()


async def _cmd_bench(repo_root: Path) -> int:
    report = evaluate_workspace_streams(repo_root / "workspace", repo_root / "data" / "streams")
    spend_by_service: dict[str, dict[str, object]] = {}
    source_health: dict[str, object] = {}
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
            src_reg = SourceRegistry.load(repo_root / "workspace" / "registry" / "sources.yaml")
            cards = await SourceLifecycleManager(db).list_scorecards(src_reg)
            by_status = {"active": 0, "degraded": 0, "quarantined": 0, "retired": 0}
            for c in cards:
                by_status[c.lifecycle_status] = by_status.get(c.lifecycle_status, 0) + 1
            avg_score = round(sum(c.score for c in cards) / len(cards), 4) if cards else 0.0
            source_health = {
                "total_sources": len(cards),
                "by_status": by_status,
                "avg_source_score": avg_score,
            }
        finally:
            await db.close()
    payload = {
        "metrics": asdict(report.metrics),
        "by_region": {k: asdict(v) for k, v in report.by_region.items()},
        "topics": [asdict(t) for t in report.topics],
        "temporal_audits": [asdict(ta) for ta in report.temporal_audits],
        "source_health": source_health,
        "spend_by_service": spend_by_service,
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


async def _cmd_downgrade_scan(repo_root: Path, *, execute: bool, dry_run: bool) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        registry = _load_capability_registry(repo_root)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        engineer = None
        if execute and settings.llm_api_key:
            llm = OpenAICompatLLM(
                base_url=settings.llm_base_url,
                api_key=settings.llm_api_key,
                model=settings.llm_model,
                ledger=ledger,
            )
            search_router = _build_search_router(settings, ledger, registry=registry)
            prober = _build_live_prober(
                repo_root,
                http_client=http_client,
                search_router=search_router,
                firecrawl=firecrawl,
                jina=jina,
                registry=registry,
            )
            engineer = TopicEngineer(
                repo_root=repo_root,
                prober=prober,
                patcher=LLMPatchGenerator(llm, workspace_root=repo_root / "workspace"),
                http_client=http_client,
            )
        report = await run_downgrade_scan(
            workspace_root=repo_root / "workspace",
            http_client=http_client,
            mailbox=mailbox,
            engineer=engineer,
            execute=execute,
            dry_run=dry_run,
        )
        print(json.dumps(asdict(report), ensure_ascii=False, indent=2))
        return 0
    finally:
        await db.close()


async def _cmd_list_tickets(
    repo_root: Path,
    *,
    status: str | None,
    topic_id: str | None,
    limit: int,
) -> int:
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        tickets = await mailbox.list_tickets(status=status, topic_id=topic_id, limit=limit)
        print(
            json.dumps(
                {"count": len(tickets), "tickets": [asdict(t) for t in tickets]},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    finally:
        await db.close()


async def _cmd_resume_ticket(
    repo_root: Path,
    *,
    ticket_id: str,
    note: str | None,
    phase: str | None,
    execute: bool,
) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        override = TicketPhase(phase) if phase else None
        resumed = await mailbox.resume_suspended(
            ticket_id,
            human_note=note,
            override_phase=override,
        )
        if not resumed:
            print(
                json.dumps(
                    {"ok": False, "ticket_id": ticket_id, "error": "Ticket not found or not in suspended state"},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 1
        if not execute:
            print(
                json.dumps(
                    {"ok": True, "ticket_id": ticket_id, "status": "queued", "note": note, "phase": phase},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0
        if not settings.llm_api_key:
            raise RuntimeError("LLM_API_KEY is required in .env to execute resumed ticket")
        claimed = await mailbox.claim_ticket(ticket_id)
        if claimed is None:
            print(
                json.dumps(
                    {"ok": False, "ticket_id": ticket_id, "error": "Ticket topic actor is busy or ticket not queued"},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 1
        ledger = PaidReceiptLedger(db)
        registry = _load_capability_registry(repo_root)
        llm = OpenAICompatLLM(
            base_url=settings.llm_base_url,
            api_key=settings.llm_api_key,
            model=settings.llm_model,
            ledger=ledger,
        )
        search_router = _build_search_router(settings, ledger, registry=registry)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        prober = _build_live_prober(
            repo_root,
            http_client=http_client,
            search_router=search_router,
            firecrawl=firecrawl,
            jina=jina,
            registry=registry,
        )
        engineer = TopicEngineer(
            repo_root=repo_root,
            prober=prober,
            patcher=LLMPatchGenerator(llm),
            http_client=http_client,
        )
        receipt, cp = await engineer.execute_ticket(claimed.envelope, checkpoint=claimed.checkpoint)
        await mailbox.settle(receipt, checkpoint=cp)
        print(receipt.model_dump_json(indent=2))
        return 0 if receipt.outcome.value == "READY" else 2
    finally:
        await db.close()


async def _cmd_dispatch_signal(repo_root: Path, signal: ExternalSignal) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        res = await dispatch_external_signal(
            signal,
            workspace_root=repo_root / "workspace",
            streams_root=repo_root / "data" / "streams",
            db=db,
            mailbox=mailbox,
            http_client=http_client,
        )
        print(json.dumps(asdict(res), ensure_ascii=False, indent=2))
        return 0 if res.action != "ignored" else 2
    finally:
        await db.close()


async def _cmd_daemon(
    repo_root: Path,
    *,
    poll_interval: float,
    webhook_host: str,
    webhook_port: int | None,
    auto_heal: bool,
    once: bool,
    scout_interval_hours: float = 24.0,
) -> int:
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        registry = _load_capability_registry(repo_root)
        search_router = _build_search_router(settings, ledger, registry=registry)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        mailbox = TicketMailbox(db, tickets_archive_dir=repo_root / "workspace" / "tickets")
        scout = (
            SourceScout(
                db=db,
                workspace_root=repo_root / "workspace",
                search_backend=search_router,
                http_client=http_client,
                mailbox=mailbox,
            )
            if search_router is not None
            else None
        )
        engineer = None
        clarifier = None
        if settings.llm_api_key:
            llm_shared = OpenAICompatLLM(
                base_url=settings.llm_base_url,
                api_key=settings.llm_api_key,
                model=settings.llm_model,
                ledger=ledger,
            )
            clarifier = ProjectArchitect(
                workspace_root=repo_root / "workspace",
                llm=llm_shared,
                tavily=search_router,
                mailbox=mailbox,
            )
            if auto_heal:
                prober = _build_live_prober(
                    repo_root,
                    http_client=http_client,
                    search_router=search_router,
                    firecrawl=firecrawl,
                    jina=jina,
                    registry=registry,
                )
                engineer = TopicEngineer(
                    repo_root=repo_root,
                    prober=prober,
                    patcher=LLMPatchGenerator(llm_shared, workspace_root=repo_root / "workspace"),
                    http_client=http_client,
                )

        if once:
            report = await run_daemon_tick(
                workspace_root=repo_root / "workspace",
                streams_root=repo_root / "data" / "streams",
                db=db,
                http_client=http_client,
                mailbox=mailbox,
                engineer=engineer,
                scout=scout,
                auto_heal=auto_heal,
            )
            print(json.dumps(asdict(report), ensure_ascii=False, indent=2, default=str))
            return 0 if report.failed == 0 else 2

        daemon = ArgusDaemon(
            workspace_root=repo_root / "workspace",
            streams_root=repo_root / "data" / "streams",
            db=db,
            mailbox=mailbox,
            http_client=http_client,
            engineer=engineer,
            scout=scout,
            clarifier=clarifier,
            auto_heal=auto_heal,
            poll_interval_sec=poll_interval,
            scout_interval_hours=scout_interval_hours,
            webhook_host=webhook_host,
            webhook_port=webhook_port,
            webhook_token=os.environ.get("ARGUS_WEBHOOK_TOKEN") or None,
        )
        await daemon.run_forever()
        return 0
    finally:
        await db.close()


async def _cmd_flush_outbox(repo_root: Path, *, topic_id: str | None) -> int:
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        store = AppendOnlyStreamStore(db, repo_root / "data" / "streams")
        flushed = await store.flush_outbox(topic_id=topic_id)
        print(json.dumps({"topic_id": topic_id, "flushed": flushed}, ensure_ascii=False, indent=2))
        return 0
    finally:
        await db.close()


async def _cmd_replay_stream(
    repo_root: Path,
    *,
    topic_id: str,
    quarantine_dir: Path | None,
    redeliver_gaps: bool,
) -> int:
    streams_root = repo_root / "data" / "streams"
    topic_dir = streams_root / topic_id
    partitions = sorted(p for p in topic_dir.glob("*.jsonl")) if topic_dir.exists() else []

    all_events = []
    quarantined_total = 0
    partition_conflicts = []
    gaps_by_partition: dict[str, list[int]] = {}
    tail_incomplete_parts: list[str] = []
    seen_hashes: dict[str, str] = {}

    for part in partitions:
        res = read_partition_with_recovery(
            part,
            quarantine_dir=quarantine_dir,
            seen_event_hashes=seen_hashes,
        )
        all_events.extend(res.events)
        quarantined_total += len(res.quarantined)
        partition_conflicts.extend(res.conflicts)
        if res.missing_sequences:
            gaps_by_partition[part.stem] = res.missing_sequences
        if res.tail_incomplete:
            tail_incomplete_parts.append(part.name)

    redelivered = 0
    if redeliver_gaps and gaps_by_partition:
        db = await open_db(repo_root / "data" / "argus.db")
        try:
            store = AppendOnlyStreamStore(db, streams_root)
            for pkey, seqs in gaps_by_partition.items():
                redelivered += await store.redeliver_sequences(
                    topic_id=topic_id,
                    partition_key=pkey,
                    sequences=seqs,
                )
        finally:
            await db.close()

    state, replay_conflicts = replay_current_state(all_events)
    all_conflicts = [asdict(c) for c in (*partition_conflicts, *replay_conflicts)]
    v1_count = sum(1 for e in all_events if e.schema_version == "v1")
    v2_count = sum(1 for e in all_events if e.schema_version == "v2")
    out = {
        "topic_id": topic_id,
        "partitions": len(partitions),
        "events_read": len(all_events),
        "v1_events": v1_count,
        "v2_events": v2_count,
        "replayed_keys": len(state),
        "quarantined_lines": quarantined_total,
        "tail_incomplete_partitions": tail_incomplete_parts,
        "missing_sequences": gaps_by_partition,
        "redelivered": redelivered,
        "conflicts": all_conflicts,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 2 if all_conflicts else 0


async def _cmd_verify_artifact(
    repo_root: Path,
    *,
    topic_id: str,
    event_id: str,
    field_name: str,
    scopes: list[str],
) -> int:
    streams_root = repo_root / "data" / "streams"
    topic_dir = streams_root / topic_id
    target_event = None
    if topic_dir.exists():
        for part in sorted(topic_dir.glob("*.jsonl"), reverse=True):
            res = read_partition_with_recovery(part)
            for ev in res.events:
                if ev.event_id == event_id:
                    target_event = ev
                    break
            if target_event is not None:
                break
    if target_event is None:
        print(json.dumps({"verified": False, "error": f"Event '{event_id}' not found in topic '{topic_id}'"}))
        return 1

    db = await open_db(repo_root / "data" / "argus.db")
    try:
        store = ArtifactStore(db, repo_root / "data" / "artifacts")
        try:
            loc = await store.locate_field_in_artifact(
                target_event,
                field_name,
                consumer_scopes=set(scopes),
            )
        except ArtifactAccessDeniedError as exc:
            print(json.dumps({"verified": False, "access_denied": True, "error": str(exc)}, ensure_ascii=False, indent=2))
            return 3
        print(json.dumps(asdict(loc), ensure_ascii=False, indent=2, default=str))
        return 0 if loc.verified else 2
    finally:
        await db.close()


async def _cmd_source_scores(repo_root: Path, *, retire_check: bool) -> int:
    ws = repo_root / "workspace"
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        registry = SourceRegistry.load(ws / "registry" / "sources.yaml")
        lifecycle = SourceLifecycleManager(db)
        cards = await lifecycle.list_scorecards(registry)
        retired_topics: list[str] = []
        if retire_check:
            card_by_src = {c.source_id.lower(): c for c in cards}
            for p in sorted((ws / "topics").glob("*/topic.yaml")):
                cfg = load_topic_config(ws, p.parent.name)
                src = str(cfg.scope.get("source_domain") or cfg.topic_id).lower()
                card = card_by_src.get(src)
                if card is not None and retire_dead_topic_if_needed(
                    workspace_root=ws,
                    topic_id=cfg.topic_id,
                    scorecard=card,
                    registry=registry,
                ):
                    retired_topics.append(cfg.topic_id)
        print(
            json.dumps(
                {
                    "count": len(cards),
                    "retired_topics": retired_topics,
                    "sources": [asdict(c) for c in cards],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    finally:
        await db.close()


async def _cmd_scout_sources(
    repo_root: Path,
    *,
    topic_id: str | None,
    promote: bool,
    max_candidates: int,
) -> int:
    settings = ArgusSettings.from_env(repo_root)
    ws = repo_root / "workspace"
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        cap_reg = _load_capability_registry(repo_root)
        search_router = _build_search_router(settings, ledger, registry=cap_reg)
        firecrawl, jina = _build_l2_clients(settings, ledger)
        http_client = GuardedHttpClient(l2_scraper=firecrawl, l2_fallback_scraper=jina)
        mailbox = TicketMailbox(db, tickets_archive_dir=ws / "tickets")
        source_reg = SourceRegistry.load(ws / "registry" / "sources.yaml")
        scout = SourceScout(
            db=db,
            workspace_root=ws,
            search_backend=search_router,
            http_client=http_client,
            mailbox=mailbox,
            source_registry=source_reg,
        )
        if topic_id:
            targets = [load_topic_config(ws, topic_id)]
        else:
            targets = [
                load_topic_config(ws, p.parent.name)
                for p in sorted((ws / "topics").glob("*/topic.yaml"))
            ]
            targets = [t for t in targets if t.status in ("active", "paused")]

        reports = [
            asdict(
                await scout.scout_for_topic(
                    t,
                    max_candidates=max_candidates,
                    promote=promote,
                )
            )
            for t in targets
        ]
        print(json.dumps({"scouted_topics": len(reports), "reports": reports}, ensure_ascii=False, indent=2))
        return 0
    finally:
        await db.close()


async def _cmd_mine_personas(
    repo_root: Path,
    *,
    project_id: str,
    stage_id: str | None,
    apply_graph: bool,
    max_results: int,
) -> int:
    ws = repo_root / "workspace"
    graph = load_goal_graph(ws, project_id)
    if graph is None:
        print(json.dumps({"error": f"No goal_graph.yaml found for project '{project_id}'"}, ensure_ascii=False))
        return 1
    settings = ArgusSettings.from_env(repo_root)
    db = await open_db(repo_root / "data" / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        registry = _load_capability_registry(repo_root)
        search_router = _build_search_router(settings, ledger, registry=registry)
        socialdata = (
            SocialDataXClient(
                api_key=settings.socialdata_api_key,
                base_url=settings.socialdata_base_url,
                ledger=ledger,
            )
            if settings.socialdata_api_key
            else None
        )
        miner = PersonaPrecedentMiner(search_backend=search_router, socialdata_x=socialdata)
        report = await miner.mine_stage_precedents(
            graph,
            target_stage_id=stage_id,
            max_results_per_query=max_results,
        )
        out = cohort_report_to_dict(report)
        if apply_graph and report.signals:
            updated_graph, merge_rep = merge_precedent_signals_into_graph(graph, report.signals)
            save_goal_graph(ws, updated_graph)
            out["graph_merge"] = asdict(merge_rep)
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    finally:
        await db.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="argus", description="Argus Adaptive Research Engine CLI")
    parser.add_argument("--root", type=Path, default=_default_repo_root(), help="Repository root directory")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Interactive first-run setup wizard (.env, SQLite DB, workspace health check)")
    p_init.add_argument("--non-interactive", action="store_true", help="Initialize defaults without prompting")
    p_init.add_argument("--preset", choices=["deepseek", "openai", "openrouter", "ollama"], default=None)
    p_init.add_argument("--llm-base-url", default=None)
    p_init.add_argument("--llm-model", default=None)
    p_init.add_argument("--llm-api-key", default=None)
    p_init.add_argument("--tavily-api-key", default=None)

    sub.add_parser("doctor", help="Zero-cost environment, .env, SQLite, workspace, and source health diagnostics")

    p_clarify = sub.add_parser("clarify", help="Run Stage-0 High-VoI ambiguity triage to produce 3-5 branching clarification questions")
    p_clarify.add_argument("goal", help="Natural-language research goal to evaluate before onboarding")

    p_onboard = sub.add_parser("onboard-project", help="Run Project Architect to decompose a broad goal into Topics, GoalGraph & Tickets")
    p_onboard.add_argument("goal", help="Natural-language research goal and user background")
    p_onboard.add_argument("--interactive", action="store_true", help="Run Stage-0 High-VoI interactive Q&A before Stage 1")
    p_onboard.add_argument("--answers-json", default=None, help="JSON object of pre-supplied clarification slot answers")
    p_onboard.add_argument("--answers-file", type=Path, default=None, help="Path to JSON file of clarification slot answers")
    p_onboard.add_argument("--no-clarify", action="store_true", help="Skip Stage-0 clarification even in interactive wrappers")

    p_run = sub.add_parser("run-topic", help="Execute a Topic's deterministic L0 fast loop")
    p_run.add_argument("topic_id", help="Topic ID under workspace/topics/")

    p_run_all = sub.add_parser("run-all", help="Run all active Topics in Hop-1->Hop-2 topological order with health monitoring")
    p_run_all.add_argument("--auto-heal", action="store_true", help="Automatically execute enqueued TOPIC_HEAL tickets via Topic Engineer")
    p_run_all.add_argument("--force", action="store_true", help="Ignore next_allowed_fetch_at exponential backoff windows")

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

    p_dg = sub.add_parser("downgrade-scan", help="Probe active L2/L3 topics for L0a/L0b downgrade viability honoring RECIPES.md cooldowns")
    p_dg.add_argument("--execute", action="store_true", help="Execute enqueued downgrade tickets immediately via Topic Engineer")
    p_dg.add_argument("--dry-run", action="store_true", help="Probe without writing cooldowns or enqueueing tickets")

    p_lt = sub.add_parser("list-tickets", help="List tickets in the SQLite Actor mailbox (including suspended human-action checkpoints)")
    p_lt.add_argument("--status", choices=["queued", "running", "ready", "suspended", "failed"], default=None)
    p_lt.add_argument("--topic-id", default=None)
    p_lt.add_argument("--limit", type=int, default=50)

    p_rt = sub.add_parser("resume-ticket", help="Resume a SUSPENDED_NEEDS_HUMAN ticket from its saved checkpoint")
    p_rt.add_argument("ticket_id", help="Suspended ticket ID to resume")
    p_rt.add_argument("--note", default=None, help="Human operator note passed into Topic Engineer context")
    p_rt.add_argument("--phase", choices=["DIAGNOSE", "PROBE", "PATCH", "VERIFY"], default=None, help="Optional phase override")
    p_rt.add_argument("--execute", action="store_true", help="Immediately claim and run the resumed ticket via Topic Engineer")

    p_sig = sub.add_parser("dispatch-signal", help="Inject an external signal (Webhook / DeltaWorld knowledge-gap / DeltaCassandra VoI)")
    p_sig.add_argument("--json-file", type=Path, default=None, help="Load ExternalSignal JSON payload from file")
    p_sig.add_argument("--kind", choices=["refresh_topic", "knowledge_gap", "voi_backfill", "topic_extend", "topic_heal"], default=None)
    p_sig.add_argument("--source", choices=["webhook", "rss_alert", "email_inbound", "delta_world", "delta_cassandra", "manual"], default="manual")
    p_sig.add_argument("--signal-id", default=None)
    p_sig.add_argument("--topic-id", default=None)
    p_sig.add_argument("--project-id", default=None)
    p_sig.add_argument("--gap-id", default=None)
    p_sig.add_argument("--query", default=None)
    p_sig.add_argument("--voi-score", type=float, default=None)
    p_sig.add_argument("--target-var", action="append", default=[])
    p_sig.add_argument("--evidence-req", action="append", default=[])
    p_sig.add_argument("--existing-source", action="append", default=[])
    p_sig.add_argument("--max-cost-usd", type=float, default=0.30)
    p_sig.add_argument("--priority", choices=["low", "normal", "urgent"], default="normal")
    p_sig.add_argument("--payload-json", default=None, help="Additional JSON object merged into signal.payload")

    p_daemon = sub.add_parser("daemon", help="Run persistent per-Topic Cron scheduler with optional local HTTP signal webhook")
    p_daemon.add_argument("--poll-interval", type=float, default=30.0)
    p_daemon.add_argument("--scout-interval-hours", type=float, default=24.0)
    p_daemon.add_argument("--webhook-host", default="127.0.0.1")
    p_daemon.add_argument("--webhook-port", type=int, default=8787)
    p_daemon.add_argument("--no-webhook", action="store_true")
    p_daemon.add_argument("--auto-heal", action="store_true")
    p_daemon.add_argument("--once", action="store_true", help="Run a single Cron tick and exit")

    p_flush = sub.add_parser("flush-outbox", help="Retryably flush pending SQLite stream_outbox events to partition JSONL files")
    p_flush.add_argument("--topic-id", default=None)

    p_replay = sub.add_parser("replay-stream", help="Audit & replay a Topic's V1/V2 JSONL stream with recovery, quarantine, conflict & gap checks")
    p_replay.add_argument("topic_id", help="Topic ID under data/streams/")
    p_replay.add_argument("--quarantine-dir", type=Path, default=None)
    p_replay.add_argument("--redeliver-gaps", action="store_true", help="Redeliver missing sequence numbers from SQLite outbox")

    p_ver = sub.add_parser("verify-artifact", help="Offline verification locating a field value in its raw artifact under consumer scopes")
    p_ver.add_argument("topic_id")
    p_ver.add_argument("event_id")
    p_ver.add_argument("field_name")
    p_ver.add_argument("--scopes", default="public,internal", help="Comma-separated consumer access scopes")

    p_scores = sub.add_parser("source-scores", help="Display dynamic multi-factor source scorecards and lifecycle states")
    p_scores.add_argument("--retire-check", action="store_true", help="Pause active Topics whose primary source entered 'retired' status")

    p_scout = sub.add_parser("scout-sources", help="Proactively discover, L0-probe, score, and optionally promote new candidate sources")
    p_scout.add_argument("topic_id", nargs="?", default=None, help="Optional single Topic ID to scout (defaults to all active/paused Topics)")
    p_scout.add_argument("--promote", action="store_true", help="Register high-scoring official sources into sources.yaml and enqueue TOPIC_EXTEND")
    p_scout.add_argument("--max-candidates", type=int, default=5)

    p_hist = sub.add_parser("history", help="Inspect per-item temporal version timelines, point-in-time as-of snapshots, and revision diffs")
    p_hist.add_argument("topic_id", help="Topic ID under data/streams/")
    p_hist.add_argument("--item-key", default=None, help="Exact or substring match for item_key")
    p_hist.add_argument("--as-of", default=None, help="Reconstruct snapshot as of ISO date/timestamp (e.g. 2026-12-20)")
    p_hist.add_argument("--time-axis", choices=["fetched_at", "published_at", "effective_at"], default="fetched_at")
    p_hist.add_argument("--from-rev", type=int, default=None, help="Starting revision number for structured field diff")
    p_hist.add_argument("--to-rev", type=int, default=None, help="Ending revision number for structured field diff")
    p_hist.add_argument("--limit", type=int, default=20)

    p_gg = sub.add_parser("goal-graph", help="Analyze a Project's non-linear AND/OR GoalGraph, choke points, and route impacts")
    p_gg.add_argument("project_id", help="Project ID under workspace/projects/")
    p_gg.add_argument("--backchain", default=None, help="Target downstream node_id to backchain from (defaults to terminal goal)")
    p_gg.add_argument("--simulate-block", action="append", default=[], help="Simulate blocking a node_id, rule_id, or topic_id")

    p_mp = sub.add_parser("mine-personas", help="Mine epistemically isolated social reverse-persona precedents for a GoalGraph stage")
    p_mp.add_argument("project_id", help="Project ID under workspace/projects/")
    p_mp.add_argument("--stage", default=None, help="Target downstream stage node_id (defaults to terminal goal)")
    p_mp.add_argument("--apply-graph", action="store_true", help="Merge discovered empirical support & candidate branches into goal_graph.yaml")
    p_mp.add_argument("--max-results", type=int, default=5)

    args = parser.parse_args(argv)
    root = args.root.resolve()
    if args.command == "init":
        init_res = asyncio.run(
            run_init(
                root,
                non_interactive=args.non_interactive,
                preset=args.preset,
                llm_base_url=args.llm_base_url,
                llm_model=args.llm_model,
                llm_api_key=args.llm_api_key,
                tavily_api_key=args.tavily_api_key,
            )
        )
        print(json.dumps(init_res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "doctor":
        doc_res = asyncio.run(run_doctor(root))
        print(json.dumps(doc_res, ensure_ascii=False, indent=2))
        return 0 if doc_res["overall_status"] != "error" else 2
    if args.command == "clarify":
        return asyncio.run(_cmd_clarify(root, args.goal))
    if args.command == "onboard-project":
        supplied_answers: dict[str, str] = {}
        if args.answers_file is not None:
            raw_af = json.loads(args.answers_file.read_text(encoding="utf-8"))
            if isinstance(raw_af, dict):
                supplied_answers.update({str(k): str(v) for k, v in raw_af.items()})
        if args.answers_json:
            raw_aj = json.loads(args.answers_json)
            if isinstance(raw_aj, dict):
                supplied_answers.update({str(k): str(v) for k, v in raw_aj.items()})
        return asyncio.run(
            _cmd_onboard_project(
                root,
                args.goal,
                interactive=(bool(args.interactive) and not bool(args.no_clarify)),
                answers=supplied_answers or None,
            )
        )
    if args.command == "run-topic":
        return asyncio.run(_cmd_run_topic(root, args.topic_id))
    if args.command == "run-all":
        return asyncio.run(_cmd_run_all(root, auto_heal=args.auto_heal, force=args.force))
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
    if args.command == "downgrade-scan":
        return asyncio.run(_cmd_downgrade_scan(root, execute=args.execute, dry_run=args.dry_run))
    if args.command == "list-tickets":
        return asyncio.run(
            _cmd_list_tickets(root, status=args.status, topic_id=args.topic_id, limit=args.limit)
        )
    if args.command == "resume-ticket":
        return asyncio.run(
            _cmd_resume_ticket(
                root,
                ticket_id=args.ticket_id,
                note=args.note,
                phase=args.phase,
                execute=args.execute,
            )
        )
    if args.command == "dispatch-signal":
        if args.json_file is not None:
            raw_sig: dict[str, Any] = json.loads(args.json_file.read_text(encoding="utf-8"))
            raw_sig.setdefault("created_at", datetime.now(UTC).isoformat())
            sig = ExternalSignal.model_validate(raw_sig)
        else:
            if not args.kind:
                parser.error("--kind is required unless --json-file is provided")
            extra_payload = json.loads(args.payload_json) if args.payload_json else {}
            sig = ExternalSignal(
                signal_id=args.signal_id or f"sig_{uuid.uuid4().hex[:12]}",
                source=args.source,
                kind=args.kind,
                topic_id=args.topic_id,
                project_id=args.project_id,
                gap_id=args.gap_id,
                query=args.query,
                voi_score=args.voi_score,
                target_variables=list(args.target_var or []),
                evidence_requirements=list(args.evidence_req or []),
                existing_sources=list(args.existing_source or []),
                max_cost_usd=args.max_cost_usd,
                priority=TicketPriority(args.priority),
                payload=extra_payload if isinstance(extra_payload, dict) else {},
                created_at=datetime.now(UTC),
            )
        return asyncio.run(_cmd_dispatch_signal(root, sig))
    if args.command == "daemon":
        return asyncio.run(
            _cmd_daemon(
                root,
                poll_interval=args.poll_interval,
                webhook_host=args.webhook_host,
                webhook_port=None if args.no_webhook else args.webhook_port,
                auto_heal=args.auto_heal,
                once=args.once,
                scout_interval_hours=args.scout_interval_hours,
            )
        )
    if args.command == "flush-outbox":
        return asyncio.run(_cmd_flush_outbox(root, topic_id=args.topic_id))
    if args.command == "replay-stream":
        return asyncio.run(
            _cmd_replay_stream(
                root,
                topic_id=args.topic_id,
                quarantine_dir=args.quarantine_dir,
                redeliver_gaps=args.redeliver_gaps,
            )
        )
    if args.command == "verify-artifact":
        scopes = [s.strip() for s in str(args.scopes).split(",") if s.strip()]
        return asyncio.run(
            _cmd_verify_artifact(
                root,
                topic_id=args.topic_id,
                event_id=args.event_id,
                field_name=args.field_name,
                scopes=scopes,
            )
        )
    if args.command == "source-scores":
        return asyncio.run(_cmd_source_scores(root, retire_check=args.retire_check))
    if args.command == "scout-sources":
        return asyncio.run(
            _cmd_scout_sources(
                root,
                topic_id=args.topic_id,
                promote=args.promote,
                max_candidates=args.max_candidates,
            )
        )
    if args.command == "history":
        axis: TimeAxis = args.time_axis
        res = query_topic_history(
            root / "data" / "streams",
            args.topic_id,
            item_key=args.item_key,
            as_of=args.as_of,
            time_axis=axis,
            from_rev=args.from_rev,
            to_rev=args.to_rev,
            limit=args.limit,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "goal-graph":
        graph = load_goal_graph(root / "workspace", args.project_id)
        if graph is None:
            print(json.dumps({"error": f"No goal_graph.yaml found for project '{args.project_id}'"}, ensure_ascii=False))
            return 1
        print(
            json.dumps(
                summarize_goal_graph(
                    graph,
                    backchain_target=args.backchain,
                    simulate_block=list(args.simulate_block or []),
                ),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "mine-personas":
        return asyncio.run(
            _cmd_mine_personas(
                root,
                project_id=args.project_id,
                stage_id=args.stage,
                apply_graph=args.apply_graph,
                max_results=args.max_results,
            )
        )
    return 1
