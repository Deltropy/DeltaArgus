"""Tests for 90-day own-rhythm silence detector and 5-class TOPIC_HEAL dispatcher."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

from argus.contracts import SourceProblemKind, TicketPriority, TicketType
from argus.fast_loop.health import (
    OutputEventStamp,
    TopicHealthSnapshot,
    build_heal_ticket,
    classify_topic_problems,
    compute_source_rhythm,
)


def test_rhythm_detector_respects_monthly_cadence_and_flags_broken_daily_source() -> None:
    today = date(2026, 12, 20)

    # Monthly blog: publishes every ~28 days, quiet for 25 days -> NOT overdue.
    monthly = [
        OutputEventStamp(today - timedelta(days=d), today - timedelta(days=d))
        for d in (81, 53, 25, 25)
    ]
    # Add 4th distinct day within 90d window (85, 60, 35, 10 -> median 25d, quiet 10d).
    monthly = [
        OutputEventStamp(today - timedelta(days=d), today - timedelta(days=d))
        for d in (85, 60, 35, 10)
    ]
    r_month = compute_source_rhythm(monthly, today=today)
    assert r_month.evidence_days == 4
    assert r_month.median_gap_days == 25.0
    assert not r_month.overdue

    # Daily feed: publishes every 1 day, then silent for 6 days (> 4 * 1) -> OVERDUE!
    daily = [
        OutputEventStamp(today - timedelta(days=d), today - timedelta(days=d))
        for d in (10, 9, 8, 7, 6)
    ]
    r_daily = compute_source_rhythm(daily, today=today)
    assert r_daily.median_gap_days == 1.0
    assert r_daily.quiet_days == 6
    assert r_daily.overdue


def test_first_import_backfill_collapses_to_single_arrival_day() -> None:
    today = date(2026, 12, 20)
    arrival = today - timedelta(days=20)
    # 10 historical articles spanning months all imported on one arrival day -> only 1 evidence day!
    backfill_only = [
        OutputEventStamp(today - timedelta(days=20 + i * 5), arrival, is_first_import=True)
        for i in range(10)
    ]
    r = compute_source_rhythm(backfill_only, today=today)
    assert r.evidence_days == 1
    assert r.median_gap_days is None
    assert not r.overdue


def test_heal_ticket_dispatch_for_fixable_problems() -> None:
    today = date(2026, 12, 20)
    rhythm = compute_source_rhythm([], today=today)

    healthy = TopicHealthSnapshot(
        topic_id="de_ba_jobs",
        consecutive_source_failures=1,
        runs_7d=20,
        zero_item_ok_runs_7d=0,
        noisy_revision_items_7d=0,
        schema_drift_detected=False,
        last_error=None,
        rhythm=rhythm,
    )
    assert classify_topic_problems(healthy) == []
    assert build_heal_ticket(healthy) is None

    broken = TopicHealthSnapshot(
        topic_id="de_daad_masters",
        consecutive_source_failures=5,
        runs_7d=20,
        zero_item_ok_runs_7d=6,
        noisy_revision_items_7d=0,
        schema_drift_detected=True,
        last_error="items path data.list did not resolve to an array",
        rhythm=rhythm,
    )
    problems = classify_topic_problems(broken)
    assert SourceProblemKind.FAILING in problems
    assert SourceProblemKind.UNSTABLE in problems
    assert SourceProblemKind.SCHEMA_DRIFT in problems

    ticket = build_heal_ticket(broken)
    assert ticket is not None
    assert ticket.type == TicketType.TOPIC_HEAL
    assert ticket.priority == TicketPriority.URGENT
    assert ticket.payload["strict_contract_lock"] is True


def _init_git_repo(repo: Path) -> None:
    import subprocess

    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@argus.local"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Argus Test"], cwd=repo, check=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


async def test_scheduler_topological_order_and_closed_loop_auto_heal(tmp_path: Path) -> None:
    import httpx

    from argus.contracts import AcquisitionTier, TicketEnvelope, TopicConfig
    from argus.fast_loop.scheduler import run_all_active_topics, topological_active_topics
    from argus.routing.http_client import GuardedHttpClient
    from argus.routing.probe import ProbeOutcome
    from argus.slow_loop.mailbox import TicketMailbox
    from argus.slow_loop.topic_engineer import PatchProposal, TopicEngineer
    from argus.storage.db import open_db

    repo = tmp_path / "repo"
    ws = repo / "workspace"
    (ws / "topics" / "z_hop1_registry").mkdir(parents=True)
    (ws / "topics" / "a_hop2_enrich").mkdir(parents=True)
    (ws / "projects").mkdir(parents=True)
    (ws / "memory").mkdir(parents=True)
    (ws / "memory" / "RECIPES.md").write_text("# Recipes\n", encoding="utf-8")

    # Name hop2 alphabetically BEFORE hop1 to prove topological ordering beats alphabetical order!
    (ws / "topics" / "z_hop1_registry" / "topic.yaml").write_text(
        """
topic_id: z_hop1_registry
name: Hop 1 Broken Registry
version: v0.2
status: active
role: upstream_registry
active_tier: L0a
schedule_cron: "0 * * * *"
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
    required: true
    min_fill_rate: 1.0
  - name: url
    type: url
    required: true
    min_fill_rate: 1.0
""",
        encoding="utf-8",
    )
    # Intentionally broken fetcher (returns empty list -> SCHEMA_DRIFT -> triggers TOPIC_HEAL!)
    (ws / "topics" / "z_hop1_registry" / "fetcher.py").write_text(
        "async def fetch(http_client):\n    return []\n",
        encoding="utf-8",
    )

    (ws / "topics" / "a_hop2_enrich" / "topic.yaml").write_text(
        """
topic_id: a_hop2_enrich
name: Hop 2 Dependent Enricher
version: v0.2
status: active
role: entity_enrichment
active_tier: L0a
upstream_topic_id: z_hop1_registry
join_keys: ["title"]
schedule_cron: "0 * * * *"
entrypoint: fetcher.py
min_sample_count: 1
required_schema:
  - name: title
    type: string
    required: true
    min_fill_rate: 1.0
  - name: url
    type: url
    required: true
    min_fill_rate: 1.0
""",
        encoding="utf-8",
    )
    (ws / "topics" / "a_hop2_enrich" / "fetcher.py").write_text(
        """
async def fetch(http_client):
    resp = await http_client.get("https://api.example.org/ok")
    if not resp.text().strip():
        return []
    return [{"title": "Enriched", "url": "https://api.example.org/item/1"}]
""",
        encoding="utf-8",
    )

    _init_git_repo(repo)

    ordered = [t.topic_id for t in topological_active_topics(ws)]
    assert ordered == ["z_hop1_registry", "a_hop2_enrich"]

    class _MockProber:
        async def probe(self, topic: TopicConfig, *, target_tier: AcquisitionTier, context: dict[str, object]) -> ProbeOutcome:
            return ProbeOutcome(status="ok", tier_used=AcquisitionTier.L0A)

    class _RepairPatcher:
        async def generate_patch(
            self,
            *,
            ticket: TicketEnvelope,
            topic: TopicConfig,
            probe: ProbeOutcome,
            previous_errors: list[str],
            attempt: int,
        ) -> PatchProposal:
            return PatchProposal(
                fetcher_source=(
                    'async def fetch(http_client):\n'
                    '    resp = await http_client.get("https://api.example.org/ok")\n'
                    '    if not resp.text().strip():\n'
                    '        return []\n'
                    '    return [{"title": "Healed Record", "url": "https://api.example.org/healed"}]\n'
                ),
                target_tier=AcquisitionTier.L0A,
                summary="Repaired broken parser",
            )

    client = GuardedHttpClient(
        allow_private=True,
        transport=httpx.MockTransport(lambda r: httpx.Response(200, text="live body")),
    )
    db = await open_db(tmp_path / "argus.db")
    try:
        mailbox = TicketMailbox(db, tickets_archive_dir=ws / "tickets")
        engineer = TopicEngineer(
            repo_root=repo,
            prober=_MockProber(),
            patcher=_RepairPatcher(),
            http_client=client,
        )
        # Pass 1: detects broken z_hop1_registry -> auto-enqueues TOPIC_HEAL -> heals & commits v0.3!
        rep1 = await run_all_active_topics(
            workspace_root=ws,
            streams_root=tmp_path / "streams",
            db=db,
            http_client=client,
            mailbox=mailbox,
            engineer=engineer,
            auto_heal=True,
        )
        assert rep1.total_active == 2
        assert rep1.failed == 1 and rep1.succeeded == 1
        assert len(rep1.heal_tickets_enqueued) == 1
        assert rep1.healed_topics == ["z_hop1_registry"]

        # Pass 2: healed z_hop1_registry succeeds AND feeds Hop-2 a_hop2_enrich!
        rep2 = await run_all_active_topics(
            workspace_root=ws,
            streams_root=tmp_path / "streams",
            db=db,
            http_client=client,
            mailbox=mailbox,
        )
        assert rep2.succeeded == 2 and rep2.failed == 0
        hop2_out = next(o for o in rep2.outcomes if o.topic_id == "a_hop2_enrich")
        assert hop2_out.upstream_records_loaded == 1
    finally:
        await db.close()
