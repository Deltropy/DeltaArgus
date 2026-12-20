"""Tests for Per-Topic Actor TicketMailbox, Git atomic rollback, and Topic Engineer 7-state FSM."""

from __future__ import annotations

import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import yaml

from argus.contracts import (
    AcquisitionTier,
    HumanActionReason,
    PageBlockKind,
    TicketBudget,
    TicketEnvelope,
    TicketOutcome,
    TicketPhase,
    TicketPriority,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.routing.http_client import GuardedHttpClient
from argus.routing.probe import CapturedXhrCall, ProbeOutcome
from argus.slow_loop.mailbox import TicketMailbox
from argus.slow_loop.topic_engineer import PatchProposal, TopicEngineer
from argus.storage.db import open_db

REPO_ROOT = Path(__file__).resolve().parent.parent

VALID_DAAD_FETCHER = '''
"""Generated L0b fetcher for DAAD International Programmes."""
from __future__ import annotations
import json

ENDPOINT = "https://www2.daad.de/api/ip/search.json"

async def fetch(http_client):
    resp = await http_client.get(ENDPOINT)
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code}")
    data = json.loads(resp.text())
    return data["courses"]
'''


def _git_status_for(repo: Path, rel_path: str) -> str:
    return subprocess.run(
        ["git", "status", "--porcelain", "--", rel_path],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _init_temp_git_workspace(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "workspace", repo / "workspace")
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@argus.local"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Argus Test"], cwd=repo, check=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    return repo


def _mock_daad_client(*, status_code: int = 200) -> GuardedHttpClient:
    courses = [
        {
            "program_id": f"daad-{i}",
            "program_name": f"M.Sc. Computer Science Track {i}",
            "university": f"TU Example {i}",
            "city": "Munich",
            "tuition_info": "No tuition fees",
            "language_requirements": "English C1",
            "detail_url": f"https://www2.daad.de/ip/en/detail/{i}",
        }
        for i in range(16)
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        if status_code != 200:
            return httpx.Response(status_code, text="Forbidden")
        return httpx.Response(200, json={"courses": courses})

    return GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(handler))


class _FakeProber:
    def __init__(self, outcomes: list[ProbeOutcome]) -> None:
        self._outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []

    async def probe(
        self,
        topic: TopicConfig,
        *,
        target_tier: AcquisitionTier,
        context: dict[str, Any],
    ) -> ProbeOutcome:
        self.calls.append({"topic_id": topic.topic_id, "tier": target_tier, "context": context})
        return self._outcomes.pop(0) if len(self._outcomes) > 1 else self._outcomes[0]


class _FakePatcher:
    def __init__(self, proposals: list[PatchProposal]) -> None:
        self._proposals = list(proposals)
        self.calls: list[dict[str, Any]] = []

    async def generate_patch(
        self,
        *,
        ticket: TicketEnvelope,
        topic: TopicConfig,
        probe: ProbeOutcome,
        previous_errors: list[str],
        attempt: int,
    ) -> PatchProposal:
        self.calls.append({"attempt": attempt, "errors": list(previous_errors)})
        return self._proposals.pop(0) if len(self._proposals) > 1 else self._proposals[0]


def _make_ticket(
    tid: str,
    topic_id: str = "de_daad_masters",
    *,
    priority: TicketPriority = TicketPriority.NORMAL,
    idem: str | None = None,
    max_steps: int = 10,
    max_cost_usd: float = 0.50,
) -> TicketEnvelope:
    return TicketEnvelope(
        ticket_id=tid,
        type=TicketType.TOPIC_CREATE,
        topic_id=topic_id,
        idempotency_key=idem or f"idem:{tid}",
        priority=priority,
        requester=TicketRequester(kind="project_architect", ref_id="de_migration_master"),
        budget=TicketBudget(max_steps=max_steps, max_cost_usd=max_cost_usd),
        created_at=datetime.now(UTC),
    )


async def test_per_topic_actor_mailbox_serializes_same_topic_and_deduplicates(tmp_path: Path) -> None:
    db = await open_db(tmp_path / "argus.db")
    try:
        box = TicketMailbox(db, tickets_archive_dir=tmp_path / "archive")
        t1 = _make_ticket("tkt_1", "de_daad_masters", priority=TicketPriority.NORMAL, idem="same_key")
        t1_dup = _make_ticket("tkt_1_dup", "de_daad_masters", priority=TicketPriority.URGENT, idem="same_key")
        t2 = _make_ticket("tkt_2", "de_daad_masters", priority=TicketPriority.URGENT)
        t3 = _make_ticket("tkt_3", "de_ba_jobs", priority=TicketPriority.LOW)

        assert await box.enqueue(t1)
        assert not await box.enqueue(t1_dup)
        assert await box.enqueue(t2)
        assert await box.enqueue(t3)

        # Urgent ticket for de_daad_masters is claimed first.
        c1 = await box.claim_next()
        assert c1 is not None and c1.envelope.ticket_id == "tkt_2"

        # Second claim MUST skip de_daad_masters (Actor busy!) and claim de_ba_jobs instead.
        c2 = await box.claim_next()
        assert c2 is not None and c2.envelope.ticket_id == "tkt_3"

        # Third claim returns None because de_daad_masters is still locked by tkt_2.
        assert await box.claim_next() is None
    finally:
        await db.close()


async def test_topic_engineer_happy_path_commits_to_git_and_updates_recipes(tmp_path: Path) -> None:
    repo = _init_temp_git_workspace(tmp_path)
    prober = _FakeProber(
        [
            ProbeOutcome(
                status="ok",
                tier_used=AcquisitionTier.L3,
                xhr_calls=[
                    CapturedXhrCall(
                        url="https://www2.daad.de/api/ip/search.json",
                        method="GET",
                        status_code=200,
                        content_type="application/json",
                        request_headers={},
                        sample_json_keys=["courses"],
                        sample_preview="{...}",
                    )
                ],
                cost_usd=0.02,
            )
        ]
    )
    patcher = _FakePatcher(
        [
            PatchProposal(
                fetcher_source=VALID_DAAD_FETCHER,
                target_tier=AcquisitionTier.L0B,
                summary="Downgraded DAAD XHR JSON API to L0b",
                cost_usd=0.04,
            )
        ]
    )

    engineer = TopicEngineer(
        repo_root=repo,
        prober=prober,
        patcher=patcher,
        http_client=_mock_daad_client(),
    )
    receipt, cp = await engineer.execute_ticket(_make_ticket("tkt_daad_01"))

    assert receipt.outcome == TicketOutcome.READY
    assert cp is None
    assert receipt.new_version == "v0.2"
    assert receipt.active_tier == AcquisitionTier.L0B
    assert receipt.metrics.sample_count == 16
    assert receipt.metrics.required_fill_rate == 1.0
    assert receipt.git_commit is not None

    # Verify required_schema stayed intact and RECIPES.md updated.
    updated_topic = yaml.safe_load((repo / "workspace/topics/de_daad_masters/topic.yaml").read_text("utf-8"))
    assert updated_topic["active_tier"] == "L0b"
    assert updated_topic["downgrade_feasible"] is True
    assert len(updated_topic["required_schema"]) == 7

    recipes = (repo / "workspace/memory/RECIPES.md").read_text("utf-8")
    assert "`www2.daad.de` | `L0b` | `true`" in recipes


async def test_topic_engineer_retries_after_ast_failure_and_recovers(tmp_path: Path) -> None:
    repo = _init_temp_git_workspace(tmp_path)
    prober = _FakeProber([ProbeOutcome(status="ok", tier_used=AcquisitionTier.L3)])
    patcher = _FakePatcher(
        [
            PatchProposal(
                fetcher_source="import os\nasync def fetch(http_client): return []\n",
                target_tier=AcquisitionTier.L0B,
                summary="bad patch with os",
                cost_usd=0.01,
            ),
            PatchProposal(
                fetcher_source=VALID_DAAD_FETCHER,
                target_tier=AcquisitionTier.L0B,
                summary="clean L0b patch",
                cost_usd=0.02,
            ),
        ]
    )
    engineer = TopicEngineer(repo_root=repo, prober=prober, patcher=patcher, http_client=_mock_daad_client())
    receipt, _ = await engineer.execute_ticket(_make_ticket("tkt_retry_01"))

    assert receipt.outcome == TicketOutcome.READY
    assert len(patcher.calls) == 2
    assert any("forbidden import 'os'" in e for e in patcher.calls[1]["errors"])


async def test_topic_engineer_rolls_back_git_on_fail(tmp_path: Path) -> None:
    repo = _init_temp_git_workspace(tmp_path)
    prober = _FakeProber([ProbeOutcome(status="ok", tier_used=AcquisitionTier.L3)])
    patcher = _FakePatcher(
        [
            PatchProposal(
                fetcher_source="async def fetch(http_client):\n    return [{'program_id': 'only_one'}]\n",
                target_tier=AcquisitionTier.L0B,
                summary="insufficient samples",
                cost_usd=0.01,
            )
        ]
    )
    engineer = TopicEngineer(repo_root=repo, prober=prober, patcher=patcher, http_client=_mock_daad_client())
    receipt, _ = await engineer.execute_ticket(_make_ticket("tkt_fail_01", max_steps=12))

    assert receipt.outcome == TicketOutcome.FAILED
    # Dirty generated fetcher.py MUST be rolled back!
    assert not (repo / "workspace/topics/de_daad_masters/fetcher.py").exists()
    assert _git_status_for(repo, "workspace/topics/de_daad_masters") == ""


async def test_topic_engineer_suspend_on_captcha_and_resume_via_mailbox(tmp_path: Path) -> None:
    repo = _init_temp_git_workspace(tmp_path)
    db = await open_db(tmp_path / "argus.db")
    try:
        box = TicketMailbox(db, tickets_archive_dir=repo / "workspace/tickets")
        tkt = _make_ticket("tkt_captcha_01")
        await box.enqueue(tkt)
        claimed1 = await box.claim_next()
        assert claimed1 is not None

        prober = _FakeProber(
            [
                ProbeOutcome(
                    status="blocked",
                    tier_used=AcquisitionTier.L3,
                    block_kind=PageBlockKind.CAPTCHA,
                    reason="SSO/Turnstile challenge requires human login",
                ),
                ProbeOutcome(status="ok", tier_used=AcquisitionTier.L3),
            ]
        )
        patcher = _FakePatcher(
            [PatchProposal(fetcher_source=VALID_DAAD_FETCHER, target_tier=AcquisitionTier.L0B, summary="ok")]
        )
        engineer = TopicEngineer(repo_root=repo, prober=prober, patcher=patcher, http_client=_mock_daad_client())

        receipt1, cp1 = await engineer.execute_ticket(claimed1.envelope, checkpoint=claimed1.checkpoint)
        assert receipt1.outcome == TicketOutcome.SUSPENDED_NEEDS_HUMAN
        assert receipt1.human_action_required is not None
        assert receipt1.human_action_required.reason == HumanActionReason.CAPTCHA_OR_LOGIN
        assert cp1 is not None and cp1["resume_phase"] == TicketPhase.PROBE.value
        await box.settle(receipt1, checkpoint=cp1)
        assert await box.get_status("tkt_captcha_01") == "suspended"

        # Human solves CAPTCHA and resumes ticket.
        assert await box.resume_suspended("tkt_captcha_01", human_note="Local Chrome profile authenticated")
        claimed2 = await box.claim_next()
        assert claimed2 is not None and claimed2.checkpoint is not None
        receipt2, cp2 = await engineer.execute_ticket(claimed2.envelope, checkpoint=claimed2.checkpoint)
        assert receipt2.outcome == TicketOutcome.READY
        assert cp2 is None
        await box.settle(receipt2)
        assert await box.get_status("tkt_captcha_01") == "ready"
    finally:
        await db.close()


async def test_detached_replay_403_marks_downgrade_blocked_and_cooldown(tmp_path: Path) -> None:
    repo = _init_temp_git_workspace(tmp_path)
    prober = _FakeProber([ProbeOutcome(status="ok", tier_used=AcquisitionTier.L3)])
    patcher = _FakePatcher(
        [PatchProposal(fetcher_source=VALID_DAAD_FETCHER, target_tier=AcquisitionTier.L0B, summary="needs cookie")]
    )
    engineer = TopicEngineer(
        repo_root=repo,
        prober=prober,
        patcher=patcher,
        http_client=_mock_daad_client(status_code=403),
    )
    receipt, _ = await engineer.execute_ticket(_make_ticket("tkt_403_01"))
    assert receipt.outcome == TicketOutcome.FAILED
    assert not (repo / "workspace/topics/de_daad_masters/fetcher.py").exists()
    recipes = (repo / "workspace/memory/RECIPES.md").read_text("utf-8")
    assert "`www2.daad.de` | `L3` | `false`" in recipes


async def test_topic_engineer_catches_provider_exception_and_unlocks_actor(tmp_path: Path) -> None:
    repo = _init_temp_git_workspace(tmp_path)
    prober = _FakeProber([ProbeOutcome(status="ok", tier_used=AcquisitionTier.L0A)])

    class _ExplodingPatcher:
        async def generate_patch(self, **_: Any) -> PatchProposal:
            raise RuntimeError("simulated provider 503 outage")

    engineer = TopicEngineer(
        repo_root=repo,
        prober=prober,
        patcher=_ExplodingPatcher(),
        http_client=_mock_daad_client(),
    )
    receipt, cp = await engineer.execute_ticket(_make_ticket("tkt_err_01"))
    assert receipt.outcome == TicketOutcome.FAILED
    assert cp is None
    assert _git_status_for(repo, "workspace/topics/de_daad_masters") == ""
