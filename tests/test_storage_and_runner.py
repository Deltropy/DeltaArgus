"""Tests for SQLite WAL PaidReceiptLedger and end-to-end fast-loop execution on de_ba_jobs."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from argus.fast_loop.runner import run_topic_fast_loop
from argus.routing.http_client import GuardedHttpClient
from argus.storage.db import open_db
from argus.storage.receipts import (
    BudgetExceededError,
    CallOutcome,
    PaidReceiptLedger,
    ProviderRejectedError,
    ReceiptRequest,
    ReceiptUnknownError,
)

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "workspace"


async def test_paid_receipt_ledger_replay_unknown_and_budget(tmp_path: Path) -> None:
    db = await open_db(tmp_path / "argus.db")
    try:
        ledger = PaidReceiptLedger(db)
        await ledger.set_budget("llm", per_minute=5, per_hour=10, per_day=20, daily_cost_usd=0.50)

        calls = 0

        async def ok_call() -> CallOutcome:
            nonlocal calls
            calls += 1
            return CallOutcome(response={"score": 88}, cost_usd=0.05)

        req = ReceiptRequest(service="llm", purpose="score", model="m1", identity={"id": "a1"})
        r1 = await ledger.execute(req, ok_call)
        r2 = await ledger.execute(req, ok_call)
        assert not r1.reused and r2.reused and calls == 1
        assert r2.response == {"score": 88}

        # Transport crash -> status='unknown' -> blocks blind resend until explicitly released.
        req_crash = ReceiptRequest(service="llm", purpose="score", model="m1", identity={"id": "a2"})

        async def crash_call() -> CallOutcome:
            raise TimeoutError("socket timed out after send")

        with pytest.raises(ReceiptUnknownError) as exc_info:
            await ledger.execute(req_crash, crash_call)
        unknown_id = exc_info.value.receipt_id

        with pytest.raises(ReceiptUnknownError):
            await ledger.execute(req_crash, ok_call)

        assert await ledger.release_unknown(unknown_id, "operator verified not billed")
        recovered = await ledger.execute(req_crash, ok_call)
        assert not recovered.reused and recovered.response == {"score": 88}

        # Spending refusal triggers 900s provider stop cooldown.
        req_refused = ReceiptRequest(service="llm", purpose="score", model="m2", identity={"id": "a3"})

        async def spending_fail() -> CallOutcome:
            raise ProviderRejectedError("402 payment required", status_code=402, spending_refused=True)

        with pytest.raises(ProviderRejectedError):
            await ledger.execute(req_refused, spending_fail)

        with pytest.raises(BudgetExceededError) as stop_exc:
            await ledger.execute(
                ReceiptRequest(service="llm", purpose="score", model="m2", identity={"id": "a4"}),
                ok_call,
            )
        assert stop_exc.value.window == "provider_stop"
    finally:
        await db.close()


async def test_de_ba_jobs_fast_loop_end_to_end(tmp_path: Path) -> None:
    db = await open_db(tmp_path / "argus.db")
    streams_dir = tmp_path / "streams"
    salary_note = "Junior"

    def mock_ba_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("x-api-key") == "jobboerse-jobsuche"
        art = request.url.params.get("angebotsart")
        prefix = "SK" if art == "1" else "AU"
        items = [
            {
                "refnr": f"{prefix}-1000-{i}",
                "titel": f"{salary_note} {'Python Engineer' if art == '1' else 'Fachinformatiker Ausbildung'} #{i}",
                "arbeitgeber": f"Firma {i} GmbH",
                "arbeitsort": {"ort": "Berlin"},
                "aktuelleVeroeffentlichungsdatum": "2026-12-20",
            }
            for i in range(6)
        ]
        return httpx.Response(200, json={"stellenangebote": items})

    client = GuardedHttpClient(allow_private=True, transport=httpx.MockTransport(mock_ba_handler))

    try:
        # 1st run: first-import backfill creates 12 records (6 skilled + 6 ausbildung).
        run1 = await run_topic_fast_loop(
            workspace_root=WORKSPACE,
            streams_root=streams_dir,
            db=db,
            topic_id="de_ba_jobs",
            http_client=client,
        )
        assert run1.verification.passed
        assert run1.first_import
        assert run1.created_count == 12
        assert run1.updated_count == 0

        stream_files = list((streams_dir / "de_ba_jobs").glob("*.jsonl"))
        assert len(stream_files) == 1
        lines_1 = [json.loads(line) for line in stream_files[0].read_text(encoding="utf-8").splitlines()]
        assert len(lines_1) == 12
        assert all(ev["backfill_reason"] == "first-import" for ev in lines_1)

        # 2nd run with identical payload: zero new JSONL writes.
        run2 = await run_topic_fast_loop(
            workspace_root=WORKSPACE,
            streams_root=streams_dir,
            db=db,
            topic_id="de_ba_jobs",
            http_client=client,
        )
        assert not run2.first_import
        assert run2.created_count == 0 and run2.updated_count == 0 and run2.unchanged_count == 12

        # 3rd run with real content update: appends diffs with backfill_reason=None (live signal!).
        salary_note = "Senior"
        run3 = await run_topic_fast_loop(
            workspace_root=WORKSPACE,
            streams_root=streams_dir,
            db=db,
            topic_id="de_ba_jobs",
            http_client=client,
        )
        assert run3.updated_count == 12
        lines_3 = [json.loads(line) for line in stream_files[0].read_text(encoding="utf-8").splitlines()]
        assert len(lines_3) == 24
        assert lines_3[-1]["backfill_reason"] is None
        assert lines_3[-1]["line_diff"] is not None
        assert '+"title": "Senior' in lines_3[-1]["line_diff"]
    finally:
        await db.close()
