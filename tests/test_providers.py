"""Tests for OpenAICompatLLM, LLMPatchGenerator, Tavily, Firecrawl, and LiveProbeBackend."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import httpx

from argus.contracts import (
    AcquisitionTier,
    FieldContract,
    TicketEnvelope,
    TicketRequester,
    TicketType,
    TopicConfig,
)
from argus.providers.llm import LLMPatchGenerator, OpenAICompatLLM, extract_python_block
from argus.providers.search import FirecrawlScrapeClient, TavilySearchClient
from argus.routing.live_prober import LiveProbeBackend
from argus.routing.probe import ProbeOutcome
from argus.storage.db import open_db
from argus.storage.receipts import PaidReceiptLedger


def test_extract_python_block() -> None:
    raw = "Here is the code:\n```python\nasync def fetch(http_client):\n    return []\n```\nDone."
    assert extract_python_block(raw) == "async def fetch(http_client):\n    return []\n"


async def test_llm_patch_generator_uses_receipt_ledger_zero_cost_replay(tmp_path: Path) -> None:
    db = await open_db(tmp_path / "argus.db")
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert request.headers["authorization"] == "Bearer test-key"
        return httpx.Response(
            200,
            json={
                "model": "deepseek-flash",
                "choices": [
                    {
                        "message": {
                            "content": "```python\nasync def fetch(http_client):\n    return [{'id': '1'}]\n```"
                        }
                    }
                ],
                "usage": {"prompt_tokens": 120, "completion_tokens": 40},
            },
        )

    try:
        ledger = PaidReceiptLedger(db)
        llm = OpenAICompatLLM(
            base_url="https://api.deepseek.com/v1",
            api_key="test-key",
            model="deepseek-flash",
            ledger=ledger,
            transport=httpx.MockTransport(handler),
        )
        gen = LLMPatchGenerator(llm)
        topic = TopicConfig(
            topic_id="demo",
            name="Demo",
            schedule_cron="0 * * * *",
            required_schema=[FieldContract(name="id", type="string")],
        )
        tkt = TicketEnvelope(
            ticket_id="t1",
            type=TicketType.TOPIC_CREATE,
            topic_id="demo",
            idempotency_key="k1",
            requester=TicketRequester(kind="project_architect", ref_id="p1"),
            created_at=datetime.now(UTC),
        )
        probe = ProbeOutcome(status="ok", tier_used=AcquisitionTier.L0A)

        p1 = await gen.generate_patch(ticket=tkt, topic=topic, probe=probe, previous_errors=[], attempt=1)
        p2 = await gen.generate_patch(ticket=tkt, topic=topic, probe=probe, previous_errors=[], attempt=1)
        assert calls == 1
        assert p1.cost_usd > 0.0 and p2.cost_usd == 0.0
        assert "async def fetch(http_client):" in p1.fetcher_source
    finally:
        await db.close()


async def test_tavily_firecrawl_and_live_prober_with_receipts(tmp_path: Path) -> None:
    db = await open_db(tmp_path / "argus.db")

    def tavily_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "title": "DAAD Programmes",
                        "url": "https://www2.daad.de/ip",
                        "content": "Search international master programmes",
                        "score": 0.95,
                    }
                ]
            },
        )

    def firecrawl_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer fc-test"
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "markdown": "# DAAD Programmes\nM.Sc. Computer Science",
                    "metadata": {"title": "DAAD", "sourceURL": "https://www2.daad.de/ip", "statusCode": 200},
                },
            },
        )

    try:
        ledger = PaidReceiptLedger(db)
        tavily = TavilySearchClient(
            api_key="tvly-test",
            ledger=ledger,
            transport=httpx.MockTransport(tavily_handler),
        )
        fc = FirecrawlScrapeClient(
            api_key="fc-test",
            ledger=ledger,
            transport=httpx.MockTransport(firecrawl_handler),
        )
        prober = LiveProbeBackend(tavily=tavily, firecrawl=fc)
        topic = TopicConfig(
            topic_id="daad",
            name="DAAD Programmes",
            schedule_cron="0 4 * * 1",
            required_schema=[FieldContract(name="id", type="string")],
        )
        out = await prober.probe(topic, target_tier=AcquisitionTier.L2, context={})
        assert out.status == "ok"
        assert out.tier_used == AcquisitionTier.L2
        assert "M.Sc. Computer Science" in str(out.sample_records[0]["markdown"])
    finally:
        await db.close()
