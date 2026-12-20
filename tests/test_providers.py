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


async def test_jina_reader_header_warnings_and_l2_failover(tmp_path: Path) -> None:
    import pytest

    from argus.providers.search import JinaReaderClient
    from argus.routing.http_client import GuardedHttpClient
    from argus.storage.receipts import ProviderRejectedError

    db = await open_db(tmp_path / "argus.db")

    def jina_handler(request: httpx.Request) -> httpx.Response:
        if "broken.example.com" in str(request.url):
            return httpx.Response(
                200,
                text="Title: Error\nWarning: Target URL returned error 403: Forbidden\nMarkdown Content:\nBlocked",
            )
        assert request.headers.get("x-remove-selector") == "nav,footer"
        return httpx.Response(
            200,
            headers={"x-usage-tokens": "2000"},
            text=(
                "Title: Clean Policy Page\n"
                "URL Source: https://policy.example.gov/rules\n"
                "\nMarkdown Content:\n"
                "# Clean Policy Page\nNote: Warning: Target URL returned error 500 quoted in body is safe.\n"
            ),
        )

    def failing_firecrawl(request: httpx.Request) -> httpx.Response:
        return httpx.Response(402, text="Payment Required: out of credits")

    try:
        ledger = PaidReceiptLedger(db)
        jina = JinaReaderClient(
            api_key="jina-test",
            ledger=ledger,
            transport=httpx.MockTransport(jina_handler),
        )
        res = await jina.scrape("https://policy.example.gov/rules", remove_selector="nav,footer")
        assert res.title == "Clean Policy Page"
        assert "quoted in body is safe" in res.markdown
        assert res.cost_usd > 0.0

        with pytest.raises(ProviderRejectedError, match="target unavailable"):
            await jina.scrape("https://broken.example.com/403")

        # Automatic L2 failover: Firecrawl 402 -> Jina Reader succeeds cleanly!
        fc_dead = FirecrawlScrapeClient(api_key="fc-dead", transport=httpx.MockTransport(failing_firecrawl))
        jina_plain = JinaReaderClient(transport=httpx.MockTransport(
            lambda r: httpx.Response(200, text="Title: Fallback\n\nMarkdown Content:\n# Fallback OK")
        ))
        client = GuardedHttpClient(allow_private=True, l2_scraper=fc_dead, l2_fallback_scraper=jina_plain)
        md, tier = await client.scrape_markdown("https://policy.example.gov/rules")
        assert tier == "L2" and "Fallback OK" in md
    finally:
        await db.close()


async def test_socialdata_x_search_article_and_per_bucket_storm_guard(tmp_path: Path) -> None:
    import pytest

    from argus.providers.socialdata import SOCIALDATA_STORM_THRESHOLD, SocialDataXClient
    from argus.storage.receipts import ProviderRejectedError

    db = await open_db(tmp_path / "argus.db")
    search_calls = 0

    def sd_handler(request: httpx.Request) -> httpx.Response:
        nonlocal search_calls
        path = request.url.path
        if path == "/twitter/search":
            search_calls += 1
            if "storm" in str(request.url):
                return httpx.Response(500, text="upstream X error")
            return httpx.Response(
                200,
                json={
                    "tweets": [
                        {
                            "id_str": "12345",
                            "tweet_created_at": "2026-12-20T10:00:00Z",
                            "full_text": "Hiring 2 fully-funded PhD students &amp; check https://t.co/abc https://t.co/media",
                            "user": {"name": "Prof AI", "screen_name": "prof_ai"},
                            "entities": {
                                "urls": [{"url": "https://t.co/abc", "expanded_url": "https://lab.edu.au/phd"}],
                                "media": [{"type": "photo", "media_url_https": "https://pbs.twimg.com/img.jpg"}],
                            },
                            "favorite_count": 120,
                            "retweet_count": 30,
                        }
                    ]
                },
            )
        if path == "/twitter/article/12345":
            return httpx.Response(
                200,
                json={
                    "article": {
                        "title": "Lab PhD Guide",
                        "content_state": {
                            "blocks": [
                                {"type": "header-two", "text": "Funding"},
                                {"type": "unstyled", "text": "Full tuition + AUD 40k stipend."},
                            ]
                        },
                    }
                },
            )
        return httpx.Response(404)

    try:
        ledger = PaidReceiptLedger(db)
        sd = SocialDataXClient(
            api_key="sd-test",
            ledger=ledger,
            retry_delays_sec=(0.0, 0.0),
            transport=httpx.MockTransport(sd_handler),
        )
        hits = await sd.search_as_hits("PhD fully funded AI Australia")
        assert len(hits) == 1
        assert "https://lab.edu.au/phd" in hits[0].snippet
        assert "https://t.co/media" not in hits[0].snippet
        assert "&amp;" not in hits[0].snippet

        art = await sd.get_article("12345")
        assert art is not None and art.title == "Lab PhD Guide"
        assert "## Funding" in art.markdown

        # Drive search bucket into 5xx storm; verify lookup bucket stays unaffected!
        for i in range(SOCIALDATA_STORM_THRESHOLD):
            with pytest.raises(ProviderRejectedError):
                await sd.search_tweets(f"storm-{i}", window=f"w{i}")
        assert sd.bucket_in_storm("search")
        assert not sd.bucket_in_storm("lookup")
        assert await sd.get_article("12345") is not None
    finally:
        await db.close()


async def test_aihot_client_exa_parser_and_on_demand_search_router() -> None:
    from argus.providers.router import AIHotSearchClient, SearchRouter, parse_exa_keyless_hits
    from argus.providers.search import ExaKeylessClient
    from argus.providers.socialdata import SocialDataXClient

    def aihot_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("user-agent") == "aihot-api/2.0.0"
        assert "gzip" in (request.headers.get("accept-encoding") or "")
        return httpx.Response(
            200,
            json={
                "items": [
                    {
                        "id": "abc123",
                        "title": "DeepSeek 发布新版本",
                        "summary": "来自官方与公众号的实测汇总。",
                        "source": {"name": "微信公众号：数字生命卡兹克"},
                        "links": {
                            "aihot": "https://aihot.news/items/abc123",
                            "original": "https://mp.weixin.qq.com/s/demo123",
                        },
                        "score": 88,
                    }
                ]
            },
        )

    def exa_handler(request: httpx.Request) -> httpx.Response:
        sse = (
            'event: message\n'
            'data: {"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":'
            '"Title: Exa Fallback Result\\nURL: https://exa.example.org/doc\\nPublished: 2026-12-20\\nSnippet here."}]}}\n'
        )
        return httpx.Response(200, text=sse)

    def sd_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "tweets": [
                    {
                        "id_str": "999",
                        "tweet_created_at": "2026-12-20T12:00:00Z",
                        "full_text": "We just opened 3 PhD spots!",
                        "user": {"name": "Lab Lead", "screen_name": "lablead"},
                        "favorite_count": 40,
                    }
                ]
            },
        )

    aihot = AIHotSearchClient(transport=httpx.MockTransport(aihot_handler))
    exa = ExaKeylessClient(transport=httpx.MockTransport(exa_handler))
    sd = SocialDataXClient(api_key="sd-test", retry_delays_sec=(0.0,), transport=httpx.MockTransport(sd_handler))
    dead_tavily = TavilySearchClient(
        api_key="tvly-dead",
        transport=httpx.MockTransport(lambda r: httpx.Response(503, text="unavailable")),
    )

    router = SearchRouter(tavily=dead_tavily, exa=exa, aihot=aihot, socialdata=sd)

    # 1. X intent routes on-demand to SocialData
    x_hits = await router.search("from:@lablead PhD", channel="auto")
    assert any("x.com/lablead/status/999" in h.url for h in x_hits)

    # 2. AI pulse query automatically pulls AIHOT (WeChat/X curated) + fails over Tavily 503 -> Exa keyless!
    ai_hits = await router.search("DeepSeek LLM release", channel="auto")
    urls = [h.url for h in ai_hits]
    assert "https://mp.weixin.qq.com/s/demo123" in urls
    assert "https://exa.example.org/doc" in urls

    # 3. Direct parser check
    parsed = parse_exa_keyless_hits("Title: One\nURL: https://one.example.com/a\nText")
    assert len(parsed) == 1 and parsed[0].url == "https://one.example.com/a"


async def test_live_prober_replenishes_fresh_urls_during_topic_heal() -> None:
    import json

    def tavily_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        assert body.get("include_domains") == ["edu.au"]
        return httpx.Response(
            200,
            json={
                "results": [
                    {"title": "Old Dead URL", "url": "https://uts.edu.au/dead", "content": "...", "score": 0.9},
                    {"title": "Fresh Monash RTP", "url": "https://www.monash.edu.au/rtp", "content": "...", "score": 0.88},
                ]
            },
        )

    def fc_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"success": True, "data": {"markdown": "# Live Seed\nRTP details", "metadata": {"title": "Seed"}}},
        )

    tavily = TavilySearchClient(api_key="tvly-test", transport=httpx.MockTransport(tavily_handler))
    fc = FirecrawlScrapeClient(api_key="fc-test", transport=httpx.MockTransport(fc_handler))
    prober = LiveProbeBackend(tavily=tavily, firecrawl=fc)
    topic = TopicConfig(
        topic_id="au_scholarships",
        name="AU Scholarships",
        schedule_cron="0 4 * * 1",
        scope={
            "source_domain": "www.flinders.edu.au",
            "seed_url": "https://www.flinders.edu.au/rtp",
            "search_queries": ["Research Training Program scholarship international PhD Australia"],
            "candidate_urls": ["https://www.flinders.edu.au/rtp", "https://uts.edu.au/dead"],
        },
        required_schema=[FieldContract(name="title", type="string")],
    )
    out = await prober.probe(topic, target_tier=AcquisitionTier.L2, context={"ticket_type": "TOPIC_HEAL"})
    assert out.status == "ok"
    assert len(out.sample_records) == 2
    assert out.sample_records[1]["fresh_replacement_urls"] == ["https://www.monash.edu.au/rtp"]
