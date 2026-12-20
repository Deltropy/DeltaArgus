"""Tests for canonical page diffing, claim grounding, AST sandbox guard, and schema verifier."""

from __future__ import annotations

import pytest

from argus.contracts import (
    AcquisitionTier,
    AtomicClaim,
    FieldContract,
    GroundedCondition,
    TopicConfig,
)
from argus.fast_loop.diff import canonicalize_page_text, compute_line_diff, verify_grounded_claim
from argus.routing.probe import run_detached_replay
from argus.sandbox.ast_guard import validate_fetcher_ast
from argus.sandbox.verifier import verify_records_against_topic


def test_canonical_hash_ignores_volatile_timestamps_counters_and_uuids() -> None:
    html_a = """
    <html><body>
      <nav>Home | Jobs</nav>
      <main>
        <h1>Blue Card Threshold 2026</h1>
        <p>Minimum annual gross salary is 45,300 EUR.</p>
        <p>Last updated: 2026-12-20T10:00:00Z</p>
        <p>1,234 users viewed today</p>
        <p>request_id=abcdef1234567890</p>
        <p>550e8400-e29b-41d4-a716-446655440000</p>
      </main>
      <footer>Copyright 2025</footer>
    </body></html>
    """
    html_b = """
    <html><body>
      <nav>Home | Jobs | About</nav>
      <main>
        <h1>Blue Card Threshold 2026</h1>
        <p>Minimum annual gross salary is 45,300 EUR.</p>
        <p>Last updated: 2026-12-20T14:35:12Z</p>
        <p>9,876 users viewed today</p>
        <p>request_id=zzzzzz9999999999</p>
        <p>11111111-2222-3333-4444-555555555555</p>
      </main>
      <footer>Copyright 2026</footer>
    </body></html>
    """
    snap_a = canonicalize_page_text(html_a)
    snap_b = canonicalize_page_text(html_b)
    assert snap_a.sha256_hash == snap_b.sha256_hash
    assert compute_line_diff(snap_a.text, snap_b.text) == ""

    html_c = html_b.replace("45,300 EUR", "48,300 EUR")
    snap_c = canonicalize_page_text(html_c)
    assert snap_c.sha256_hash != snap_a.sha256_hash
    diff = compute_line_diff(snap_a.text, snap_c.text)
    assert "-Minimum annual gross salary is 45,300 EUR." in diff
    assert "+Minimum annual gross salary is 48,300 EUR." in diff


def test_verify_grounded_claim_drops_hallucinated_quotes() -> None:
    source = "The EU Blue Card requires a minimum gross salary of 45,300 EUR. Bottleneck professions qualify at 41,041.80 EUR."
    valid_claim = AtomicClaim(
        subject="EU Blue Card",
        predicate="min_salary_eur",
        object_value="45300",
        evidence_quote="requires a minimum gross salary of 45,300 EUR.",
        conditions=[
            GroundedCondition(quote="Bottleneck professions qualify at 41,041.80 EUR."),
            GroundedCondition(quote="Paraphrased condition not verbatim in text"),
        ],
    )
    checked = verify_grounded_claim(valid_claim, source)
    assert checked is not None
    assert len(checked.conditions) == 1
    assert checked.conditions[0].quote == "Bottleneck professions qualify at 41,041.80 EUR."

    hallucinated = valid_claim.model_copy(update={"evidence_quote": "invented quote not present"})
    assert verify_grounded_claim(hallucinated, source) is None


def test_ast_guard_blocks_dangerous_code_and_allows_safe_fetcher() -> None:
    bad_code = "import os\nimport subprocess\nopen('/etc/passwd')\n"
    res_bad = validate_fetcher_ast(bad_code)
    assert not res_bad.ok
    assert len(res_bad.violations) >= 3

    dunder_escape = "x = ().__class__.__bases__\n"
    assert not validate_fetcher_ast(dunder_escape).ok

    good_code = "import json, re\nfrom urllib.parse import urlencode\nPAT = re.compile(r'\\d+')\nasync def fetch(http_client):\n    return []\n"
    assert validate_fetcher_ast(good_code).ok
    assert not validate_fetcher_ast("compile('1+1', '<x>', 'eval')\n").ok


def test_schema_verifier_enforces_fill_rate_and_types() -> None:
    topic = TopicConfig(
        topic_id="sample",
        name="Sample",
        schedule_cron="0 * * * *",
        min_sample_count=2,
        required_schema=[
            FieldContract(name="id", type="string", min_fill_rate=1.0),
            FieldContract(name="url", type="url", min_fill_rate=1.0),
            FieldContract(name="published_at", type="date", min_fill_rate=0.5),
        ],
    )
    good = [
        {"id": "1", "url": "https://example.com/1", "published_at": "2026-12-20"},
        {"id": "2", "url": "https://example.com/2", "published_at": None},
    ]
    assert verify_records_against_topic(good, topic).passed

    bad = [
        {"id": "1", "url": "not-a-url", "published_at": "2026-12-20"},
        {"id": "2", "url": "https://example.com/2", "published_at": "2026-12-20"},
    ]
    report = verify_records_against_topic(bad, topic)
    assert not report.passed
    assert any("url" in v for v in report.violations)


@pytest.mark.asyncio
async def test_detached_replay_rejects_hardcoded_fallback_records() -> None:
    topic = TopicConfig(
        topic_id="anti_hardcode",
        name="Anti-Hardcode Test",
        schedule_cron="0 * * * *",
        min_sample_count=1,
        required_schema=[
            FieldContract(name="title", type="string", min_fill_rate=1.0),
            FieldContract(name="url", type="url", min_fill_rate=1.0),
        ],
    )

    class _FakeLiveClient:
        async def scrape_markdown(self, url: str) -> tuple[str, AcquisitionTier]:
            return ("# Live Title\nReal live body text.", AcquisitionTier.L2)

    cheating_fetcher = """
async def fetch(http_client):
    md, _ = await http_client.scrape_markdown("https://example.edu.au/scholarship")
    title = md.splitlines()[0].lstrip("# ").strip() if md.strip() else "Hardcoded Fallback"
    return [{"title": title, "url": "https://example.edu.au/scholarship"}]
"""
    res_bad = await run_detached_replay(
        fetcher_source=cheating_fetcher,
        topic=topic,
        http_client=_FakeLiveClient(),  # type: ignore[arg-type]
    )
    assert not res_bad.passed
    assert res_bad.error and "Anti-hardcoding" in res_bad.error

    honest_fetcher = """
async def fetch(http_client):
    md, _ = await http_client.scrape_markdown("https://example.edu.au/scholarship")
    if not md.strip():
        return []
    title = md.splitlines()[0].lstrip("# ").strip()
    return [{"title": title, "url": "https://example.edu.au/scholarship"}]
"""
    res_good = await run_detached_replay(
        fetcher_source=honest_fetcher,
        topic=topic,
        http_client=_FakeLiveClient(),  # type: ignore[arg-type]
    )
    assert res_good.passed


def test_schema_verifier_rejects_soft_404_dead_pages() -> None:
    topic = TopicConfig(
        topic_id="soft404_check",
        name="Soft 404 Check",
        schedule_cron="0 * * * *",
        min_sample_count=1,
        required_schema=[
            FieldContract(name="title", type="string", min_fill_rate=1.0),
            FieldContract(name="url", type="url", min_fill_rate=1.0),
            FieldContract(name="summary", type="string", min_fill_rate=1.0),
        ],
    )
    dead_records = [
        {
            "title": "404",
            "url": "https://uts.edu.au/scholarship/dead",
            "summary": "Page not found We can't find the page you're looking for.",
        }
    ]
    report = verify_records_against_topic(dead_records, topic)
    assert not report.passed
    assert any("soft-404" in v for v in report.violations)


def test_schema_verifier_rejects_raw_dict_stringification_and_browser_shell_summary() -> None:
    topic = TopicConfig(
        topic_id="leak_check",
        name="Leak Check",
        schedule_cron="0 * * * *",
        min_sample_count=1,
        required_schema=[
            FieldContract(name="title", type="string", min_fill_rate=1.0),
            FieldContract(name="site_name", type="string", min_fill_rate=1.0),
            FieldContract(name="summary", type="string", min_fill_rate=1.0),
        ],
    )
    leaked = [
        {
            "title": "Lung AI Trial",
            "site_name": "{'fullName': 'University of Florida', 'class': 'OTHER'}",
            "summary": "Real trial summary.",
        }
    ]
    r1 = verify_records_against_topic(leaked, topic)
    assert not r1.passed
    assert any("raw dict stringification" in v for v in r1.violations)

    browser_shell = [
        {
            "title": "eCFR 28 CFR 202",
            "site_name": "DOJ",
            "summary": "Site Feedback You are using an unsupported browser. Please upgrade.",
        }
    ]
    r2 = verify_records_against_topic(browser_shell, topic)
    assert not r2.passed
    assert any("soft-404" in v for v in r2.violations)


def test_optional_field_regression_lock_catches_silent_collapse() -> None:
    from argus.sandbox.verifier import compute_field_fill_rates

    topic = TopicConfig(
        topic_id="opt_regress",
        name="Optional Field Regression Test",
        schedule_cron="0 * * * *",
        min_sample_count=2,
        required_schema=[
            FieldContract(name="title", type="string", required=True, min_fill_rate=1.0),
            FieldContract(name="principal_investigator", type="string", required=False, min_fill_rate=0.7),
        ],
    )
    baseline_records = [
        {"title": "Trial A", "principal_investigator": "Dr. Alice"},
        {"title": "Trial B", "principal_investigator": "Dr. Bob"},
    ]
    baseline = compute_field_fill_rates(baseline_records, topic)
    assert baseline["principal_investigator"] == 1.0

    # New version accidentally drops principal_investigator to 0% -> MUST fail regression lock!
    regressed = [
        {"title": "Trial A", "principal_investigator": None},
        {"title": "Trial B", "principal_investigator": None},
    ]
    report_bad = verify_records_against_topic(regressed, topic, baseline_fill_rates=baseline)
    assert not report_bad.passed
    assert any("regressed" in v and "principal_investigator" in v for v in report_bad.violations)

    # Preserving >= 50% of baseline passes cleanly.
    preserved = [
        {"title": "Trial A", "principal_investigator": "Dr. Alice"},
        {"title": "Trial B", "principal_investigator": None},
    ]
    assert verify_records_against_topic(preserved, topic, baseline_fill_rates=baseline).passed
