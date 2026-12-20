"""Tests for SSRF guard, Fake-200 classifier, Next.js RSC extractor, and GuardedHttpClient."""

from __future__ import annotations

import httpx
import pytest

from argus.contracts import AcquisitionTier, PageBlockKind
from argus.routing.classifier import (
    classify_response,
    extract_nextjs_rsc_text,
    find_alternate_markdown_url,
    recommend_next_tier,
)
from argus.routing.http_client import ConditionalCache, GuardedHttpClient
from argus.routing.ssrf import SSRFBlockedError, assert_public_url, is_blocked_ip, normalize_url


def test_ssrf_blocks_private_and_cloud_metadata_ips() -> None:
    assert is_blocked_ip("127.0.0.1")
    assert is_blocked_ip("10.0.0.5")
    assert is_blocked_ip("169.254.169.254")
    assert is_blocked_ip("100.100.100.200")
    assert is_blocked_ip("::ffff:169.254.169.254")
    assert is_blocked_ip("64:ff9b::10.0.0.1")
    assert is_blocked_ip("fd00:ec2::254")
    assert not is_blocked_ip("93.184.216.34")


def test_assert_public_url_respects_private_feed_hosts_without_allowing_metadata() -> None:
    with pytest.raises(SSRFBlockedError):
        assert_public_url("http://rsshub:1200/feed", resolver=lambda _: ["172.18.0.5"])

    assert (
        assert_public_url(
            "http://rsshub:1200/feed",
            private_hosts=["rsshub"],
            resolver=lambda _: ["172.18.0.5"],
        )
        == "http://rsshub:1200/feed"
    )

    with pytest.raises(SSRFBlockedError):
        assert_public_url(
            "http://rsshub:1200/latest/meta-data",
            private_hosts=["rsshub"],
            resolver=lambda _: ["169.254.169.254"],
        )

    # Egress proxy mode skips local fake-IP stub DNS for public names, but STILL blocks IP literals & internal names.
    assert (
        assert_public_url(
            "https://rest.arbeitsagentur.de/api",
            via_egress_proxy=True,
            resolver=lambda _: ["198.18.0.204"],
        )
        == "https://rest.arbeitsagentur.de/api"
    )
    with pytest.raises(SSRFBlockedError):
        assert_public_url("http://169.254.169.254/latest/meta-data", via_egress_proxy=True)
    with pytest.raises(SSRFBlockedError):
        assert_public_url("http://metadata.google.internal/", via_egress_proxy=True)


def test_normalize_url_strips_tracking_and_sorts_query() -> None:
    url = "http://www.Example.com/jobs/?utm_source=x&b=2&a=1&fbclid=999#section"
    assert normalize_url(url) == "https://example.com/jobs?a=1&b=2"


def test_fake_200_classifier_and_anti_false_positive_invariant() -> None:
    # Real Cloudflare Turnstile interstitial on HTTP 200 -> CAPTCHA -> skip L2 to L3
    cf_html = "<html><head><title>Just a moment...</title></head><body><script>window._cf_chl_opt={};</script>Checking your browser before accessing</body></html>"
    res = classify_response(
        body=cf_html,
        content_type="text/html",
        asked_url="https://example.com/jobs",
        landed_url="https://example.com/jobs",
        http_status=200,
    )
    assert res.status == "blocked"
    assert res.block_kind == PageBlockKind.CAPTCHA
    assert recommend_next_tier(AcquisitionTier.L0A, res.block_kind) == AcquisitionTier.L3

    # SPA empty shell -> escalate to L2
    spa_html = '<html><head><title>Jobs</title></head><body><div id="root"></div><script src="/app.js"></script></body></html>'
    spa = classify_response(
        body=spa_html,
        content_type="text/html",
        asked_url="https://example.com/jobs",
        landed_url="https://example.com/jobs",
        http_status=200,
    )
    assert spa.block_kind == PageBlockKind.SPA_SHELL
    assert recommend_next_tier(AcquisitionTier.L0A, spa.block_kind) == AcquisitionTier.L2

    # Radware Bot Manager Fake-200 JS challenge (observed live on make-it-in-germany.com) -> WAF -> L2!
    radware_html = "<html><head><title>Radware Page</title></head><body>Verifying your browser before proceeding... Incident ID: 123</body></html>"
    rw = classify_response(
        body=radware_html,
        content_type="text/html",
        asked_url="https://www.make-it-in-germany.com/en/visa",
        landed_url="https://www.make-it-in-germany.com/en/visa",
        http_status=200,
    )
    assert rw.status == "blocked"
    assert rw.block_kind == PageBlockKind.WAF
    assert recommend_next_tier(AcquisitionTier.L0B, rw.block_kind) == AcquisitionTier.L2

    # Normal long technical article discussing Cloudflare 502 and CAPTCHA -> MUST stay ok!
    article_html = (
        "<html><head><title>How Cloudflare mitigated a 502 bad gateway incident</title></head><body>"
        "<article><p>Last week engineers analyzed how Cloudflare Turnstile and WAF rules responded to traffic spikes.</p>"
        "<p>During the outage some users briefly observed 502 Bad Gateway or Access Denied messages across European PoPs.</p>"
        "<p>The postmortem explains the root cause, mitigation timeline, and architectural safeguards put in place for future resilience.</p>"
        "</article></body></html>"
    )
    ok_res = classify_response(
        body=article_html,
        content_type="text/html",
        asked_url="https://blog.example.com/postmortem",
        landed_url="https://blog.example.com/postmortem",
        http_status=200,
    )
    assert ok_res.status == "ok"
    assert ok_res.block_kind is None


def test_alternate_markdown_and_rsc_extraction() -> None:
    html = '<html><head><link rel="alternate" type="text/markdown" href="/docs/guide.md"></head><body>Hi</body></html>'
    assert find_alternate_markdown_url(html, "https://docs.example.com/docs/guide") == "https://docs.example.com/docs/guide.md"

    payload_text = "Germany Skilled Immigration Act updates salary thresholds for EU Blue Card."
    hex_len = format(len(payload_text.encode("utf-8")), "x")
    rsc_html = f'<script>self.__next_f.push([1,"1:T{hex_len},{payload_text}\\n"])</script>'
    assert payload_text in extract_nextjs_rsc_text(rsc_html)


async def test_guarded_http_client_304_and_credential_redirect_block() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/conditional":
            if request.headers.get("if-none-match") == '"v1"':
                return httpx.Response(304, headers={"ETag": '"v1"'})
            return httpx.Response(200, text="hello", headers={"ETag": '"v1"'})
        if request.url.path == "/redirect-away":
            return httpx.Response(302, headers={"Location": "https://evil.example.org/steal"})
        return httpx.Response(404)

    client = GuardedHttpClient(
        allow_private=True,
        transport=httpx.MockTransport(handler),
    )
    r1 = await client.get("https://api.example.com/conditional")
    assert r1.status_code == 200 and not r1.not_modified and r1.cache.etag == '"v1"'

    r2 = await client.get("https://api.example.com/conditional", cache=ConditionalCache(etag='"v1"'))
    assert r2.status_code == 304 and r2.not_modified

    with pytest.raises(SSRFBlockedError):
        await client.get("https://api.example.com/redirect-away", headers={"X-API-Key": "secret"})


def test_classifier_flags_unsupported_browser_shell_without_false_positive_on_articles() -> None:
    shell_html = (
        "<html><head><title>eCFR :: 28 CFR Part 202</title></head>"
        "<body><div>Site Feedback You are using an unsupported browser. "
        "This web site is designed for the current versions of Microsoft Edge and Chrome.</div></body></html>"
    )
    res_shell = classify_response(
        body=shell_html,
        content_type="text/html",
        asked_url="https://www.ecfr.gov/on/2025-04-08/title-28/part-202",
        landed_url="https://www.ecfr.gov/on/2025-04-08/title-28/part-202",
        http_status=200,
    )
    assert res_shell.status == "blocked"
    assert res_shell.block_kind == PageBlockKind.SPA_SHELL

    real_article = (
        "<html><head><title>Browser Compatibility Guide</title></head><body><article>"
        "<p>Many legacy sites show a banner saying you are using an unsupported browser.</p>"
        "<p>" + ("Detailed engineering analysis of modern web standards. " * 20) + "</p>"
        "</article></body></html>"
    )
    res_ok = classify_response(
        body=real_article,
        content_type="text/html",
        asked_url="https://docs.example.com/guide",
        landed_url="https://docs.example.com/guide",
        http_status=200,
    )
    assert res_ok.status == "ok"
