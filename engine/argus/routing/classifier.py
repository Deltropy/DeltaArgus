"""Fake-200 block classifier, Native Markdown alternate finder, Next.js RSC extractor, and tier escalation."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from html import unescape
from typing import Literal
from urllib.parse import urljoin, urlsplit

from argus.contracts import AcquisitionTier, PageBlockKind

HTML_DOC_RE = re.compile(
    r"^\s*(?:<!--[\s\S]*?-->\s*)*(?:<!doctype\s+html\b|<html\b|<head\b|<body\b|"
    r"<(?:main|article|section|div|p|nav|header|footer|aside|table|ul|ol|h[1-6]|script)\b)",
    re.IGNORECASE,
)

_TAG_RE = re.compile(r"<[^>]+>")
_SCRIPT_STYLE_RE = re.compile(r"<(script|style|noscript|svg)\b[\s\S]*?</\1>", re.IGNORECASE)
_TITLE_RE = re.compile(r"<title\b[^>]*>([\s\S]*?)</title>", re.IGNORECASE)
_WS_RE = re.compile(r"\s+")

_CAPTCHA_TITLE_RE = re.compile(
    r"^(?:just a moment\.{0,3}|attention required!?|security verification|human verification|"
    r"verify you are human|bot verification|安全验证|人机验证|行为验证|访问验证|环境异常|请完成验证|验证码)$",
    re.IGNORECASE,
)
_CAPTCHA_VENDOR_TITLE_RE = re.compile(
    r"cloudflare\b[\s\S]{0,60}(?:security verification|attention required|just a moment|verify you are human|安全验证)|"
    r"(?:security verification|attention required|just a moment)\b[\s\S]{0,60}cloudflare",
    re.IGNORECASE,
)
_CAPTCHA_BODY_RE = re.compile(
    r"performing security verification|verify(?:ing)? (?:that )?you are (?:a )?human|"
    r"complete the (?:security check|captcha)|checking your browser before accessing|"
    r"enable javascript and cookies to continue|"
    r"请验证您是真人|验证您是真人|证明您是真人|正在(?:进行)?安全验证|请(?:完成|进行)(?:人机|安全|滑块|拼图)验证|"
    r"拖动滑块完成验证|当前环境异常|请完成验证后继续访问",
    re.IGNORECASE,
)
_CAPTCHA_INTERSTITIAL_HTML_RE = re.compile(
    r"(?:cf_chl_opt|_cf_chl_|acw_sc__v2|waf-challenge)", re.IGNORECASE
)
_CAPTCHA_WIDGET_HTML_RE = re.compile(
    r"(?:geetest|gt4\.js|hcaptcha\.com/1/api\.js|challenges\.cloudflare\.com/turnstile|"
    r"google\.com/recaptcha|turing\.captcha\.qcloud\.com|waf-captcha|cf-turnstile|"
    r"cf_chl_opt|_cf_chl_|acw_sc__v2|waf-challenge)",
    re.IGNORECASE,
)
_GEO_BLOCK_SCRIPT_RE = re.compile(r'"(?:error|errorCode|code)"\s*:\s*"REGION_NOT_AVAILABLE"', re.IGNORECASE)
_GEO_BLOCK_BODY_RE = re.compile(
    r"暂不支持(?:您所在的?|当前)地区|当前地区(?:暂)?不可用|not available in your (?:country|region)|"
    r"service is not available in your region|unsupported country or region|\bREGION_NOT_AVAILABLE\b|\bgeo[- ]?blocked\b",
    re.IGNORECASE,
)
_WAF_TITLE_RE = re.compile(
    r"^(?:access denied|403 forbidden|forbidden|request blocked|blocked|too many requests|radware page|"
    r"访问受限|无权访问|访问被拒绝|请求被拦截)$",
    re.IGNORECASE,
)
_WAF_BODY_RE = re.compile(
    r"^(?:access denied|you don't have permission to access|request blocked|your ip has been blocked|"
    r"web application firewall|radware page\b|verifying your browser before proceeding|"
    r"您的访问受限|请求被防火墙拦截|访问过于频繁)",
    re.IGNORECASE,
)
_SOFT_404_TITLE_RE = re.compile(
    r"^(?:(?:error\s*)?(?:404|410|500|502|503|504)(?:\s*:?\s*(?:page )?(?:not found|gone|internal server error|"
    r"bad gateway|service unavailable|gateway time-?out))?|(?:page )?not found|页面不存在|找不到(?:该)?页面|您访问的页面不存在)$",
    re.IGNORECASE,
)
_SOFT_404_BODY_RE = re.compile(
    r"^(?:404\b|page not found|we couldn't find the page you were looking for|页面不存在|找不到(?:该)?页面|您访问的页面不存在)",
    re.IGNORECASE,
)
_SPA_LOADING_ONLY_RE = re.compile(
    r"^(?:loading\.{0,3}|please wait\.{0,3}|加载中\.{0,3}|正在加载\.{0,3}|"
    r"(?:please |you need to )?enable javascript[\s\S]*|浏览器不支持\s*javascript[\s\S]*)$",
    re.IGNORECASE,
)
_SPA_MOUNT_DIV_RE = re.compile(
    r'<div\b[^>]*\bid=["\'](?:root|app|__next|__nuxt|console-app|mount)["\'][^>]*>\s*'
    r"(?:<!--[\s\S]*?-->\s*)*(?:loading\.{0,3}|加载中\.{0,3})?\s*</div>",
    re.IGNORECASE,
)
_UNSUPPORTED_BROWSER_RE = re.compile(
    r"(?:you are using an unsupported browser|your browser is (?:no longer )?supported|"
    r"please (?:upgrade|update) your browser)",
    re.IGNORECASE,
)
_LOGIN_PATH_RE = re.compile(r"/(?:login|signin|sign-in|auth/login|sso|oauth/authorize)(?:/|$)", re.IGNORECASE)
_LINK_TAG_RE = re.compile(r"<link\b([^>]*?)/?>", re.IGNORECASE)
_ATTR_RE = re.compile(r'([a-z][a-z0-9:-]*)\s*=\s*(?:"([^"]*)"|\'([^\']*)\'|([^\s"\'=<>`]+))', re.IGNORECASE)
_NEXT_FLIGHT_PUSH_RE = re.compile(r'(?:self|window)\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)')


@dataclass(frozen=True)
class ClassificationResult:
    status: Literal["ok", "blocked", "error"]
    block_kind: PageBlockKind | None
    reason: str
    http_status: int
    is_markdown: bool = False


def collapse_ws(text: str) -> str:
    return _WS_RE.sub(" ", text).strip()


def strip_html_visible(html: str) -> str:
    no_scripts = _SCRIPT_STYLE_RE.sub(" ", html)
    return collapse_ws(unescape(_TAG_RE.sub(" ", no_scripts)))


def extract_html_title(html: str) -> str:
    m = _TITLE_RE.search(html)
    return collapse_ws(unescape(_TAG_RE.sub("", m.group(1)))) if m else ""


def is_login_redirect(asked_url: str, landed_url: str) -> bool:
    asked = urlsplit(asked_url)
    landed = urlsplit(landed_url)
    return bool(_LOGIN_PATH_RE.search(landed.path) and not _LOGIN_PATH_RE.search(asked.path))


def _has_article_structure(body: str, is_markdown: bool, visible_len: int) -> bool:
    if not is_markdown:
        if re.search(r"<article\b", body, re.IGNORECASE):
            return True
        return visible_len >= 260 and len(re.findall(r"<p\b", body, re.IGNORECASE)) >= 3
    return visible_len >= 260 and bool(re.search(r"^#\s+\S", body, re.MULTILINE))


def classify_response(
    *,
    body: str,
    content_type: str,
    asked_url: str,
    landed_url: str,
    http_status: int,
) -> ClassificationResult:
    """Classify HTTP 200 and non-200 responses with anti-false-positive invariants."""
    if http_status == 401 or is_login_redirect(asked_url, landed_url):
        return ClassificationResult("blocked", PageBlockKind.LOGIN_REDIRECT, f"HTTP {http_status} login required", http_status)
    if http_status in (404, 410):
        return ClassificationResult("error", None, f"HTTP {http_status}", http_status)

    ctype = content_type.lower()
    is_markdown = "text/markdown" in ctype or "text/plain" in ctype or not HTML_DOC_RE.match(body)
    title = "" if is_markdown else extract_html_title(body)
    title_parts = re.split(r"\s+[|—–-]\s+", title)
    title_head = title_parts[0] if title_parts else ""
    title_tail = title_parts[-1] if len(title_parts) > 1 else ""
    visible = collapse_ws(body) if is_markdown else strip_html_visible(body)
    lead = visible[:1500]
    article_like = _has_article_structure(body, is_markdown, len(visible))

    if http_status in (403, 429, 451, 503):
        if (
            _CAPTCHA_TITLE_RE.match(title_head)
            or _CAPTCHA_TITLE_RE.match(title_tail)
            or _CAPTCHA_VENDOR_TITLE_RE.search(title)
            or _CAPTCHA_BODY_RE.search(lead)
            or _CAPTCHA_WIDGET_HTML_RE.search(body)
        ):
            return ClassificationResult("blocked", PageBlockKind.CAPTCHA, f"HTTP {http_status} captcha", http_status)
        if http_status == 451 or _GEO_BLOCK_SCRIPT_RE.search(body) or _GEO_BLOCK_BODY_RE.search(lead):
            return ClassificationResult("blocked", PageBlockKind.GEO_BLOCK, f"HTTP {http_status} geo-blocked", http_status)
        if http_status in (403, 429):
            return ClassificationResult("blocked", PageBlockKind.WAF, f"HTTP {http_status} WAF/rate-limit", http_status)
        return ClassificationResult("error", None, f"HTTP {http_status}", http_status)

    if http_status < 200 or http_status >= 300:
        return ClassificationResult("error", None, f"HTTP {http_status}", http_status)

    # Fake-200 interstitial detection (preserves normal articles mentioning Cloudflare/502/CAPTCHA).
    if not is_markdown and _GEO_BLOCK_SCRIPT_RE.search(body):
        return ClassificationResult("blocked", PageBlockKind.GEO_BLOCK, "Fake-200 geo block marker", http_status)

    if (
        _CAPTCHA_TITLE_RE.match(title_head)
        or (not article_like and len(visible) < 1500 and _CAPTCHA_TITLE_RE.match(title_tail))
        or _CAPTCHA_VENDOR_TITLE_RE.search(title)
        or (not article_like and len(visible) < 600 and _CAPTCHA_BODY_RE.search(lead))
        or (not is_markdown and len(visible) < 1200 and _CAPTCHA_INTERSTITIAL_HTML_RE.search(body))
        or (not article_like and not is_markdown and len(visible) < 400 and _CAPTCHA_WIDGET_HTML_RE.search(body))
    ):
        return ClassificationResult("blocked", PageBlockKind.CAPTCHA, f"Fake-200 captcha ({title or 'challenge'})", http_status)

    waf_matched = bool(_WAF_TITLE_RE.match(title_head) or (len(visible) < 1500 and _WAF_BODY_RE.match(lead)))
    if not article_like and ((len(visible) < 400 and _GEO_BLOCK_BODY_RE.search(lead)) or (waf_matched and _GEO_BLOCK_BODY_RE.search(lead))):
        return ClassificationResult("blocked", PageBlockKind.GEO_BLOCK, "Fake-200 geo block", http_status)
    if waf_matched and not article_like:
        return ClassificationResult("blocked", PageBlockKind.WAF, f"Fake-200 WAF ({title or 'blocked'})", http_status)
    if _SOFT_404_TITLE_RE.match(title_head) or (not article_like and len(visible) < 1500 and _SOFT_404_BODY_RE.match(lead)):
        return ClassificationResult("error", None, f"Soft-404 ({title or 'not found'})", http_status)

    if not is_markdown and not article_like and len(visible) < 1200 and _UNSUPPORTED_BROWSER_RE.search(lead):
        return ClassificationResult(
            "blocked",
            PageBlockKind.SPA_SHELL,
            "Unsupported-browser shell requires rendered browser or API endpoint",
            http_status,
        )

    if not is_markdown and len(visible) < 80:
        is_empty_shell = (
            len(visible) == 0
            or bool(_SPA_LOADING_ONLY_RE.match(visible))
            or (len(visible) < 40 and bool(_SPA_MOUNT_DIV_RE.search(body)) and bool(re.search(r"<script\b", body, re.IGNORECASE)))
        )
        if is_empty_shell:
            return ClassificationResult("blocked", PageBlockKind.SPA_SHELL, "SPA empty shell requires JS rendering", http_status)

    return ClassificationResult("ok", None, "ok", http_status, is_markdown=is_markdown)


def recommend_next_tier(current: AcquisitionTier, block_kind: PageBlockKind) -> AcquisitionTier | None:
    """Deterministic escalation policy from Fake-200 / HTTP block signals."""
    if block_kind == PageBlockKind.SPA_SHELL:
        return AcquisitionTier.L2 if current in (AcquisitionTier.L0A, AcquisitionTier.L0B) else AcquisitionTier.L3
    if block_kind == PageBlockKind.WAF:
        if current == AcquisitionTier.L0A:
            return AcquisitionTier.L0B
        if current == AcquisitionTier.L0B:
            return AcquisitionTier.L2
        if current == AcquisitionTier.L2:
            return AcquisitionTier.L3
        return None
    if block_kind in (PageBlockKind.CAPTCHA, PageBlockKind.LOGIN_REDIRECT):
        # Skip L2 (don't waste paid render credits on login walls / interactive captchas).
        return AcquisitionTier.L3 if current != AcquisitionTier.L3 else None
    if block_kind == PageBlockKind.GEO_BLOCK:
        return current
    return None


def find_alternate_markdown_url(html: str, base_url: str) -> str | None:
    """Find same-host `<link rel="alternate" type="text/markdown" href="...">` if published."""
    if "text/markdown" not in html.lower():
        return None
    base = urlsplit(base_url)
    if base.scheme not in ("http", "https") or not base.hostname:
        return None
    base_host = base.hostname.lower().removeprefix("www.")
    for match in _LINK_TAG_RE.finditer(html):
        attrs: dict[str, str] = {}
        for attr in _ATTR_RE.finditer(match.group(1)):
            attrs[attr.group(1).lower()] = attr.group(2) or attr.group(3) or attr.group(4) or ""
        rels = attrs.get("rel", "").lower().split()
        ctype = attrs.get("type", "").split(";", 1)[0].strip().lower()
        href = unescape(attrs.get("href", "")).strip()
        if "alternate" not in rels or ctype != "text/markdown" or not href:
            continue
        resolved = urljoin(base_url, href)
        alt = urlsplit(resolved)
        if alt.scheme not in ("http", "https") or alt.username or alt.password or not alt.hostname:
            continue
        if alt.hostname.lower().removeprefix("www.") != base_host or alt.port != base.port:
            continue
        if resolved != base_url:
            return resolved
    return None


def extract_nextjs_rsc_text(html: str) -> str:
    """Extract UTF-8 text T-chunks from Next.js App Router Flight scripts (`self.__next_f.push`)."""
    if "__next_f.push" not in html:
        return ""
    chunks: list[str] = []
    for m in _NEXT_FLIGHT_PUSH_RE.finditer(html):
        try:
            decoded = json.loads(m.group(1))
        except json.JSONDecodeError:
            continue
        if isinstance(decoded, str):
            chunks.append(decoded)
    if not chunks:
        return ""

    raw = "".join(chunks).encode("utf-8")
    texts: list[str] = []
    pos = 0
    total = len(raw)
    while pos < total:
        while pos < total and raw[pos] in (0x0A, 0x0D):
            pos += 1
        if pos >= total:
            break
        colon = raw.find(b":", pos)
        if colon < 0 or colon + 1 >= total:
            break
        if raw[colon + 1] == ord("T"):
            comma = raw.find(b",", colon + 2)
            if comma < 0:
                break
            try:
                length = int(raw[colon + 2 : comma].decode("ascii"), 16)
            except ValueError:
                break
            end = comma + 1 + length
            if length < 0 or end > total:
                break
            segment = raw[comma + 1 : end].decode("utf-8", errors="replace").strip()
            if segment and not segment.startswith(("{", "[", "data:", "<svg", "function")):
                texts.append(collapse_ws(segment))
            pos = end
        else:
            nl = raw.find(b"\n", colon + 1)
            pos = total if nl < 0 else nl + 1
    return "\n".join(texts)
