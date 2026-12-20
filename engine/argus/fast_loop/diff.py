"""Boilerplate-stripped canonical hashing, capped line diffing, and verbatim claim grounding."""

from __future__ import annotations

import difflib
import hashlib
import re
import unicodedata
from dataclasses import dataclass

from bs4 import BeautifulSoup

from argus.contracts import AtomicClaim, GroundedCondition
from argus.routing.classifier import HTML_DOC_RE, collapse_ws

_MAX_CANONICAL_CHARS = 200_000

_CHROME_SELECTORS = (
    "nav",
    "[role='navigation']",
    "[role='banner']",
    "[role='contentinfo']",
    "[role='complementary']",
    "footer",
    "aside",
    "script",
    "style",
    "noscript",
    "template",
    "svg",
    "[aria-hidden='true']",
    "[hidden]",
    ".cookie-banner",
    "#cookie-banner",
    ".sidebar",
    ".breadcrumb",
)

# Volatile strings masked before SHA-256 hashing so clocks/counters/nonces never trigger false diffs.
_VOLATILE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"\b20\d{2}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?\b"),
        "<TS>",
    ),
    (
        re.compile(
            r"(?:last updated|updated at|generated at|as of|current time|更新时间|最后更新|服务器时间|当前时间)\s*[:：]?\s*[^\n]{0,40}",
            re.IGNORECASE,
        ),
        "<UPDATED>",
    ),
    (re.compile(r"\b\d+\s*(?:seconds?|minutes?|mins?|hours?|hrs?)\s+ago\b", re.IGNORECASE), "<REL_TIME>"),
    (re.compile(r"\d+\s*(?:秒|分钟|小时)前"), "<REL_TIME>"),
    (
        re.compile(
            r"(?:已有|累计|当前|已有超过|已服务|已有约)\s*[\d,.\s]+(?:万|亿|[kKmMbB])?\+?\s*"
            r"(?:人|位|名|家|个)?(?:参与|领取|注册|使用|开发者|用户|企业|浏览|访问|次调用)"
        ),
        "<COUNTER>",
    ),
    (
        re.compile(
            r"\b[\d,]+(?:\.\d+)?[kKmMbB]?\+?\s*(?:users?|developers?|participants?|views?|visitors?|claims?|requests?)\s+"
            r"(?:viewed|claimed|joined|active|online|today|so far)(?:\s+today)?\b",
            re.IGNORECASE,
        ),
        "<COUNTER>",
    ),
    (re.compile(r"(?:在线人数|浏览量|阅读量|访问量)\s*[:：]?\s*[\d,]+"), "<COUNTER>"),
    (
        re.compile(
            r"(?:距(?:离)?(?:活动)?(?:结束|开始|截止)(?:还有|仅剩)|剩余时间|倒计时)\s*[:：]?\s*"
            r"(?:\d+\s*(?:天|日|小时|时|分钟|分|秒|[dhms:])+\s*)+",
            re.IGNORECASE,
        ),
        "<COUNTDOWN>",
    ),
    (
        re.compile(
            r"\b(?:nonce|csrf[_-]?token|request[_-]?id|trace[_-]?id|build[_-]?id|session[_-]?id)\s*[:=]\s*[\"']?[a-zA-Z0-9._-]{8,}[\"']?",
            re.IGNORECASE,
        ),
        "<TOKEN>",
    ),
    (
        re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.IGNORECASE),
        "<UUID>",
    ),
    (re.compile(r"(?:©|Copyright)\s*(?:\d{4}\s*[-–—]\s*)?\d{4}\b", re.IGNORECASE), "© <YEAR>"),
)

_BOILERPLATE_LINE_RE = re.compile(
    r"^(?:©\s*<YEAR>.*|[-=*_]{3,}|(?:京|沪|粤|浙|苏|川|鄂|鲁|闽|皖|渝|津|湘|陕|冀|豫|黑|吉|辽|赣|晋|贵|云|桂|琼|甘|青|宁|新|蒙|藏)ICP备.*|"
    r"公网安备.*|all rights reserved\.?)$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class CanonicalSnapshot:
    text: str
    sha256_hash: str


def _extract_html_blocks(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    for sel in _CHROME_SELECTORS:
        for el in soup.select(sel):
            el.decompose()
    for header in soup.find_all("header"):
        if header.find_parent(["main", "article"]) is None and header.find("h1") is None:
            header.decompose()
    articles = soup.find_all("article")
    container = soup.find("main") or (articles[0] if len(articles) == 1 else soup.body or soup)
    return container.get_text("\n")


def canonicalize_page_text(raw: str, *, is_markdown: bool = False) -> CanonicalSnapshot:
    """Strip chrome, mask volatile timestamps/counters/nonces, normalize NFKC, and compute SHA-256."""
    is_html = False if is_markdown else bool(HTML_DOC_RE.match(raw))
    extracted = _extract_html_blocks(raw) if is_html else raw
    cleaned_lines: list[str] = []
    prev = ""
    normalized_raw = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", extracted).replace("\r\n", "\n").replace("\r", "\n")
    for raw_line in normalized_raw.split("\n"):
        line = unicodedata.normalize("NFKC", raw_line)
        for pattern, replacement in _VOLATILE_PATTERNS:
            line = pattern.sub(replacement, line)
        line = collapse_ws(line)
        if not line or _BOILERPLATE_LINE_RE.match(line):
            continue
        if line == prev:
            continue
        prev = line
        cleaned_lines.append(line)
    canonical = "\n".join(cleaned_lines)[:_MAX_CANONICAL_CHARS]
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return CanonicalSnapshot(text=canonical, sha256_hash=digest)


def compute_line_diff(prev: str, nxt: str, *, max_chars: int = 3000) -> str:
    """Compact unified line diff between two canonical snapshots, capped to `max_chars`."""
    if prev == nxt:
        return ""
    prev_lines = prev.split("\n") if prev else []
    next_lines = nxt.split("\n") if nxt else []
    diff_lines = [
        line
        for line in difflib.unified_diff(prev_lines, next_lines, lineterm="", n=2)
        if not line.startswith(("---", "+++"))
    ]
    if not diff_lines:
        return ""
    full = "\n".join(diff_lines)
    if len(full) <= max_chars:
        return full
    suffix = "\n... (diff truncated)"
    budget = max(0, max_chars - len(suffix))
    return full[:budget].rstrip() + suffix


def truncate_head_tail(text: str, *, max_chars: int = 12_000, tail_ratio: float = 0.25) -> str:
    """Preserve both lead and footer (where pricing, eligibility, and legal conditions often sit)."""
    if len(text) <= max_chars:
        return text
    tail_chars = max(200, int(max_chars * tail_ratio))
    head_chars = max(200, max_chars - tail_chars - 32)
    return f"{text[:head_chars].rstrip()}\n\n[... truncated ...]\n\n{text[-tail_chars:].lstrip()}"


def verify_grounded_claim(claim: AtomicClaim, source_text: str) -> AtomicClaim | None:
    """Code-level substring grounding check (ported from AIHOT normalizeStructure).

    Drops any paraphrased or hallucinated `evidence_quote` (returning None) and strips
    any ungrounded `conditions[].quote` items that do not appear verbatim in `source_text`.
    """
    haystack = collapse_ws(source_text)
    if not haystack:
        return None
    evidence = collapse_ws(claim.evidence_quote)
    if not evidence or evidence not in haystack:
        return None
    grounded_conditions: list[GroundedCondition] = []
    for cond in claim.conditions:
        q = collapse_ws(cond.quote)
        if q and q in haystack:
            grounded_conditions.append(GroundedCondition(quote=q))
    return claim.model_copy(update={"evidence_quote": evidence, "conditions": grounded_conditions})
