"""Boilerplate-stripped canonical hashing, capped line diffing, and verbatim claim grounding."""

from __future__ import annotations

import difflib
import hashlib
import json
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlsplit

from bs4 import BeautifulSoup

from argus.contracts import (
    AtomicClaim,
    FieldContract,
    FieldObservationState,
    FieldProvenance,
    GroundedCondition,
    TemporalAnchor,
    TopicConfig,
)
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


_SUBJECT_KEYS = (
    "title",
    "program_name",
    "name",
    "rule_identifier",
    "grant_id",
    "institution",
    "company_name",
    "site_name",
)
_EFFECTIVE_DATE_KEYS = (
    "effective_date",
    "effective_at",
    "published_at",
    "application_deadline",
    "deadline",
    "start_date",
    "created_at",
)
_PROSE_CONDITION_KEYS = (
    "summary",
    "description",
    "eligibility",
    "tuition_info",
    "language_requirements",
    "conditions",
    "requirements",
    "notes",
)
_SKIP_PREDICATE_KEYS = frozenset(
    {"url", "detail_url", "link", "summary", "description", "raw_html", "markdown", "event_id"}
)
_CONDITION_SIGNAL_RE = re.compile(
    r"(?:\b(?:if|only|must|require[sd]?|eligible|eligibility|international|domestic|prohibited|"
    r"restricted|deadline|minimum|maximum|per annum|aud|eur|usd|cfr|visa|citizenship|tuition|stipend)\b|"
    r"§|仅限|必须|截止|条件|适用|禁止|限制|要求|奖学金|学费)",
    re.IGNORECASE,
)
_CLAUSE_SPLIT_RE = re.compile(r"(?<=[.!?。；;])\s+|\n+")


def _stringify_claim_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return collapse_ws(value)
    if isinstance(value, list):
        parts = [_stringify_claim_value(v) for v in value[:6]]
        return ", ".join(p for p in parts if p)
    return ""


def _extract_verbatim_conditions(
    record: Mapping[str, Any],
    haystack: str,
) -> list[GroundedCondition]:
    found: list[GroundedCondition] = []
    seen: set[str] = set()
    for key in _PROSE_CONDITION_KEYS:
        raw_val = record.get(key)
        if not isinstance(raw_val, str) or not raw_val.strip():
            continue
        for clause in _CLAUSE_SPLIT_RE.split(raw_val):
            cleaned = collapse_ws(clause)
            if len(cleaned) < 12 or len(cleaned) > 380:
                continue
            if not _CONDITION_SIGNAL_RE.search(cleaned):
                continue
            if cleaned in seen or cleaned not in haystack:
                continue
            seen.add(cleaned)
            found.append(GroundedCondition(quote=cleaned))
            if len(found) >= 4:
                return found
    return found


def _find_evidence_quote(
    key: str,
    val_str: str,
    source_lines: list[str],
    prose_clauses: list[str],
) -> str | None:
    val_lower = val_str.lower()
    if len(val_str) >= 3:
        for clause in prose_clauses:
            if val_lower in clause.lower() and 12 <= len(clause) <= 550:
                return clause

    key_marker = f'"{key}":'
    for line in source_lines:
        if key_marker in line:
            cleaned = collapse_ws(line)
            if cleaned and len(cleaned) <= 580:
                return cleaned
            if cleaned:
                return cleaned[:580]

    if val_str and len(val_str) <= 580:
        return val_str
    return None


def extract_grounded_claims(
    record: Mapping[str, Any],
    *,
    topic: TopicConfig,
    source_text: str,
    raw_artifact_text: str | None = None,
    raw_artifact_id: str | None = None,
    max_claims: int = 8,
) -> list[AtomicClaim]:
    """Deterministically extract verbatim-verified AtomicClaims from a structured snapshot record.

    Every emitted claim and condition is passed through `verify_grounded_claim()`.
    Marks `grounded_in="raw_artifact"` with exact character offsets ONLY when the quote appears
    verbatim inside `raw_artifact_text`; otherwise marks `grounded_in="derived_payload"`.
    """
    haystack = collapse_ws(source_text)
    if not haystack or not record:
        return []
    raw_haystack = collapse_ws(raw_artifact_text) if raw_artifact_text else ""

    subject_key: str | None = None
    subject = ""
    for candidate_key in (*_SUBJECT_KEYS, topic.required_schema[0].name):
        val = record.get(candidate_key)
        if isinstance(val, str) and collapse_ws(val):
            subject_key = candidate_key
            subject = collapse_ws(val)[:120]
            break
    if not subject:
        subject = collapse_ws(topic.name)[:120] or topic.topic_id[:120]

    effective_at: str | None = None
    for date_key in _EFFECTIVE_DATE_KEYS:
        val = record.get(date_key)
        if isinstance(val, str) and collapse_ws(val):
            effective_at = collapse_ws(val)[:64]
            break

    conditions = _extract_verbatim_conditions(record, haystack)
    source_lines = source_text.splitlines()
    prose_clauses: list[str] = []
    for pkey in _PROSE_CONDITION_KEYS:
        pval = record.get(pkey)
        if isinstance(pval, str) and pval.strip():
            for clause in _CLAUSE_SPLIT_RE.split(pval):
                cleaned = collapse_ws(clause)
                if cleaned and cleaned in haystack:
                    prose_clauses.append(cleaned)

    ordered_keys: list[str] = []
    for field in topic.required_schema:
        if field.name in record and field.name not in ordered_keys:
            ordered_keys.append(field.name)
    for k in record:
        if k not in ordered_keys:
            ordered_keys.append(k)

    def _locate_in_raw(quote: str, fallback_val: str) -> tuple[bool, int | None, int | None, str]:
        if not raw_artifact_text:
            return False, None, None, quote
        idx = raw_artifact_text.find(quote)
        if idx >= 0:
            return True, idx, idx + len(quote), quote
        if fallback_val and len(fallback_val) >= 3:
            idx2 = raw_artifact_text.find(fallback_val)
            if idx2 >= 0:
                return True, idx2, idx2 + len(fallback_val), fallback_val
        if quote in raw_haystack:
            return True, None, None, quote
        return False, None, None, quote

    claims: list[AtomicClaim] = []
    seen_triples: set[tuple[str, str, str]] = set()

    for key in ordered_keys:
        if key in _SKIP_PREDICATE_KEYS or key == subject_key or key.startswith("_"):
            continue
        val_str = _stringify_claim_value(record.get(key))
        if not val_str:
            continue
        obj_value = val_str[:300]
        predicate = collapse_ws(key)[:120]
        triple = (subject, predicate, obj_value)
        if triple in seen_triples:
            continue

        evidence = _find_evidence_quote(key, val_str, source_lines, prose_clauses)
        if not evidence:
            continue

        in_raw, c_start, c_end, raw_quote = _locate_in_raw(evidence, val_str)
        candidate = AtomicClaim(
            subject=subject,
            predicate=predicate,
            object_value=obj_value,
            effective_at=effective_at,
            evidence_quote=(raw_quote if in_raw else evidence)[:600],
            conditions=conditions,
            grounded_in="raw_artifact" if in_raw else "derived_payload",
            artifact_id=raw_artifact_id if in_raw else None,
            char_start=c_start if in_raw else None,
            char_end=c_end if in_raw else None,
            is_summary_or_inference=False,
        )
        verify_against = raw_artifact_text if (in_raw and raw_artifact_text) else source_text
        verified = verify_grounded_claim(candidate, verify_against)
        if verified is None and in_raw:
            # Fallback honestly to derived_payload grounding if normalized whitespace differed.
            fallback_cand = candidate.model_copy(
                update={
                    "evidence_quote": evidence[:600],
                    "grounded_in": "derived_payload",
                    "artifact_id": None,
                    "char_start": None,
                    "char_end": None,
                }
            )
            verified = verify_grounded_claim(fallback_cand, source_text)
        if verified is not None:
            seen_triples.add(triple)
            claims.append(verified)
            if len(claims) >= max_claims:
                break

    if not claims and subject_key is not None:
        evidence = _find_evidence_quote(subject_key, subject, source_lines, prose_clauses)
        if evidence:
            in_raw, c_start, c_end, raw_quote = _locate_in_raw(evidence, subject)
            fallback = AtomicClaim(
                subject=topic.name[:120],
                predicate=subject_key[:120],
                object_value=subject[:300],
                effective_at=effective_at,
                evidence_quote=(raw_quote if in_raw else evidence)[:600],
                conditions=conditions,
                grounded_in="raw_artifact" if in_raw else "derived_payload",
                artifact_id=raw_artifact_id if in_raw else None,
                char_start=c_start if in_raw else None,
                char_end=c_end if in_raw else None,
                is_summary_or_inference=False,
            )
            verified = verify_grounded_claim(
                fallback, raw_artifact_text if (in_raw and raw_artifact_text) else source_text
            )
            if verified is not None:
                claims.append(verified)

    return claims


_TZ_SUFFIX_RE = re.compile(r"(Z|[+-]\d{2}:?\d{2})$", re.IGNORECASE)
_YEAR_ONLY_RE = re.compile(r"^\d{4}$")
_YEAR_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


_SLASH_DATE_RE = re.compile(r"^(\d{4})[/.](\d{1,2})[/.](\d{1,2})$")
_SLASH_YEAR_MONTH_RE = re.compile(r"^(\d{4})[/.](\d{1,2})$")
_ZH_DATE_RE = re.compile(r"^(\d{4})年(\d{1,2})月(\d{1,2})[日号]?$")
_ZH_YEAR_MONTH_RE = re.compile(r"^(\d{4})年(\d{1,2})月$")
_ZH_YEAR_RE = re.compile(r"^(\d{4})年$")
_EN_DMY_RE = re.compile(r"^(\d{1,2})\s+([A-Za-z]+),?\s+(\d{4})$")
_EN_MDY_RE = re.compile(r"^([A-Za-z]+)\s+(\d{1,2}),?\s+(\d{4})$")
_EN_MONTHS: dict[str, int] = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}

_DEFAULT_PUBLISHED_FIELDS: tuple[str, ...] = (
    "published_at",
    "posted_at",
    "published_date",
    "publication_date",
    "created_at",
    "updated_at",
    "last_updated",
)
_DEFAULT_EFFECTIVE_FIELDS: tuple[str, ...] = (
    "effective_date",
    "effective_at",
    "commencement_date",
    "funding_commencement_year",
    "start_date",
)
_DEFAULT_EXPIRES_FIELDS: tuple[str, ...] = (
    "expires_at",
    "closing_date",
    "application_deadline",
    "deadline",
    "end_date",
    "valid_until",
)


def parse_temporal_anchor(value: Any, *, basis: str) -> TemporalAnchor | None:
    """Parse a raw date/timestamp preserving verbatim value, precision, timezone, and provenance basis."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int) and 1900 <= value <= 2199:
        raw_yr = str(value)
        return TemporalAnchor(
            raw_value=raw_yr,
            normalized_iso=raw_yr,
            precision="year",
            timezone="unspecified",
            basis=basis,
        )
    if isinstance(value, datetime):
        tz_name = str(value.tzinfo) if value.tzinfo else "unspecified"
        return TemporalAnchor(
            raw_value=value.isoformat(),
            normalized_iso=value.astimezone(UTC).isoformat() if value.tzinfo else value.isoformat(),
            precision="second",
            timezone=tz_name,
            basis=basis,
        )
    if isinstance(value, date):
        return TemporalAnchor(
            raw_value=value.isoformat(),
            normalized_iso=value.isoformat(),
            precision="day",
            timezone="unspecified",
            basis=basis,
        )
    if not isinstance(value, str) or not value.strip():
        return None

    raw = value.strip()
    if _YEAR_ONLY_RE.match(raw):
        return TemporalAnchor(
            raw_value=raw,
            normalized_iso=raw,
            precision="year",
            timezone="unspecified",
            basis=basis,
        )
    zh_yr = _ZH_YEAR_RE.match(raw)
    if zh_yr:
        return TemporalAnchor(
            raw_value=raw,
            normalized_iso=zh_yr.group(1),
            precision="year",
            timezone="unspecified",
            basis=basis,
        )
    if _YEAR_MONTH_RE.match(raw):
        return TemporalAnchor(
            raw_value=raw,
            normalized_iso=raw,
            precision="month",
            timezone="unspecified",
            basis=basis,
        )
    for ym_re in (_SLASH_YEAR_MONTH_RE, _ZH_YEAR_MONTH_RE):
        ym_m = ym_re.match(raw)
        if ym_m:
            yr, mo = int(ym_m.group(1)), int(ym_m.group(2))
            if 1 <= mo <= 12:
                return TemporalAnchor(
                    raw_value=raw,
                    normalized_iso=f"{yr:04d}-{mo:02d}",
                    precision="month",
                    timezone="unspecified",
                    basis=basis,
                )
    if _ISO_DATE_RE.match(raw):
        try:
            date.fromisoformat(raw)
            return TemporalAnchor(
                raw_value=raw,
                normalized_iso=raw,
                precision="day",
                timezone="unspecified",
                basis=basis,
            )
        except ValueError:
            pass
    for d_re in (_SLASH_DATE_RE, _ZH_DATE_RE):
        dm = d_re.match(raw)
        if dm:
            try:
                parsed_d = date(int(dm.group(1)), int(dm.group(2)), int(dm.group(3)))
                return TemporalAnchor(
                    raw_value=raw,
                    normalized_iso=parsed_d.isoformat(),
                    precision="day",
                    timezone="unspecified",
                    basis=basis,
                )
            except ValueError:
                pass
    en_dmy = _EN_DMY_RE.match(raw)
    if en_dmy:
        mo_num = _EN_MONTHS.get(en_dmy.group(2).lower().rstrip("."))
        if mo_num is not None:
            try:
                parsed_d = date(int(en_dmy.group(3)), mo_num, int(en_dmy.group(1)))
                return TemporalAnchor(
                    raw_value=raw,
                    normalized_iso=parsed_d.isoformat(),
                    precision="day",
                    timezone="unspecified",
                    basis=basis,
                )
            except ValueError:
                pass
    en_mdy = _EN_MDY_RE.match(raw)
    if en_mdy:
        mo_num = _EN_MONTHS.get(en_mdy.group(1).lower().rstrip("."))
        if mo_num is not None:
            try:
                parsed_d = date(int(en_mdy.group(3)), mo_num, int(en_mdy.group(2)))
                return TemporalAnchor(
                    raw_value=raw,
                    normalized_iso=parsed_d.isoformat(),
                    precision="day",
                    timezone="unspecified",
                    basis=basis,
                )
            except ValueError:
                pass

    tz_match = _TZ_SUFFIX_RE.search(raw)
    tz_str = "UTC" if (tz_match and tz_match.group(1).upper() == "Z") else (
        tz_match.group(1) if tz_match else "unspecified"
    )
    iso_candidate = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        dt = datetime.fromisoformat(iso_candidate)
        return TemporalAnchor(
            raw_value=raw,
            normalized_iso=dt.isoformat(),
            precision="second",
            timezone=tz_str,
            basis=basis,
        )
    except ValueError:
        pass

    # Fallback: RFC-2822 timestamps used by Twitter/SocialData, RSS pubDate, and HTTP Last-Modified.
    try:
        rfc_dt = parsedate_to_datetime(raw)
        if rfc_dt is not None:
            rfc_tz = str(rfc_dt.tzinfo) if rfc_dt.tzinfo else "unspecified"
            return TemporalAnchor(
                raw_value=raw,
                normalized_iso=rfc_dt.astimezone(UTC).isoformat() if rfc_dt.tzinfo else rfc_dt.isoformat(),
                precision="second",
                timezone=rfc_tz,
                basis=basis,
            )
    except (TypeError, ValueError):
        pass

    return TemporalAnchor(
        raw_value=raw,
        normalized_iso=None,
        precision="unknown",
        timezone=tz_str,
        basis=basis,
    )


def _candidate_field_names(configured: Any, defaults: tuple[str, ...]) -> list[str]:
    names: list[str] = []
    if isinstance(configured, str) and configured.strip():
        names.append(configured.strip())
    elif isinstance(configured, list):
        for item in configured:
            if isinstance(item, str) and item.strip():
                names.append(item.strip())
    for d in defaults:
        if d not in names:
            names.append(d)
    return names


def temporal_anchor_to_datetime(anchor: TemporalAnchor | None) -> datetime | None:
    """Convert a day/second-precision TemporalAnchor to a UTC datetime when safely normalized."""
    if anchor is None or not anchor.normalized_iso:
        return None
    if anchor.precision == "second":
        try:
            dt = datetime.fromisoformat(anchor.normalized_iso)
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
        except ValueError:
            return None
    if anchor.precision == "day":
        try:
            d = date.fromisoformat(anchor.normalized_iso)
            return datetime(d.year, d.month, d.day, tzinfo=UTC)
        except ValueError:
            return None
    return None


def extract_record_temporal_anchors(
    record: Mapping[str, Any],
    topic: TopicConfig,
) -> tuple[datetime | None, TemporalAnchor | None, TemporalAnchor | None, TemporalAnchor | None]:
    """Extract (published_at, published_time, effective_time, expires_time) honoring scope.temporal_fields & aliases."""
    tf_raw = topic.scope.get("temporal_fields")
    tf = tf_raw if isinstance(tf_raw, Mapping) else {}

    def _pick(cfg_key: str, defaults: tuple[str, ...]) -> TemporalAnchor | None:
        for fname in _candidate_field_names(tf.get(cfg_key), defaults):
            val = record.get(fname)
            if val is None or (isinstance(val, str) and not val.strip()):
                continue
            anchor = parse_temporal_anchor(val, basis=f"payload.{fname}")
            if anchor is not None:
                return anchor
        return None

    published_time = _pick("published_field", _DEFAULT_PUBLISHED_FIELDS)
    effective_time = _pick("effective_field", _DEFAULT_EFFECTIVE_FIELDS)
    expires_time = _pick("expires_field", _DEFAULT_EXPIRES_FIELDS)
    published_at = temporal_anchor_to_datetime(published_time)
    return published_at, published_time, effective_time, expires_time


def _field_type_matches(value: Any, field: FieldContract) -> bool:
    ftype = field.type
    if ftype == "boolean":
        return isinstance(value, bool)
    if ftype == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if ftype == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if ftype == "string":
        return isinstance(value, str) and bool(value.strip())
    if ftype == "array":
        return isinstance(value, list)
    if ftype == "object":
        return isinstance(value, dict)
    if ftype == "url":
        if not isinstance(value, str) or not value.strip():
            return False
        parts = urlsplit(value.strip())
        return parts.scheme in ("http", "https") and bool(parts.hostname)
    if ftype == "date":
        anchor = parse_temporal_anchor(value, basis=f"payload.{field.name}")
        return anchor is not None and anchor.normalized_iso is not None
    return False


def classify_field_states(
    record: Mapping[str, Any],
    topic: TopicConfig,
) -> dict[str, FieldObservationState]:
    """Explicitly distinguish present, explicit_false, not_provided, parse_failed, and explicitly_cleared."""
    parse_errors_raw = record.get("_parse_errors")
    parse_errors: Mapping[str, Any] = parse_errors_raw if isinstance(parse_errors_raw, Mapping) else {}
    cleared_raw = record.get("_cleared_fields")
    cleared_fields: set[str] = (
        {str(x) for x in cleared_raw}
        if isinstance(cleared_raw, (list, tuple, set, frozenset))
        else set()
    )

    states: dict[str, FieldObservationState] = {}
    for field in topic.required_schema:
        name = field.name
        if name in parse_errors:
            states[name] = FieldObservationState(
                state="parse_failed",
                raw_value=record.get(name),
                reason=str(parse_errors[name])[:200],
            )
            continue
        if name in cleared_fields:
            states[name] = FieldObservationState(
                state="explicitly_cleared",
                raw_value=record.get(name),
                reason="source_marked_cleared",
            )
            continue
        if name not in record or record[name] is None:
            states[name] = FieldObservationState(state="not_provided")
            continue

        val = record[name]
        if isinstance(val, bool) and val is False:
            states[name] = FieldObservationState(state="explicit_false", raw_value=False)
            continue
        if (isinstance(val, str) and val == "") or (isinstance(val, list) and len(val) == 0):
            states[name] = FieldObservationState(
                state="explicitly_cleared",
                raw_value=val,
                reason="empty_value_present",
            )
            continue
        if not _field_type_matches(val, field):
            states[name] = FieldObservationState(
                state="parse_failed",
                raw_value=val,
                reason=f"value_does_not_match_{field.type}",
            )
            continue
        states[name] = FieldObservationState(state="present", raw_value=val)

    return states


def _escape_json_pointer_token(token: str) -> str:
    return token.replace("~", "~0").replace("/", "~1")


def _find_json_pointer_for_value(
    doc: Any,
    target_key: str,
    target_value: Any,
    *,
    prefix: str = "",
    depth: int = 0,
) -> str | None:
    """Locate an RFC 6901 JSON Pointer matching key+value (or scalar value) in a raw JSON response."""
    if depth > 6:
        return None
    if isinstance(doc, dict):
        # Prefer exact key match with matching scalar value.
        if target_key in doc and doc[target_key] == target_value:
            return f"{prefix}/{_escape_json_pointer_token(target_key)}"
        for k, v in doc.items():
            if isinstance(v, (str, int, float, bool)) and v == target_value and target_key.lower() in str(k).lower():
                return f"{prefix}/{_escape_json_pointer_token(str(k))}"
        for k, v in doc.items():
            found = _find_json_pointer_for_value(
                v,
                target_key,
                target_value,
                prefix=f"{prefix}/{_escape_json_pointer_token(str(k))}",
                depth=depth + 1,
            )
            if found is not None:
                return found
    elif isinstance(doc, list):
        for idx, item in enumerate(doc[:200]):
            found = _find_json_pointer_for_value(
                item,
                target_key,
                target_value,
                prefix=f"{prefix}/{idx}",
                depth=depth + 1,
            )
            if found is not None:
                return found
    return None


def _find_number_or_text_span(raw_text: str, value: Any) -> tuple[int, int] | None:
    """Locate a scalar value (including formatted currency/thousands numbers) in raw artifact text."""
    candidates: list[str] = []
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        candidates.extend([f"{value:,}", str(value)])
    elif isinstance(value, float):
        if value.is_integer():
            iv = int(value)
            candidates.extend([f"{iv:,}", str(iv)])
        candidates.extend([f"{value:,.2f}", str(value)])
    elif isinstance(value, str):
        s = value.strip()
        if len(s) >= 2:
            candidates.append(s)

    for needle in candidates:
        idx = raw_text.find(needle)
        if idx >= 0:
            return idx, idx + len(needle)
    return None


def build_field_provenance(
    record: Mapping[str, Any],
    *,
    topic: TopicConfig,
    raw_artifact_text: str | None = None,
    raw_artifact_id: str | None = None,
    raw_digest: str | None = None,
    raw_media_type: str | None = None,
) -> list[FieldProvenance]:
    """Build field-level provenance binding structured fields to JSON Pointers or raw text spans."""
    provenance: list[FieldProvenance] = []
    parsed_raw_json: Any = None
    is_json_raw = bool(
        raw_artifact_text
        and (
            (raw_media_type and "json" in raw_media_type.lower())
            or raw_artifact_text.lstrip().startswith(("{", "["))
        )
    )
    if is_json_raw and raw_artifact_text:
        try:
            parsed_raw_json = json.loads(raw_artifact_text)
        except ValueError:
            parsed_raw_json = None

    text_version = f"sha256:{raw_digest[:16]}" if raw_digest else None

    for field in topic.required_schema:
        name = field.name
        val = record.get(name)
        if val is None or name.startswith("_"):
            continue

        if name in ("summary", "description"):
            provenance.append(
                FieldProvenance(
                    field_name=name,
                    source_layer="summary",
                    artifact_id=raw_artifact_id,
                    json_pointer=f"/{_escape_json_pointer_token(name)}",
                    text_version=text_version,
                    transform_steps=["derive_summary"],
                )
            )
            continue

        if parsed_raw_json is not None and raw_artifact_id:
            ptr = _find_json_pointer_for_value(parsed_raw_json, name, val)
            if ptr is not None:
                provenance.append(
                    FieldProvenance(
                        field_name=name,
                        source_layer="raw_artifact",
                        artifact_id=raw_artifact_id,
                        json_pointer=ptr,
                        text_version=text_version,
                        transform_steps=["http_get", "json_parse"],
                    )
                )
                continue

        if raw_artifact_text and raw_artifact_id:
            span = _find_number_or_text_span(raw_artifact_text, val)
            if span is not None:
                provenance.append(
                    FieldProvenance(
                        field_name=name,
                        source_layer="raw_artifact",
                        artifact_id=raw_artifact_id,
                        text_version=text_version,
                        char_start=span[0],
                        char_end=span[1],
                        transform_steps=["http_get", "text_extract"],
                    )
                )
                continue

        provenance.append(
            FieldProvenance(
                field_name=name,
                source_layer="derived_payload",
                artifact_id=raw_artifact_id,
                json_pointer=f"/{_escape_json_pointer_token(name)}",
                text_version=text_version,
                transform_steps=["fetcher_derive"],
            )
        )

    return provenance
