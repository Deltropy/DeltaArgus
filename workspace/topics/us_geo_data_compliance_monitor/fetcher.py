from __future__ import annotations

import datetime
import json
import re
from typing import Any
from urllib.parse import urlparse

from bs4 import BeautifulSoup

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; DeltaArgusPolicyMonitor/1.0)",
    "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8",
}

CANDIDATE_URLS = [
    "https://www.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-D",
    "https://www.hhs.gov/hipaa/for-professionals/faq/do-the-hipaa-rules-allow-a-covered-entity-or-business-associate-to-use-a-csp-that-stores-ephi-on-servers-outside-of-the-united-states/index.html",
    "https://www.ecfr.gov/api/renderer/v1/content/enhanced/current/title-28?part=202&section=202.401",
    "https://drafting.ecfr.gov/current/title-28/chapter-I/part-202/subpart-C?toc=1",
    "https://drafting.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-C",
]

MONTHS = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "jun": 6, "jul": 7, "aug": 8,
    "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dec": 12,
}

MD_LINK_RE = re.compile(r"\[([^\]]*)\]\([^)]*\)")
WS_RE = re.compile(r"\s+")
SECTION_RE = re.compile(r"§\s*(\d+\.\d+(?:-\d+)?)")
DATE_ISO_RE = re.compile(r"\b(20\d{2})-(\d{2})-(\d{2})\b")
DATE_MDY_RE = re.compile(
    r"\b(January|February|March|April|May|June|July|August|September|October|November|December|"
    r"Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\.?\s+(\d{1,2}),?\s+(20\d{2})\b",
    re.IGNORECASE,
)
DATE_DMY_RE = re.compile(
    r"\b(\d{1,2})\s+(January|February|March|April|May|June|July|August|September|October|November|December|"
    r"Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\.?\s+(20\d{2})\b",
    re.IGNORECASE,
)
EFFECTIVE_RE = re.compile(
    r"(?:effective(?:\s+date)?|effective\s+on|takes?\s+effect(?:\s+on)?|生效日期|施行日期|自)\s*[:\-]?\s*"
    r"([A-Za-z]{3,9}\.?\s+\d{1,2},?\s+20\d{2}|\d{1,2}\s+[A-Za-z]{3,9}\.?\s+20\d{2}|20\d{2}-\d{2}-\d{2})",
    re.IGNORECASE,
)


def _clean(text: str) -> str:
    if not text:
        return ""
    text = MD_LINK_RE.sub(lambda m: m.group(1), text)
    text = text.replace("\u00a0", " ")
    return WS_RE.sub(" ", text).strip()


def _valid_url(url: str) -> bool:
    try:
        p = urlparse(url)
        return p.scheme in ("http", "https") and bool(p.netloc)
    except Exception:
        return False


def _parse_date_token(token: str) -> str | None:
    if not token:
        return None
    m = DATE_ISO_RE.search(token)
    if m:
        try:
            return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat()
        except ValueError:
            return None
    m = DATE_MDY_RE.search(token)
    if m:
        mon = MONTHS.get(m.group(1).lower().rstrip("."))
        if mon:
            try:
                return datetime.date(int(m.group(3)), mon, int(m.group(2))).isoformat()
            except ValueError:
                return None
    m = DATE_DMY_RE.search(token)
    if m:
        mon = MONTHS.get(m.group(2).lower().rstrip("."))
        if mon:
            try:
                return datetime.date(int(m.group(3)), mon, int(m.group(1))).isoformat()
            except ValueError:
                return None
    return None


def _find_effective_date(text: str) -> str | None:
    if not text:
        return None
    m = EFFECTIVE_RE.search(text)
    if m:
        d = _parse_date_token(m.group(1))
        if d:
            return d
    for rx in (DATE_ISO_RE, DATE_MDY_RE, DATE_DMY_RE):
        m = rx.search(text)
        if m:
            d = _parse_date_token(m.group(0))
            if d:
                return d
    return None


def _html_to_text(html: str) -> str:
    if not html:
        return ""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript", "nav", "header", "footer"]):
        tag.decompose()
    main = soup.find("main") or soup.find("article") or soup.body or soup
    return _clean(main.get_text(" ", strip=True))


def _extract_title(html: str, fallback: str) -> str:
    if html:
        soup = BeautifulSoup(html, "html.parser")
        if soup.title and soup.title.string:
            t = _clean(soup.title.string)
            if t:
                return t
        h1 = soup.find("h1")
        if h1:
            t = _clean(h1.get_text(" ", strip=True))
            if t:
                return t
    return fallback


def _rule_identifier(text: str, url: str) -> str:
    low = (text or "").lower()
    if "28 cfr" in low or "part 202" in low or "part-202" in url:
        m = SECTION_RE.search(text or "")
        if m:
            return f"28 CFR {m.group(1)}"
        if "subpart c" in low or "subpart-c" in url:
            return "28 CFR Part 202 Subpart C"
        if "subpart d" in low or "subpart-d" in url:
            return "28 CFR Part 202 Subpart D"
        return "28 CFR Part 202"
    if "hipaa" in low:
        return "HIPAA"
    if "524b" in low:
        return "FD&C Act 524B"
    if "807.40" in low:
        return "21 CFR 807.40"
    if "human genetic" in low or "人类遗传资源" in (text or ""):
        return "HGRAC"
    m = SECTION_RE.search(text or "")
    if m:
        return f"§ {m.group(1)}"
    return "Unspecified"


def _jurisdiction(text: str, url: str) -> str:
    low = (text or "").lower()
    if "gov.cn" in url or "人类遗传资源" in (text or ""):
        return "CN"
    if "ecfr.gov" in url or "justice.gov" in url or "fda.gov" in url or "hhs.gov" in url:
        return "US"
    if "united states" in low or "u.s." in low:
        return "US"
    return "US"


def _transaction_class(text: str, url: str) -> str:
    low = (text or "").lower()
    if "subpart c" in low or "subpart-c" in url or "prohibited" in low:
        return "prohibited"
    if "subpart d" in low or "subpart-d" in url or "restricted" in low:
        return "restricted"
    if "hipaa" in low:
        return "hipaa_ephi"
    if "524b" in low or "cyber device" in low:
        return "cyber_device"
    if "807.40" in low:
        return "foreign_manufacturer_agent"
    if "human genetic" in low or "人类遗传资源" in (text or ""):
        return "human_genetic_resources"
    return "general"


def _is_prohibited(text: str, url: str) -> bool:
    low = (text or "").lower()
    if "subpart c" in low or "subpart-c" in url:
        return True
    if "prohibited" in low and "restricted" not in low:
        return True
    return False


def _applies_to_cn_entity(text: str, url: str) -> bool:
    low = (text or "").lower()
    if "country of concern" in low or "foreign adversary" in low:
        return True
    if "china" in low or "chinese" in low or "中国" in (text or ""):
        return True
    if "gov.cn" in url:
        return True
    return False


def _material_change(text: str, url: str) -> bool:
    low = (text or "").lower()
    if any(k in low for k in ("final rule", "interim final", "amendment", "new rule", "effective", "修订", "新规")):
        return True
    if "/on/" in url:
        return True
    return False


def _summary(text: str, limit: int = 420) -> str:
    t = _clean(text)
    if not t:
        return ""
    if len(t) <= limit:
        return t
    cut = t[:limit]
    idx = cut.rfind(". ")
    if idx > 120:
        return cut[: idx + 1]
    return cut.rstrip() + "…"


def _build_record(url: str, title: str, text: str) -> dict[str, Any] | None:
    if not _valid_url(url):
        return None
    text = _clean(text)
    if not text:
        return None
    title = _clean(title) or text[:120]
    if not title:
        return None
    summary = _summary(text)
    if not summary:
        return None
    eff = _find_effective_date(text)
    if not eff:
        return None
    rec = {
        "title": title,
        "url": url,
        "summary": summary,
        "rule_identifier": _rule_identifier(text, url),
        "jurisdiction": _jurisdiction(text, url),
        "effective_date": eff,
        "transaction_class": _transaction_class(text, url),
        "is_prohibited": _is_prohibited(text, url),
        "applies_to_cn_entity": _applies_to_cn_entity(text, url),
        "material_change_flag": _material_change(text, url),
    }
    for k, v in rec.items():
        if isinstance(v, str) and not v.strip():
            return None
    return rec


def _parse_json_records(url: str, body: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    try:
        data = json.loads(body)
    except Exception:
        return out
    items: list[Any] = []
    if isinstance(data, list):
        items = data
    elif isinstance(data, dict):
        for key in ("results", "items", "data", "records", "content"):
            val = data.get(key)
            if isinstance(val, list):
                items = val
                break
        if not items:
            items = [data]
    for it in items:
        if not isinstance(it, dict):
            continue
        t = _clean(str(it.get("title") or it.get("name") or it.get("heading") or ""))
        s = _clean(str(it.get("summary") or it.get("description") or it.get("text") or it.get("content") or ""))
        u = str(it.get("url") or it.get("link") or url)
        if not _valid_url(u):
            u = url
        rec = _build_record(u, t, s)
        if rec:
            out.append(rec)
    return out


def _parse_html_sections(url: str, html: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not html:
        return out
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript", "nav", "header", "footer"]):
        tag.decompose()
    page_title = _extract_title(html, "")
    sections = soup.find_all(["section", "article"])
    seen: set[str] = set()
    for sec in sections:
        txt = _clean(sec.get_text(" ", strip=True))
        if len(txt) < 80:
            continue
        h = sec.find(["h1", "h2", "h3", "h4"])
        stitle = _clean(h.get_text(" ", strip=True)) if h else page_title
        if not stitle:
            stitle = page_title or txt[:120]
        key = stitle + "|" + txt[:80]
        if key in seen:
            continue
        seen.add(key)
        rec = _build_record(url, stitle, txt)
        if rec:
            out.append(rec)
    if not out:
        txt = _html_to_text(html)
        rec = _build_record(url, page_title, txt)
        if rec:
            out.append(rec)
    return out


async def fetch(http_client) -> list[dict[str, object]]:
    results: list[dict[str, object]] = []
    seen_urls: set[str] = set()

    for url in CANDIDATE_URLS:
        if not _valid_url(url):
            continue
        body = ""
        try:
            resp = await http_client.get(url, headers=HEADERS)
            if resp is not None:
                body = resp.text() or ""
        except Exception:
            body = ""
        if not body or not body.strip():
            continue

        stripped = body.lstrip()
        records: list[dict[str, Any]] = []
        if stripped.startswith("{") or stripped.startswith("["):
            records = _parse_json_records(url, body)
        if not records:
            records = _parse_html_sections(url, body)

        for rec in records:
            u = str(rec.get("url") or "")
            if not u or u in seen_urls:
                continue
            seen_urls.add(u)
            results.append(rec)

    return results
