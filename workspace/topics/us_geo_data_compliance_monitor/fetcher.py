from __future__ import annotations

import datetime
import json
import re
from typing import Any
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

BASE = "https://www.ecfr.gov"

CANDIDATE_URLS = [
    "https://www.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-D",
    "https://www.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-C",
    "https://www.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-B",
    "https://www.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-A",
    "https://www.ecfr.gov/current/title-28/chapter-I/part-202",
    "https://www.ecfr.gov/current/title-21/chapter-I/subchapter-H/part-807/subpart-B/section-807.40",
    "https://www.ecfr.gov/current/title-21/chapter-I/subchapter-H/part-807",
    "https://www.ecfr.gov/current/title-45/subtitle-A/subchapter-C/part-164",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; DeltaArgusPolicyMonitor/1.0)",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8",
}

MONTHS = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11,
    "december": 12, "jan": 1, "feb": 2, "mar": 3, "apr": 4, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dec": 12,
}

DATE_PATTERNS = [
    re.compile(r"\b(\d{4})-(\d{2})-(\d{2})\b"),
    re.compile(r"\b([A-Za-z]{3,9})\.?\s+(\d{1,2}),?\s+(\d{4})\b"),
    re.compile(r"\b(\d{1,2})\s+([A-Za-z]{3,9})\.?,?\s+(\d{4})\b"),
]

SECTION_RE = re.compile(r"§\s*([0-9]+\.[0-9]+[a-z]?)")
PART_RE = re.compile(r"\b(\d+)\s*CFR\s*(?:Part\s*)?(\d+)\b", re.I)
STATUTE_RE = re.compile(r"\b(?:section|sec\.?)\s*(524B|807\.40)\b", re.I)


def _clean_text(value: str) -> str:
    if not value:
        return ""
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", value)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _valid_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        return parsed.scheme in ("http", "https") and bool(parsed.netloc)
    except Exception:
        return False


def _parse_date(text: str) -> str:
    if not text:
        return ""
    for pattern in DATE_PATTERNS:
        match = pattern.search(text)
        if not match:
            continue
        groups = match.groups()
        try:
            if len(groups) == 3 and groups[0].isdigit() and len(groups[0]) == 4:
                year, month, day = int(groups[0]), int(groups[1]), int(groups[2])
            elif groups[0].isalpha():
                month = MONTHS.get(groups[0].lower())
                if not month:
                    continue
                day, year = int(groups[1]), int(groups[2])
            else:
                day = int(groups[0])
                month = MONTHS.get(groups[1].lower())
                if not month:
                    continue
                year = int(groups[2])
            datetime.date(year, month, day)
            return f"{year:04d}-{month:02d}-{day:02d}"
        except Exception:
            continue
    return ""


def _extract_effective_date(soup: BeautifulSoup, text: str, url: str) -> str:
    for meta in soup.find_all("meta"):
        name = (meta.get("name") or meta.get("property") or "").lower()
        if "date" in name or "effective" in name:
            value = meta.get("content") or ""
            parsed = _parse_date(value)
            if parsed:
                return parsed

    for tag in soup.find_all(["time", "span", "div", "p"]):
        tag_text = _clean_text(tag.get_text(" ", strip=True))
        if not tag_text:
            continue
        lowered = tag_text.lower()
        if "effective" in lowered or "amended" in lowered or "published" in lowered:
            parsed = _parse_date(tag_text)
            if parsed:
                return parsed

    parsed = _parse_date(text)
    if parsed:
        return parsed

    match = re.search(r"/on/(\d{4}-\d{2}-\d{2})/", url)
    if match:
        return match.group(1)
    return ""


def _extract_rule_identifier(text: str, url: str, title: str) -> str:
    combined = f"{title} {text} {url}"
    section = SECTION_RE.search(combined)
    part = PART_RE.search(combined)
    statute = STATUTE_RE.search(combined)

    if part:
        base = f"{part.group(1)} CFR Part {part.group(2)}"
        if section:
            return f"{base} § {section.group(1)}"
        return base
    if section:
        return f"§ {section.group(1)}"
    if statute:
        return f"FD&C Act § {statute.group(1).upper()}"
    if "subpart-d" in url.lower():
        return "28 CFR Part 202 Subpart D"
    if "subpart-c" in url.lower():
        return "28 CFR Part 202 Subpart C"
    if "subpart-b" in url.lower():
        return "28 CFR Part 202 Subpart B"
    if "subpart-a" in url.lower():
        return "28 CFR Part 202 Subpart A"
    return ""


def _extract_title(soup: BeautifulSoup, fallback: str) -> str:
    if soup.title and soup.title.string:
        title = _clean_text(soup.title.string)
        title = re.sub(r"^eCFR\s*::\s*", "", title)
        if title:
            return title
    for tag in soup.find_all(["h1", "h2"]):
        title = _clean_text(tag.get_text(" ", strip=True))
        if title:
            return title
    return _clean_text(fallback)


def _extract_summary(soup: BeautifulSoup, text: str) -> str:
    for selector in ("div.section", "div.paragraph", "article", "main"):
        node = soup.select_one(selector)
        if node:
            candidate = _clean_text(node.get_text(" ", strip=True))
            if len(candidate) >= 80:
                return candidate[:1200]
    cleaned = _clean_text(text)
    return cleaned[:1200]


def _is_prohibited(text: str, url: str) -> bool:
    lowered = f"{text} {url}".lower()
    if "subpart-c" in lowered or "prohibited transaction" in lowered:
        return True
    if "prohibited" in lowered and "transaction" in lowered:
        return True
    if "subpart-d" in lowered or "restricted transaction" in lowered:
        return False
    return False


def _transaction_class(text: str, url: str) -> str:
    lowered = f"{text} {url}".lower()
    if "subpart-c" in lowered or "prohibited transaction" in lowered:
        return "prohibited data transaction"
    if "subpart-d" in lowered or "restricted transaction" in lowered:
        return "restricted data transaction"
    if "covered data transaction" in lowered:
        return "covered data transaction"
    if "data brokerage" in lowered:
        return "data brokerage transaction"
    if "human genomic" in lowered or "personal health data" in lowered:
        return "sensitive personal data transaction"
    if "cyber device" in lowered or "524b" in lowered:
        return "cyber device premarket submission"
    if "807.40" in lowered or "foreign manufacturer" in lowered:
        return "foreign manufacturer registration"
    return "regulatory compliance obligation"


def _applies_to_cn_entity(text: str, url: str) -> bool:
    lowered = f"{text} {url}".lower()
    markers = (
        "country of concern", "foreign adversary", "china", "chinese",
        "prc", "people's republic of china", "cn entity", "human genetic resources",
        "hgrac", "data export", "cross-border",
    )
    return any(marker in lowered for marker in markers)


def _material_change_flag(text: str, url: str) -> bool:
    lowered = f"{text} {url}".lower()
    markers = (
        "final rule", "interim final rule", "effective date", "amended",
        "new section", "prohibited transaction", "restricted transaction",
        "compliance date", "guidance", "update",
    )
    return any(marker in lowered for marker in markers)


def _jurisdiction(text: str, url: str) -> str:
    lowered = f"{text} {url}".lower()
    if "ecfr.gov" in lowered or "cfr" in lowered or "federal register" in lowered:
        return "United States"
    if "fda.gov" in lowered or "hhs.gov" in lowered or "justice.gov" in lowered:
        return "United States"
    if "gov.cn" in lowered or "china" in lowered:
        return "China"
    return "United States"


def _build_record(url: str, title: str, summary: str, text: str, effective_date: str) -> dict[str, object] | None:
    if not _valid_url(url):
        return None
    title = _clean_text(title)
    summary = _clean_text(summary)
    if not title or not summary:
        return None
    rule_identifier = _extract_rule_identifier(text, url, title)
    if not rule_identifier:
        return None
    if not effective_date:
        return None
    return {
        "title": title[:300],
        "url": url,
        "summary": summary[:1200],
        "rule_identifier": rule_identifier[:200],
        "jurisdiction": _jurisdiction(text, url),
        "effective_date": effective_date,
        "transaction_class": _transaction_class(text, url),
        "is_prohibited": _is_prohibited(text, url),
        "applies_to_cn_entity": _applies_to_cn_entity(text, url),
        "material_change_flag": _material_change_flag(text, url),
    }


def _parse_html(url: str, body: str) -> list[dict[str, object]]:
    if not body or not body.strip():
        return []
    soup = BeautifulSoup(body, "html.parser")
    for tag in soup(["script", "style", "noscript", "nav", "footer", "header"]):
        tag.decompose()

    text = _clean_text(soup.get_text(" ", strip=True))
    if not text:
        return []

    title = _extract_title(soup, "")
    summary = _extract_summary(soup, text)
    effective_date = _extract_effective_date(soup, text, url)

    records: list[dict[str, object]] = []
    primary = _build_record(url, title, summary, text, effective_date)
    if primary:
        records.append(primary)

    sections = soup.select("div.section, section, article")
    for node in sections:
        node_text = _clean_text(node.get_text(" ", strip=True))
        if len(node_text) < 120:
            continue
        heading = node.find(["h1", "h2", "h3", "h4"])
        node_title = _clean_text(heading.get_text(" ", strip=True)) if heading else title
        if not node_title:
            continue
        node_date = _extract_effective_date(soup, node_text, url) or effective_date
        record = _build_record(url, node_title, node_text[:1200], node_text, node_date)
        if record and record["rule_identifier"] != primary["rule_identifier"] if primary else record:
            records.append(record)

    deduped: list[dict[str, object]] = []
    seen = set()
    for record in records:
        key = (record["url"], record["rule_identifier"], record["title"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(record)
    return deduped


def _parse_markdown(url: str, markdown: str) -> list[dict[str, object]]:
    if not markdown or not markdown.strip():
        return []
    text = _clean_text(markdown)
    if not text:
        return []

    title_match = re.search(r"^#\s+(.+)$", markdown, re.M)
    title = _clean_text(title_match.group(1)) if title_match else ""
    if not title:
        title = text[:120]

    effective_date = _parse_date(text)
    if not effective_date:
        match = re.search(r"/on/(\d{4}-\d{2}-\d{2})/", url)
        if match:
            effective_date = match.group(1)

    records: list[dict[str, object]] = []
    primary = _build_record(url, title, text[:1200], text, effective_date)
    if primary:
        records.append(primary)

    chunks = re.split(r"\n(?=#{1,4}\s)", markdown)
    for chunk in chunks:
        chunk_text = _clean_text(chunk)
        if len(chunk_text) < 120:
            continue
        heading_match = re.search(r"^#{1,4}\s+(.+)$", chunk, re.M)
        chunk_title = _clean_text(heading_match.group(1)) if heading_match else title
        chunk_date = _parse_date(chunk_text) or effective_date
        record = _build_record(url, chunk_title, chunk_text[:1200], chunk_text, chunk_date)
        if record:
            records.append(record)

    deduped: list[dict[str, object]] = []
    seen = set()
    for record in records:
        key = (record["url"], record["rule_identifier"], record["title"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(record)
    return deduped


async def fetch(http_client) -> list[dict[str, object]]:
    results: list[dict[str, object]] = []
    seen_urls = set()

    for url in CANDIDATE_URLS:
        if url in seen_urls:
            continue
        seen_urls.add(url)
        try:
            resp = await http_client.get(url, headers=HEADERS)
            body = resp.text()
        except Exception:
            continue
        if not body or not body.strip():
            continue

        parsed = _parse_html(url, body)
        if not parsed:
            try:
                md, _tier = await http_client.scrape_markdown(url)
            except Exception:
                md = ""
            if md and md.strip():
                parsed = _parse_markdown(url, md)
        results.extend(parsed)

    deduped: list[dict[str, object]] = []
    seen = set()
    for record in results:
        key = (record["url"], record["rule_identifier"], record["title"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(record)

    return deduped
