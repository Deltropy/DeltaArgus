from __future__ import annotations

import datetime
import json
import re
from typing import Any
from urllib.parse import urlparse

import feedparser
from bs4 import BeautifulSoup

DEAD_PATTERNS = (
    "page not found",
    "404 not found",
    "error 404",
    "sorry, this page",
    "the page you requested",
    "page cannot be found",
    "does not exist",
)

INSTITUTION_HINTS = (
    ("flinders", "Flinders University"),
    ("uts", "University of Technology Sydney"),
    ("csu", "Charles Sturt University"),
    ("uwa", "University of Western Australia"),
    ("anu", "Australian National University"),
    ("unsw", "University of New South Wales"),
    ("usyd", "University of Sydney"),
    ("unimelb", "University of Melbourne"),
    ("monash", "Monash University"),
    ("uq.edu", "University of Queensland"),
    ("adelaide", "University of Adelaide"),
    ("uts.edu", "University of Technology Sydney"),
    ("deakin", "Deakin University"),
    ("griffith", "Griffith University"),
    ("curtin", "Curtin University"),
    ("rmit", "RMIT University"),
    ("macquarie", "Macquarie University"),
    ("qut", "Queensland University of Technology"),
    ("utas", "University of Tasmania"),
    ("uow", "University of Wollongong"),
    ("newcastle", "University of Newcastle"),
    ("latrobe", "La Trobe University"),
    ("swinburne", "Swinburne University of Technology"),
)

MONTHS = {
    "january": 1, "jan": 1,
    "february": 2, "feb": 2,
    "march": 3, "mar": 3,
    "april": 4, "apr": 4,
    "may": 5,
    "june": 6, "jun": 6,
    "july": 7, "jul": 7,
    "august": 8, "aug": 8,
    "september": 9, "sep": 9, "sept": 9,
    "october": 10, "oct": 10,
    "november": 11, "nov": 11,
    "december": 12, "dec": 12,
}

NAV_LINK_RE = re.compile(r"\[([^\]]*)\]\([^)]*\)")
MD_HEADING_RE = re.compile(r"^\s{0,3}#{1,6}\s+(.*)$")
MD_BULLET_RE = re.compile(r"^\s{0,3}[-*+]\s+(.*)$")
URL_RE = re.compile(r"https?://[^\s\)\]\"'<>]+")


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    text = text.replace("\xa0", " ")
    text = NAV_LINK_RE.sub(lambda m: m.group(1), text)
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"[\ue000-\uf8ff]", " ", text)
    text = re.sub(r"[*_`#>]+", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip(" -|:\t\n\r")


def _is_dead(body: str, title: str = "") -> bool:
    low = (body or "").lower()
    low_title = (title or "").lower()
    if not low.strip():
        return True
    for pat in DEAD_PATTERNS:
        if pat in low_title:
            return True
        if pat in low and len(low) < 4000:
            return True
    return False


def _valid_url(url: str) -> bool:
    try:
        p = urlparse(url)
        return p.scheme in ("http", "https") and bool(p.netloc)
    except Exception:
        return False


def _institution_for(url: str, text: str) -> str:
    low_url = (url or "").lower()
    low_text = (text or "").lower()
    for key, name in INSTITUTION_HINTS:
        if key in low_url:
            return name
    for key, name in INSTITUTION_HINTS:
        if key in low_text:
            return name
    host = urlparse(url).netloc.lower()
    host = host[4:] if host.startswith("www.") else host
    parts = [p for p in host.split(".") if p]
    if parts:
        return parts[0].replace("-", " ").title()
    return "Australian University"


def _parse_date(value: str) -> str:
    if not value:
        return ""
    s = _clean_text(value)
    s = re.sub(r"(\d{1,2})(st|nd|rd|th)", r"\1", s, flags=re.I)

    m = re.search(r"\b(\d{4})[-/](\d{1,2})[-/](\d{1,2})\b", s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return datetime.date(y, mo, d).isoformat()
        except ValueError:
            pass

    m = re.search(r"\b(\d{1,2})[-/.](\d{1,2})[-/.](\d{4})\b", s)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return datetime.date(y, mo, d).isoformat()
        except ValueError:
            pass

    m = re.search(r"\b(\d{1,2})\s+([A-Za-z]+)\.?,?\s+(\d{4})\b", s)
    if m:
        d = int(m.group(1))
        mo = MONTHS.get(m.group(2).lower())
        y = int(m.group(3))
        if mo:
            try:
                return datetime.date(y, mo, d).isoformat()
            except ValueError:
                pass

    m = re.search(r"\b([A-Za-z]+)\.?\s+(\d{1,2}),?\s+(\d{4})\b", s)
    if m:
        mo = MONTHS.get(m.group(1).lower())
        d = int(m.group(2))
        y = int(m.group(3))
        if mo:
            try:
                return datetime.date(y, mo, d).isoformat()
            except ValueError:
                pass

    m = re.search(r"\b(\d{1,2})\s+([A-Za-z]+)\b", s)
    if m:
        d = int(m.group(1))
        mo = MONTHS.get(m.group(2).lower())
        if mo:
            year = datetime.date.today().year
            try:
                cand = datetime.date(year, mo, d)
                if cand < datetime.date.today():
                    cand = datetime.date(year + 1, mo, d)
                return cand.isoformat()
            except ValueError:
                pass

    return ""


def _extract_amount(text: str) -> float | None:
    if not text:
        return None
    patterns = (
        r"\$\s?([0-9]{2,3}(?:,[0-9]{3})+)(?:\.\d+)?",
        r"\$\s?([0-9]{4,6})(?:\.\d+)?",
        r"([0-9]{2,3}(?:,[0-9]{3})+)\s*(?:AUD|aud|per annum|pa\b|p\.a\.)",
    )
    for pat in patterns:
        m = re.search(pat, text)
        if m:
            try:
                val = float(m.group(1).replace(",", ""))
                if 5000 <= val <= 200000:
                    return val
            except ValueError:
                continue
    return None


def _funding_type(text: str) -> str:
    low = (text or "").lower()
    has_tuition = any(k in low for k in (
        "tuition fee offset", "tuition fee", "fee offset", "tuition fees",
        "rtp place", "research training program place", "fee waiver",
    ))
    has_stipend = any(k in low for k in (
        "stipend", "living allowance", "living stipend", "scholarship value",
        "per annum", "pa tax free", "fortnightly",
    ))
    if has_tuition and has_stipend:
        return "combined_full_funding"
    if has_tuition:
        return "tuition_offset"
    if has_stipend:
        return "stipend"
    if any(k in low for k in ("top up", "top-up", "topup")):
        return "top_up"
    return "combined_full_funding"


def _tuition_covered(text: str) -> bool:
    low = (text or "").lower()
    return any(k in low for k in (
        "tuition fee offset", "tuition fees", "fee offset", "rtp place",
        "research training program place", "fee waiver", "tuition covered",
        "full tuition", "tuition scholarship",
    ))


def _international_eligible(text: str) -> bool:
    low = (text or "").lower()
    if any(k in low for k in (
        "international students", "international student", "overseas country",
        "overseas students", "domestic/international", "domestic and international",
        "international applicants", "international research training",
    )):
        return True
    if "domestic students only" in low or "domestic only" in low:
        return False
    return True


def _rolling_intake(text: str) -> bool:
    low = (text or "").lower()
    return any(k in low for k in (
        "rolling", "anytime", "any time", "ongoing applications",
        "open all year", "no closing date", "continuous",
    ))


def _contact(text: str) -> str:
    m = re.search(r"[\w.+-]+@[\w-]+\.[\w.-]+", text or "")
    if m:
        return m.group(0)
    m = re.search(r"(?:contact|supervisor|enquir\w*)[^.\n]{0,120}", text or "", flags=re.I)
    if m:
        return _clean_text(m.group(0))[:200]
    return ""


def _summary_from_markdown(md: str, title: str) -> str:
    lines = (md or "").splitlines()
    collected: list[str] = []
    skip_heads = {"overview", "description", "benefits", "eligibility",
                  "selection criteria", "conditions of award", "apply now",
                  "application checklist", "frequently asked questions"}
    in_body = False
    for line in lines:
        h = MD_HEADING_RE.match(line)
        if h:
            head = _clean_text(h.group(1)).lower()
            in_body = head in skip_heads
            continue
        if not in_body:
            continue
        b = MD_BULLET_RE.match(line)
        raw = b.group(1) if b else line
        cleaned = _clean_text(raw)
        if not cleaned or len(cleaned) < 25:
            continue
        if cleaned.lower() in skip_heads:
            continue
        if cleaned.startswith("http"):
            continue
        collected.append(cleaned)
        if sum(len(c) for c in collected) > 600:
            break
    if not collected:
        for line in lines:
            cleaned = _clean_text(line)
            if len(cleaned) >= 40 and not cleaned.startswith("http"):
                collected.append(cleaned)
            if sum(len(c) for c in collected) > 500:
                break
    summary = " ".join(collected)
    summary = re.sub(r"\s+", " ", summary).strip()
    if len(summary) > 700:
        summary = summary[:697].rsplit(" ", 1)[0] + "..."
    if not summary:
        summary = _clean_text(title)
    return summary


def _title_from_markdown(md: str, fallback: str) -> str:
    for line in (md or "").splitlines():
        h = MD_HEADING_RE.match(line)
        if h:
            t = _clean_text(h.group(1))
            if t and len(t) > 3:
                return t
    return _clean_text(fallback)


def _build_record(url: str, title: str, body: str) -> dict[str, object] | None:
    if not _valid_url(url):
        return None
    if _is_dead(body, title):
        return None

    clean_title = _clean_text(title)
    if not clean_title or len(clean_title) < 4:
        return None

    text = _clean_text(body)
    if len(text) < 60:
        return None

    institution = _institution_for(url, text)
    ftype = _funding_type(text)
    tuition = _tuition_covered(text)
    intl = _international_eligible(text)
    amount = _extract_amount(text)

    deadline = ""
    for pat in (
        r"(?:closing date|application deadline|deadline|closes|close date)[:\s]*([^\n|]{4,40})",
        r"(?:closing date|application deadline|deadline)[^\n]{0,20}?(\d{1,2}[-/.]\d{1,2}[-/.]\d{4})",
    ):
        m = re.search(pat, body or "", flags=re.I)
        if m:
            deadline = _parse_date(m.group(1))
            if deadline:
                break

    rolling = _rolling_intake(text)
    contact = _contact(body)
    summary = _summary_from_markdown(body, clean_title)

    rec: dict[str, object] = {
        "title": clean_title,
        "url": url,
        "institution": institution,
        "funding_type": ftype,
        "tuition_covered": bool(tuition),
        "international_eligible": bool(intl),
        "summary": summary,
    }
    if amount is not None:
        rec["stipend_amount_aud_per_year"] = amount
    if deadline:
        rec["application_deadline"] = deadline
    if rolling:
        rec["rolling_intake"] = True
    if contact:
        rec["contact_or_supervisor"] = contact
    return rec


def _parse_json_feed(body: str) -> list[tuple[str, str, str]]:
    out: list[tuple[str, str, str]] = []
    try:
        data = json.loads(body)
    except Exception:
        return out
    items = data if isinstance(data, list) else data.get("items") or data.get("results") or []
    if not isinstance(items, list):
        return out
    for it in items:
        if not isinstance(it, dict):
            continue
        url = str(it.get("url") or it.get("link") or "")
        title = str(it.get("title") or it.get("name") or "")
        desc = str(it.get("summary") or it.get("description") or it.get("content") or "")
        if url:
            out.append((url, title, desc))
    return out


def _parse_rss(body: str) -> list[tuple[str, str, str]]:
    out: list[tuple[str, str, str]] = []
    try:
        feed = feedparser.parse(body)
    except Exception:
        return out
    for e in getattr(feed, "entries", []) or []:
        url = str(e.get("link") or "")
        title = str(e.get("title") or "")
        desc = str(e.get("summary") or e.get("description") or "")
        if url:
            out.append((url, title, desc))
    return out


def _parse_html(body: str) -> list[tuple[str, str, str]]:
    out: list[tuple[str, str, str]] = []
    try:
        soup = BeautifulSoup(body, "html.parser")
    except Exception:
        return out
    for a in soup.find_all("a", href=True):
        href = str(a.get("href") or "")
        if not href.startswith("http"):
            continue
        title = _clean_text(a.get_text(" "))
        if len(title) < 8:
            continue
        parent = a.find_parent(["li", "article", "div", "section"])
        desc = _clean_text(parent.get_text(" ")) if parent else title
        out.append((href, title, desc))
    return out


def _candidate_urls_from_markdown(md: str) -> list[str]:
    urls: list[str] = []
    for m in URL_RE.finditer(md or ""):
        u = m.group(0).rstrip(".,);")
        if u.lower().endswith(".pdf"):
            continue
        if u not in urls:
            urls.append(u)
    return urls


async def fetch(http_client) -> list[dict[str, object]]:
    seed_urls = [
        "http://www.flinders.edu.au/scholarships/australian-government-research-training-program-scholarship-international",
        "https://uts.edu.au/scholarship/international-research-training-program-scholarship-irtp",
        "https://research.csu.edu.au/graduate-research/scholarships/australian-government-research-training-program-agrtp-scholarships",
        "https://researchdegrees.uwa.edu.au/scholarships/1x871w/fully-funded-phd-scholarships-in-computer-vision-and-deep-learning-domestic-international-students",
        "https://study.anu.edu.au/scholarships/find-scholarship/australian-government-research-training-program-agrtp-stipend",
    ]

    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; DeltaArgusFetcher/1.0)",
        "Accept": "text/html,application/xhtml+xml,application/json,application/xml;q=0.9,*/*;q=0.8",
    }

    records: list[dict[str, object]] = []
    seen_urls: set[str] = set()
    discovered: list[str] = []

    def _add(rec: dict[str, object] | None) -> None:
        if not rec:
            return
        u = str(rec.get("url") or "")
        if not u or u in seen_urls:
            return
        seen_urls.add(u)
        records.append(rec)

    for url in seed_urls:
        md = ""
        try:
            md, _tier = await http_client.scrape_markdown(url)
        except Exception:
            md = ""
        if not md or _is_dead(md):
            continue
        title = _title_from_markdown(md, url)
        rec = _build_record(url, title, md)
        _add(rec)
        for u in _candidate_urls_from_markdown(md):
            if u not in discovered and u not in seen_urls:
                discovered.append(u)

    if len(records) < 4:
        for url in discovered[:12]:
            if len(records) >= 8:
                break
            if url in seen_urls:
                continue
            md = ""
            try:
                md, _tier = await http_client.scrape_markdown(url)
            except Exception:
                md = ""
            if not md or _is_dead(md):
                continue
            title = _title_from_markdown(md, url)
            rec = _build_record(url, title, md)
            _add(rec)

    if len(records) < 4:
        for url in seed_urls:
            if url in seen_urls:
                continue
            body = ""
            try:
                resp = await http_client.get(url, headers=headers)
                body = resp.text()
            except Exception:
                body = ""
            if not body or _is_dead(body):
                continue
            items = _parse_json_feed(body)
            if not items:
                items = _parse_rss(body)
            if not items:
                items = _parse_html(body)
            for item_url, item_title, item_desc in items[:10]:
                if len(records) >= 8:
                    break
                rec = _build_record(item_url, item_title, item_desc)
                _add(rec)

    return records
