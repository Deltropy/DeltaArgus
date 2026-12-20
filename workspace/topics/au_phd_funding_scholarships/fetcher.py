from __future__ import annotations

import datetime
import json
import re
from typing import Any
from urllib.parse import urlparse

import feedparser
from bs4 import BeautifulSoup

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SEED_URL = (
    "http://www.flinders.edu.au/scholarships/"
    "australian-government-research-training-program-scholarship-international"
)

CANDIDATE_URLS = [
    "http://www.flinders.edu.au/scholarships/australian-government-research-training-program-scholarship-international",
    "https://uts.edu.au/scholarship/international-research-training-program-scholarship-irtp",
    "https://research.csu.edu.au/graduate-research/scholarships/australian-government-research-training-program-agrtp-scholarships",
    "https://researchdegrees.uwa.edu.au/scholarships/1x871w/fully-funded-phd-scholarships-in-computer-vision-and-deep-learning-domestic-international-students",
    "https://study.anu.edu.au/scholarships/find-scholarship/australian-government-research-training-program-agrtp-stipend",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-AU,en;q=0.9",
}

FUNDING_TYPES = ("tuition_offset", "stipend", "combined_full_funding", "top_up")

INSTITUTION_HINTS = {
    "flinders": "Flinders University",
    "uts": "University of Technology Sydney",
    "csu": "Charles Sturt University",
    "uwa": "University of Western Australia",
    "anu": "Australian National University",
    "university of technology sydney": "University of Technology Sydney",
    "charles sturt": "Charles Sturt University",
    "western australia": "University of Western Australia",
    "australian national": "Australian National University",
}

MONTHS = {
    "jan": 1, "january": 1,
    "feb": 2, "february": 2,
    "mar": 3, "march": 3,
    "apr": 4, "april": 4,
    "may": 5,
    "jun": 6, "june": 6,
    "jul": 7, "july": 7,
    "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10,
    "nov": 11, "november": 11,
    "dec": 12, "december": 12,
}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    text = text.replace("\xa0", " ")
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _strip_markdown_links(text: str) -> str:
    """Remove markdown links like [Overview](https://...) keeping label text."""
    if not text:
        return ""
    # [label](url "title") -> label
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    # remove leftover markdown emphasis / heading markers
    text = re.sub(r"[#*_`>]+", " ", text)
    # remove stray icon glyphs / private-use chars
    text = re.sub(r"[\ue000-\uf8ff]", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _is_valid_url(url: str) -> bool:
    if not url or not isinstance(url, str):
        return False
    try:
        parsed = urlparse(url)
    except Exception:
        return False
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def _normalize_url(url: str) -> str:
    url = _clean_text(url)
    if url.startswith("//"):
        url = "https:" + url
    if url.startswith("http://"):
        url = "https://" + url[len("http://"):]
    return url


def _parse_date(value: str) -> str | None:
    """Return ISO date YYYY-MM-DD or None."""
    if not value:
        return None
    text = _clean_text(value)

    # ISO already
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", text)
    if m:
        try:
            d = datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            return d.isoformat()
        except ValueError:
            pass

    # DD-MM-YYYY or DD/MM/YYYY
    m = re.search(r"\b(\d{1,2})[-/](\d{1,2})[-/](\d{4})\b", text)
    if m:
        day, month, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            d = datetime.date(year, month, day)
            return d.isoformat()
        except ValueError:
            pass

    # DD Month YYYY  /  Month DD, YYYY
    m = re.search(
        r"\b(\d{1,2})\s+([A-Za-z]{3,9})\.?,?\s+(\d{4})\b", text
    )
    if m:
        day = int(m.group(1))
        mon = MONTHS.get(m.group(2).lower())
        year = int(m.group(3))
        if mon:
            try:
                return datetime.date(year, mon, day).isoformat()
            except ValueError:
                pass

    m = re.search(
        r"\b([A-Za-z]{3,9})\.?\s+(\d{1,2}),?\s+(\d{4})\b", text
    )
    if m:
        mon = MONTHS.get(m.group(1).lower())
        day = int(m.group(2))
        year = int(m.group(3))
        if mon:
            try:
                return datetime.date(year, mon, day).isoformat()
            except ValueError:
                pass

    return None


def _extract_amount(text: str) -> float | None:
    if not text:
        return None
    # $36,061.00 pa  /  $36,061 (2026 rate)
    m = re.search(r"\$\s?([0-9]{1,3}(?:,[0-9]{3})+|[0-9]{4,6})(?:\.\d+)?", text)
    if not m:
        return None
    try:
        amount = float(m.group(1).replace(",", ""))
    except ValueError:
        return None
    if 5000 <= amount <= 200000:
        return amount
    return None


def _infer_institution(url: str, text: str) -> str:
    haystack = (url + " " + text).lower()
    for key, name in INSTITUTION_HINTS.items():
        if key in haystack:
            return name
    # fallback: derive from hostname
    try:
        host = urlparse(url).netloc.lower()
    except Exception:
        host = ""
    host = re.sub(r"^www\.", "", host)
    parts = [p for p in host.split(".") if p and p not in ("edu", "au", "com", "org", "net")]
    if parts:
        return parts[0].replace("-", " ").title()
    return ""


def _infer_funding_type(text: str) -> str:
    low = text.lower()
    has_stipend = bool(re.search(r"stipend|living allowance|living stipend", low))
    has_tuition = bool(
        re.search(r"tuition fee|fee offset|fee-offset|tuition offset|rtp place|fee waiver", low)
    )
    if has_stipend and has_tuition:
        return "combined_full_funding"
    if has_tuition and not has_stipend:
        return "tuition_offset"
    if has_stipend and not has_tuition:
        return "stipend"
    if re.search(r"top[- ]?up|topup", low):
        return "top_up"
    # default: most PhD scholarships described as full funding
    if re.search(r"scholarship|funding|fully funded", low):
        return "combined_full_funding"
    return "stipend"


def _infer_international(text: str) -> bool:
    low = text.lower()
    if re.search(r"international students?|overseas students?|international applicants?", low):
        return True
    if re.search(r"domestic students? only|australian citizens? only|permanent residents? only", low):
        return False
    if re.search(r"domestic and international|both domestic and international", low):
        return True
    return True


def _infer_tuition_covered(text: str, funding_type: str) -> bool:
    low = text.lower()
    if re.search(r"tuition fee offset|fee offset|tuition fees? (are )?covered|rtp place|fee waiver", low):
        return True
    if funding_type in ("combined_full_funding", "tuition_offset"):
        return True
    return False


def _infer_rolling(text: str) -> bool:
    low = text.lower()
    if re.search(r"rolling|ongoing|open year[- ]round|anytime|any time|continuous", low):
        return True
    return False


def _extract_contact(text: str) -> str:
    # email
    m = re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", text)
    if m:
        return m.group(0)
    # supervisor / contact phrase
    m = re.search(
        r"(?:contact|supervisor|enquir(?:y|ies)|coordinator)[:\s]+([A-Z][A-Za-z .'-]{2,60})",
        text,
    )
    if m:
        return _clean_text(m.group(1))
    return ""


def _extract_deadline(text: str) -> str | None:
    patterns = [
        r"(?:closing date|application deadline|deadline|closes|close date)[:\s]*([^\n|]{4,40})",
        r"(?:applications? close)[:\s]*([^\n|]{4,40})",
    ]
    for pat in patterns:
        m = re.search(pat, text, flags=re.IGNORECASE)
        if m:
            iso = _parse_date(m.group(1))
            if iso:
                return iso
    # fallback: any date in text
    return _parse_date(text)


def _extract_title(md: str, fallback: str) -> str:
    for line in md.splitlines():
        line = line.strip()
        if line.startswith("#"):
            title = _strip_markdown_links(line.lstrip("#").strip())
            if title:
                return title
    # bold title field
    m = re.search(r"\*\*Title\*\*\s*\n+\s*([^\n]+)", md)
    if m:
        return _strip_markdown_links(m.group(1))
    return fallback


def _build_summary(md: str, title: str) -> str:
    cleaned = _strip_markdown_links(md)
    # drop the title line if present
    lines = [ln.strip() for ln in cleaned.splitlines() if ln.strip()]
    body = " ".join(lines)
    if title and body.lower().startswith(title.lower()):
        body = body[len(title):].strip()
    body = re.sub(r"\s+", " ", body).strip()
    if not body:
        return ""
    return body[:600]


def _record_from_markdown(url: str, md: str) -> dict[str, object] | None:
    if not md or not md.strip():
        return None
    if not _is_valid_url(url):
        return None

    title = _extract_title(md, "")
    if not title:
        return None

    summary = _build_summary(md, title)
    if not summary:
        return None

    institution = _infer_institution(url, md)
    if not institution:
        return None

    funding_type = _infer_funding_type(md)
    if funding_type not in FUNDING_TYPES:
        funding_type = "combined_full_funding"

    stipend = _extract_amount(md)
    tuition_covered = _infer_tuition_covered(md, funding_type)
    international = _infer_international(md)
    deadline = _extract_deadline(md)
    rolling = _infer_rolling(md)
    contact = _extract_contact(md)

    record: dict[str, object] = {
        "title": title,
        "url": url,
        "institution": institution,
        "funding_type": funding_type,
        "tuition_covered": tuition_covered,
        "international_eligible": international,
        "summary": summary,
    }
    if stipend is not None:
        record["stipend_amount_aud_per_year"] = stipend
    if deadline:
        record["application_deadline"] = deadline
    if rolling:
        record["rolling_intake"] = True
    if contact:
        record["contact_or_supervisor"] = contact
    return record


def _record_from_html(url: str, html: str) -> dict[str, object] | None:
    if not html or not html.strip():
        return None
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    text = _clean_text(soup.get_text(" "))
    if not text:
        return None
    title = ""
    if soup.title and soup.title.string:
        title = _clean_text(soup.title.string)
    if not title:
        h1 = soup.find("h1")
        if h1:
            title = _clean_text(h1.get_text(" "))
    if not title:
        return None
    return _record_from_markdown(url, f"# {title}\n\n{text}")


def _record_from_feed(url: str, body: str) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    parsed = feedparser.parse(body)
    for entry in getattr(parsed, "entries", []) or []:
        link = _normalize_url(getattr(entry, "link", "") or "")
        if not _is_valid_url(link):
            continue
        title = _clean_text(getattr(entry, "title", "") or "")
        summary_raw = _clean_text(
            getattr(entry, "summary", "") or getattr(entry, "description", "") or ""
        )
        if not title or not summary_raw:
            continue
        md = f"# {title}\n\n{summary_raw}"
        rec = _record_from_markdown(link, md)
        if rec:
            records.append(rec)
    return records


# ---------------------------------------------------------------------------
# Main fetcher
# ---------------------------------------------------------------------------


async def fetch(http_client) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    seen_urls: set[str] = set()

    urls: list[str] = []
    for u in [SEED_URL] + CANDIDATE_URLS:
        nu = _normalize_url(u)
        if _is_valid_url(nu) and nu not in urls:
            urls.append(nu)

    for url in urls:
        if url in seen_urls:
            continue
        seen_urls.add(url)

        md = ""
        tier = ""
        try:
            md, tier = await http_client.scrape_markdown(url)
        except Exception:
            md = ""
            tier = ""

        if md and md.strip():
            rec = _record_from_markdown(url, md)
            if rec:
                records.append(rec)
                continue

        # Fallback: raw GET for JSON / RSS / static HTML
        body = ""
        content_type = ""
        try:
            resp = await http_client.get(url, headers=HEADERS)
            body = await resp.text()
            try:
                content_type = (resp.headers.get("content-type") or "").lower()
            except Exception:
                content_type = ""
        except Exception:
            body = ""

        if not body or not body.strip():
            continue

        stripped = body.lstrip()
        if stripped.startswith("{") or stripped.startswith("["):
            try:
                data = json.loads(body)
            except Exception:
                data = None
            if isinstance(data, dict):
                title = _clean_text(data.get("title") or data.get("name") or "")
                desc = _clean_text(
                    data.get("description") or data.get("summary") or ""
                )
                if title and desc:
                    rec = _record_from_markdown(url, f"# {title}\n\n{desc}")
                    if rec:
                        records.append(rec)
            elif isinstance(data, list):
                for item in data:
                    if not isinstance(item, dict):
                        continue
                    link = _normalize_url(item.get("url") or item.get("link") or "")
                    title = _clean_text(item.get("title") or item.get("name") or "")
                    desc = _clean_text(
                        item.get("description") or item.get("summary") or ""
                    )
                    if _is_valid_url(link) and title and desc:
                        rec = _record_from_markdown(link, f"# {title}\n\n{desc}")
                        if rec:
                            records.append(rec)
            continue

        if "xml" in content_type or stripped.startswith("<?xml") or "<rss" in stripped[:500] or "<feed" in stripped[:500]:
            records.extend(_record_from_feed(url, body))
            continue

        rec = _record_from_html(url, body)
        if rec:
            records.append(rec)

    # Deduplicate by URL, keep first
    deduped: list[dict[str, object]] = []
    seen: set[str] = set()
    for rec in records:
        u = str(rec.get("url", ""))
        if u and u not in seen:
            seen.add(u)
            deduped.append(rec)

    return deduped
