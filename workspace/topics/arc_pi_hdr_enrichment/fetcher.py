from __future__ import annotations

import datetime
import json
import re
from typing import Any
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

BASE = "https://www.utas.edu.au"
INSTITUTION = "University of Tasmania"

MONTHS = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11,
    "december": 12, "jan": 1, "feb": 2, "mar": 3, "apr": 4, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dec": 12,
}

# Tasmanian postcodes that are commonly treated as regional / outer-regional.
REGIONAL_POSTCODES = {
    "7000", "7001", "7004", "7005", "7007", "7008", "7009", "7010", "7011",
    "7012", "7015", "7016", "7017", "7018", "7019", "7020", "7021", "7022",
    "7023", "7024", "7025", "7026", "7027", "7028", "7029", "7030", "7050",
    "7051", "7052", "7053", "7054", "7055", "7109", "7112", "7113", "7116",
    "7117", "7120", "7139", "7140", "7150", "7151", "7152", "7153", "7154",
    "7155", "7159", "7162", "7163", "7170", "7171", "7172", "7173", "7174",
    "7175", "7176", "7177", "7178", "7179", "7180", "7182", "7183", "7184",
    "7185", "7186", "7187", "7190", "7209", "7210", "7211", "7212", "7213",
    "7214", "7215", "7216", "7250", "7252", "7253", "7254", "7255", "7256",
    "7257", "7258", "7259", "7260", "7261", "7262", "7263", "7264", "7265",
    "7267", "7268", "7270", "7275", "7276", "7277", "7290", "7291", "7292",
    "7300", "7301", "7302", "7303", "7304", "7305", "7306", "7307", "7310",
    "7315", "7316", "7320", "7321", "7322", "7325", "7330", "7331", "7466",
    "7467", "7468", "7469", "7470",
}

CAMPUS_POSTCODE = {
    "hobart": "7000",
    "sandy bay": "7005",
    "launceston": "7250",
    "newnham": "7248",
    "burnie": "7320",
    "cradle coast": "7320",
    "west park": "7320",
    "sydney": "2000",
    "melbourne": "3000",
}

STIPEND_FLOOR = 34315.0

SENSITIVE_TERMS = (
    "quantum", "hypersonic", "autonomous weapons", "biosecurity", "encryption",
    "cryptography", "advanced manufacturing", "critical technology",
)

THEORY_TERMS = (
    "formal methods", "formal verification", "theorem proving", "type theory",
    "category theory", "pure mathematics", "proof assistant", "lambda calculus",
    "model theory", "set theory", "homotopy",
)

CLOSED_TERMS = ("closed under assessment", "applications closed", "position filled")


def _clean(text: Any) -> str:
    if text is None:
        return ""
    s = str(text)
    s = re.sub(r"!\[[^\]]*\]\([^)]*\)", " ", s)
    s = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", s)
    s = re.sub(r"https?://\S+", " ", s)
    s = re.sub(r"[#*_`>|]+", " ", s)
    s = re.sub(r"\s+", " ", s)
    return s.strip(" -:\u2013\u2014")


def _parse_date(text: str) -> str:
    if not text:
        return ""
    s = _clean(text)
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", s)
    if m:
        try:
            return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat()
        except ValueError:
            return ""
    m = re.search(r"(\d{1,2})\s+([A-Za-z]+)\.?,?\s+(\d{4})", s)
    if m:
        mon = MONTHS.get(m.group(2).lower())
        if mon:
            try:
                return datetime.date(int(m.group(3)), mon, int(m.group(1))).isoformat()
            except ValueError:
                return ""
    m = re.search(r"([A-Za-z]+)\s+(\d{1,2}),?\s+(\d{4})", s)
    if m:
        mon = MONTHS.get(m.group(1).lower())
        if mon:
            try:
                return datetime.date(int(m.group(3)), mon, int(m.group(2))).isoformat()
            except ValueError:
                return ""
    return ""


def _parse_stipend(text: str) -> float:
    if not text:
        return 0.0
    s = _clean(text).replace(",", "")
    m = re.search(r"\$\s*(\d{4,6}(?:\.\d+)?)\s*(?:pa|p\.a\.|per annum|/\s*yr|a year)?", s, re.I)
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            return 0.0
    m = re.search(r"(\d{4,6}(?:\.\d+)?)\s*(?:pa|per annum)", s, re.I)
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            return 0.0
    return 0.0


def _field(md: str, label: str) -> str:
    pat = re.compile(
        r"#{2,4}\s*" + re.escape(label) + r"\s*\n+(.+?)(?=\n\s*#{1,4}\s|\Z)",
        re.I | re.S,
    )
    m = pat.search(md)
    if not m:
        return ""
    return _clean(m.group(1))


def _section(md: str, label: str) -> str:
    pat = re.compile(
        r"#{1,4}\s*" + re.escape(label) + r"\s*\n+(.+?)(?=\n\s*#{1,4}\s|\Z)",
        re.I | re.S,
    )
    m = pat.search(md)
    if not m:
        return ""
    return _clean(m.group(1))


def _title(md: str) -> str:
    m = re.search(r"^\s*#\s+(.+?)\s*$", md, re.M)
    if m:
        t = _clean(m.group(1))
        if t:
            return t
    return ""


def _supervisor(md: str) -> str:
    raw = _field(md, "Primary supervisor")
    if not raw:
        raw = _section(md, "Primary supervisor")
    if not raw:
        return ""
    raw = re.sub(r"^Meet\s+", "", raw, flags=re.I)
    raw = re.sub(r"^(Doctor|Dr\.?|Professor|Prof\.?|Associate Professor|A/Prof\.?)\s+", "", raw, flags=re.I)
    return _clean(raw)


def _location(md: str) -> str:
    loc = _field(md, "Location")
    if not loc:
        loc = _field(md, "Campus")
    return _clean(loc)


def _postcode(location: str, md: str) -> str:
    m = re.search(r"\b(\d{4})\b", location or "")
    if m:
        return m.group(1)
    m = re.search(r"\b(\d{4})\b", md or "")
    if m:
        return m.group(1)
    low = (location or "").lower()
    for key, pc in CAMPUS_POSTCODE.items():
        if key in low:
            return pc
    return ""


def _student_type(md: str) -> str:
    st = _field(md, "Student type")
    if not st:
        st = _section(md, "Student type")
    low = st.lower()
    if "domestic" in low and "international" in low:
        return "Domestic and International"
    if "international" in low:
        return "International"
    if "domestic" in low:
        return "Domestic"
    elig = _section(md, "Eligibility").lower()
    if "international" in elig and "domestic" in elig:
        return "Domestic and International"
    if "international" in elig:
        return "International"
    if "domestic" in elig:
        return "Domestic"
    return ""


def _summary(md: str, title: str) -> str:
    about = _section(md, "About the research project")
    if not about:
        about = _section(md, "Project description")
    if not about:
        about = _section(md, "Overview")
    if not about:
        return ""
    about = _clean(about)
    if len(about) > 600:
        cut = about[:600]
        idx = cut.rfind(". ")
        about = cut[: idx + 1] if idx > 200 else cut.rstrip() + "..."
    return about


def _is_regional(postcode: str, location: str) -> bool:
    if postcode and postcode in REGIONAL_POSTCODES:
        return True
    low = (location or "").lower()
    return any(k in low for k in ("hobart", "launceston", "burnie", "cradle coast", "tasmania"))


def _upstream_ids(http_client: Any, institution: str, supervisor: str) -> list[str]:
    records = getattr(http_client, "upstream_records", None) or []
    ids: list[str] = []
    inst_low = (institution or "").lower()
    sup_low = (supervisor or "").lower()
    for rec in records:
        if not isinstance(rec, dict):
            continue
        grantee = str(rec.get("grantee_institution", "") or "").lower()
        invs = rec.get("investigators", "")
        if isinstance(invs, list):
            invs_low = " ".join(str(x) for x in invs).lower()
        else:
            invs_low = str(invs or "").lower()
        match = False
        if inst_low and grantee and (inst_low in grantee or grantee in inst_low):
            match = True
        if sup_low and invs_low and sup_low in invs_low:
            match = True
        if match:
            gid = rec.get("grant_id") or rec.get("id") or rec.get("arc_id")
            if gid:
                ids.append(str(gid))
    return ids


def _build_record(url: str, md: str, http_client: Any) -> dict[str, object] | None:
    if not md or not md.strip():
        return None

    title = _title(md)
    if not title:
        return None

    closing_raw = _field(md, "Closing date")
    closing = _parse_date(closing_raw)
    if not closing:
        return None

    try:
        closing_dt = datetime.date.fromisoformat(closing)
    except ValueError:
        return None
    if closing_dt < datetime.date.today():
        return None

    low_md = md.lower()
    if any(t in low_md for t in CLOSED_TERMS):
        return None

    student_type = _student_type(md)
    if not student_type:
        return None
    if student_type.strip().lower() == "domestic":
        return None

    stipend = _parse_stipend(_field(md, "Scholarship"))
    if stipend <= 0:
        stipend = _parse_stipend(_section(md, "Funding"))
    if stipend < STIPEND_FLOOR:
        return None

    location = _location(md)
    postcode = _postcode(location, md)
    if not postcode:
        return None

    regional = _is_regional(postcode, location)

    supervisor = _supervisor(md)
    if not supervisor:
        return None

    summary = _summary(md, title)
    if not summary:
        return None

    if any(t in low_md for t in THEORY_TERMS):
        return None

    if any(t in low_md for t in SENSITIVE_TERMS) and "international" not in low_md:
        return None

    closely_related = bool(
        re.search(r"\b(computer science|ict|software|machine learning|artificial intelligence|data science|information technology)\b", low_md)
    )

    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None

    record: dict[str, object] = {
        "project_title": title,
        "institution": INSTITUTION,
        "primary_supervisor": supervisor,
        "campus_location": location or "Hobart",
        "campus_postcode": postcode,
        "is_designated_regional": bool(regional),
        "student_type": student_type,
        "scholarship_stipend_aud_pa": float(stipend),
        "closing_date": closing,
        "topic_closely_related_to_2613": bool(closely_related),
        "url": url,
        "summary": summary,
    }

    upstream = _upstream_ids(http_client, INSTITUTION, supervisor)
    if upstream:
        record["upstream_grant_ids"] = upstream

    return record


async def fetch(http_client) -> list[dict[str, object]]:
    urls: list[str] = []
    candidates = getattr(http_client, "candidate_urls", None)
    if candidates:
        for u in candidates:
            if isinstance(u, str) and u.startswith("http"):
                urls.append(u)
    if not urls:
        urls = [
            "https://www.utas.edu.au/research/degrees/available-projects?id=12201",
            "https://www.utas.edu.au/research/degrees/available-projects?id=12103",
            "https://www.utas.edu.au/research/degrees/available-projects?id=12427",
            "https://www.utas.edu.au/research/degrees/available-projects?id=12287",
        ]

    results: list[dict[str, object]] = []
    seen: set[str] = set()

    for url in urls:
        if url in seen:
            continue
        seen.add(url)
        md = ""
        try:
            md, _tier = await http_client.scrape_markdown(url)
        except Exception:
            md = ""
        if not md or not md.strip():
            try:
                resp = await http_client.get(url, headers={"User-Agent": "Mozilla/5.0"})
                body = resp.text()
                if body and body.strip():
                    soup = BeautifulSoup(body, "html.parser")
                    md = soup.get_text("\n")
            except Exception:
                md = ""
        if not md or not md.strip():
            continue
        rec = _build_record(url, md, http_client)
        if rec is not None:
            results.append(rec)

    return results
