from __future__ import annotations

import json
import re
from datetime import date
from typing import Any
from urllib.parse import urlparse

API_URL = (
    "https://clinicaltrials.gov/api/v2/studies"
    "?query.cond=lung+nodule&query.term=artificial+intelligence&pageSize=25"
)
STUDY_URL = "https://clinicaltrials.gov/study/{nct}"

US_STATE_CODES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA", "HI", "ID",
    "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS",
    "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK",
    "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV",
    "WI", "WY", "DC", "PR",
}

AI_TERMS = (
    "artificial intelligence", "deep learning", "machine learning",
    "neural network", "radiomics", "ai ", " ai", "algorithm", "computer-aided",
    "computer aided", "cad", "convolutional",
)

VENDOR_PATTERNS = [
    ("Optellum", r"optellum"),
    ("Aidence", r"aidence"),
    ("Riverain Technologies", r"riverain"),
    ("Siemens Healthineers", r"siemens"),
    ("GE HealthCare", r"\bge\b|ge healthcare|ge medical"),
    ("Philips", r"philips"),
    ("Canon Medical", r"canon medical|toshiba"),
    ("Fujifilm", r"fujifilm"),
    ("Nuance", r"nuance"),
    ("iCAD", r"\bicad\b"),
    ("Median Technologies", r"median technologies"),
    ("Coreline", r"coreline"),
    ("Infervision", r"infervision"),
    ("Annalise.ai", r"annalise"),
    ("Lunit", r"lunit"),
    ("Qure.ai", r"qure"),
    ("Vuno", r"vuno"),
    ("Zebra Medical", r"zebra medical"),
    ("Arterys", r"arterys"),
    ("Subtle Medical", r"subtle medical"),
]

MD_LINK_RE = re.compile(r"\[([^\]]*)\]\([^)]*\)")
WS_RE = re.compile(r"\s+")
NCT_RE = re.compile(r"NCT\d{8}")


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    text = MD_LINK_RE.sub(r"\1", text)
    text = re.sub(r"[#*_`>]+", " ", text)
    text = WS_RE.sub(" ", text).strip()
    return text


def _truncate(text: str, limit: int = 600) -> str:
    text = _clean_text(text)
    if len(text) <= limit:
        return text
    cut = text[:limit]
    idx = cut.rfind(" ")
    if idx > limit * 0.6:
        cut = cut[:idx]
    return cut.rstrip(" ,;:") + "..."


def _iso_date(value: Any) -> str:
    if not value:
        return ""
    text = str(value).strip()
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    m = re.match(r"^(\d{4})-(\d{2})$", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-01"
    m = re.match(r"^(\d{4})$", text)
    if m:
        return f"{m.group(1)}-01-01"
    return ""


def _is_us_location(loc: dict[str, Any]) -> bool:
    country = _clean_text(loc.get("country")).lower()
    if country in ("united states", "usa", "us", "u.s.", "u.s.a."):
        return True
    state = _clean_text(loc.get("state")).upper()
    if state in US_STATE_CODES:
        return True
    return False


def _extract_locations(protocol: dict[str, Any]) -> list[dict[str, Any]]:
    contacts = protocol.get("contactsLocationsModule") or {}
    locs = contacts.get("locations") or []
    out: list[dict[str, Any]] = []
    if isinstance(locs, list):
        for loc in locs:
            if isinstance(loc, dict):
                out.append(loc)
    return out


def _pick_site(locations: list[dict[str, Any]]) -> tuple[str, str]:
    us_locs = [l for l in locations if _is_us_location(l)]
    pool = us_locs if us_locs else locations
    if not pool:
        return "", ""
    loc = pool[0]
    facility = _clean_text(loc.get("facility"))
    city = _clean_text(loc.get("city"))
    state = _clean_text(loc.get("state"))
    country = _clean_text(loc.get("country"))
    parts = [p for p in (facility, city, state, country) if p]
    site_name = facility or ", ".join(parts)
    return site_name, ", ".join(parts)


def _pick_pi(protocol: dict[str, Any], locations: list[dict[str, Any]]) -> str:
    contacts = protocol.get("contactsLocationsModule") or {}
    for key in ("centralContacts", "overallOfficials"):
        items = contacts.get(key) or []
        if isinstance(items, list):
            for item in items:
                if isinstance(item, dict):
                    name = _clean_text(item.get("name"))
                    if name:
                        return name
    for loc in locations:
        if isinstance(loc, dict):
            for contact in (loc.get("contacts") or []):
                if isinstance(contact, dict):
                    name = _clean_text(contact.get("name"))
                    if name:
                        return name
    return ""


def _pick_sponsor(protocol: dict[str, Any]) -> str:
    mod = protocol.get("sponsorCollaboratorsModule") or {}
    lead = mod.get("leadSponsor") or {}
    if isinstance(lead, dict):
        name = _clean_text(lead.get("name"))
        if name:
            return name
    ident = protocol.get("identificationModule") or {}
    return _clean_text(ident.get("organization"))


def _pick_status(protocol: dict[str, Any]) -> str:
    mod = protocol.get("statusModule") or {}
    status = _clean_text(mod.get("overallStatus"))
    return status or "Unknown"


def _pick_funding(protocol: dict[str, Any]) -> str:
    mod = protocol.get("sponsorCollaboratorsModule") or {}
    lead = mod.get("leadSponsor") or {}
    parts: list[str] = []
    if isinstance(lead, dict):
        name = _clean_text(lead.get("name"))
        if name:
            parts.append(name)
    collabs = mod.get("collaborators") or []
    if isinstance(collabs, list):
        for c in collabs:
            if isinstance(c, dict):
                name = _clean_text(c.get("name"))
                if name:
                    parts.append(name)
    return "; ".join(parts)


def _detect_vendor(text: str) -> str:
    low = text.lower()
    for vendor, pattern in VENDOR_PATTERNS:
        if re.search(pattern, low):
            return vendor
    return ""


def _is_ai_related(text: str) -> bool:
    low = text.lower()
    return any(term in low for term in AI_TERMS)


def _build_summary(protocol: dict[str, Any], site_name: str, status: str) -> str:
    desc = protocol.get("descriptionModule") or {}
    brief = _clean_text(desc.get("briefSummary"))
    detailed = _clean_text(desc.get("detailedDescription"))
    base = brief or detailed
    if not base:
        ident = protocol.get("identificationModule") or {}
        base = _clean_text(ident.get("officialTitle")) or _clean_text(ident.get("briefTitle"))
    if not base:
        return ""
    extra = []
    if site_name:
        extra.append(f"Site: {site_name}")
    if status:
        extra.append(f"Status: {status}")
    summary = base
    if extra:
        summary = f"{base} ({'; '.join(extra)})"
    return _truncate(summary, 600)


def _parse_studies(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        return []
    studies = payload.get("studies")
    if not isinstance(studies, list):
        return []
    return [s for s in studies if isinstance(s, dict)]


def _record_from_study(study: dict[str, Any]) -> dict[str, object] | None:
    protocol = study.get("protocolSection")
    if not isinstance(protocol, dict):
        return None

    ident = protocol.get("identificationModule") or {}
    nct_id = _clean_text(ident.get("nctId"))
    if not nct_id or not NCT_RE.fullmatch(nct_id):
        return None

    title = _clean_text(ident.get("briefTitle")) or _clean_text(ident.get("officialTitle"))
    if not title:
        return None

    locations = _extract_locations(protocol)
    us_locations = [l for l in locations if _is_us_location(l)]
    if locations and not us_locations:
        return None

    site_name, _site_full = _pick_site(locations)
    if not site_name:
        site_name = _clean_text(ident.get("organization")) or "Unspecified site"

    sponsor = _pick_sponsor(protocol)
    if not sponsor:
        sponsor = _clean_text(ident.get("organization"))
    if not sponsor:
        return None

    status = _pick_status(protocol)
    pi = _pick_pi(protocol, locations)
    funding = _pick_funding(protocol)

    desc = protocol.get("descriptionModule") or {}
    conditions = protocol.get("conditionsModule") or {}
    interventions_mod = protocol.get("armsInterventionsModule") or {}
    interventions = interventions_mod.get("interventions") or []
    intervention_text = " ".join(
        _clean_text(i.get("name")) + " " + _clean_text(i.get("description"))
        for i in interventions if isinstance(i, dict)
    )
    keywords = " ".join(_clean_text(k) for k in (conditions.get("keywords") or []))
    cond_text = " ".join(_clean_text(c) for c in (conditions.get("conditions") or []))
    blob = " ".join([
        title,
        _clean_text(ident.get("officialTitle")),
        _clean_text(desc.get("briefSummary")),
        _clean_text(desc.get("detailedDescription")),
        intervention_text,
        keywords,
        cond_text,
    ])

    if not _is_ai_related(blob):
        return None

    summary = _build_summary(protocol, site_name, status)
    if not summary:
        return None

    vendor = _detect_vendor(blob)

    url = STUDY_URL.format(nct=nct_id)
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.netloc:
        return None

    record: dict[str, object] = {
        "title": _truncate(title, 300),
        "url": url,
        "summary": summary,
        "nct_or_grant_id": nct_id,
        "sponsor": _truncate(sponsor, 200),
        "site_name": _truncate(site_name, 200),
        "principal_investigator": _truncate(pi, 200),
        "device_vendor_used": vendor,
        "recruitment_status": status,
        "funding_source": _truncate(funding, 200),
    }
    return record


def _attach_upstream(records: list[dict[str, object]], http_client: Any) -> None:
    upstream = getattr(http_client, "upstream_records", None)
    if not isinstance(upstream, list) or not upstream:
        return
    for rec in records:
        sponsor = str(rec.get("sponsor", "")).lower()
        site = str(rec.get("site_name", "")).lower()
        pi = str(rec.get("principal_investigator", "")).lower()
        vendor = str(rec.get("device_vendor_used", "")).lower()
        matched_ids: list[str] = []
        for up in upstream:
            if not isinstance(up, dict):
                continue
            up_sponsor = str(up.get("sponsor", "")).lower()
            up_site = str(up.get("site_name", "")).lower()
            up_pi = str(up.get("principal_investigator", "")).lower()
            up_vendor = str(up.get("device_vendor", "")).lower()
            hit = False
            if sponsor and up_sponsor and sponsor == up_sponsor:
                hit = True
            if site and up_site and site == up_site:
                hit = True
            if pi and up_pi and pi == up_pi:
                hit = True
            if vendor and up_vendor and vendor == up_vendor:
                hit = True
            if hit:
                uid = up.get("id") or up.get("record_id") or up.get("url")
                if uid:
                    matched_ids.append(str(uid))
        if matched_ids:
            rec["upstream_grant_ids"] = sorted(set(matched_ids))


async def fetch(http_client) -> list[dict[str, object]]:
    headers = {
        "Accept": "application/json",
        "User-Agent": "DeltaArgus-TopicEngineer/1.0",
    }
    try:
        resp = await http_client.get(API_URL, headers=headers)
    except Exception:
        return []

    if resp is None:
        return []

    try:
        status_code = getattr(resp, "status_code", 200)
        if status_code and int(status_code) >= 400:
            return []
    except Exception:
        pass

    try:
        body = resp.text()
    except Exception:
        return []

    if not body or not str(body).strip():
        return []

    try:
        payload = json.loads(body)
    except Exception:
        return []

    studies = _parse_studies(payload)
    if not studies:
        return []

    records: list[dict[str, object]] = []
    seen: set[str] = set()
    for study in studies:
        rec = _record_from_study(study)
        if rec is None:
            continue
        key = str(rec.get("nct_or_grant_id", ""))
        if not key or key in seen:
            continue
        seen.add(key)
        records.append(rec)

    if not records:
        return []

    _attach_upstream(records, http_client)
    return records
