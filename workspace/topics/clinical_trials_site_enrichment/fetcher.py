from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any
from urllib.parse import urlparse

API_URL = (
    "https://clinicaltrials.gov/api/v2/studies"
    "?query.cond=lung+nodule&query.term=artificial+intelligence&pageSize=25"
)
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "DeltaArgus-TopicEngineer/1.0 (clinical evidence enrichment)",
}

US_STATE_CODES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA", "HI", "ID",
    "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS",
    "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK",
    "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV",
    "WI", "WY", "DC", "PR",
}

VENDOR_PATTERNS = [
    ("Optellum", r"optellum"),
    ("Aidence", r"aidence"),
    ("Lunit", r"lunit"),
    ("Qure.ai", r"qure\.?ai"),
    ("Riverain Technologies", r"riverain"),
    ("Siemens Healthineers", r"siemens"),
    ("GE HealthCare", r"\bge\s+health"),
    ("Philips", r"philips"),
    ("Canon Medical", r"canon\s+medical"),
    ("Nuance", r"nuance"),
    ("iCAD", r"\bicad\b"),
    ("Median Technologies", r"median\s+technologies"),
    ("Coreline", r"coreline"),
    ("Infervision", r"infervision"),
    ("Vuno", r"\bvuno\b"),
    ("Zebra Medical", r"zebra\s+medical"),
    ("Annalise.ai", r"annalise"),
    ("Cleerly", r"cleerly"),
    ("Subtle Medical", r"subtle\s+medical"),
]


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, dict):
        for key in ("name", "text", "value", "title", "label", "city", "state", "country"):
            if key in value and value.get(key):
                return _clean_text(value.get(key))
        return ""
    if isinstance(value, (list, tuple)):
        parts = [_clean_text(v) for v in value]
        return "; ".join(p for p in parts if p)
    text = str(value)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _iso_date(value: Any) -> str:
    text = _clean_text(value)
    if not text:
        return ""
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    m = re.search(r"(\d{4})-(\d{2})", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-01"
    m = re.search(r"(\d{4})", text)
    if m:
        return f"{m.group(1)}-01-01"
    return ""


def _is_us_location(loc: dict[str, Any]) -> bool:
    country = _clean_text(loc.get("country")).upper()
    if country in ("UNITED STATES", "USA", "US"):
        return True
    state = _clean_text(loc.get("state")).upper()
    if state in US_STATE_CODES:
        return True
    return False


def _location_site_name(loc: dict[str, Any]) -> str:
    facility = _clean_text(loc.get("facility"))
    city = _clean_text(loc.get("city"))
    state = _clean_text(loc.get("state"))
    if facility:
        return facility
    parts = [p for p in (city, state) if p]
    return ", ".join(parts)


def _extract_pi(protocol: dict[str, Any]) -> str:
    contacts = protocol.get("contactsLocationsModule") or {}
    if isinstance(contacts, dict):
        officials = contacts.get("overallOfficials") or []
        if isinstance(officials, list):
            for off in officials:
                if isinstance(off, dict):
                    name = _clean_text(off.get("name"))
                    if name:
                        return name
        central = contacts.get("centralContacts") or []
        if isinstance(central, list):
            for c in central:
                if isinstance(c, dict):
                    name = _clean_text(c.get("name"))
                    if name:
                        return name
    sponsor_mod = protocol.get("sponsorCollaboratorsModule") or {}
    if isinstance(sponsor_mod, dict):
        rp = sponsor_mod.get("responsibleParty") or {}
        if isinstance(rp, dict):
            name = _clean_text(rp.get("investigatorFullName"))
            if name:
                return name
    return ""


def _extract_vendor(protocol: dict[str, Any]) -> str:
    arms = protocol.get("armsInterventionsModule") or {}
    texts: list[str] = []
    if isinstance(arms, dict):
        interventions = arms.get("interventions") or []
        if isinstance(interventions, list):
            for iv in interventions:
                if isinstance(iv, dict):
                    texts.append(_clean_text(iv.get("name")))
                    texts.append(_clean_text(iv.get("description")))
                    other = iv.get("otherNames")
                    if isinstance(other, list):
                        texts.extend(_clean_text(o) for o in other)
    desc = protocol.get("descriptionModule") or {}
    if isinstance(desc, dict):
        texts.append(_clean_text(desc.get("briefSummary")))
        texts.append(_clean_text(desc.get("detailedDescription")))
    blob = " ".join(t for t in texts if t).lower()
    for vendor, pattern in VENDOR_PATTERNS:
        if re.search(pattern, blob):
            return vendor
    return ""


def _extract_funding(protocol: dict[str, Any]) -> str:
    sponsor_mod = protocol.get("sponsorCollaboratorsModule") or {}
    if isinstance(sponsor_mod, dict):
        lead = sponsor_mod.get("leadSponsor") or {}
        if isinstance(lead, dict):
            name = _clean_text(lead.get("name"))
            if name:
                return name
    return ""


def _build_summary(protocol: dict[str, Any], site_name: str, status: str) -> str:
    desc = protocol.get("descriptionModule") or {}
    brief = _clean_text(desc.get("briefSummary")) if isinstance(desc, dict) else ""
    if not brief:
        brief = _clean_text(desc.get("detailedDescription")) if isinstance(desc, dict) else ""
    if not brief:
        return ""
    brief = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", brief)
    brief = re.sub(r"\s+", " ", brief).strip()
    if len(brief) > 600:
        brief = brief[:597].rstrip() + "..."
    prefix = f"{site_name} ({status}): " if site_name and status else ""
    return (prefix + brief).strip()


def _match_upstream(record: dict[str, Any], upstream: list[dict[str, Any]]) -> list[str]:
    ids: list[str] = []
    if not upstream:
        return ids
    sponsor = str(record.get("sponsor", "")).lower()
    site = str(record.get("site_name", "")).lower()
    pi = str(record.get("principal_investigator", "")).lower()
    vendor = str(record.get("device_vendor_used", "")).lower()
    for up in upstream:
        if not isinstance(up, dict):
            continue
        up_sponsor = str(up.get("sponsor", "")).lower()
        up_site = str(up.get("site_name", "")).lower()
        up_pi = str(up.get("principal_investigator", "")).lower()
        up_vendor = str(up.get("device_vendor", "")).lower()
        matched = False
        if sponsor and up_sponsor and sponsor == up_sponsor:
            matched = True
        if site and up_site and site == up_site:
            matched = True
        if pi and up_pi and pi == up_pi:
            matched = True
        if vendor and up_vendor and vendor == up_vendor:
            matched = True
        if matched:
            for key in ("id", "record_id", "upstream_id", "nct_or_grant_id", "url"):
                val = up.get(key)
                if val:
                    ids.append(str(val))
                    break
    return ids


def _parse_studies(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        return []
    studies = payload.get("studies")
    if not isinstance(studies, list):
        return []
    return [s for s in studies if isinstance(s, dict)]


def _record_from_study(study: dict[str, Any]) -> dict[str, Any] | None:
    protocol = study.get("protocolSection")
    if not isinstance(protocol, dict):
        return None

    ident = protocol.get("identificationModule") or {}
    status_mod = protocol.get("statusModule") or {}
    sponsor_mod = protocol.get("sponsorCollaboratorsModule") or {}
    contacts = protocol.get("contactsLocationsModule") or {}

    nct_id = _clean_text(ident.get("nctId")) if isinstance(ident, dict) else ""
    if not nct_id:
        return None

    title = ""
    if isinstance(ident, dict):
        title = _clean_text(ident.get("briefTitle")) or _clean_text(ident.get("officialTitle"))
    if not title:
        return None

    status = _clean_text(status_mod.get("overallStatus")) if isinstance(status_mod, dict) else ""
    if not status:
        status = "Unknown"

    sponsor = ""
    if isinstance(sponsor_mod, dict):
        lead = sponsor_mod.get("leadSponsor") or {}
        if isinstance(lead, dict):
            sponsor = _clean_text(lead.get("name"))
    if not sponsor and isinstance(ident, dict):
        sponsor = _clean_text(ident.get("organization"))
    if not sponsor:
        sponsor = "Unknown"

    locations = contacts.get("locations") if isinstance(contacts, dict) else None
    us_locations: list[dict[str, Any]] = []
    if isinstance(locations, list):
        for loc in locations:
            if isinstance(loc, dict) and _is_us_location(loc):
                us_locations.append(loc)

    if not us_locations:
        return None

    site_names: list[str] = []
    for loc in us_locations:
        name = _location_site_name(loc)
        if name and name not in site_names:
            site_names.append(name)
    site_name = "; ".join(site_names[:3]) if site_names else ""
    if not site_name:
        return None

    pi = _extract_pi(protocol)
    vendor = _extract_vendor(protocol)
    funding = _extract_funding(protocol)
    summary = _build_summary(protocol, site_name, status)
    if not summary:
        return None

    url = f"https://clinicaltrials.gov/study/{nct_id}"
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None

    record: dict[str, Any] = {
        "title": title,
        "url": url,
        "summary": summary,
        "nct_or_grant_id": nct_id,
        "sponsor": sponsor,
        "site_name": site_name,
        "recruitment_status": status,
    }
    if pi:
        record["principal_investigator"] = pi
    if vendor:
        record["device_vendor_used"] = vendor
    if funding:
        record["funding_source"] = funding

    start_date = ""
    if isinstance(status_mod, dict):
        start_struct = status_mod.get("startDateStruct") or {}
        if isinstance(start_struct, dict):
            start_date = _iso_date(start_struct.get("date"))
    if start_date:
        record["start_date"] = start_date

    return record


async def fetch(http_client) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    try:
        resp = await http_client.get(API_URL, headers=HEADERS)
    except Exception:
        return []

    if resp is None:
        return []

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

    upstream = getattr(http_client, "upstream_records", []) or []
    if not isinstance(upstream, list):
        upstream = []

    seen: set[str] = set()
    for study in studies:
        rec = _record_from_study(study)
        if not rec:
            continue
        key = str(rec.get("nct_or_grant_id", ""))
        if not key or key in seen:
            continue
        seen.add(key)
        matched = _match_upstream(rec, upstream)
        if matched:
            rec["upstream_grant_ids"] = matched
        records.append(rec)

    return records
