from __future__ import annotations

import json
import re
from typing import Any

API_URL = (
    "https://clinicaltrials.gov/api/v2/studies"
    "?query.cond=lung+nodule"
    "&query.term=artificial+intelligence+OR+deep+learning"
    "&query.locn=United+States"
    "&pageSize=50"
)

ALLOWED_STATUSES = {
    "RECRUITING",
    "NOT_YET_RECRUITING",
    "ACTIVE_NOT_RECRUITING",
    "ENROLLING_BY_INVITATION",
}

US_STATE_CODES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA", "HI", "ID",
    "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS",
    "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK",
    "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV",
    "WI", "WY", "DC", "PR", "GU", "VI", "AS", "MP",
}

US_STATE_NAMES = {
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
    "connecticut", "delaware", "florida", "georgia", "hawaii", "idaho",
    "illinois", "indiana", "iowa", "kansas", "kentucky", "louisiana",
    "maine", "maryland", "massachusetts", "michigan", "minnesota",
    "mississippi", "missouri", "montana", "nebraska", "nevada",
    "new hampshire", "new jersey", "new mexico", "new york",
    "north carolina", "north dakota", "ohio", "oklahoma", "oregon",
    "pennsylvania", "rhode island", "south carolina", "south dakota",
    "tennessee", "texas", "utah", "vermont", "virginia", "washington",
    "west virginia", "wisconsin", "wyoming", "district of columbia",
    "puerto rico",
}

VENDOR_PATTERNS = [
    ("Optellum", r"\boptellum\b"),
    ("Aidence", r"\baidence\b"),
    ("Qure.ai", r"\bqure\.?ai\b"),
    ("Lunit", r"\blunit\b"),
    ("Riverain", r"\briverain\b"),
    ("Siemens Healthineers", r"\bsiemens\b"),
    ("GE HealthCare", r"\bge\s*healthcare\b|\bge\s*medical\b"),
    ("Philips", r"\bphilips\b"),
    ("Canon Medical", r"\bcanon\s*medical\b"),
    ("Nuance", r"\bnuance\b"),
    ("Arterys", r"\barterys\b"),
    ("iCAD", r"\bicad\b"),
    ("Median Technologies", r"\bmedian\s*technologies\b"),
    ("Coreline", r"\bcoreline\b"),
    ("Infervision", r"\binfervision\b"),
    ("Vuno", r"\bvuno\b"),
    ("Annalise.ai", r"\bannalise\.?ai\b"),
    ("Cleerly", r"\bcleerly\b"),
    ("Zebra Medical", r"\bzebra\s*medical\b"),
    ("Blackford", r"\bblackford\b"),
]

NAV_LINK_RE = re.compile(r"\[[^\]]*\]\([^)]*\)")
WS_RE = re.compile(r"\s+")


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple, set)):
        return ""
    text = str(value)
    text = NAV_LINK_RE.sub(" ", text)
    text = text.replace("**", " ").replace("__", " ")
    text = WS_RE.sub(" ", text).strip()
    return text


def _is_us_location(loc: dict[str, Any]) -> bool:
    if not isinstance(loc, dict):
        return False
    country = _clean_text(loc.get("country")).lower()
    if country:
        return country in {"united states", "usa", "us", "u.s.", "u.s.a."}
    state = _clean_text(loc.get("state")).upper()
    if state in US_STATE_CODES:
        return True
    state_name = _clean_text(loc.get("state")).lower()
    return state_name in US_STATE_NAMES


def _format_location(loc: dict[str, Any]) -> str:
    facility = _clean_text(loc.get("facility"))
    city = _clean_text(loc.get("city"))
    state = _clean_text(loc.get("state"))
    parts = [p for p in (facility, city, state) if p]
    return ", ".join(parts)


def _extract_us_site(locations: Any) -> str:
    if not isinstance(locations, list):
        return ""
    for loc in locations:
        if isinstance(loc, dict) and _is_us_location(loc):
            formatted = _format_location(loc)
            if formatted:
                return formatted
    return ""


def _extract_pi(protocol: dict[str, Any]) -> str:
    officials = protocol.get("overallOfficials")
    if isinstance(officials, list):
        for official in officials:
            if isinstance(official, dict):
                name = _clean_text(official.get("name"))
                if name:
                    return name
    contacts = protocol.get("centralContacts")
    if isinstance(contacts, list):
        for contact in contacts:
            if isinstance(contact, dict):
                name = _clean_text(contact.get("name"))
                if name:
                    return name
    return ""


def _extract_vendor(text: str) -> str:
    lowered = text.lower()
    for vendor, pattern in VENDOR_PATTERNS:
        if re.search(pattern, lowered):
            return vendor
    return ""


def _build_summary(protocol: dict[str, Any], site_name: str, status: str) -> str:
    description = protocol.get("descriptionModule")
    brief = ""
    if isinstance(description, dict):
        brief = _clean_text(description.get("briefSummary"))
    conditions_mod = protocol.get("conditionsModule")
    conditions = ""
    if isinstance(conditions_mod, dict):
        raw_conditions = conditions_mod.get("conditions")
        if isinstance(raw_conditions, list):
            cleaned = [_clean_text(c) for c in raw_conditions if _clean_text(c)]
            conditions = ", ".join(cleaned[:5])
    pieces = []
    if brief:
        pieces.append(brief)
    if conditions:
        pieces.append(f"Conditions: {conditions}.")
    if site_name:
        pieces.append(f"US site: {site_name}.")
    if status:
        pieces.append(f"Status: {status}.")
    summary = " ".join(pieces).strip()
    if len(summary) > 900:
        summary = summary[:897].rstrip() + "..."
    return summary


def _match_upstream_ids(
    upstream_records: list[dict[str, Any]],
    sponsor: str,
    site_name: str,
    pi: str,
    vendor: str,
) -> list[str]:
    matched: list[str] = []
    if not isinstance(upstream_records, list):
        return matched
    sponsor_l = sponsor.lower()
    site_l = site_name.lower()
    pi_l = pi.lower()
    vendor_l = vendor.lower()
    for rec in upstream_records:
        if not isinstance(rec, dict):
            continue
        rec_sponsor = _clean_text(rec.get("sponsor")).lower()
        rec_site = _clean_text(rec.get("site_name")).lower()
        rec_pi = _clean_text(rec.get("principal_investigator")).lower()
        rec_vendor = _clean_text(rec.get("device_vendor")).lower()
        hit = False
        if sponsor_l and rec_sponsor and (sponsor_l in rec_sponsor or rec_sponsor in sponsor_l):
            hit = True
        if site_l and rec_site and (site_l in rec_site or rec_site in site_l):
            hit = True
        if pi_l and rec_pi and (pi_l in rec_pi or rec_pi in pi_l):
            hit = True
        if vendor_l and rec_vendor and (vendor_l in rec_vendor or rec_vendor in vendor_l):
            hit = True
        if hit:
            for key in ("nct_or_grant_id", "id", "record_id", "url"):
                val = _clean_text(rec.get(key))
                if val and val not in matched:
                    matched.append(val)
                    break
    return matched


def _parse_studies(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, dict):
        studies = payload.get("studies")
        if isinstance(studies, list):
            return [s for s in studies if isinstance(s, dict)]
    if isinstance(payload, list):
        return [s for s in payload if isinstance(s, dict)]
    return []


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

    upstream_records = getattr(http_client, "upstream_records", []) or []
    results: list[dict[str, object]] = []

    for study in studies:
        protocol = study.get("protocolSection")
        if not isinstance(protocol, dict):
            continue

        ident = protocol.get("identificationModule")
        status_mod = protocol.get("statusModule")
        sponsor_mod = protocol.get("sponsorCollaboratorsModule")
        contacts_mod = protocol.get("contactsLocationsModule")

        if not isinstance(ident, dict) or not isinstance(status_mod, dict):
            continue

        nct_id = _clean_text(ident.get("nctId"))
        if not nct_id:
            continue

        overall_status = _clean_text(status_mod.get("overallStatus")).upper()
        if overall_status not in ALLOWED_STATUSES:
            continue

        locations = contacts_mod.get("locations") if isinstance(contacts_mod, dict) else None
        site_name = _extract_us_site(locations)
        if not site_name:
            continue

        lead_sponsor = sponsor_mod.get("leadSponsor") if isinstance(sponsor_mod, dict) else None
        sponsor_name = ""
        funding_source = ""
        if isinstance(lead_sponsor, dict):
            sponsor_name = _clean_text(lead_sponsor.get("name"))
            funding_source = _clean_text(lead_sponsor.get("class"))
        if not sponsor_name:
            sponsor_name = _clean_text(ident.get("organization"))
        if not sponsor_name:
            continue

        title = _clean_text(ident.get("briefTitle")) or _clean_text(ident.get("officialTitle"))
        if not title:
            continue

        pi = _extract_pi(protocol)
        summary = _build_summary(protocol, site_name, overall_status)
        if not summary:
            summary = f"{title} — US site: {site_name}. Status: {overall_status}."

        vendor = _extract_vendor(f"{title} {summary}")

        record: dict[str, object] = {
            "title": title,
            "url": f"https://clinicaltrials.gov/study/{nct_id}",
            "summary": summary,
            "nct_or_grant_id": nct_id,
            "sponsor": sponsor_name,
            "site_name": site_name,
            "recruitment_status": overall_status,
        }
        if pi:
            record["principal_investigator"] = pi
        if vendor:
            record["device_vendor_used"] = vendor
        if funding_source:
            record["funding_source"] = funding_source

        matched_ids = _match_upstream_ids(
            upstream_records, sponsor_name, site_name, pi, vendor
        )
        if matched_ids:
            record["upstream_grant_ids"] = matched_ids

        results.append(record)

    return results
