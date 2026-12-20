from __future__ import annotations

import json
import re
from datetime import date
from typing import Any
from urllib.parse import urljoin

API_URL = "https://dataportal.arc.gov.au/RGS/API/grants"
BASE = "https://dataportal.arc.gov.au"
HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "User-Agent": "DeltaArgus-TopicEngineer/1.0 (+https://dataportal.arc.gov.au)",
}

GO8 = {
    "university of melbourne",
    "australian national university",
    "the australian national university",
    "university of sydney",
    "the university of sydney",
    "university of queensland",
    "the university of queensland",
    "university of western australia",
    "the university of western australia",
    "university of adelaide",
    "the university of adelaide",
    "monash university",
    "university of new south wales",
    "the university of new south wales",
    "unsw sydney",
}

REGIONAL_HINTS = (
    "regional",
    "rural",
    "charles darwin",
    "james cook",
    "southern queensland",
    "new england",
    "sunshine coast",
    "central queensland",
    "federation",
    "tasmania",
    "wollongong",
    "western sydney",
    "deakin",
    "griffith",
    "flinders",
    "la trobe",
    "macquarie",
    "curtin",
    "murdoch",
    "swinburne",
    "rmit",
    "university of canberra",
    "university of newcastle",
    "university of technology sydney",
    "queensland university of technology",
    "victoria university",
    "edith cowan",
    "james cook university",
)

SCHEME_CODES = ("DP", "LP", "DE", "FL", "IC", "IH", "FT", "LE", "CE", "SR", "AP", "AR", "GA")


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        out: list[str] = []
        for item in value:
            if isinstance(item, dict):
                for key in ("name", "title", "value", "code", "label"):
                    if item.get(key):
                        out.append(_clean_text(item[key]))
                        break
            else:
                cleaned = _clean_text(item)
                if cleaned:
                    out.append(cleaned)
        return out
    if isinstance(value, str):
        parts = re.split(r"\s*;\s*|\s*\|\s*", value)
        return [_clean_text(p) for p in parts if _clean_text(p)]
    cleaned = _clean_text(value)
    return [cleaned] if cleaned else []


def _extract_scheme_code(attrs: dict[str, Any], grant_id: str) -> str:
    info = attrs.get("scheme-information")
    if isinstance(info, dict):
        for key in ("scheme-code", "scheme_code", "code"):
            val = _clean_text(info.get(key))
            if val:
                return val.upper()
    for key in ("scheme-code", "scheme_code", "schemeCode"):
        val = _clean_text(attrs.get(key))
        if val:
            return val.upper()
    scheme_name = _clean_text(attrs.get("scheme-name") or attrs.get("scheme_name"))
    if scheme_name:
        low = scheme_name.lower()
        if "discovery early career" in low:
            return "DE"
        if "discovery" in low:
            return "DP"
        if "linkage infrastructure" in low:
            return "LE"
        if "linkage" in low:
            return "LP"
        if "laureate" in low:
            return "FL"
        if "training centre" in low:
            return "IC"
        if "research hub" in low:
            return "IH"
    match = re.match(r"^([A-Z]{2})", grant_id or "")
    if match:
        return match.group(1)
    return ""


def _extract_for_codes(attrs: dict[str, Any]) -> list[str]:
    codes: list[str] = []
    primary = _clean_text(attrs.get("primary-field-of-research") or attrs.get("primary_field_of_research"))
    if primary:
        m = re.match(r"^(\d{4})", primary)
        if m:
            codes.append(m.group(1))
    for key in ("field-of-research", "field_of_research", "fields-of-research", "for-codes", "for_codes"):
        for item in _as_list(attrs.get(key)):
            m = re.match(r"^(\d{4})", item)
            if m and m.group(1) not in codes:
                codes.append(m.group(1))
    return codes


def _extract_year(attrs: dict[str, Any]) -> int:
    for key in ("funding-commencement-year", "funding_commencement_year", "commencement-year", "year"):
        val = attrs.get(key)
        if val is not None:
            m = re.search(r"(19|20)\d{2}", str(val))
            if m:
                return int(m.group(0))
    for key in ("anticipated-end-date", "start-date", "commencement-date"):
        val = _clean_text(attrs.get(key))
        m = re.search(r"(19|20)\d{2}", val)
        if m:
            return int(m.group(0))
    return date.today().year


def _extract_amount(attrs: dict[str, Any]) -> float | None:
    for key in ("grant-value", "grant_value", "funding-amount", "amount", "total-funding"):
        val = attrs.get(key)
        if val is None:
            continue
        if isinstance(val, (int, float)):
            return float(val)
        cleaned = re.sub(r"[^0-9.\-]", "", str(val))
        if cleaned:
            try:
                return float(cleaned)
            except ValueError:
                continue
    return None


def _is_go8(institution: str) -> bool:
    low = institution.lower().strip()
    if not low:
        return False
    return any(low == g or low.startswith(g + " ") or g in low for g in GO8)


def _is_regional(institution: str) -> bool:
    low = institution.lower().strip()
    if not low:
        return False
    return any(hint in low for hint in REGIONAL_HINTS)


def _build_record(item: dict[str, Any]) -> dict[str, object] | None:
    if not isinstance(item, dict):
        return None
    attrs = item.get("attributes")
    if not isinstance(attrs, dict):
        attrs = item

    grant_id = _clean_text(attrs.get("code") or item.get("id") or attrs.get("grant-id"))
    if not grant_id:
        return None

    scheme_code = _extract_scheme_code(attrs, grant_id)
    grantee = _clean_text(attrs.get("grantee") or attrs.get("grantee-institution") or attrs.get("institution"))
    title = _clean_text(attrs.get("grant-title") or attrs.get("title") or attrs.get("project-title"))
    summary = _clean_text(attrs.get("grant-summary") or attrs.get("summary") or attrs.get("description"))
    if not summary:
        summary = title
    if not title:
        title = summary
    if not grantee or not title or not summary:
        return None

    investigators = _as_list(attrs.get("investigators"))
    if not investigators:
        lead = _clean_text(attrs.get("lead-investigator") or attrs.get("lead_investigator"))
        if lead:
            investigators = [lead]

    for_codes = _extract_for_codes(attrs)
    year = _extract_year(attrs)
    amount = _extract_amount(attrs)

    links = item.get("links")
    url = ""
    if isinstance(links, dict):
        url = _clean_text(links.get("self"))
    if not url:
        url = f"{BASE}/RGS/API/grants/{grant_id}"
    if url.startswith("http://"):
        url = "https://" + url[len("http://"):]
    if not url.startswith("https://"):
        url = urljoin(BASE + "/", url)

    record: dict[str, object] = {
        "grant_id": grant_id,
        "scheme_code": scheme_code,
        "grantee_institution": grantee,
        "investigators": investigators,
        "field_of_research_codes": for_codes,
        "funding_commencement_year": year,
        "project_title": title,
        "url": url,
        "summary": summary,
        "is_go8_institution": _is_go8(grantee),
        "is_regional_institution": _is_regional(grantee),
    }
    if amount is not None:
        record["funding_amount_aud"] = amount
    return record


def _parse_payload(body: str) -> list[dict[str, object]]:
    if not body or not body.strip():
        return []
    try:
        payload = json.loads(body)
    except Exception:
        return []

    items: list[Any] = []
    if isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, list):
            items = data
        elif isinstance(data, dict):
            items = [data]
        elif isinstance(payload.get("grants"), list):
            items = payload["grants"]
    elif isinstance(payload, list):
        items = payload

    records: list[dict[str, object]] = []
    seen: set[str] = set()
    for item in items:
        rec = _build_record(item)
        if rec is None:
            continue
        gid = str(rec["grant_id"])
        if gid in seen:
            continue
        seen.add(gid)
        records.append(rec)
    return records


async def fetch(http_client) -> list[dict[str, object]]:
    urls = [
        API_URL,
        API_URL + "?page%5Bnumber%5D=1&page%5Bsize%5D=50",
        API_URL + "?page%5Bnumber%5D=2&page%5Bsize%5D=50",
    ]

    all_records: list[dict[str, object]] = []
    seen_ids: set[str] = set()

    for url in urls:
        try:
            resp = await http_client.get(url, headers=HEADERS)
            body = resp.text()
        except Exception:
            continue
        if not body or not body.strip():
            continue
        records = _parse_payload(body)
        for rec in records:
            gid = str(rec.get("grant_id", ""))
            if not gid or gid in seen_ids:
                continue
            seen_ids.add(gid)
            all_records.append(rec)
        if len(all_records) >= 20:
            break

    return all_records
