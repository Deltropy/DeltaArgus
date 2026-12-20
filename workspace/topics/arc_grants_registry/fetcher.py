from __future__ import annotations

import json
import re
from typing import Any

API_BASE = "https://dataportal.arc.gov.au/RGS/API/grants"
FOR_CODES = ("4602", "4605", "4608", "4611")
ALLOWED_SCHEMES = {"DP", "LP", "DE", "FL", "IC", "IH"}
GO8 = {
    "the university of melbourne",
    "university of melbourne",
    "australian national university",
    "the australian national university",
    "university of sydney",
    "the university of sydney",
    "university of new south wales",
    "the university of new south wales",
    "unsw sydney",
    "university of queensland",
    "the university of queensland",
    "monash university",
    "university of western australia",
    "the university of western australia",
    "university of adelaide",
    "the university of adelaide",
}
REGIONAL = {
    "australian national university",
    "the australian national university",
    "university of canberra",
    "university of western australia",
    "the university of western australia",
    "curtin university",
    "deakin university",
    "griffith university",
    "university of tasmania",
    "the university of tasmania",
    "university of wollongong",
    "flinders university",
    "charles darwin university",
    "university of newcastle",
    "the university of newcastle",
    "james cook university",
    "university of south australia",
    "university of adelaide",
    "the university of adelaide",
    "la trobe university",
    "federation university",
    "federation university australia",
}
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "DeltaArgus-TopicEngineer/1.0",
}


def _norm(name: str) -> str:
    return re.sub(r"\s+", " ", (name or "").strip().lower())


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _parse_int(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    m = re.search(r"(19|20)\d{2}", str(value))
    return int(m.group(0)) if m else None


def _parse_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).replace(",", "").replace("$", "")
    m = re.search(r"-?\d+(?:\.\d+)?", text)
    return float(m.group(0)) if m else None


def _split_investigators(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, list):
        items = raw
    else:
        items = re.split(r"[;|]", str(raw))
    out: list[str] = []
    for item in items:
        name = _clean_text(item)
        if name and name not in out:
            out.append(name)
    return out


def _extract_for_codes(attrs: dict[str, Any]) -> list[str]:
    codes: list[str] = []
    candidates: list[Any] = []
    for key in (
        "primary-field-of-research",
        "field-of-research",
        "fields-of-research",
        "for-codes",
        "field-of-research-codes",
    ):
        if key in attrs:
            candidates.append(attrs.get(key))
    for cand in candidates:
        if cand is None:
            continue
        if isinstance(cand, list):
            for item in cand:
                if isinstance(item, dict):
                    code = item.get("code") or item.get("for-code") or item.get("value")
                    if code:
                        codes.append(str(code))
                else:
                    codes.extend(re.findall(r"\b\d{4}\b", str(item)))
        elif isinstance(cand, dict):
            code = cand.get("code") or cand.get("for-code") or cand.get("value")
            if code:
                codes.append(str(code))
        else:
            codes.extend(re.findall(r"\b\d{4}\b", str(cand)))
    seen: list[str] = []
    for c in codes:
        c = c.strip()
        if c and c not in seen:
            seen.append(c)
    return seen


def _scheme_code(attrs: dict[str, Any], grant_id: str) -> str:
    info = attrs.get("scheme-information")
    if isinstance(info, dict):
        sc = info.get("scheme-code")
        if sc:
            return str(sc).strip().upper()
    sc = attrs.get("scheme-code")
    if sc:
        return str(sc).strip().upper()
    m = re.match(r"([A-Za-z]{2})", grant_id or "")
    return m.group(1).upper() if m else ""


def _record_from_item(item: dict[str, Any]) -> dict[str, object] | None:
    if not isinstance(item, dict):
        return None
    attrs = item.get("attributes")
    if not isinstance(attrs, dict):
        return None

    grant_id = _clean_text(attrs.get("code") or item.get("id"))
    if not grant_id:
        return None

    scheme = _scheme_code(attrs, grant_id)
    if scheme not in ALLOWED_SCHEMES:
        return None

    funder = _clean_text(attrs.get("grant-funder"))
    if "australian research council" not in funder.lower():
        return None

    year = _parse_int(attrs.get("funding-commencement-year"))
    if year is None or year < 2025:
        return None

    for_codes = _extract_for_codes(attrs)
    if not any(code in FOR_CODES for code in for_codes):
        return None

    grantee = _clean_text(attrs.get("grantee"))
    if not grantee:
        return None

    title = _clean_text(attrs.get("grant-title"))
    if not title:
        return None

    summary = _clean_text(attrs.get("grant-summary"))
    if not summary:
        summary = title

    lead = _clean_text(attrs.get("lead-investigator"))
    all_inv = _split_investigators(attrs.get("investigators"))
    if lead:
        investigators = [lead] + [n for n in all_inv if n != lead]
    else:
        investigators = all_inv
    if not investigators:
        return None

    amount = _parse_float(attrs.get("grant-value"))

    url = f"https://dataportal.arc.gov.au/NCGP/Web/Grant/Grant/{grant_id}"
    norm_grantee = _norm(grantee)
    is_go8 = norm_grantee in GO8
    is_regional = norm_grantee in REGIONAL

    record: dict[str, object] = {
        "grant_id": grant_id,
        "scheme_code": scheme,
        "grantee_institution": grantee,
        "investigators": investigators,
        "field_of_research_codes": for_codes,
        "funding_commencement_year": year,
        "project_title": title,
        "url": url,
        "summary": summary,
        "is_go8_institution": is_go8,
        "is_regional_institution": is_regional,
        "lead_investigator": lead,
        "co_investigators": [n for n in investigators if n != lead],
        "grant_funder": funder,
    }
    if amount is not None:
        record["funding_amount_aud"] = amount
    return record


async def fetch(http_client) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    seen_ids: set[str] = set()

    for code in FOR_CODES:
        url = f"{API_BASE}?filter={code}&page%5Bsize%5D=100"
        try:
            resp = await http_client.get(url, headers=HEADERS)
            body = resp.text()
        except Exception:
            continue
        if not body or not body.strip():
            continue
        try:
            payload = json.loads(body)
        except Exception:
            continue
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, list):
            continue
        for item in data:
            rec = _record_from_item(item)
            if rec is None:
                continue
            gid = str(rec["grant_id"])
            if gid in seen_ids:
                continue
            seen_ids.add(gid)
            records.append(rec)

    records.sort(
        key=lambda r: (
            0 if r.get("is_regional_institution") else 1,
            -int(r.get("funding_commencement_year") or 0),
            -float(r.get("funding_amount_aud") or 0.0),
        )
    )
    return records
