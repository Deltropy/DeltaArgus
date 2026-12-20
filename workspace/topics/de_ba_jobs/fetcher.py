"""L0a direct API fetcher for Germany Federal Employment Agency (BA Jobsuche).

Passes Argus AST sandbox validation (zero filesystem/shell imports; uses injected GuardedHttpClient).
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlencode

BA_ENDPOINT = "https://rest.arbeitsagentur.de/jobboerse/jobsuche-service/pc/v4/stellenangebote"
BA_HEADERS = {
    "X-API-Key": "jobboerse-jobsuche",
    "Accept": "application/json",
}

# angebotsart=1 -> Arbeit (skilled jobs), angebotsart=4 -> Ausbildung (dual vocational training)
QUERIES = (
    ("skilled_jobs", {"angebotsart": "1", "was": "Software", "size": "15", "page": "1"}),
    ("ausbildung", {"angebotsart": "4", "was": "Fachinformatiker", "size": "15", "page": "1"}),
)


def _normalize_item(raw: dict[str, Any], job_type: str) -> dict[str, Any] | None:
    refnr = str(raw.get("refnr") or "").strip()
    title = str(raw.get("titel") or raw.get("beruf") or "").strip()
    if not refnr or not title:
        return None
    employer = str(raw.get("arbeitgeber") or "Unknown Employer").strip()
    arbeitsort = raw.get("arbeitsort") or {}
    city = str(arbeitsort.get("ort") or arbeitsort.get("region") or "Germany").strip()
    published_at = str(raw.get("aktuelleVeroeffentlichungsdatum") or raw.get("modifikationsTimestamp") or "").strip()
    external_url = str(raw.get("externeUrl") or "").strip()
    url = (
        external_url
        if external_url.startswith(("http://", "https://"))
        else f"https://www.arbeitsagentur.de/jobsuche/jobdetail/{refnr}"
    )
    return {
        "refnr": refnr,
        "title": title,
        "employer": employer,
        "location_city": city,
        "job_type": job_type,
        "published_at": published_at[:10] if len(published_at) >= 10 else published_at,
        "url": url,
    }


async def fetch(http_client: Any) -> list[dict[str, Any]]:
    """Fetch normalized skilled jobs and Ausbildung listings from BA Jobsuche JSON API."""
    seen: set[str] = set()
    records: list[dict[str, Any]] = []
    for job_type, params in QUERIES:
        url = f"{BA_ENDPOINT}?{urlencode(params)}"
        resp = await http_client.get(url, headers=BA_HEADERS, same_origin_redirects=True)
        if resp.status_code != 200:
            raise RuntimeError(f"BA API returned HTTP {resp.status_code} for {job_type}")
        data = json.loads(resp.text())
        listings = data.get("stellenangebote")
        if not isinstance(listings, list):
            keys = ", ".join(list(data.keys())[:8]) if isinstance(data, dict) else "non-object"
            raise TypeError(
                f"items path stellenangebote did not resolve to an array (keys: {keys})"
            )
        for item in listings:
            if not isinstance(item, dict):
                continue
            normalized = _normalize_item(item, job_type)
            if normalized and normalized["refnr"] not in seen:
                seen.add(normalized["refnr"])
                records.append(normalized)
    return records
