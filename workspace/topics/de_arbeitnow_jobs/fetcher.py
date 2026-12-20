import json
from datetime import datetime, timezone
from typing import Any

API_URL = "https://www.arbeitnow.com/api/job-board-api"
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "DeltaArgus-Topic-Fetcher/1.0",
}
MAX_PAGES = 3
TARGET_COUNT = 30


async def _fetch_json(http_client: Any, url: str) -> Any:
    resp = await http_client.get(url, headers=HEADERS)
    payload = None

    val = getattr(resp, "json", None)
    if val is not None:
        if callable(val):
            try:
                val = val()
            except Exception:
                val = None
        if val is not None:
            try:
                payload = await val
            except TypeError:
                payload = val

    if payload is None:
        val = getattr(resp, "text", None)
        if val is not None:
            if callable(val):
                try:
                    val = val()
                except Exception:
                    val = None
            if val is not None:
                try:
                    val = await val
                except TypeError:
                    pass
            if isinstance(val, (str, bytes, bytearray)):
                try:
                    payload = json.loads(val)
                except Exception:
                    payload = None

    if isinstance(payload, (str, bytes, bytearray)):
        try:
            payload = json.loads(payload)
        except Exception:
            payload = None

    return payload


def _extract_items(payload: Any) -> list[Any]:
    if isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, list):
            return data
    if isinstance(payload, list):
        return payload
    return []


def _as_str(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "y", "remote")
    return False


def _epoch_to_date(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str) and len(value) >= 10 and value[4] == "-" and value[7] == "-":
        return value[:10]
    try:
        ts = int(value)
    except (TypeError, ValueError):
        return ""
    try:
        return datetime.fromtimestamp(ts, tz=timezone.utc).date().isoformat()
    except Exception:
        return ""


def _slugify(value: str) -> str:
    chars: list[str] = []
    prev_dash = False
    for ch in value.lower():
        if ch.isalnum():
            chars.append(ch)
            prev_dash = False
        else:
            if not prev_dash:
                chars.append("-")
                prev_dash = True
    return "".join(chars).strip("-")


def _derive_slug(item: dict[str, Any]) -> str:
    slug = _as_str(item.get("slug"))
    if slug:
        return slug

    url = _as_str(item.get("url"))
    if url:
        path = url.split("?", 1)[0].rstrip("/")
        last = path.rsplit("/", 1)[-1]
        if last:
            return last

    title = _as_str(item.get("title"))
    company = _as_str(item.get("company_name"))
    return _slugify(company + "-" + title) or "job"


def _normalize_item(item: dict[str, Any]) -> dict[str, object] | None:
    slug = _derive_slug(item)
    title = _as_str(item.get("title"))
    company_name = _as_str(item.get("company_name"))
    url = _as_str(item.get("url"))
    remote = _as_bool(item.get("remote"))
    location = _as_str(item.get("location"))
    published_at = _epoch_to_date(item.get("created_at"))

    if not slug or not title or not company_name or not url or not published_at:
        return None

    if not location:
        if remote:
            location = "Remote"
        else:
            return None

    return {
        "slug": slug,
        "title": title,
        "company_name": company_name,
        "location": location,
        "remote": remote,
        "published_at": published_at,
        "url": url,
    }


async def fetch(http_client: Any) -> list[dict[str, object]]:
    urls = [API_URL]
    for page in range(2, MAX_PAGES + 1):
        urls.append(f"{API_URL}?page={page}")

    results: list[dict[str, object]] = []
    seen: set[str] = set()

    for url in urls:
        payload = await _fetch_json(http_client, url)
        items = _extract_items(payload)
        if not items:
            break

        for raw in items:
            if not isinstance(raw, dict):
                continue
            record = _normalize_item(raw)
            if record is None:
                continue
            slug = str(record["slug"])
            if slug in seen:
                continue
            seen.add(slug)
            results.append(record)
            if len(results) >= TARGET_COUNT:
                break

        if len(results) >= TARGET_COUNT:
            break

    return results
