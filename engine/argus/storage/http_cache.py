"""SQLite-backed persistent HTTP 304 conditional cache (ETag / Last-Modified + body cache)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import aiosqlite

from argus.routing.http_client import CachedHttpEntry

MAX_CACHED_BODY_BYTES = 2 * 1024 * 1024


class SqliteHttpCacheStore:
    """Persists ETag, Last-Modified, headers, and bounded response bodies in SQLite WAL."""

    def __init__(
        self,
        db: aiosqlite.Connection,
        *,
        scope_key: str,
        sync_topic_state: bool = True,
        max_body_bytes: int = MAX_CACHED_BODY_BYTES,
    ) -> None:
        self._db = db
        self._scope_key = scope_key
        self._sync_topic_state = sync_topic_state
        self._max_body_bytes = max_body_bytes

    async def get(self, url: str) -> CachedHttpEntry | None:
        async with self._db.execute(
            """
            SELECT etag, last_modified, headers_json, body_blob
            FROM http_cache
            WHERE scope_key = ? AND url = ?
            """,
            (self._scope_key, url),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        headers: dict[str, str] | None = None
        if row["headers_json"]:
            try:
                parsed = json.loads(str(row["headers_json"]))
                if isinstance(parsed, dict):
                    headers = {str(k).lower(): str(v) for k, v in parsed.items()}
            except ValueError:
                headers = None
        body_raw = row["body_blob"]
        body_bytes = bytes(body_raw) if body_raw is not None else None
        return CachedHttpEntry(
            etag=str(row["etag"]) if row["etag"] else None,
            last_modified=str(row["last_modified"]) if row["last_modified"] else None,
            headers=headers,
            body=body_bytes,
        )

    async def put(
        self,
        url: str,
        *,
        etag: str | None,
        last_modified: str | None,
        status_code: int,
        headers: dict[str, str],
        body: bytes,
    ) -> None:
        now_iso = datetime.now(UTC).isoformat()
        stored_body: bytes | None = body if len(body) <= self._max_body_bytes else None
        await self._db.execute(
            """
            INSERT INTO http_cache
                (scope_key, url, etag, last_modified, status_code, headers_json, body_blob, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(scope_key, url) DO UPDATE SET
                etag = excluded.etag,
                last_modified = excluded.last_modified,
                status_code = excluded.status_code,
                headers_json = excluded.headers_json,
                body_blob = excluded.body_blob,
                updated_at = excluded.updated_at
            """,
            (
                self._scope_key,
                url,
                etag,
                last_modified,
                status_code,
                json.dumps(headers, ensure_ascii=False),
                stored_body,
                now_iso,
            ),
        )
        if self._sync_topic_state:
            await self._db.execute(
                """
                INSERT INTO topic_state (topic_id, etag, last_modified)
                VALUES (?, ?, ?)
                ON CONFLICT(topic_id) DO UPDATE SET
                    etag = COALESCE(excluded.etag, topic_state.etag),
                    last_modified = COALESCE(excluded.last_modified, topic_state.last_modified)
                """,
                (self._scope_key, etag, last_modified),
            )
        await self._db.commit()
