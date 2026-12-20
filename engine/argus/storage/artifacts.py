"""Controlled raw-response artifact store with access-scope enforcement and offline field location."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiosqlite

from argus.contracts import AccessScope, ArtifactRef, RetentionPolicy, SnapshotEvent

MAX_ARTIFACT_BYTES = 10 * 1024 * 1024

SENSITIVE_HEADERS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
        "api-key",
        "x-auth-token",
        "x-csrf-token",
        "x-access-token",
    }
)


class ArtifactAccessDeniedError(PermissionError):
    """Raised when a consumer attempts to read an artifact outside its permitted access scopes."""


def sanitize_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """Strip credentials and sensitive headers so secrets never enter events or artifact metadata."""
    return {
        str(k).lower(): str(v)
        for k, v in headers.items()
        if str(k).lower() not in SENSITIVE_HEADERS
    }


def _resolve_json_pointer(doc: Any, pointer: str) -> tuple[bool, Any]:
    """Resolve an RFC 6901 JSON Pointer against a parsed JSON object."""
    if pointer == "":
        return True, doc
    if not pointer.startswith("/"):
        return False, None
    current = doc
    for raw_token in pointer[1:].split("/"):
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(current, dict) and token in current:
            current = current[token]
        elif isinstance(current, list) and token.isdigit():
            idx = int(token)
            if 0 <= idx < len(current):
                current = current[idx]
            else:
                return False, None
        else:
            return False, None
    return True, current


@dataclass(frozen=True)
class ArtifactLocationResult:
    """Result of offline verification locating a structured field or text span in a raw artifact."""

    verified: bool
    field_name: str
    artifact_id: str | None = None
    json_pointer: str | None = None
    char_start: int | None = None
    char_end: int | None = None
    raw_value: Any | None = None
    matched_excerpt: str | None = None
    unverifiable_reason: str | None = None


class ArtifactStore:
    """Content-addressed raw response store with access control and license-aware retention."""

    def __init__(
        self,
        db: aiosqlite.Connection,
        artifacts_root: Path,
        *,
        max_bytes: int = MAX_ARTIFACT_BYTES,
    ) -> None:
        self._db = db
        self._root = artifacts_root
        self._max_bytes = max_bytes

    def _blob_path(self, sha256_hex: str) -> Path:
        return self._root / sha256_hex[:2] / f"{sha256_hex}.bin"

    async def store_response(
        self,
        *,
        url: str,
        body: bytes,
        media_type: str = "application/octet-stream",
        access_scope: AccessScope = "internal",
        retention_policy: RetentionPolicy = "keep_90d",
    ) -> ArtifactRef:
        """Persist raw response bytes under policy controls and return an immutable ArtifactRef."""
        clean_media = media_type.split(";", 1)[0].strip().lower() or "application/octet-stream"
        digest = hashlib.sha256(body).hexdigest()
        artifact_id = f"art_{digest[:20]}"
        now_iso = datetime.now(UTC).isoformat()

        verifiable = True
        unverifiable_reason: str | None = None
        storage_uri: str | None = None

        if retention_policy == "no_store_license":
            verifiable = False
            unverifiable_reason = "license_prohibits_raw_retention"
        elif len(body) > self._max_bytes:
            verifiable = False
            unverifiable_reason = f"artifact_exceeds_limit_{self._max_bytes}_bytes"
        else:
            path = self._blob_path(digest)
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.exists():
                path.write_bytes(body)
            storage_uri = f"artifact://sha256/{digest}"

        await self._db.execute(
            """
            INSERT INTO artifacts
                (artifact_id, sha256, storage_uri, media_type, byte_length, access_scope,
                 retention_policy, verifiable, unverifiable_reason, source_url, captured_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(artifact_id) DO UPDATE SET
                storage_uri=COALESCE(excluded.storage_uri, artifacts.storage_uri),
                verifiable=MAX(artifacts.verifiable, excluded.verifiable),
                captured_at=excluded.captured_at
            """,
            (
                artifact_id,
                digest,
                storage_uri,
                clean_media,
                len(body),
                access_scope,
                retention_policy,
                1 if verifiable else 0,
                unverifiable_reason,
                url,
                now_iso,
            ),
        )
        await self._db.commit()

        return ArtifactRef(
            artifact_id=artifact_id,
            storage_uri=storage_uri,
            digest_algorithm="sha256",
            digest_value=digest,
            media_type=clean_media,
            byte_length=len(body),
            access_scope=access_scope,
            retention_policy=retention_policy,
            verifiable=verifiable,
            unverifiable_reason=unverifiable_reason,
        )

    async def read_artifact(
        self,
        artifact_id: str,
        *,
        consumer_scopes: Collection[str],
    ) -> tuple[bytes, str]:
        """Read raw artifact bytes enforcing access_scope and SHA-256 digest integrity."""
        async with self._db.execute(
            """
            SELECT sha256, storage_uri, media_type, access_scope, verifiable, unverifiable_reason
            FROM artifacts
            WHERE artifact_id=?
            """,
            (artifact_id,),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            raise FileNotFoundError(f"Unknown artifact_id '{artifact_id}'")

        required_scope = str(row["access_scope"])
        if required_scope not in set(consumer_scopes):
            raise ArtifactAccessDeniedError(
                f"Consumer scopes {sorted(consumer_scopes)} lack required scope '{required_scope}' "
                f"for artifact '{artifact_id}'"
            )

        if not bool(row["verifiable"]) or not row["storage_uri"]:
            raise FileNotFoundError(
                f"Artifact '{artifact_id}' is not retained: {row['unverifiable_reason'] or 'unverifiable'}"
            )

        digest = str(row["sha256"])
        path = self._blob_path(digest)
        if not path.exists():
            raise FileNotFoundError(f"Artifact blob missing on disk for '{artifact_id}'")
        data = path.read_bytes()
        actual_digest = hashlib.sha256(data).hexdigest()
        if actual_digest != digest:
            raise ValueError(f"Artifact digest mismatch for '{artifact_id}': expected {digest}, got {actual_digest}")
        return data, str(row["media_type"])

    async def locate_field_in_artifact(
        self,
        event: SnapshotEvent,
        field_name: str,
        *,
        consumer_scopes: Collection[str],
    ) -> ArtifactLocationResult:
        """Offline verification: locate a field's raw value/excerpt in its source artifact or explain why unverifiable."""
        ref = event.artifact_ref
        if ref is None:
            return ArtifactLocationResult(
                verified=False,
                field_name=field_name,
                unverifiable_reason="no_artifact_ref_attached",
            )
        if ref.access_scope not in set(consumer_scopes):
            raise ArtifactAccessDeniedError(
                f"Consumer scopes {sorted(consumer_scopes)} cannot access '{ref.access_scope}' artifact"
            )
        if not ref.verifiable or not ref.artifact_id:
            return ArtifactLocationResult(
                verified=False,
                field_name=field_name,
                artifact_id=ref.artifact_id,
                unverifiable_reason=ref.unverifiable_reason or "artifact_not_retained",
            )

        prov = next((p for p in event.field_provenance if p.field_name == field_name), None)
        if prov is None:
            return ArtifactLocationResult(
                verified=False,
                field_name=field_name,
                artifact_id=ref.artifact_id,
                unverifiable_reason="no_field_provenance_recorded",
            )
        if prov.source_layer != "raw_artifact":
            return ArtifactLocationResult(
                verified=False,
                field_name=field_name,
                artifact_id=ref.artifact_id,
                unverifiable_reason=f"field_sourced_from_{prov.source_layer}_not_raw_artifact",
            )

        raw_bytes, media_type = await self.read_artifact(
            prov.artifact_id or ref.artifact_id,
            consumer_scopes=consumer_scopes,
        )
        raw_text = raw_bytes.decode("utf-8", errors="replace")

        if prov.json_pointer and ("json" in media_type or raw_text.lstrip().startswith(("{", "["))):
            try:
                doc = json.loads(raw_text)
            except ValueError:
                doc = None
            if doc is not None:
                found, val = _resolve_json_pointer(doc, prov.json_pointer)
                if found:
                    return ArtifactLocationResult(
                        verified=True,
                        field_name=field_name,
                        artifact_id=prov.artifact_id or ref.artifact_id,
                        json_pointer=prov.json_pointer,
                        raw_value=val,
                        matched_excerpt=str(val)[:300],
                    )

        if prov.char_start is not None and prov.char_end is not None and 0 <= prov.char_start < prov.char_end <= len(raw_text):
            excerpt = raw_text[prov.char_start : prov.char_end]
            return ArtifactLocationResult(
                verified=True,
                field_name=field_name,
                artifact_id=prov.artifact_id or ref.artifact_id,
                char_start=prov.char_start,
                char_end=prov.char_end,
                raw_value=excerpt,
                matched_excerpt=excerpt[:300],
            )

        return ArtifactLocationResult(
            verified=False,
            field_name=field_name,
            artifact_id=ref.artifact_id,
            unverifiable_reason="provenance_pointer_did_not_resolve_in_raw_artifact",
        )
