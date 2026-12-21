"""Source Registry governing publisher identity, reprint chains, explicit unknown tiers, and lifecycle."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field

from argus.contracts import AccessScope, EvidenceClass, RetentionPolicy, SourceWeightMeta

SourceTier = Literal["T1", "T1_5", "T2", "unknown"]
SourceLifecycle = Literal["active", "degraded", "quarantined", "retired"]


class SourceRegistryEntry(BaseModel):
    source_id: str = Field(min_length=1)
    domain: str = Field(min_length=1)
    publisher: str | None = None
    owner_entity_id: str | None = None
    original_source_id: str | None = None
    reprint_of: str | None = None
    tier: SourceTier = "unknown"
    tier_rationale: str = "unregistered_source"
    version: str = "1.0"
    access_scope: AccessScope = "internal"
    retention_policy: RetentionPolicy = "keep_90d"
    lifecycle_status: SourceLifecycle = "active"
    score: float | None = Field(default=None, ge=0.0, le=1.0)


class SourceRegistry:
    """Loads workspace/registry/sources.yaml, resolves canonical origins, and persists lifecycle updates."""

    def __init__(
        self,
        entries: list[SourceRegistryEntry],
        *,
        registry_version: str = "sr-v1",
        registry_path: Path | None = None,
    ) -> None:
        self.version = registry_version
        self._path = registry_path
        self._order: list[str] = []
        self._by_id: dict[str, SourceRegistryEntry] = {}
        self._by_domain: dict[str, SourceRegistryEntry] = {}
        for entry in entries:
            self._index_entry(entry)

    def _index_entry(self, entry: SourceRegistryEntry) -> None:
        key = entry.source_id.lower()
        if key not in self._by_id:
            self._order.append(key)
        self._by_id[key] = entry
        dom = entry.domain.lower()
        self._by_domain[dom] = entry
        self._by_domain[dom.removeprefix("www.")] = entry

    @classmethod
    def load(cls, path: Path) -> SourceRegistry:
        if not path.exists():
            return cls([], registry_version="sr-empty", registry_path=path)
        raw: Any = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if not isinstance(raw, dict):
            return cls([], registry_version="sr-empty", registry_path=path)
        ver = str(raw.get("version") or "sr-v1")
        entries = [
            SourceRegistryEntry.model_validate(item)
            for item in (raw.get("sources") or [])
            if isinstance(item, dict)
        ]
        return cls(entries, registry_version=ver, registry_path=path)

    def all_entries(self) -> list[SourceRegistryEntry]:
        return [self._by_id[k] for k in self._order if k in self._by_id]

    def retired_domains(self) -> set[str]:
        retired: set[str] = set()
        for entry in self.all_entries():
            if entry.lifecycle_status == "retired":
                dom = entry.domain.lower()
                retired.add(dom)
                retired.add(dom.removeprefix("www."))
        return retired

    def upsert_entry(self, entry: SourceRegistryEntry, *, persist: bool = True) -> None:
        self._index_entry(entry)
        if persist and self._path is not None:
            self.save()

    def save(self) -> None:
        if self._path is None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": self.version if self.version != "sr-empty" else "sr-v1",
            "sources": [
                entry.model_dump(exclude_none=True)
                for entry in self.all_entries()
            ],
        }
        header = "# Source Registry: governs publisher identity, reprint chains, tier rationale, and lifecycle.\n"
        body = yaml.safe_dump(payload, allow_unicode=True, sort_keys=False)
        tmp = self._path.with_suffix(".yaml.tmp")
        tmp.write_text(header + body, encoding="utf-8")
        tmp.replace(self._path)

    def resolve(self, source_or_domain: str) -> SourceRegistryEntry:
        """Resolve a registered source; unknown sources explicitly get tier='unknown' (never hardcoded T1)."""
        key = source_or_domain.strip().lower()
        found = (
            self._by_id.get(key)
            or self._by_domain.get(key)
            or self._by_domain.get(key.removeprefix("www."))
        )
        if found is not None:
            return found
        return SourceRegistryEntry(
            source_id=source_or_domain.strip() or "unknown_source",
            domain=key or "unknown",
            publisher=None,
            tier="unknown",
            tier_rationale="unregistered_source",
            version=self.version,
            access_scope="internal",
            retention_policy="keep_90d",
        )

    def canonical_origin(self, source_id: str) -> str:
        """Walk reprint_of / original_source_id links cycle-safely to find the root independent source."""
        current = source_id.strip().lower()
        visited: set[str] = set()
        while current and current not in visited:
            visited.add(current)
            entry = (
                self._by_id.get(current)
                or self._by_domain.get(current)
                or self._by_domain.get(current.removeprefix("www."))
            )
            if entry is None:
                break
            nxt = (entry.original_source_id or entry.reprint_of or "").strip().lower()
            if not nxt or nxt == current:
                return entry.source_id.lower()
            current = nxt
        return current

    def to_source_weight_meta(
        self,
        source_or_domain: str,
        *,
        domain_tags: list[str] | None = None,
        consecutive_failures: int = 0,
        update_cadence_hint: str | None = None,
        source_score: float | None = None,
        lifecycle_status: SourceLifecycle | None = None,
        evidence_class: EvidenceClass = "primary_registry",
    ) -> SourceWeightMeta:
        entry = self.resolve(source_or_domain)
        origin = self.canonical_origin(entry.source_id)
        return SourceWeightMeta(
            source_id=entry.source_id,
            tier=entry.tier,
            evidence_class=evidence_class,
            owner_entity_id=entry.owner_entity_id,
            publisher=entry.publisher,
            original_source_id=origin if origin != entry.source_id.lower() else entry.original_source_id,
            reprint_of=entry.reprint_of,
            tier_rationale=entry.tier_rationale,
            registry_version=f"{self.version}:{entry.version}",
            update_cadence_hint=update_cadence_hint,
            consecutive_failures=consecutive_failures,
            source_score=source_score if source_score is not None else entry.score,
            lifecycle_status=lifecycle_status or entry.lifecycle_status,
            domain_tags=list(domain_tags or []),
        )
