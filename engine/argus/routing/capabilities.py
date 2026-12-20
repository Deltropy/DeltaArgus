"""Dynamic Capability Registry loader, cost/coverage/health router, and EMA feedback persistence."""

from __future__ import annotations

from collections.abc import Collection
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from argus.contracts import AcquisitionTier


class CapabilityCoverage(BaseModel):
    domains: list[str] = Field(default_factory=lambda: ["*"])
    regions: list[str] = Field(default_factory=lambda: ["global"])
    languages: list[str] = Field(default_factory=lambda: ["*"])


class CapabilityHealth(BaseModel):
    success_rate_7d: float = Field(default=1.0, ge=0.0, le=1.0)
    avg_latency_ms: int = Field(default=1000, ge=1)


class CapabilityEntry(BaseModel):
    id: str = Field(min_length=1)
    tier: AcquisitionTier
    cost_level: str = "free"
    unit_cost_usd: float = Field(default=0.0, ge=0.0)
    coverage: CapabilityCoverage = Field(default_factory=CapabilityCoverage)
    features: list[str] = Field(default_factory=list)
    health: CapabilityHealth = Field(default_factory=CapabilityHealth)


class CapabilityRegistry:
    """Loads workspace/registry/capabilities.yaml, ranks providers dynamically, and persists health EMA."""

    def __init__(
        self,
        entries: list[CapabilityEntry],
        *,
        registry_path: Path | None = None,
        ema_alpha: float = 0.25,
    ) -> None:
        self._entries: dict[str, CapabilityEntry] = {e.id: e for e in entries}
        self._order: list[str] = [e.id for e in entries]
        self._path = registry_path
        self._ema_alpha = min(0.9, max(0.05, ema_alpha))

    @classmethod
    def load(cls, registry_path: Path, *, ema_alpha: float = 0.25) -> CapabilityRegistry:
        if not registry_path.exists():
            return cls([], registry_path=registry_path, ema_alpha=ema_alpha)
        raw: Any = yaml.safe_load(registry_path.read_text(encoding="utf-8")) or {}
        raw_caps = raw.get("capabilities") if isinstance(raw, dict) else []
        entries = [
            CapabilityEntry.model_validate(item)
            for item in (raw_caps or [])
            if isinstance(item, dict)
        ]
        return cls(entries, registry_path=registry_path, ema_alpha=ema_alpha)

    def get(self, capability_id: str) -> CapabilityEntry | None:
        return self._entries.get(capability_id)

    def all_entries(self) -> list[CapabilityEntry]:
        return [self._entries[cid] for cid in self._order if cid in self._entries]

    def _coverage_bonus(self, entry: CapabilityEntry, domain: str | None) -> float:
        if not domain:
            return 0.0
        target = domain.strip().lower()
        if not target:
            return 0.0
        doms = [d.lower() for d in entry.coverage.domains]
        for d in doms:
            if d != "*" and (d == target or target.endswith("." + d) or d in target):
                return 0.25
        return 0.0 if "*" in doms else -0.15

    def score_entry(self, entry: CapabilityEntry, *, domain: str | None = None) -> float:
        """Higher score = better choice (balances historical success rate, coverage, cost, and latency)."""
        # Reliability dominates: unhealthy tools drop sharply so routing adapts automatically.
        health_score = entry.health.success_rate_7d * 1.5
        coverage_bonus = self._coverage_bonus(entry, domain)
        # Cost penalty: free = 0, $0.008/call ≈ -0.16, $0.004/call ≈ -0.08.
        cost_penalty = min(0.5, entry.unit_cost_usd * 20.0)
        # Latency penalty: 500ms ≈ -0.025, 4500ms ≈ -0.225.
        latency_penalty = min(0.4, (entry.health.avg_latency_ms / 1000.0) * 0.05)
        return round(health_score + coverage_bonus - cost_penalty - latency_penalty, 6)

    def rank_for_tier(
        self,
        tier: AcquisitionTier,
        *,
        domain: str | None = None,
        available_ids: Collection[str] | None = None,
        min_success_rate: float = 0.0,
    ) -> list[CapabilityEntry]:
        """Return matching capabilities ordered best-first by adaptive health, coverage, cost, and latency."""
        allowed = set(available_ids) if available_ids is not None else None
        candidates = [
            e
            for e in self.all_entries()
            if e.tier == tier
            and (allowed is None or e.id in allowed)
            and e.health.success_rate_7d >= min_success_rate
        ]
        return sorted(
            candidates,
            key=lambda e: (-self.score_entry(e, domain=domain), e.unit_cost_usd, e.health.avg_latency_ms),
        )

    def record_outcome(
        self,
        capability_id: str,
        *,
        success: bool,
        latency_ms: float,
        persist: bool = True,
    ) -> CapabilityEntry | None:
        """Update a capability's rolling success rate and latency via EMA and persist to capabilities.yaml."""
        entry = self._entries.get(capability_id)
        if entry is None:
            return None
        alpha = self._ema_alpha
        obs_success = 1.0 if success else 0.0
        new_rate = round(
            max(0.0, min(1.0, (1.0 - alpha) * entry.health.success_rate_7d + alpha * obs_success)),
            4,
        )
        clamped_latency = max(1.0, float(latency_ms))
        new_latency = max(
            1,
            round((1.0 - alpha) * entry.health.avg_latency_ms + alpha * clamped_latency),
        )
        updated = entry.model_copy(
            update={
                "health": CapabilityHealth(
                    success_rate_7d=new_rate,
                    avg_latency_ms=new_latency,
                )
            }
        )
        self._entries[capability_id] = updated
        if persist and self._path is not None:
            self.save()
        return updated

    def save(self) -> None:
        if self._path is None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "capabilities": [
                {
                    "id": e.id,
                    "tier": e.tier.value,
                    "cost_level": e.cost_level,
                    "unit_cost_usd": e.unit_cost_usd,
                    "coverage": e.coverage.model_dump(),
                    "features": list(e.features),
                    "health": e.health.model_dump(),
                }
                for e in self.all_entries()
            ]
        }
        header = "# Capability Registry: declares cost, coverage, and health for L0a-L3 tools.\n"
        body = yaml.safe_dump(payload, allow_unicode=True, sort_keys=False)
        tmp = self._path.with_suffix(".yaml.tmp")
        tmp.write_text(header + body, encoding="utf-8")
        tmp.replace(self._path)
