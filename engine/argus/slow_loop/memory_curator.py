"""Memory Curator: promotes recurring operational patterns from daily run logs with anti-drift guards."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

_LOG_SIG_RE = re.compile(
    r"^\-\s+\[\d{2}:\d{2}:\d{2}Z\]\s+(FAIL|SUSPEND|DOWNGRADE_BLOCKED)\s+ticket=\S+\s+topic=(\S+)\s+(.*)$"
)


@dataclass(frozen=True)
class PromotionCandidate:
    event_kind: str
    topic_id: str
    pattern: str
    occurrences: int
    review_after: str


def _normalize_detail(detail: str) -> str:
    # Strip volatile metrics (steps, cost, cooldown date) so identical root causes aggregate cleanly.
    cleaned = re.sub(r"\b(?:steps=\d+|cost=\$[\d.]+|cooldown=\d{4}-\d{2}-\d{2})\b", "", detail)
    return re.sub(r"\s+", " ", cleaned).strip()


def scan_promotion_candidates(
    workspace_root: Path,
    *,
    min_occurrences: int = 3,
    ttl_days: int = 30,
) -> list[PromotionCandidate]:
    """Scan memory/runs/*.md and return patterns reaching >= min_occurrences threshold."""
    runs_dir = workspace_root / "memory" / "runs"
    if not runs_dir.exists():
        return []

    counts: Counter[tuple[str, str, str]] = Counter()
    for log_file in sorted(runs_dir.glob("*.md")):
        for line in log_file.read_text(encoding="utf-8").splitlines():
            m = _LOG_SIG_RE.match(line.strip())
            if not m:
                continue
            kind, topic_id, detail = m.group(1), m.group(2), _normalize_detail(m.group(3))
            counts[(kind, topic_id, detail)] += 1

    review_after = (datetime.now(UTC) + timedelta(days=ttl_days)).strftime("%Y-%m-%d")
    return [
        PromotionCandidate(
            event_kind=kind,
            topic_id=topic_id,
            pattern=detail,
            occurrences=n,
            review_after=review_after,
        )
        for (kind, topic_id, detail), n in sorted(counts.items())
        if n >= min_occurrences
    ]


def promote_to_strategies(
    workspace_root: Path,
    *,
    min_occurrences: int = 3,
    ttl_days: int = 30,
    dry_run: bool = False,
) -> list[PromotionCandidate]:
    """Promote recurring operational heuristics into workspace/memory/STRATEGIES.md without duplicates."""
    candidates = scan_promotion_candidates(
        workspace_root,
        min_occurrences=min_occurrences,
        ttl_days=ttl_days,
    )
    if not candidates or dry_run:
        return candidates

    strategies_path = workspace_root / "memory" / "STRATEGIES.md"
    existing = strategies_path.read_text(encoding="utf-8") if strategies_path.exists() else "# STRATEGIES.md\n"
    added_lines: list[str] = []
    promoted: list[PromotionCandidate] = []
    for cand in candidates:
        sig = f"[{cand.event_kind}:{cand.topic_id}] {cand.pattern}"
        if sig in existing:
            continue
        added_lines.append(
            f"- {sig} *(observed {cand.occurrences}x; confidence=promoted; review_after={cand.review_after})*"
        )
        promoted.append(cand)

    if added_lines:
        section_header = "\n## Auto-Promoted Operational Heuristics\n"
        if "## Auto-Promoted Operational Heuristics" not in existing:
            existing = existing.rstrip() + "\n" + section_header
        else:
            existing = existing.rstrip() + "\n"
        strategies_path.write_text(existing + "\n".join(added_lines) + "\n", encoding="utf-8")
    return promoted


def load_relevant_strategies(
    workspace_root: Path,
    topic_id: str,
    *,
    max_items: int = 8,
) -> list[str]:
    """Read promoted operational lessons from STRATEGIES.md relevant to `topic_id` (or global rules)."""
    strategies_path = workspace_root / "memory" / "STRATEGIES.md"
    if not strategies_path.exists():
        return []

    topic_specific: list[str] = []
    global_rules: list[str] = []
    topic_marker = f":{topic_id}]"

    for raw_line in strategies_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line.startswith("- "):
            continue
        body = line[2:].strip()
        if not body:
            continue
        if topic_marker in body:
            topic_specific.append(body)
        elif not re.match(r"^\[(?:FAIL|SUSPEND|DOWNGRADE_BLOCKED):[^\]]+\]", body):
            global_rules.append(body)

    combined = topic_specific + global_rules
    return combined[:max_items]
