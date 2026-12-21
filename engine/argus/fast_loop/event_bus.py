"""Project <-> Topic Pub/Sub event bus with filter matching, backfill isolation, and cooldown guards."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import aiosqlite
import yaml

from argus.contracts import ProjectSubscriptions, SnapshotEvent, SubscriptionEdge
from argus.fast_loop.diff import parse_temporal_anchor, temporal_anchor_to_datetime
from argus.planning.goal_graph import backchain_constraints, load_goal_graph


@dataclass(frozen=True)
class ProjectWakeup:
    project_id: str
    topic_id: str
    event_id: str
    weight: float
    matched_trigger: str
    change_kind: Literal["created", "updated"]
    impacted_goal_nodes: tuple[str, ...] = ()
    is_choke_point_impact: bool = False


def load_all_subscriptions(workspace_root: Path) -> list[ProjectSubscriptions]:
    projects_dir = workspace_root / "projects"
    if not projects_dir.exists():
        return []
    subs: list[ProjectSubscriptions] = []
    for sub_file in sorted(projects_dir.glob("*/subscriptions.yaml")):
        raw = yaml.safe_load(sub_file.read_text(encoding="utf-8"))
        subs.append(ProjectSubscriptions.model_validate(raw))
    return subs


def matches_filter(
    payload: dict[str, Any],
    filter_expr: dict[str, Any],
    *,
    event_time: datetime | None = None,
    now: datetime | None = None,
) -> bool:
    """Deterministic edge filter supporting keywords, exclude_keywords, max_age_days, numeric bounds, and fields."""
    if not filter_expr:
        return True

    payload_text = " ".join(str(v) for v in payload.values() if v is not None).lower()
    for key, expected in filter_expr.items():
        if key == "keywords":
            kws = [str(k).lower() for k in expected] if isinstance(expected, list) else [str(expected).lower()]
            kws = [k for k in kws if k.strip()]
            if kws and not any(kw in payload_text for kw in kws):
                return False
            continue

        if key == "exclude_keywords":
            ex_kws = [str(k).lower() for k in expected] if isinstance(expected, list) else [str(expected).lower()]
            ex_kws = [k for k in ex_kws if k.strip()]
            if ex_kws and any(kw in payload_text for kw in ex_kws):
                return False
            continue

        if key == "max_age_days" and isinstance(expected, (int, float)) and not isinstance(expected, bool):
            ref_dt = event_time
            if ref_dt is None:
                for cand_key in ("published_at", "posted_at", "published_date", "created_at", "updated_at"):
                    val = payload.get(cand_key)
                    if val is not None:
                        ref_dt = temporal_anchor_to_datetime(
                            parse_temporal_anchor(val, basis=f"payload.{cand_key}")
                        )
                        if ref_dt is not None:
                            break
            if ref_dt is not None:
                ref_utc = ref_dt.astimezone(UTC) if ref_dt.tzinfo else ref_dt.replace(tzinfo=UTC)
                cur_utc = (now or datetime.now(UTC))
                if cur_utc.tzinfo is None:
                    cur_utc = cur_utc.replace(tzinfo=UTC)
                else:
                    cur_utc = cur_utc.astimezone(UTC)
                if (cur_utc - ref_utc) > timedelta(days=float(expected)):
                    return False
            continue

        if key.startswith(("min_", "max_")) and isinstance(expected, (int, float)) and not isinstance(expected, bool):
            target_field = key[4:]
            actual_num = payload.get(target_field)
            if isinstance(actual_num, (int, float)) and not isinstance(actual_num, bool):
                if key.startswith("min_") and float(actual_num) < float(expected):
                    return False
                if key.startswith("max_") and float(actual_num) > float(expected):
                    return False
                continue
            return False

        actual = payload.get(key)
        if actual is None:
            # Allow matching list constraints (like subjects) against combined payload text when key isn't present.
            if isinstance(expected, list) and any(str(opt).lower() in payload_text for opt in expected):
                continue
            return False

        if isinstance(expected, list):
            opts = {str(opt).lower() for opt in expected}
            if isinstance(actual, list):
                if not any(str(a).lower() in opts for a in actual):
                    return False
            elif str(actual).lower() not in opts and not any(opt in str(actual).lower() for opt in opts):
                return False
        else:
            if str(actual).lower() != str(expected).lower() and str(expected).lower() not in str(actual).lower():
                return False
    return True


def _matched_trigger(
    edge: SubscriptionEdge,
    *,
    event: SnapshotEvent,
    change_kind: Literal["created", "updated"],
) -> str | None:
    if change_kind == "created" and "new_item" in edge.trigger_on:
        return "new_item"
    if change_kind == "updated" and event.line_diff and "material_diff" in edge.trigger_on:
        return "material_diff"
    if event.payload.get("policy_change") is True and "policy_change" in edge.trigger_on:
        return "policy_change"
    if event.payload.get("threshold_crossed") is True and "threshold_crossed" in edge.trigger_on:
        return "threshold_crossed"
    return None


class PubSubEventBus:
    """Routes live SnapshotEvents across Project subscription edges with cooldown protection."""

    def __init__(self, db: aiosqlite.Connection, workspace_root: Path) -> None:
        self._db = db
        self._workspace_root = workspace_root

    async def route_snapshot(
        self,
        event: SnapshotEvent,
        *,
        change_kind: Literal["created", "updated"],
        now: datetime | None = None,
    ) -> list[ProjectWakeup]:
        """Return deduplicated Project wake-ups; strictly ignores backfill events."""
        if event.backfill_reason is not None:
            return []

        ts = now or datetime.now(UTC)
        wakeups: list[ProjectWakeup] = []

        for proj_subs in load_all_subscriptions(self._workspace_root):
            for edge in proj_subs.edges:
                if edge.topic_id != event.topic_id:
                    continue
                trigger = _matched_trigger(edge, event=event, change_kind=change_kind)
                if trigger is None:
                    continue
                if not matches_filter(
                    event.payload,
                    edge.filter_expr,
                    event_time=(event.published_at or event.fetched_at),
                    now=ts,
                ):
                    continue
                if not await self._check_and_mark_cooldown(proj_subs.project_id, edge.topic_id, edge.cooldown_minutes, ts):
                    continue
                impacted_nodes: tuple[str, ...] = ()
                is_choke_impact = False
                graph = load_goal_graph(self._workspace_root, proj_subs.project_id)
                if graph is not None:
                    bound = [
                        n.node_id
                        for n in graph.nodes
                        if edge.topic_id in n.monitoring_topic_ids
                    ]
                    for r in graph.transitions:
                        if edge.topic_id in r.monitoring_topic_ids and r.target_node_id not in bound:
                            bound.append(r.target_node_id)
                    if bound:
                        impacted_nodes = tuple(sorted(set(bound)))
                        chokes = set(backchain_constraints(graph).choke_point_nodes)
                        is_choke_impact = any(nid in chokes for nid in impacted_nodes)
                wakeups.append(
                    ProjectWakeup(
                        project_id=proj_subs.project_id,
                        topic_id=edge.topic_id,
                        event_id=event.event_id,
                        weight=edge.weight,
                        matched_trigger=trigger,
                        change_kind=change_kind,
                        impacted_goal_nodes=impacted_nodes,
                        is_choke_point_impact=is_choke_impact,
                    )
                )
        return wakeups

    async def _check_and_mark_cooldown(
        self,
        project_id: str,
        topic_id: str,
        cooldown_minutes: int,
        now: datetime,
    ) -> bool:
        if cooldown_minutes > 0:
            async with self._db.execute(
                "SELECT last_triggered_at FROM subscription_cooldowns WHERE project_id=? AND topic_id=?",
                (project_id, topic_id),
            ) as cur:
                row = await cur.fetchone()
            if row is not None:
                last_at = datetime.fromisoformat(str(row["last_triggered_at"]))
                if (now - last_at) < timedelta(minutes=cooldown_minutes):
                    return False

        await self._db.execute(
            """
            INSERT INTO subscription_cooldowns (project_id, topic_id, last_triggered_at)
            VALUES (?, ?, ?)
            ON CONFLICT(project_id, topic_id) DO UPDATE SET last_triggered_at=excluded.last_triggered_at
            """,
            (project_id, topic_id, now.isoformat()),
        )
        await self._db.commit()
        return True
