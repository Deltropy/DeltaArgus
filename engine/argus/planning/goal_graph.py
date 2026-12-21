"""Non-linear AND/OR Goal Hypergraph engine: route enumeration, backward chaining, choke points, and impact analysis."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from argus.contracts import (
    AchieverPersonaSignal,
    BackwardConstraint,
    GoalGraph,
    GoalNode,
    TransitionRule,
)

_SLUG_RE = re.compile(r"[^a-z0-9]+")


@dataclass(frozen=True)
class ViableRoute:
    """A complete end-to-end AND/OR strategy reaching `terminal_node_id` from `start_node_id`."""

    route_id: str
    ordered_nodes: tuple[str, ...]
    rule_ids: tuple[str, ...]
    has_unverified_precedent: bool
    empirical_support_total: int
    monitoring_topic_ids: tuple[str, ...]


@dataclass(frozen=True)
class BackchainAnalysis:
    """Backward reasoning summary from a downstream target node (default: terminal goal)."""

    target_node_id: str
    total_viable_routes: int
    choke_point_nodes: tuple[str, ...]
    substitutable_nodes: tuple[str, ...]
    required_ancestor_nodes: tuple[str, ...]
    propagated_constraints: list[BackwardConstraint] = field(default_factory=list)
    monitoring_priority_topics: tuple[str, ...] = ()
    routes: list[ViableRoute] = field(default_factory=list)


@dataclass(frozen=True)
class RouteImpactReport:
    """Impact of blocking/invalidating one or more nodes, rules, or bound Topics on viable routes."""

    blocked_targets: tuple[str, ...]
    affected_nodes: tuple[str, ...]
    affected_rules: tuple[str, ...]
    routes_before: int
    routes_after: int
    invalidated_route_ids: tuple[str, ...]
    surviving_route_ids: tuple[str, ...]
    goal_still_reachable: bool
    fallback_branches: tuple[str, ...]


@dataclass(frozen=True)
class PrecedentMergeReport:
    """Result of feeding empirical AchieverPersonaSignals back into a GoalGraph."""

    signals_processed: int
    supported_nodes_updated: list[str] = field(default_factory=list)
    supported_rules_updated: list[str] = field(default_factory=list)
    candidate_nodes_added: list[str] = field(default_factory=list)
    candidate_rules_added: list[str] = field(default_factory=list)
    t1_verification_queries: list[str] = field(default_factory=list)


def load_goal_graph(workspace_root: Path, project_id: str) -> GoalGraph | None:
    path = workspace_root / "projects" / project_id / "goal_graph.yaml"
    if not path.exists():
        return None
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return GoalGraph.model_validate(raw)


def save_goal_graph(workspace_root: Path, graph: GoalGraph) -> Path:
    path = workspace_root / "projects" / graph.project_id / "goal_graph.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump(graph.model_dump(mode="json"), allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return path


def attach_root_entry_transitions(graph: GoalGraph) -> GoalGraph:
    """Connect orphan root method/milestone nodes (indegree=0, used as prerequisites) from start_node_id."""
    targets_with_incoming = {r.target_node_id for r in graph.transitions}
    used_as_prereq = {p for r in graph.transitions for p in r.prerequisite_node_ids}
    existing_rule_ids = {r.rule_id for r in graph.transitions}
    added: list[TransitionRule] = []
    for node in graph.nodes:
        nid = node.node_id
        if nid == graph.start_node_id:
            continue
        if nid not in targets_with_incoming and nid in used_as_prereq:
            rid = f"r_entry_{nid}"
            if rid in existing_rule_ids:
                rid = f"r_auto_entry_{nid}"
            existing_rule_ids.add(rid)
            added.append(
                TransitionRule(
                    rule_id=rid,
                    target_node_id=nid,
                    prerequisite_node_ids=[graph.start_node_id],
                    logic="OR",
                    method_label=f"Entry from {graph.start_node_id} into {node.label[:60]}",
                    status=node.status,
                    evidence_class=node.evidence_class,
                )
            )
    if not added:
        return graph
    return graph.model_copy(update={"transitions": [*added, *graph.transitions]})


def validate_goal_graph(graph: GoalGraph) -> list[str]:
    """Validate referential integrity and acyclicity of a GoalGraph; returns list of violation messages."""
    errors: list[str] = []
    node_ids = {n.node_id for n in graph.nodes}
    if len(node_ids) != len(graph.nodes):
        errors.append("Duplicate node_id detected in GoalGraph.nodes")
    if graph.start_node_id not in node_ids:
        errors.append(f"start_node_id '{graph.start_node_id}' not found in nodes")
    if graph.terminal_node_id not in node_ids:
        errors.append(f"terminal_node_id '{graph.terminal_node_id}' not found in nodes")

    adj: dict[str, set[str]] = {nid: set() for nid in node_ids}
    seen_rules: set[str] = set()
    for rule in graph.transitions:
        if rule.rule_id in seen_rules:
            errors.append(f"Duplicate rule_id '{rule.rule_id}'")
        seen_rules.add(rule.rule_id)
        if rule.target_node_id not in node_ids:
            errors.append(f"Rule '{rule.rule_id}' targets unknown node '{rule.target_node_id}'")
        for pre in rule.prerequisite_node_ids:
            if pre not in node_ids:
                errors.append(f"Rule '{rule.rule_id}' references unknown prerequisite '{pre}'")
            elif rule.target_node_id in node_ids:
                adj[pre].add(rule.target_node_id)

    for c in graph.backward_constraints:
        if c.origin_node_id not in node_ids:
            errors.append(f"Constraint '{c.constraint_id}' origin '{c.origin_node_id}' not in nodes")
        for cn in c.constrained_node_ids:
            if cn not in node_ids:
                errors.append(f"Constraint '{c.constraint_id}' target '{cn}' not in nodes")

    # Cycle detection via 3-color DFS.
    color: dict[str, int] = {nid: 0 for nid in node_ids}

    def _dfs(u: str) -> bool:
        color[u] = 1
        for v in sorted(adj.get(u, ())):
            if color[v] == 1:
                return True
            if color[v] == 0 and _dfs(v):
                return True
        color[u] = 2
        return False

    for nid in sorted(node_ids):
        if color[nid] == 0 and _dfs(nid):
            errors.append("Cycle detected in GoalGraph transitions (must be a DAG)")
            break

    return errors


def _topo_sort_subset(
    subset: Collection[str],
    transitions: Sequence[TransitionRule],
    *,
    start_node_id: str,
    target_node_id: str,
) -> tuple[str, ...]:
    nodes = set(subset)
    indeg: dict[str, int] = {n: 0 for n in nodes}
    out_edges: dict[str, set[str]] = {n: set() for n in nodes}
    for r in transitions:
        if r.target_node_id not in nodes:
            continue
        for pre in r.prerequisite_node_ids:
            if pre in nodes and r.target_node_id not in out_edges[pre]:
                out_edges[pre].add(r.target_node_id)
                indeg[r.target_node_id] += 1

    ready = sorted([n for n, d in indeg.items() if d == 0], key=lambda x: (0 if x == start_node_id else 1, x))
    ordered: list[str] = []
    while ready:
        cur = ready.pop(0)
        ordered.append(cur)
        for nxt in sorted(out_edges[cur]):
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                ready.append(nxt)
                ready.sort(key=lambda x: (0 if x == start_node_id else (2 if x == target_node_id else 1), x))
    for n in sorted(nodes):
        if n not in ordered:
            ordered.append(n)
    return tuple(ordered)


def enumerate_viable_routes(
    graph: GoalGraph,
    *,
    target_node_id: str | None = None,
    include_unverified: bool = True,
    blocked_nodes: Collection[str] = (),
    blocked_rules: Collection[str] = (),
    max_routes: int = 32,
) -> list[ViableRoute]:
    """Deterministically enumerate viable AND/OR routes from `start_node_id` to `target_node_id`."""
    target = target_node_id or graph.terminal_node_id
    node_map = {n.node_id: n for n in graph.nodes}
    if target not in node_map or graph.start_node_id not in node_map:
        return []

    blocked_n = set(blocked_nodes) | {n.node_id for n in graph.nodes if n.status == "blocked"}
    blocked_r = set(blocked_rules) | {r.rule_id for r in graph.transitions if r.status == "blocked"}
    if not include_unverified:
        blocked_n |= {n.node_id for n in graph.nodes if n.status == "unverified_precedent"}
        blocked_r |= {r.rule_id for r in graph.transitions if r.status == "unverified_precedent"}

    if graph.start_node_id in blocked_n or target in blocked_n:
        return []

    rules_by_target: dict[str, list[TransitionRule]] = {}
    for r in graph.transitions:
        if r.rule_id in blocked_r:
            continue
        rules_by_target.setdefault(r.target_node_id, []).append(r)

    rule_map = {r.rule_id: r for r in graph.transitions}

    def _derive(
        nid: str,
        visiting: frozenset[str],
    ) -> list[dict[str, tuple[str, tuple[str, ...]]]]:
        """Return consistent minimal choice maps `{node_id: (rule_id, chosen_prereqs)}` for `nid`."""
        if nid in blocked_n or nid in visiting:
            return []
        if nid == graph.start_node_id:
            return [{}]

        next_visiting = visiting | {nid}
        derivations: list[dict[str, tuple[str, tuple[str, ...]]]] = []
        seen_sigs: set[frozenset[tuple[str, str, tuple[str, ...]]]] = set()

        def _push(cmap: dict[str, tuple[str, tuple[str, ...]]]) -> None:
            sig = frozenset((k, v[0], v[1]) for k, v in cmap.items())
            if sig not in seen_sigs and len(derivations) < max_routes:
                seen_sigs.add(sig)
                derivations.append(cmap)

        def _consistent_merge(
            a: dict[str, tuple[str, tuple[str, ...]]],
            b: dict[str, tuple[str, tuple[str, ...]]],
        ) -> dict[str, tuple[str, tuple[str, ...]]] | None:
            for k, val in b.items():
                if k in a and a[k] != val:
                    return None
            merged = dict(a)
            merged.update(b)
            return merged

        for rule in rules_by_target.get(nid, []):
            if rule.logic == "OR":
                for pre in rule.prerequisite_node_ids:
                    for sub_map in _derive(pre, next_visiting):
                        if nid in sub_map and sub_map[nid] != (rule.rule_id, (pre,)):
                            continue
                        nxt_map = dict(sub_map)
                        nxt_map[nid] = (rule.rule_id, (pre,))
                        _push(nxt_map)
            else:
                # AND rule: ALL prerequisites must hold with mutually consistent shared-node choices.
                prereq_tuple = tuple(rule.prerequisite_node_ids)
                combined: list[dict[str, tuple[str, tuple[str, ...]]]] = [
                    {nid: (rule.rule_id, prereq_tuple)}
                ]
                feasible = True
                for pre in rule.prerequisite_node_ids:
                    sub_list = _derive(pre, next_visiting)
                    if not sub_list:
                        feasible = False
                        break
                    next_combined: list[dict[str, tuple[str, tuple[str, ...]]]] = []
                    for cur_map in combined:
                        for sub_map in sub_list:
                            merged = _consistent_merge(cur_map, sub_map)
                            if merged is not None:
                                next_combined.append(merged)
                                if len(next_combined) >= max_routes:
                                    break
                        if len(next_combined) >= max_routes:
                            break
                    if not next_combined:
                        feasible = False
                        break
                    combined = next_combined
                if feasible:
                    for cmap in combined:
                        _push(cmap)

        return derivations

    raw_maps = _derive(target, frozenset())
    results: list[ViableRoute] = []
    for cmap in raw_maps:
        nset = frozenset({graph.start_node_id, target, *cmap.keys()} | {p for _, ps in cmap.values() for p in ps})
        rset = frozenset(rid for rid, _ in cmap.values())
        used_rules = [rule_map[rid] for rid in sorted(rset) if rid in rule_map]
        ordered = _topo_sort_subset(
            nset,
            used_rules,
            start_node_id=graph.start_node_id,
            target_node_id=target,
        )
        has_unverified = any(
            node_map[n].status == "unverified_precedent" for n in ordered if n in node_map
        ) or any(r.status == "unverified_precedent" for r in used_rules)
        support = sum(node_map[n].empirical_support_count for n in ordered if n in node_map) + sum(
            r.empirical_support_count for r in used_rules
        )
        topics: list[str] = []
        for n in ordered:
            if n in node_map:
                for tid in node_map[n].monitoring_topic_ids:
                    if tid not in topics:
                        topics.append(tid)
        for r in used_rules:
            for tid in r.monitoring_topic_ids:
                if tid not in topics:
                    topics.append(tid)
        rid_hash = hashlib.sha256(f"{'|'.join(ordered)}::{'|'.join(sorted(rset))}".encode()).hexdigest()[:10]
        results.append(
            ViableRoute(
                route_id=f"route_{rid_hash}",
                ordered_nodes=ordered,
                rule_ids=tuple(sorted(rset)),
                has_unverified_precedent=has_unverified,
                empirical_support_total=support,
                monitoring_topic_ids=tuple(topics),
            )
        )

    results.sort(
        key=lambda r: (
            1 if r.has_unverified_precedent else 0,
            -r.empirical_support_total,
            len(r.ordered_nodes),
            r.ordered_nodes,
        )
    )
    return results


def backchain_constraints(
    graph: GoalGraph,
    *,
    target_node_id: str | None = None,
    include_unverified: bool = True,
) -> BackchainAnalysis:
    """Walk backward from `target_node_id` (e.g. gate D) to find choke points, branches, and constraints."""
    target = target_node_id or graph.terminal_node_id
    routes = enumerate_viable_routes(
        graph,
        target_node_id=target,
        include_unverified=include_unverified,
    )
    node_map = {n.node_id: n for n in graph.nodes}

    # Collect all backward-reachable ancestor nodes (even if currently blocked) for constraint propagation.
    ancestors: set[str] = {target}
    stack = [target]
    while stack:
        cur = stack.pop()
        for r in graph.transitions:
            if r.target_node_id == cur:
                for pre in r.prerequisite_node_ids:
                    if pre not in ancestors:
                        ancestors.add(pre)
                        stack.append(pre)

    choke_points: list[str] = []
    substitutable: list[str] = []
    if routes:
        all_route_nodes = set().union(*(set(rt.ordered_nodes) for rt in routes))
        for nid in sorted(all_route_nodes):
            if nid in (graph.start_node_id, target):
                continue
            count = sum(1 for rt in routes if nid in rt.ordered_nodes)
            if count == len(routes):
                choke_points.append(nid)
            else:
                substitutable.append(nid)

    propagated: list[BackwardConstraint] = []
    for c in graph.backward_constraints:
        if c.origin_node_id in ancestors or any(cn in ancestors for cn in c.constrained_node_ids):
            propagated.append(c)

    # Prioritize monitoring Topics attached to choke points and hard_blocker constraints first.
    priority_topics: list[str] = []
    for nid in [target, *choke_points]:
        node = node_map.get(nid)
        if node:
            for tid in node.monitoring_topic_ids:
                if tid not in priority_topics:
                    priority_topics.append(tid)
    for c in propagated:
        if c.severity == "hard_blocker":
            for tid in c.monitoring_topic_ids:
                if tid not in priority_topics:
                    priority_topics.append(tid)
    for nid in substitutable:
        node = node_map.get(nid)
        if node:
            for tid in node.monitoring_topic_ids:
                if tid not in priority_topics:
                    priority_topics.append(tid)

    return BackchainAnalysis(
        target_node_id=target,
        total_viable_routes=len(routes),
        choke_point_nodes=tuple(choke_points),
        substitutable_nodes=tuple(substitutable),
        required_ancestor_nodes=tuple(sorted(ancestors)),
        propagated_constraints=propagated,
        monitoring_priority_topics=tuple(priority_topics),
        routes=routes,
    )


def evaluate_topic_change_impact(
    graph: GoalGraph,
    *,
    blocked_targets: Collection[str],
    include_unverified: bool = True,
) -> RouteImpactReport:
    """Evaluate impact when one or more node_ids, rule_ids, or monitoring topic_ids become blocked."""
    targets = {t.strip() for t in blocked_targets if t.strip()}
    node_ids = {n.node_id for n in graph.nodes}
    rule_ids = {r.rule_id for r in graph.transitions}

    affected_nodes: set[str] = set()
    affected_rules: set[str] = set()
    for t in targets:
        if t in node_ids:
            affected_nodes.add(t)
        if t in rule_ids:
            affected_rules.add(t)
    # Also resolve Topic IDs bound to nodes or rules.
    for n in graph.nodes:
        if any(tid in targets for tid in n.monitoring_topic_ids):
            affected_nodes.add(n.node_id)
    for r in graph.transitions:
        if any(tid in targets for tid in r.monitoring_topic_ids):
            affected_rules.add(r.rule_id)

    before = enumerate_viable_routes(graph, include_unverified=include_unverified)
    after = enumerate_viable_routes(
        graph,
        include_unverified=include_unverified,
        blocked_nodes=affected_nodes,
        blocked_rules=affected_rules,
    )
    after_ids = {rt.route_id for rt in after}
    invalidated = tuple(rt.route_id for rt in before if rt.route_id not in after_ids)
    surviving = tuple(rt.route_id for rt in after)

    # Identify surviving substitutable branch nodes not in affected_nodes.
    surviving_nodes: set[str] = set()
    for rt in after:
        surviving_nodes.update(rt.ordered_nodes)
    fallback_branches = tuple(
        sorted(
            n
            for n in surviving_nodes
            if n not in affected_nodes and n not in (graph.start_node_id, graph.terminal_node_id)
        )
    )

    return RouteImpactReport(
        blocked_targets=tuple(sorted(targets)),
        affected_nodes=tuple(sorted(affected_nodes)),
        affected_rules=tuple(sorted(affected_rules)),
        routes_before=len(before),
        routes_after=len(after),
        invalidated_route_ids=invalidated,
        surviving_route_ids=surviving,
        goal_still_reachable=len(after) > 0,
        fallback_branches=fallback_branches,
    )


def _slugify(text: str, *, max_len: int = 28) -> str:
    slug = _SLUG_RE.sub("_", text.lower()).strip("_")
    return (slug[:max_len].strip("_")) or "alt"


def merge_precedent_signals_into_graph(
    graph: GoalGraph,
    signals: Sequence[AchieverPersonaSignal],
) -> tuple[GoalGraph, PrecedentMergeReport]:
    """Feed empirical reverse-persona signals back into GoalGraph without ever overwriting T1 official rules.

    - Increments `empirical_support_count` on matching nodes and observed transitions.
    - When a signal reveals a new `discovered_alternative_hint` for a target stage, adds an
      explicit `status='unverified_precedent'`, `evidence_class='empirical_precedent'` candidate
      branch node + OR transition rule AND emits `T1` verification queries so social leads must be
      cross-checked against official sources.
    """
    nodes_by_id = {n.node_id: n.model_copy(deep=True) for n in graph.nodes}
    rules = [r.model_copy(deep=True) for r in graph.transitions]
    supported_nodes: set[str] = set()
    supported_rules: set[str] = set()
    added_nodes: list[str] = []
    added_rules: list[str] = []
    t1_queries: list[str] = []

    for sig in signals:
        if sig.target_stage_id in nodes_by_id:
            nodes_by_id[sig.target_stage_id].empirical_support_count += 1
            supported_nodes.add(sig.target_stage_id)
        if sig.method_node_id and sig.method_node_id in nodes_by_id:
            nodes_by_id[sig.method_node_id].empirical_support_count += 1
            supported_nodes.add(sig.method_node_id)

        # Match observed_path pairs (u -> v) onto existing transition rules.
        if len(sig.observed_path) >= 2:
            for u, v in zip(sig.observed_path, sig.observed_path[1:], strict=False):
                for r in rules:
                    if r.target_node_id == v and u in r.prerequisite_node_ids:
                        r.empirical_support_count += 1
                        supported_rules.add(r.rule_id)

        # Discover candidate alternative branch if signal hints at an unmapped route.
        if sig.discovered_alternative_hint and sig.target_stage_id in nodes_by_id:
            hint = sig.discovered_alternative_hint.strip()
            cand_nid = f"cand_{_slugify(hint, max_len=20)}_{hashlib.sha256(hint.encode()).hexdigest()[:6]}"
            if cand_nid not in nodes_by_id:
                target_label = nodes_by_id[sig.target_stage_id].label
                ver_q = f'"{hint}" "{target_label}" official eligibility OR policy'
                t1_queries.append(ver_q)
                nodes_by_id[cand_nid] = GoalNode(
                    node_id=cand_nid,
                    label=f"[Precedent Candidate] {hint[:72]}",
                    kind="method",
                    status="unverified_precedent",
                    description=f"Discovered from {sig.platform} achiever @{sig.author_handle or sig.author_id}: {sig.excerpt[:200]}",
                    evidence_class="empirical_precedent",
                    empirical_support_count=1,
                )
                added_nodes.append(cand_nid)

                # Connect start -> cand_nid -> target_stage_id as OR candidate rules.
                r_in_id = f"rule_prec_in_{cand_nid}"
                r_out_id = f"rule_prec_out_{cand_nid}"
                rules.append(
                    TransitionRule(
                        rule_id=r_in_id,
                        target_node_id=cand_nid,
                        prerequisite_node_ids=[graph.start_node_id],
                        logic="OR",
                        method_label=f"Unverified precedent entry: {hint[:60]}",
                        status="unverified_precedent",
                        evidence_class="empirical_precedent",
                        verification_queries=[ver_q],
                        empirical_support_count=1,
                    )
                )
                rules.append(
                    TransitionRule(
                        rule_id=r_out_id,
                        target_node_id=sig.target_stage_id,
                        prerequisite_node_ids=[cand_nid],
                        logic="OR",
                        method_label=f"Alternative precedent path to {sig.target_stage_id}: {hint[:60]}",
                        status="unverified_precedent",
                        evidence_class="empirical_precedent",
                        verification_queries=[ver_q],
                        empirical_support_count=1,
                    )
                )
                added_rules.extend([r_in_id, r_out_id])
            else:
                nodes_by_id[cand_nid].empirical_support_count += 1
                supported_nodes.add(cand_nid)

    updated_graph = graph.model_copy(
        update={
            "nodes": list(nodes_by_id.values()),
            "transitions": rules,
        }
    )
    report = PrecedentMergeReport(
        signals_processed=len(signals),
        supported_nodes_updated=sorted(supported_nodes),
        supported_rules_updated=sorted(supported_rules),
        candidate_nodes_added=added_nodes,
        candidate_rules_added=added_rules,
        t1_verification_queries=list(dict.fromkeys(t1_queries)),
    )
    return updated_graph, report


def summarize_goal_graph(
    graph: GoalGraph,
    *,
    backchain_target: str | None = None,
    simulate_block: Collection[str] = (),
) -> dict[str, Any]:
    """Serializable summary for CLI (`argus goal-graph`) and HTTP (`GET /v1/projects/<id>/goal-graph`)."""
    validation_errors = validate_goal_graph(graph)
    analysis = backchain_constraints(graph, target_node_id=backchain_target)
    impact = (
        evaluate_topic_change_impact(graph, blocked_targets=simulate_block)
        if simulate_block
        else None
    )
    return {
        "project_id": graph.project_id,
        "goal_summary": graph.goal_summary,
        "start_node_id": graph.start_node_id,
        "terminal_node_id": graph.terminal_node_id,
        "valid": len(validation_errors) == 0,
        "validation_errors": validation_errors,
        "node_count": len(graph.nodes),
        "transition_count": len(graph.transitions),
        "backchain": {
            "target_node_id": analysis.target_node_id,
            "total_viable_routes": analysis.total_viable_routes,
            "choke_point_nodes": list(analysis.choke_point_nodes),
            "substitutable_nodes": list(analysis.substitutable_nodes),
            "monitoring_priority_topics": list(analysis.monitoring_priority_topics),
            "propagated_constraints": [c.model_dump(mode="json") for c in analysis.propagated_constraints],
            "routes": [
                {
                    "route_id": r.route_id,
                    "ordered_nodes": list(r.ordered_nodes),
                    "rule_ids": list(r.rule_ids),
                    "has_unverified_precedent": r.has_unverified_precedent,
                    "empirical_support_total": r.empirical_support_total,
                    "monitoring_topic_ids": list(r.monitoring_topic_ids),
                }
                for r in analysis.routes
            ],
        },
        "impact_simulation": (
            {
                "blocked_targets": list(impact.blocked_targets),
                "affected_nodes": list(impact.affected_nodes),
                "affected_rules": list(impact.affected_rules),
                "routes_before": impact.routes_before,
                "routes_after": impact.routes_after,
                "invalidated_route_ids": list(impact.invalidated_route_ids),
                "surviving_route_ids": list(impact.surviving_route_ids),
                "goal_still_reachable": impact.goal_still_reachable,
                "fallback_branches": list(impact.fallback_branches),
            }
            if impact is not None
            else None
        ),
    }
