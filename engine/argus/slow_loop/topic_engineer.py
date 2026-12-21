"""Topic Engineer 7-state finite state machine with hard budget, backtrack, and Git rollback guards."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit

import yaml

from argus.contracts import (
    AcquisitionTier,
    HumanActionReason,
    HumanActionRequest,
    PageBlockKind,
    TicketEnvelope,
    TicketMetrics,
    TicketOutcome,
    TicketPhase,
    TicketReceipt,
    TicketType,
    TopicConfig,
)
from argus.fast_loop.runner import load_topic_config
from argus.routing.classifier import recommend_next_tier
from argus.routing.http_client import GuardedHttpClient
from argus.routing.probe import ProbeBackend, ProbeOutcome, run_detached_replay
from argus.routing.recipes import (
    DomainRecipe,
    is_in_downgrade_cooldown,
    lookup_recipe,
    update_recipes_md,
)
from argus.sandbox.git_ops import commit_workspace_paths, is_git_repo, rollback_workspace_paths
from argus.sandbox.verifier import compute_field_fill_rates
from argus.storage.streams import load_latest_payloads

MAX_PATCH_RETRIES = 2
MAX_PROBE_RETRIES = 1
DOWNGRADE_COOLDOWN_DAYS = 30


@dataclass(frozen=True)
class PatchProposal:
    fetcher_source: str
    target_tier: AcquisitionTier
    summary: str
    cost_usd: float = 0.0


class PatchGenerator(Protocol):
    async def generate_patch(
        self,
        *,
        ticket: TicketEnvelope,
        topic: TopicConfig,
        probe: ProbeOutcome,
        previous_errors: list[str],
        attempt: int,
    ) -> PatchProposal: ...


def _bump_minor_version(version: str) -> str:
    raw = version.lstrip("v")
    parts = raw.split(".")
    if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
        return f"v{parts[0]}.{int(parts[1]) + 1}"
    return f"{version}.1"


def _domain_of_topic(topic: TopicConfig) -> str:
    domain = topic.scope.get("source_domain")
    if isinstance(domain, str) and domain.strip():
        return domain.strip().lower()
    seed = topic.scope.get("seed_url") or topic.scope.get("api_endpoint")
    if isinstance(seed, str) and seed.strip():
        host = urlsplit(seed).hostname
        if host:
            return host.lower()
    return topic.topic_id


_update_recipes_md = update_recipes_md


def _append_run_log(workspace_root: Path, line: str) -> None:
    runs_dir = workspace_root / "memory" / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    today = datetime.now(UTC).strftime("%Y-%m-%d")
    log_file = runs_dir / f"{today}.md"
    stamp = datetime.now(UTC).strftime("%H:%M:%SZ")
    with log_file.open("a", encoding="utf-8") as fh:
        fh.write(f"- [{stamp}] {line}\n")


class TopicEngineer:
    """Executes TOPIC_CREATE / TOPIC_EXTEND / TOPIC_HEAL tickets through a strict 7-state FSM."""

    def __init__(
        self,
        *,
        repo_root: Path,
        prober: ProbeBackend,
        patcher: PatchGenerator,
        http_client: GuardedHttpClient | None = None,
        double_check_delay_sec: float = 0.0,
    ) -> None:
        self._repo_root = repo_root
        self._workspace_root = repo_root / "workspace"
        self._prober = prober
        self._patcher = patcher
        self._http_client = http_client
        self._double_check_delay_sec = double_check_delay_sec

    async def execute_ticket(
        self,
        ticket: TicketEnvelope,
        *,
        checkpoint: dict[str, Any] | None = None,
    ) -> tuple[TicketReceipt, dict[str, Any] | None]:
        """Run the 7-state machine to completion (READY / SUSPENDED_NEEDS_HUMAN / FAILED)."""
        topic = load_topic_config(self._workspace_root, ticket.topic_id)
        topic_dir = self._workspace_root / "topics" / ticket.topic_id
        topic_yaml_path = topic_dir / "topic.yaml"
        fetcher_path = topic_dir / (topic.entrypoint or "fetcher.py")
        recipes_path = self._workspace_root / "memory" / "RECIPES.md"

        # Backup files for deterministic rollback when not inside a Git repo.
        backups: dict[Path, str | None] = {
            topic_yaml_path: topic_yaml_path.read_text(encoding="utf-8") if topic_yaml_path.exists() else None,
            fetcher_path: fetcher_path.read_text(encoding="utf-8") if fetcher_path.exists() else None,
            recipes_path: recipes_path.read_text(encoding="utf-8") if recipes_path.exists() else None,
        }

        def rollback_all() -> None:
            if is_git_repo(self._repo_root):
                rollback_workspace_paths(self._repo_root, [topic_dir, recipes_path])
                return
            for p, content in backups.items():
                if content is None:
                    if p.exists():
                        p.unlink()
                else:
                    p.write_text(content, encoding="utf-8")

        try:
            return await self._run_fsm(
                ticket=ticket,
                topic=topic,
                topic_yaml_path=topic_yaml_path,
                fetcher_path=fetcher_path,
                recipes_path=recipes_path,
                backups=backups,
                rollback_all=rollback_all,
                checkpoint=checkpoint,
            )
        except Exception as exc:  # noqa: BLE001 - FSM boundary: never leak uncaught errors or lock Actor
            rollback_all()
            _append_run_log(
                self._workspace_root,
                f"FAIL ticket={ticket.ticket_id} topic={ticket.topic_id} reason=unhandled:{str(exc)[:240]}",
            )
            return (
                TicketReceipt(
                    ticket_id=ticket.ticket_id,
                    topic_id=ticket.topic_id,
                    outcome=TicketOutcome.FAILED,
                    active_tier=topic.active_tier,
                    metrics=TicketMetrics(
                        steps_used=int(checkpoint.get("steps_used", 0)) if checkpoint else 0,
                        cost_usd=float(checkpoint.get("cost_usd", 0.0)) if checkpoint else 0.0,
                        sample_count=0,
                        required_fill_rate=0.0,
                    ),
                ),
                None,
            )

    async def _run_fsm(
        self,
        *,
        ticket: TicketEnvelope,
        topic: TopicConfig,
        topic_yaml_path: Path,
        fetcher_path: Path,
        recipes_path: Path,
        backups: dict[Path, str | None],
        rollback_all: Any,
        checkpoint: dict[str, Any] | None,
    ) -> tuple[TicketReceipt, dict[str, Any] | None]:
        steps_used = int(checkpoint.get("steps_used", 0)) if checkpoint else 0
        cost_usd = float(checkpoint.get("cost_usd", 0.0)) if checkpoint else 0.0
        patch_retries = int(checkpoint.get("patch_retries", 0)) if checkpoint else 0
        probe_retries = int(checkpoint.get("probe_retries", 0)) if checkpoint else 0
        current_tier = (
            AcquisitionTier(str(checkpoint["target_tier"]))
            if checkpoint and checkpoint.get("target_tier")
            else topic.active_tier
        )
        phase = (
            TicketPhase(str(checkpoint["resume_phase"]))
            if checkpoint and checkpoint.get("resume_phase")
            else TicketPhase.DIAGNOSE
        )

        last_probe: ProbeOutcome | None = None
        last_patch: PatchProposal | None = None
        previous_errors: list[str] = []
        last_sample_count = 0
        last_fill_rate = 0.0
        downgrade_feasible: bool | None = topic.downgrade_feasible
        domain_recipe: DomainRecipe | None = None
        in_downgrade_cooldown = False

        gap_id_raw = ticket.payload.get("gap_id") if ticket.payload else None
        ticket_gap_id = str(gap_id_raw) if isinstance(gap_id_raw, str) and gap_id_raw.strip() else None
        candidate_url_raw = ticket.payload.get("candidate_url") if ticket.payload else None
        candidate_url = (
            str(candidate_url_raw).strip()
            if isinstance(candidate_url_raw, str) and candidate_url_raw.strip()
            else None
        )
        candidate_dom_raw = ticket.payload.get("candidate_domain") if ticket.payload else None
        candidate_domain = (
            str(candidate_dom_raw).strip().lower()
            if isinstance(candidate_dom_raw, str) and candidate_dom_raw.strip()
            else ((urlsplit(candidate_url).hostname or "").lower() if candidate_url else None)
        )
        replaced_src_raw = ticket.payload.get("replaced_source") if ticket.payload else None
        replaced_source = (
            str(replaced_src_raw).strip().lower()
            if isinstance(replaced_src_raw, str) and replaced_src_raw.strip()
            else None
        )
        effective_domain = candidate_domain or _domain_of_topic(topic)

        def budget_exhausted() -> bool:
            return steps_used >= ticket.budget.max_steps or cost_usd >= ticket.budget.max_cost_usd

        def make_fail(reason: str) -> tuple[TicketReceipt, None]:
            rollback_all()
            _append_run_log(
                self._workspace_root,
                f"FAIL ticket={ticket.ticket_id} topic={ticket.topic_id} steps={steps_used} cost=${cost_usd:.4f} reason={reason}",
            )
            return (
                TicketReceipt(
                    ticket_id=ticket.ticket_id,
                    topic_id=ticket.topic_id,
                    outcome=TicketOutcome.FAILED,
                    active_tier=current_tier,
                    metrics=TicketMetrics(
                        steps_used=steps_used,
                        cost_usd=round(cost_usd, 6),
                        sample_count=last_sample_count,
                        required_fill_rate=last_fill_rate,
                    ),
                    gap_id=ticket_gap_id,
                    no_new_evidence=bool(ticket_gap_id),
                    failure_reason=reason[:400],
                ),
                None,
            )

        def make_suspend(reason: HumanActionReason, message: str, resume_at: TicketPhase) -> tuple[TicketReceipt, dict[str, Any]]:
            rollback_all()
            saved_cp = {
                "resume_phase": resume_at.value,
                "steps_used": steps_used,
                "cost_usd": round(cost_usd, 6),
                "patch_retries": patch_retries,
                "probe_retries": probe_retries,
                "target_tier": current_tier.value,
            }
            _append_run_log(
                self._workspace_root,
                f"SUSPEND ticket={ticket.ticket_id} topic={ticket.topic_id} reason={reason.value} checkpoint={resume_at.value}",
            )
            return (
                TicketReceipt(
                    ticket_id=ticket.ticket_id,
                    topic_id=ticket.topic_id,
                    outcome=TicketOutcome.SUSPENDED_NEEDS_HUMAN,
                    active_tier=current_tier,
                    metrics=TicketMetrics(
                        steps_used=steps_used,
                        cost_usd=round(cost_usd, 6),
                        sample_count=last_sample_count,
                        required_fill_rate=last_fill_rate,
                    ),
                    human_action_required=HumanActionRequest(
                        reason=reason,
                        message=message,
                        resume_checkpoint=resume_at,
                    ),
                    gap_id=ticket_gap_id,
                ),
                saved_cp,
            )

        while True:
            if phase == TicketPhase.DIAGNOSE:
                if budget_exhausted():
                    return make_fail("Budget exhausted during DIAGNOSE")
                steps_used += 1
                if not topic.required_schema:
                    return make_suspend(
                        HumanActionReason.AMBIGUOUS_CONTRACT,
                        f"Topic {topic.topic_id} has empty required_schema.",
                        TicketPhase.DIAGNOSE,
                    )
                domain = effective_domain
                domain_recipe = lookup_recipe(self._workspace_root, domain)
                in_downgrade_cooldown = is_in_downgrade_cooldown(domain_recipe)
                is_downgrade_attempt = bool(ticket.payload.get("downgrade_attempt"))
                if is_downgrade_attempt and in_downgrade_cooldown:
                    cooldown_str = (
                        domain_recipe.cooldown_until.isoformat()
                        if domain_recipe and domain_recipe.cooldown_until
                        else "active"
                    )
                    return make_fail(
                        f"Domain '{domain}' is in downgrade cooldown until {cooldown_str}; skipping downgrade probe"
                    )
                force_tier_raw = ticket.payload.get("force_tier")
                if isinstance(force_tier_raw, str) and force_tier_raw.strip():
                    try:
                        current_tier = AcquisitionTier(force_tier_raw.strip())
                    except ValueError:
                        pass
                elif (
                    not (checkpoint and checkpoint.get("target_tier"))
                    and domain_recipe is not None
                    and domain_recipe.active_tier is not None
                ):
                    current_tier = domain_recipe.active_tier
                    if domain_recipe.downgrade_feasible is not None:
                        downgrade_feasible = domain_recipe.downgrade_feasible
                phase = TicketPhase.PROBE
                continue

            if phase == TicketPhase.PROBE:
                if budget_exhausted():
                    return make_fail("Budget exhausted before PROBE")
                steps_used += 1
                probe_ctx: dict[str, Any] = {
                    "ticket_type": ticket.type.value,
                    "previous_errors": list(previous_errors),
                    "human_note": checkpoint.get("human_note") if checkpoint else None,
                    "recipe_active_tier": domain_recipe.active_tier.value if domain_recipe and domain_recipe.active_tier else None,
                    "recipe_downgrade_feasible": domain_recipe.downgrade_feasible if domain_recipe else None,
                    "in_downgrade_cooldown": in_downgrade_cooldown,
                    "recipe_notes": domain_recipe.notes if domain_recipe else None,
                    "candidate_url": candidate_url,
                    "candidate_domain": candidate_domain,
                    "replaced_source": replaced_source,
                }
                last_probe = await self._prober.probe(topic, target_tier=current_tier, context=probe_ctx)
                cost_usd += max(0.0, last_probe.cost_usd)
                if cost_usd > ticket.budget.max_cost_usd:
                    return make_fail(f"Cost ${cost_usd:.4f} exceeded max_cost_usd ${ticket.budget.max_cost_usd:.4f}")

                if last_probe.status == "blocked":
                    bkind = last_probe.block_kind
                    if bkind in (PageBlockKind.CAPTCHA, PageBlockKind.LOGIN_REDIRECT):
                        return make_suspend(
                            HumanActionReason.CAPTCHA_OR_LOGIN,
                            last_probe.reason or f"Target requires human login/CAPTCHA resolution ({bkind.value}).",
                            TicketPhase.PROBE,
                        )
                    next_tier = recommend_next_tier(current_tier, bkind) if bkind is not None else None
                    if next_tier is not None and next_tier != current_tier and probe_retries < MAX_PROBE_RETRIES:
                        current_tier = next_tier
                        probe_retries += 1
                        previous_errors.append(f"Escalated to {current_tier.value} due to {bkind}")
                        continue
                    return make_fail(f"PROBE blocked at {current_tier.value}: {last_probe.reason}")

                if last_probe.status != "ok":
                    return make_fail(f"PROBE failed: {last_probe.reason}")

                current_tier = last_probe.tier_used
                phase = TicketPhase.PATCH
                continue

            if phase == TicketPhase.PATCH:
                if budget_exhausted():
                    return make_fail("Budget exhausted before PATCH")
                if last_probe is None:
                    return make_fail("PATCH invoked without PROBE evidence")
                steps_used += 1
                last_patch = await self._patcher.generate_patch(
                    ticket=ticket,
                    topic=topic,
                    probe=last_probe,
                    previous_errors=list(previous_errors),
                    attempt=patch_retries + 1,
                )
                cost_usd += max(0.0, last_patch.cost_usd)
                if cost_usd > ticket.budget.max_cost_usd:
                    return make_fail(f"Cost ${cost_usd:.4f} exceeded max_cost_usd ${ticket.budget.max_cost_usd:.4f}")

                fetcher_path.parent.mkdir(parents=True, exist_ok=True)
                fetcher_path.write_text(last_patch.fetcher_source, encoding="utf-8")
                phase = TicketPhase.VERIFY
                continue

            if phase == TicketPhase.VERIFY:
                if last_patch is None:
                    return make_fail("VERIFY invoked without PATCH proposal")
                steps_used += 1
                baseline_rates: dict[str, float] | None = None
                if ticket.type == TicketType.TOPIC_EXTEND:
                    prev_records = load_latest_payloads(
                        self._repo_root / "data" / "streams",
                        topic.topic_id,
                        limit=50,
                    )
                    if len(prev_records) >= topic.min_sample_count:
                        baseline_rates = compute_field_fill_rates(prev_records, topic)

                replay = await run_detached_replay(
                    fetcher_source=last_patch.fetcher_source,
                    topic=topic,
                    http_client=self._http_client,
                    double_check_delay_sec=self._double_check_delay_sec,
                    baseline_fill_rates=baseline_rates,
                )
                if replay.verification is not None:
                    last_sample_count = replay.verification.sample_count
                    last_fill_rate = replay.verification.required_fill_rate

                if replay.passed:
                    downgrade_feasible = True if last_patch.target_tier in (AcquisitionTier.L0A, AcquisitionTier.L0B) else topic.downgrade_feasible
                    current_tier = last_patch.target_tier
                    phase = TicketPhase.COMMIT
                    continue

                err_summary = (
                    "; ".join(replay.ast_violations)
                    if replay.ast_violations
                    else (replay.error or "Unknown VERIFY failure")
                )
                previous_errors.append(err_summary)

                # If detached replay proves L3->L0 downgrade is blocked by short-lived auth/tokens,
                # record cooldown cleanly rather than burning retries.
                if not replay.downgrade_feasible and not replay.ast_violations and current_tier == AcquisitionTier.L3:
                    downgrade_feasible = False
                    cooldown = (datetime.now(UTC) + timedelta(days=DOWNGRADE_COOLDOWN_DAYS)).strftime("%Y-%m-%d")
                    _update_recipes_md(
                        self._workspace_root,
                        domain=_domain_of_topic(topic),
                        active_tier=AcquisitionTier.L3,
                        downgrade_feasible=False,
                        notes=f"Detached replay failed ({err_summary[:80]}); keep on L3",
                        cooldown_until=cooldown,
                    )
                    # Roll back only the rejected L0 fetcher script while keeping RECIPES.md cooldown note.
                    if backups[fetcher_path] is None and fetcher_path.exists():
                        fetcher_path.unlink()
                    elif backups[fetcher_path] is not None:
                        fetcher_path.write_text(backups[fetcher_path] or "", encoding="utf-8")
                    _append_run_log(
                        self._workspace_root,
                        f"DOWNGRADE_BLOCKED ticket={ticket.ticket_id} topic={ticket.topic_id} cooldown={cooldown}",
                    )
                    return (
                        TicketReceipt(
                            ticket_id=ticket.ticket_id,
                            topic_id=ticket.topic_id,
                            outcome=TicketOutcome.FAILED,
                            active_tier=AcquisitionTier.L3,
                            metrics=TicketMetrics(
                                steps_used=steps_used,
                                cost_usd=round(cost_usd, 6),
                                sample_count=last_sample_count,
                                required_fill_rate=last_fill_rate,
                            ),
                        ),
                        None,
                    )

                if patch_retries < MAX_PATCH_RETRIES and not budget_exhausted():
                    patch_retries += 1
                    phase = TicketPhase.PATCH
                    continue
                if probe_retries < MAX_PROBE_RETRIES and not budget_exhausted():
                    probe_retries += 1
                    phase = TicketPhase.PROBE
                    continue
                return make_fail(f"VERIFY exhausted retries: {err_summary}")

            if phase == TicketPhase.COMMIT:
                new_version = _bump_minor_version(topic.version)
                # Contract lock: load raw YAML and update ONLY metadata fields, never touching required_schema.
                raw_topic: dict[str, Any] = yaml.safe_load(topic_yaml_path.read_text(encoding="utf-8"))
                raw_topic["version"] = new_version
                raw_topic["status"] = "active"
                raw_topic["active_tier"] = current_tier.value
                raw_topic["entrypoint"] = fetcher_path.name
                raw_topic["downgrade_feasible"] = downgrade_feasible
                # A7: Hot-swap source_domain / seed_url when SourceScout replacement/extension succeeds.
                if candidate_url:
                    scope_obj = raw_topic.get("scope")
                    if not isinstance(scope_obj, dict):
                        scope_obj = {}
                        raw_topic["scope"] = scope_obj
                    prev_dom = str(scope_obj.get("source_domain") or "").strip().lower()
                    scope_obj["seed_url"] = candidate_url
                    if candidate_domain:
                        scope_obj["source_domain"] = candidate_domain
                    # Avoid stale retired api_endpoint shadowing the newly promoted seed_url.
                    old_api = scope_obj.get("api_endpoint")
                    if isinstance(old_api, str) and old_api.strip():
                        old_api_host = (urlsplit(old_api).hostname or "").lower()
                        if replaced_source and (
                            old_api_host == replaced_source
                            or old_api_host.removeprefix("www.") == replaced_source.removeprefix("www.")
                        ):
                            scope_obj.pop("api_endpoint", None)
                    cand_urls = scope_obj.get("candidate_urls")
                    if not isinstance(cand_urls, list):
                        cand_urls = []
                    if candidate_url not in cand_urls:
                        cand_urls.insert(0, candidate_url)
                    scope_obj["candidate_urls"] = cand_urls
                    if replaced_source or (prev_dom and candidate_domain and prev_dom != candidate_domain):
                        retired_list = scope_obj.get("retired_sources")
                        if not isinstance(retired_list, list):
                            retired_list = []
                        retired_tag = replaced_source or prev_dom
                        if retired_tag and retired_tag not in retired_list:
                            retired_list.append(retired_tag)
                        scope_obj["retired_sources"] = retired_list
                # Re-validate via TopicConfig before writing.
                TopicConfig.model_validate(raw_topic)
                topic_yaml_path.write_text(
                    yaml.safe_dump(raw_topic, allow_unicode=True, sort_keys=False),
                    encoding="utf-8",
                )

                notes = last_patch.summary if last_patch else f"Updated via {ticket.type.value}"
                _update_recipes_md(
                    self._workspace_root,
                    domain=effective_domain,
                    active_tier=current_tier,
                    downgrade_feasible=downgrade_feasible,
                    notes=notes,
                )

                commit_sha = commit_workspace_paths(
                    self._repo_root,
                    [topic_yaml_path, fetcher_path, recipes_path],
                    f"argus({ticket.topic_id}): {ticket.type.value.lower()} {new_version} [{current_tier.value}]",
                )
                _append_run_log(
                    self._workspace_root,
                    f"COMMIT ticket={ticket.ticket_id} topic={ticket.topic_id} version={new_version} tier={current_tier.value} commit={commit_sha or 'nogit'}",
                )
                return (
                    TicketReceipt(
                        ticket_id=ticket.ticket_id,
                        topic_id=ticket.topic_id,
                        outcome=TicketOutcome.READY,
                        new_version=new_version,
                        active_tier=current_tier,
                        metrics=TicketMetrics(
                            steps_used=steps_used,
                            cost_usd=round(cost_usd, 6),
                            sample_count=last_sample_count,
                            required_fill_rate=last_fill_rate,
                        ),
                        git_commit=commit_sha,
                        gap_id=ticket_gap_id,
                    ),
                    None,
                )

            return make_fail(f"Unexpected state {phase}")
