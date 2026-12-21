"""Deterministic fast-loop runner for a single Topic (zero LLM calls) with A1/A2/A3 V2 contracts."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import aiosqlite
import yaml

from argus.contracts import (
    AccessScope,
    AcquisitionTier,
    ArtifactRef,
    CadenceMeta,
    EvidenceClass,
    ObservationStatus,
    RetentionPolicy,
    RunReceiptEvent,
    SnapshotEvent,
    TopicConfig,
)
from argus.fast_loop.diff import (
    build_field_provenance,
    canonicalize_page_text,
    classify_field_states,
    extract_grounded_claims,
    extract_record_temporal_anchors,
)
from argus.fast_loop.event_bus import PubSubEventBus
from argus.fast_loop.health import (
    classify_failure_cause,
    compute_backoff_until,
    record_topic_run_log,
)
from argus.routing.http_client import (
    DEFAULT_L0B_IMPERSONATE,
    CapturedRawResponse,
    GuardedHttpClient,
)
from argus.routing.source_scoring import SourceLifecycleManager
from argus.routing.sources import SourceRegistry
from argus.sandbox.ast_guard import validate_fetcher_ast
from argus.sandbox.subprocess_runner import (
    DEFAULT_SANDBOX_MEMORY_MB,
    DEFAULT_SANDBOX_TIMEOUT_SEC,
    execute_fetcher_in_sandbox,
)
from argus.sandbox.verifier import VerificationReport, verify_records_against_topic
from argus.storage.artifacts import ArtifactStore
from argus.storage.http_cache import SqliteHttpCacheStore
from argus.storage.streams import (
    DEFAULT_PRODUCER_ID,
    AppendOnlyStreamStore,
    compute_record_identity,
    decide_backfill_reason,
    load_latest_payloads,
)


@dataclass(frozen=True)
class FastLoopRunSummary:
    topic_id: str
    fetched_count: int
    created_count: int
    updated_count: int
    unchanged_count: int
    first_import: bool
    verification: VerificationReport
    woken_projects: tuple[str, ...] = ()
    upstream_records_loaded: int = 0
    skipped_304: bool = False
    claims_emitted: int = 0
    run_id: str = ""
    observation_status: ObservationStatus = "full_snapshot"
    emitted_event_ids: tuple[str, ...] = ()


def load_topic_config(workspace_root: Path, topic_id: str) -> TopicConfig:
    path = workspace_root / "topics" / topic_id / "topic.yaml"
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return TopicConfig.model_validate(raw)


def _read_validated_fetcher_source(fetcher_path: Path) -> str:
    source = fetcher_path.read_text(encoding="utf-8")
    ast_check = validate_fetcher_ast(source)
    if not ast_check.ok:
        raise ValueError(f"AST guard rejected {fetcher_path}: {'; '.join(ast_check.violations)}")
    return source


def _parse_published_at(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(raw)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


async def _compute_cadence_meta(
    db: aiosqlite.Connection,
    topic: TopicConfig,
    *,
    now: datetime,
) -> CadenceMeta:
    """Compute 3-axis cadence metadata: planned cron, actual success interval, and change-event interval."""
    regularity: Literal["regular_interval", "irregular_event"] = (
        "regular_interval"
        if str(topic.scope.get("cadence_regularity") or "") == "regular_interval"
        else "irregular_event"
    )
    expected_sec_raw = topic.scope.get("expected_interval_sec")
    expected_sec = int(expected_sec_raw) if isinstance(expected_sec_raw, int) and expected_sec_raw > 0 else None

    actual_success_interval: float | None = None
    async with db.execute(
        """
        SELECT observed_at FROM run_receipts
        WHERE topic_id=? AND observation_status NOT IN ('fetch_failed', 'dead_page_404')
        ORDER BY observed_at DESC LIMIT 2
        """,
        (topic.topic_id,),
    ) as cur:
        ok_rows = list(await cur.fetchall())
    if ok_rows:
        try:
            prev_ok = datetime.fromisoformat(str(ok_rows[0]["observed_at"]))
            actual_success_interval = round(max(0.0, (now - prev_ok).total_seconds()), 2)
        except ValueError:
            actual_success_interval = None

    change_interval: float | None = None
    async with db.execute(
        """
        SELECT created_at FROM stream_outbox
        WHERE topic_id=?
        ORDER BY id DESC LIMIT 2
        """,
        (topic.topic_id,),
    ) as cur:
        chg_rows = list(await cur.fetchall())
    if len(chg_rows) == 2:
        try:
            t1 = datetime.fromisoformat(str(chg_rows[0]["created_at"]))
            t0 = datetime.fromisoformat(str(chg_rows[1]["created_at"]))
            change_interval = round(max(0.0, (t1 - t0).total_seconds()), 2)
        except ValueError:
            change_interval = None

    return CadenceMeta(
        regularity=regularity,
        expected_interval_sec=expected_sec,
        planned_cron=topic.schedule_cron,
        actual_success_interval_sec=actual_success_interval,
        change_event_interval_sec=change_interval,
    )


def _match_captured_response(
    record_url: str,
    captured: list[CapturedRawResponse],
) -> CapturedRawResponse | None:
    if not captured:
        return None
    for item in reversed(captured):
        if item.url == record_url:
            return item
    if len(captured) == 1:
        return captured[0]
    # Prefer the most recent 200 response if record URL is a derived detail URL from a list endpoint.
    for item in reversed(captured):
        if item.status_code == 200:
            return item
    return captured[-1]


def _resolve_access_scope(raw: Any, fallback: AccessScope) -> AccessScope:
    if raw == "public":
        return "public"
    if raw == "internal":
        return "internal"
    if raw == "restricted":
        return "restricted"
    return fallback


def _resolve_retention_policy(raw: Any, fallback: RetentionPolicy) -> RetentionPolicy:
    if raw == "keep_90d":
        return "keep_90d"
    if raw == "keep_30d":
        return "keep_30d"
    if raw == "ephemeral":
        return "ephemeral"
    if raw == "no_store_license":
        return "no_store_license"
    return fallback


async def run_topic_fast_loop(
    *,
    workspace_root: Path,
    streams_root: Path,
    db: aiosqlite.Connection,
    topic_id: str,
    http_client: GuardedHttpClient | None = None,
    timeout_sec: float = DEFAULT_SANDBOX_TIMEOUT_SEC,
    memory_limit_mb: int = DEFAULT_SANDBOX_MEMORY_MB,
    producer_id: str = DEFAULT_PRODUCER_ID,
    artifacts_root: Path | None = None,
    auto_flush_outbox: bool = True,
) -> FastLoopRunSummary:
    """Execute a Topic's fetcher in an isolated subprocess sandbox with A1/A2/A3 V2 delivery guarantees."""
    topic = load_topic_config(workspace_root, topic_id)
    if not topic.entrypoint:
        raise ValueError(f"Topic {topic_id} has no entrypoint script configured")

    run_id = f"run_{uuid.uuid4().hex[:14]}"
    fetcher_path = workspace_root / "topics" / topic_id / topic.entrypoint
    fetcher_source = _read_validated_fetcher_source(fetcher_path)
    base_client = http_client or GuardedHttpClient()
    cache_store = SqliteHttpCacheStore(db, scope_key=topic_id)
    client = base_client.with_cache_store(
        cache_store,
        transparent_304_cache=True,
        default_impersonate=DEFAULT_L0B_IMPERSONATE if topic.active_tier == AcquisitionTier.L0B else None,
    )

    upstream_loaded = 0
    if topic.upstream_topic_id:
        upstream_payloads = load_latest_payloads(streams_root, topic.upstream_topic_id)
        client.upstream_records = upstream_payloads
        upstream_loaded = len(upstream_payloads)

    async with db.execute(
        "SELECT initialized_at, fail_count FROM topic_state WHERE topic_id=?", (topic_id,)
    ) as cur:
        state_row = await cur.fetchone()
    first_import = state_row is None or state_row["initialized_at"] is None
    prev_fail_count = int(state_row["fail_count"]) if state_row is not None else 0

    fetched_at = datetime.now(UTC)
    source_domain = str(topic.scope.get("source_domain") or topic_id)
    source_registry = SourceRegistry.load(workspace_root / "registry" / "sources.yaml")
    source_entry = source_registry.resolve(source_domain)
    lifecycle = SourceLifecycleManager(db)
    pre_scorecard = await lifecycle.get_scorecard(source_domain, source_registry)
    ev_class: EvidenceClass = (
        "empirical_precedent"
        if topic.role == "precedent_persona" or topic.scope.get("evidence_class") == "empirical_precedent"
        else ("official_rule" if topic.role == "policy_monitor" else "primary_registry")
    )
    source_meta = source_registry.to_source_weight_meta(
        source_domain,
        domain_tags=[str(topic.scope.get("region", "global"))],
        consecutive_failures=prev_fail_count,
        update_cadence_hint=topic.schedule_cron,
        source_score=pre_scorecard.score,
        lifecycle_status=pre_scorecard.lifecycle_status,
        evidence_class=ev_class,
    )
    cadence_meta = await _compute_cadence_meta(db, topic, now=fetched_at)
    store = AppendOnlyStreamStore(db, streams_root)
    artifact_store = ArtifactStore(db, artifacts_root or (streams_root.parent / "artifacts"))

    try:
        raw_records = await execute_fetcher_in_sandbox(
            fetcher_source,
            http_client=client,
            filename=str(fetcher_path),
            timeout_sec=timeout_sec,
            memory_limit_mb=memory_limit_mb,
        )
    except Exception as exc:
        # 3-way failure attribution (budget / provider / source) + exponential backoff; NEVER emit deletions.
        err_str = str(exc)[:500]
        cause = classify_failure_cause(exc)
        is_404 = bool(client.observed_statuses) and all(s in (404, 410) for s in client.observed_statuses)
        obs_status: ObservationStatus = "dead_page_404" if is_404 else "fetch_failed"
        now_iso = fetched_at.isoformat()
        next_fail = prev_fail_count + (1 if cause == "source" else 0)
        backoff_dt = compute_backoff_until(cause, next_fail, now=fetched_at)
        backoff_iso = backoff_dt.isoformat() if backoff_dt else None
        if cause == "source":
            await db.execute(
                """
                INSERT INTO topic_state (topic_id, last_fetch_at, fail_count, last_error, next_allowed_fetch_at)
                VALUES (?, ?, 1, ?, ?)
                ON CONFLICT(topic_id) DO UPDATE SET
                    last_fetch_at=excluded.last_fetch_at,
                    fail_count=topic_state.fail_count + 1,
                    last_error=excluded.last_error,
                    next_allowed_fetch_at=excluded.next_allowed_fetch_at
                """,
                (topic_id, now_iso, err_str, backoff_iso),
            )
        else:
            await db.execute(
                """
                INSERT INTO topic_state (topic_id, last_fetch_at, fail_count, last_error, next_allowed_fetch_at)
                VALUES (?, ?, 0, ?, ?)
                ON CONFLICT(topic_id) DO UPDATE SET
                    last_fetch_at=excluded.last_fetch_at,
                    last_error=excluded.last_error,
                    next_allowed_fetch_at=COALESCE(excluded.next_allowed_fetch_at, topic_state.next_allowed_fetch_at)
                """,
                (topic_id, now_iso, err_str, backoff_iso),
            )
        await db.commit()
        await record_topic_run_log(
            db,
            topic_id=topic_id,
            started_at=fetched_at,
            status="failed" if cause == "source" else cause,
            fetched_count=0,
            error=err_str,
        )
        await lifecycle.record_run_outcome(
            source_id=source_domain,
            registry=source_registry,
            ok=False,
            is_source_failure=(cause == "source"),
            now=fetched_at,
        )
        await store.record_run_receipt(
            RunReceiptEvent(
                producer_id=producer_id,
                run_id=run_id,
                topic_id=topic_id,
                source_id=source_meta.source_id,
                fetcher_version=topic.version,
                contract_version=topic.contract_version,
                observed_at=fetched_at,
                observation_status=obs_status,
                error=err_str,
                cadence_meta=cadence_meta,
            )
        )
        raise

    if not isinstance(raw_records, list):
        raise TypeError(f"Fetcher {fetcher_path} must return a list of dicts")
    records: list[dict[str, Any]] = [r for r in raw_records if isinstance(r, dict)]

    all_not_modified = (
        not first_import
        and client.requests_total > 0
        and client.not_modified_hits == client.requests_total
    )
    if all_not_modified and not records:
        now_iso = fetched_at.isoformat()
        await db.execute(
            """
            UPDATE topic_state
            SET last_ok_at=?, last_fetch_at=?, fail_count=0, last_error=NULL, next_allowed_fetch_at=NULL
            WHERE topic_id=?
            """,
            (now_iso, now_iso, topic_id),
        )
        await db.commit()
        await record_topic_run_log(
            db,
            topic_id=topic_id,
            started_at=fetched_at,
            status="ok",
            fetched_count=0,
        )
        await lifecycle.record_run_outcome(
            source_id=source_domain,
            registry=source_registry,
            ok=True,
            now=fetched_at,
        )
        await store.record_run_receipt(
            RunReceiptEvent(
                producer_id=producer_id,
                run_id=run_id,
                topic_id=topic_id,
                source_id=source_meta.source_id,
                fetcher_version=topic.version,
                contract_version=topic.contract_version,
                observed_at=fetched_at,
                observation_status="unchanged",
                skipped_304=True,
                cadence_meta=cadence_meta,
            )
        )
        ok_304_report = VerificationReport(
            passed=True,
            sample_count=0,
            min_sample_count=topic.min_sample_count,
            required_fill_rate=1.0,
            field_summaries=[],
            violations=[],
        )
        return FastLoopRunSummary(
            topic_id=topic_id,
            fetched_count=0,
            created_count=0,
            updated_count=0,
            unchanged_count=0,
            first_import=False,
            verification=ok_304_report,
            upstream_records_loaded=upstream_loaded,
            skipped_304=True,
            claims_emitted=0,
            run_id=run_id,
            observation_status="unchanged",
        )

    report = verify_records_against_topic(records, topic)
    if not report.passed:
        now_iso = fetched_at.isoformat()
        err_text = "; ".join(report.violations)[:1000]
        is_404_only = (
            bool(client.observed_statuses)
            and all(s in (404, 410) for s in client.observed_statuses)
            and len(records) == 0
        ) or any("soft-404" in v for v in report.violations)
        fail_obs_status: ObservationStatus = "dead_page_404" if is_404_only else "fetch_failed"
        backoff_dt = compute_backoff_until("source", prev_fail_count + 1, now=fetched_at)
        await db.execute(
            """
            INSERT INTO topic_state (topic_id, last_fetch_at, fail_count, last_error, next_allowed_fetch_at)
            VALUES (?, ?, 1, ?, ?)
            ON CONFLICT(topic_id) DO UPDATE SET
                last_fetch_at=excluded.last_fetch_at,
                fail_count=topic_state.fail_count + 1,
                last_error=excluded.last_error,
                next_allowed_fetch_at=excluded.next_allowed_fetch_at
            """,
            (topic_id, now_iso, err_text, backoff_dt.isoformat() if backoff_dt else None),
        )
        await db.commit()
        # Distinguish HTTP-200-but-0-items (status='ok', fetched_count=0 for `unstable` tracking) vs hard fail.
        http_200_empty = (
            len(records) == 0
            and bool(client.observed_statuses)
            and all(200 <= s < 300 for s in client.observed_statuses)
        )
        await record_topic_run_log(
            db,
            topic_id=topic_id,
            started_at=fetched_at,
            status="ok" if http_200_empty else "failed",
            fetched_count=len(records),
            error=err_text,
        )
        await lifecycle.record_run_outcome(
            source_id=source_domain,
            registry=source_registry,
            ok=False,
            fill_rate=report.required_fill_rate,
            is_source_failure=True,
            now=fetched_at,
        )
        await store.record_run_receipt(
            RunReceiptEvent(
                producer_id=producer_id,
                run_id=run_id,
                topic_id=topic_id,
                source_id=source_meta.source_id,
                fetcher_version=topic.version,
                contract_version=topic.contract_version,
                observed_at=fetched_at,
                observation_status=fail_obs_status,
                fetched_count=len(records),
                error=err_text,
                cadence_meta=cadence_meta,
            )
        )
        return FastLoopRunSummary(
            topic_id=topic_id,
            fetched_count=len(records),
            created_count=0,
            updated_count=0,
            unchanged_count=0,
            first_import=first_import,
            verification=report,
            skipped_304=all_not_modified,
            run_id=run_id,
            observation_status=fail_obs_status,
        )

    # Store captured raw HTTP responses once per URL under source access & retention policies.
    access_scope = _resolve_access_scope(topic.scope.get("access_scope"), source_entry.access_scope)
    retention_policy = _resolve_retention_policy(
        topic.scope.get("retention_policy"), source_entry.retention_policy
    )
    stored_artifacts: dict[str, tuple[ArtifactRef, str]] = {}
    for cap in client.captured_responses:
        if cap.url in stored_artifacts:
            continue
        art_ref = await artifact_store.store_response(
            url=cap.url,
            body=cap.body,
            media_type=cap.media_type,
            access_scope=access_scope,
            retention_policy=retention_policy,
        )
        raw_text = cap.body.decode("utf-8", errors="replace")
        stored_artifacts[cap.url] = (art_ref, raw_text)

    bus = PubSubEventBus(db, workspace_root)
    created = 0
    updated = 0
    unchanged = 0
    claims_emitted = 0
    woken: set[str] = set()
    observed_keys: list[str] = []
    emitted_event_ids: list[str] = []

    default_obs_status: ObservationStatus = (
        "partial_list"
        if str(topic.scope.get("coverage_mode") or "") == "partial_list"
        else "full_snapshot"
    )

    for idx, rec in enumerate(records):
        identity = compute_record_identity(
            rec,
            topic,
            source_id=source_meta.source_id,
            producer_id=producer_id,
            run_id=run_id,
            record_index=idx,
        )
        observed_keys.append(identity.item_key)
        record_url = str(rec.get("url") or rec.get("detail_url") or f"topic://{topic_id}/{identity.item_key}")

        canonical_src = json.dumps(rec, ensure_ascii=False, sort_keys=True, indent=2)
        snap = canonicalize_page_text(canonical_src, is_markdown=True)
        published_at, published_time, effective_time, expires_time = extract_record_temporal_anchors(
            rec, topic
        )
        if published_at is None:
            published_at = _parse_published_at(rec.get("published_at"))

        backfill = decide_backfill_reason(
            first_import=first_import,
            fetched_at=fetched_at,
            published_at=published_at,
        )

        matched_cap = _match_captured_response(record_url, client.captured_responses)
        art_ref_for_rec: ArtifactRef | None = None
        raw_text_for_rec: str | None = None
        if matched_cap is not None and matched_cap.url in stored_artifacts:
            art_ref_for_rec, raw_text_for_rec = stored_artifacts[matched_cap.url]
        else:
            art_ref_for_rec = ArtifactRef(
                access_scope=access_scope,
                retention_policy=retention_policy,
                verifiable=False,
                unverifiable_reason="no_raw_http_response_captured",
            )

        provenance = build_field_provenance(
            rec,
            topic=topic,
            raw_artifact_text=raw_text_for_rec if (art_ref_for_rec and art_ref_for_rec.verifiable) else None,
            raw_artifact_id=art_ref_for_rec.artifact_id if art_ref_for_rec else None,
            raw_digest=art_ref_for_rec.digest_value if art_ref_for_rec else None,
            raw_media_type=art_ref_for_rec.media_type if art_ref_for_rec else None,
        )
        field_states = classify_field_states(rec, topic)
        claims = extract_grounded_claims(
            rec,
            topic=topic,
            source_text=snap.text,
            raw_artifact_text=raw_text_for_rec if (art_ref_for_rec and art_ref_for_rec.verifiable) else None,
            raw_artifact_id=art_ref_for_rec.artifact_id if art_ref_for_rec else None,
        )
        rec_obs_status: ObservationStatus = (
            "source_withdrawn"
            if rec.get("source_withdrawn") is True
            else default_obs_status
        )

        event = SnapshotEvent(
            schema_version="v2",
            producer_id=producer_id,
            run_id=run_id,
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            topic_id=topic_id,
            source_id=source_meta.source_id,
            item_key=identity.item_key,
            identity_kind=identity.identity_kind,
            identity_version=identity.identity_version,
            migrated_from_item_key=identity.migrated_from_item_key,
            fetcher_version=topic.version,
            contract_version=topic.contract_version,
            url=record_url,
            canonical_hash=snap.sha256_hash,
            fetched_at=fetched_at,
            published_at=published_at,
            published_time=published_time,
            effective_time=effective_time,
            expires_time=expires_time,
            backfill_reason=backfill,
            active_tier=topic.active_tier,
            observation_status=rec_obs_status,
            payload=rec,
            field_states=field_states,
            artifact_ref=art_ref_for_rec,
            field_provenance=provenance,
            claims=claims,
            source_meta=source_meta,
            cadence_meta=cadence_meta,
        )
        res = await store.append_if_changed(
            item_key=identity.item_key,
            canonical_text=snap.text,
            event=event,
            identity_kind=identity.identity_kind,
            migrated_from_item_key=identity.migrated_from_item_key,
            auto_flush=auto_flush_outbox,
        )
        if res.change_kind == "created":
            created += 1
            claims_emitted += len(claims)
            if res.event_id:
                emitted_event_ids.append(res.event_id)
        elif res.change_kind == "updated":
            updated += 1
            claims_emitted += len(claims)
            if res.event_id:
                emitted_event_ids.append(res.event_id)
        else:
            unchanged += 1

        if res.written and res.change_kind in ("created", "updated"):
            routed_event = event.model_copy(
                update={
                    "line_diff": res.line_diff or None,
                    "revision": res.revision,
                    "previous_event_id": res.previous_event_id,
                    "sequence_no": res.sequence_no,
                }
            )
            for w in await bus.route_snapshot(routed_event, change_kind=res.change_kind, now=fetched_at):
                woken.add(w.project_id)

    now_iso = fetched_at.isoformat()
    init_iso = now_iso if first_import else str(state_row["initialized_at"])  # type: ignore[index]
    await db.execute(
        """
        INSERT INTO topic_state
            (topic_id, initialized_at, last_ok_at, last_fetch_at, fail_count, last_error, next_allowed_fetch_at)
        VALUES (?, ?, ?, ?, 0, NULL, NULL)
        ON CONFLICT(topic_id) DO UPDATE SET
            initialized_at=COALESCE(topic_state.initialized_at, excluded.initialized_at),
            last_ok_at=excluded.last_ok_at,
            last_fetch_at=excluded.last_fetch_at,
            fail_count=0,
            last_error=NULL,
            next_allowed_fetch_at=NULL
        """,
        (topic_id, init_iso, now_iso, now_iso),
    )
    await db.commit()
    await record_topic_run_log(
        db,
        topic_id=topic_id,
        started_at=fetched_at,
        status="ok",
        fetched_count=len(records),
        created_count=created,
        updated_count=updated,
    )
    verifiable_hits = sum(1 for ref, _ in stored_artifacts.values() if ref.verifiable)
    verifiable_ratio = (
        verifiable_hits / len(stored_artifacts) if stored_artifacts else 0.0
    )
    await lifecycle.record_run_outcome(
        source_id=source_domain,
        registry=source_registry,
        ok=True,
        fill_rate=report.required_fill_rate,
        verifiable_ratio=verifiable_ratio,
        now=fetched_at,
    )

    final_obs_status: ObservationStatus = (
        "unchanged" if (created == 0 and updated == 0 and unchanged > 0) else default_obs_status
    )
    await store.record_run_receipt(
        RunReceiptEvent(
            producer_id=producer_id,
            run_id=run_id,
            topic_id=topic_id,
            source_id=source_meta.source_id,
            fetcher_version=topic.version,
            contract_version=topic.contract_version,
            observed_at=fetched_at,
            observation_status=final_obs_status,
            fetched_count=len(records),
            created_count=created,
            updated_count=updated,
            unchanged_count=unchanged,
            skipped_304=all_not_modified,
            observed_item_keys=observed_keys,
            cadence_meta=cadence_meta,
        )
    )

    return FastLoopRunSummary(
        topic_id=topic_id,
        fetched_count=len(records),
        created_count=created,
        updated_count=updated,
        unchanged_count=unchanged,
        first_import=first_import,
        verification=report,
        woken_projects=tuple(sorted(woken)),
        upstream_records_loaded=upstream_loaded,
        skipped_304=all_not_modified,
        claims_emitted=claims_emitted,
        run_id=run_id,
        observation_status=final_obs_status,
        emitted_event_ids=tuple(emitted_event_ids),
    )
