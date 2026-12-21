"""SQLite WAL connection manager and core V1 schema initialization."""

from __future__ import annotations

from pathlib import Path

import aiosqlite

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS receipts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    logical_key TEXT NOT NULL UNIQUE,
    service TEXT NOT NULL,
    model TEXT,
    purpose TEXT NOT NULL,
    subject TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'received', 'completed', 'failed', 'unknown')),
    attempts INTEGER NOT NULL DEFAULT 1,
    response_json TEXT,
    cost_usd REAL,
    error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS receipt_attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    receipt_id INTEGER NOT NULL REFERENCES receipts(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    service TEXT NOT NULL,
    model TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'received', 'failed', 'unknown')),
    cost_usd REAL,
    latency_ms INTEGER,
    error TEXT,
    auto_released INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL,
    finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_receipt_attempts_budget
    ON receipt_attempts(service, started_at);

CREATE TABLE IF NOT EXISTS service_budgets (
    service TEXT PRIMARY KEY,
    per_minute INTEGER NOT NULL,
    per_hour INTEGER NOT NULL,
    per_day INTEGER NOT NULL,
    daily_cost_usd REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS provider_stops (
    stop_key TEXT PRIMARY KEY,
    until_iso TEXT NOT NULL,
    refused_at TEXT NOT NULL,
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS topic_state (
    topic_id TEXT PRIMARY KEY,
    initialized_at TEXT,
    last_ok_at TEXT,
    last_fetch_at TEXT,
    fail_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    etag TEXT,
    last_modified TEXT,
    next_allowed_fetch_at TEXT
);

CREATE TABLE IF NOT EXISTS snapshot_index (
    topic_id TEXT NOT NULL,
    item_key TEXT NOT NULL,
    last_hash TEXT NOT NULL,
    last_text TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    last_event_id TEXT,
    identity_kind TEXT NOT NULL DEFAULT 'stable',
    last_seen_run_id TEXT,
    PRIMARY KEY (topic_id, item_key)
);

CREATE TABLE IF NOT EXISTS tickets (
    ticket_id TEXT PRIMARY KEY,
    topic_id TEXT NOT NULL,
    type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    priority TEXT NOT NULL,
    priority_rank INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'ready', 'suspended', 'failed')),
    envelope_json TEXT NOT NULL,
    receipt_json TEXT,
    checkpoint_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tickets_topic_status
    ON tickets(topic_id, status, priority_rank, created_at);

CREATE TABLE IF NOT EXISTS topic_run_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_id TEXT NOT NULL,
    started_at TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ok', 'failed', 'budget', 'provider')),
    fetched_count INTEGER NOT NULL DEFAULT 0,
    created_count INTEGER NOT NULL DEFAULT 0,
    updated_count INTEGER NOT NULL DEFAULT 0,
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_topic_run_logs_topic_time
    ON topic_run_logs(topic_id, started_at);

CREATE TABLE IF NOT EXISTS subscription_cooldowns (
    project_id TEXT NOT NULL,
    topic_id TEXT NOT NULL,
    last_triggered_at TEXT NOT NULL,
    PRIMARY KEY (project_id, topic_id)
);

CREATE TABLE IF NOT EXISTS http_cache (
    scope_key TEXT NOT NULL,
    url TEXT NOT NULL,
    etag TEXT,
    last_modified TEXT,
    status_code INTEGER,
    headers_json TEXT,
    body_blob BLOB,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope_key, url)
);

CREATE TABLE IF NOT EXISTS external_signals (
    signal_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    kind TEXT NOT NULL,
    topic_id TEXT,
    action TEXT NOT NULL,
    ticket_id TEXT,
    payload_json TEXT NOT NULL,
    received_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_id TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    sequence_no INTEGER NOT NULL,
    event_id TEXT NOT NULL UNIQUE,
    item_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    canonical_hash TEXT NOT NULL,
    event_json TEXT NOT NULL,
    delivered_at TEXT,
    delivery_attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    UNIQUE(topic_id, partition_key, sequence_no)
);

CREATE INDEX IF NOT EXISTS idx_stream_outbox_pending
    ON stream_outbox(topic_id, delivered_at, sequence_no);

CREATE TABLE IF NOT EXISTS run_receipts (
    run_id TEXT PRIMARY KEY,
    topic_id TEXT NOT NULL,
    producer_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    observation_status TEXT NOT NULL,
    fetched_count INTEGER NOT NULL DEFAULT 0,
    created_count INTEGER NOT NULL DEFAULT 0,
    updated_count INTEGER NOT NULL DEFAULT 0,
    unchanged_count INTEGER NOT NULL DEFAULT 0,
    skipped_304 INTEGER NOT NULL DEFAULT 0,
    receipt_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_receipts_topic_time
    ON run_receipts(topic_id, observed_at);

CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    storage_uri TEXT,
    media_type TEXT NOT NULL,
    byte_length INTEGER NOT NULL,
    access_scope TEXT NOT NULL,
    retention_policy TEXT NOT NULL,
    verifiable INTEGER NOT NULL DEFAULT 1,
    unverifiable_reason TEXT,
    source_url TEXT NOT NULL,
    captured_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS gap_governance (
    gap_fingerprint TEXT PRIMARY KEY,
    gap_id TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    question TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    cumulative_cost_usd REAL NOT NULL DEFAULT 0.0,
    last_attempt_at TEXT NOT NULL,
    cooldown_until TEXT,
    last_ticket_id TEXT,
    last_outcome TEXT,
    no_progress_streak INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS source_metrics (
    source_id TEXT PRIMARY KEY,
    lifecycle_status TEXT NOT NULL DEFAULT 'active'
        CHECK (lifecycle_status IN ('active', 'degraded', 'quarantined', 'retired')),
    total_runs_30d INTEGER NOT NULL DEFAULT 0,
    ok_runs_30d INTEGER NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    consecutive_successes INTEGER NOT NULL DEFAULT 0,
    heal_failures INTEGER NOT NULL DEFAULT 0,
    avg_fill_rate REAL NOT NULL DEFAULT 1.0,
    verifiable_ratio REAL NOT NULL DEFAULT 1.0,
    noisy_ratio REAL NOT NULL DEFAULT 0.0,
    score REAL NOT NULL DEFAULT 0.75,
    status_reason TEXT,
    quarantined_until TEXT,
    retired_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS source_candidates (
    candidate_id TEXT PRIMARY KEY,
    topic_id TEXT NOT NULL,
    domain TEXT NOT NULL,
    url TEXT NOT NULL,
    title TEXT,
    snippet TEXT,
    discovered_via TEXT NOT NULL,
    l0_probe_ok INTEGER NOT NULL DEFAULT 0,
    recommended_tier TEXT,
    initial_score REAL NOT NULL DEFAULT 0.0,
    status TEXT NOT NULL DEFAULT 'discovered'
        CHECK (status IN ('discovered', 'verified', 'promoted', 'rejected')),
    discovered_at TEXT NOT NULL,
    promoted_at TEXT,
    UNIQUE(topic_id, url)
);
"""


async def _ensure_schema_migrations(conn: aiosqlite.Connection) -> None:
    """Safely add additive V2/A4 columns to pre-existing SQLite databases."""
    async with conn.execute("PRAGMA table_info(snapshot_index)") as cur:
        snap_cols = {str(row["name"]) for row in await cur.fetchall()}
    for col_name, col_def in (
        ("revision", "INTEGER NOT NULL DEFAULT 1"),
        ("last_event_id", "TEXT"),
        ("identity_kind", "TEXT NOT NULL DEFAULT 'stable'"),
        ("last_seen_run_id", "TEXT"),
    ):
        if col_name not in snap_cols:
            await conn.execute(f"ALTER TABLE snapshot_index ADD COLUMN {col_name} {col_def}")

    async with conn.execute("PRAGMA table_info(topic_state)") as cur:
        ts_cols = {str(row["name"]) for row in await cur.fetchall()}
    if "next_allowed_fetch_at" not in ts_cols:
        await conn.execute("ALTER TABLE topic_state ADD COLUMN next_allowed_fetch_at TEXT")


async def open_db(db_path: Path) -> aiosqlite.Connection:
    """Open SQLite in WAL mode with foreign keys and ensure V1/V2 schema exists."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = await aiosqlite.connect(db_path)
    conn.row_factory = aiosqlite.Row
    await conn.execute("PRAGMA journal_mode=WAL;")
    await conn.execute("PRAGMA foreign_keys=ON;")
    await conn.execute("PRAGMA busy_timeout=5000;")
    await conn.executescript(SCHEMA_SQL)
    await _ensure_schema_migrations(conn)
    await conn.commit()
    return conn
