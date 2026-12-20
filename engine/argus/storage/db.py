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
    last_modified TEXT
);

CREATE TABLE IF NOT EXISTS snapshot_index (
    topic_id TEXT NOT NULL,
    item_key TEXT NOT NULL,
    last_hash TEXT NOT NULL,
    last_text TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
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
"""


async def open_db(db_path: Path) -> aiosqlite.Connection:
    """Open SQLite in WAL mode with foreign keys and ensure V1 schema exists."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = await aiosqlite.connect(db_path)
    conn.row_factory = aiosqlite.Row
    await conn.execute("PRAGMA journal_mode=WAL;")
    await conn.execute("PRAGMA foreign_keys=ON;")
    await conn.execute("PRAGMA busy_timeout=5000;")
    await conn.executescript(SCHEMA_SQL)
    await conn.commit()
    return conn
