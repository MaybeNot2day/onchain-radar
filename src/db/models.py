from __future__ import annotations

import sqlite3
from pathlib import Path


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    token_address TEXT NOT NULL,
    chain TEXT NOT NULL CHECK(chain IN ('solana', 'base')),
    symbol TEXT,
    name TEXT,
    pair_address TEXT,
    paired_with TEXT,
    deployer_address TEXT,
    discovered_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    discovered_via TEXT NOT NULL CHECK(discovered_via IN ('dex_listener', 'nansen_screener', 'bankr_launches', 'flaunch_api')),
    initial_liquidity_usd REAL,
    tier TEXT NOT NULL DEFAULT 'hot' CHECK(tier IN ('hot', 'warm', 'archived')),
    last_checked_at TIMESTAMP,
    check_count INTEGER DEFAULT 0,
    current_price_usd REAL,
    volume_24h_usd REAL,
    holder_count INTEGER,
    market_cap_usd REAL,
    liquidity_usd REAL,
    baseline_volume_24h REAL,
    baseline_holder_count INTEGER,
    baseline_set_at TIMESTAMP,
    alert_count INTEGER DEFAULT 0,
    last_alert_at TIMESTAMP,
    UNIQUE(token_address, chain)
);

CREATE TABLE IF NOT EXISTS volume_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    token_id INTEGER NOT NULL REFERENCES tokens(id),
    checked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    volume_usd REAL,
    inflow_usd REAL,
    outflow_usd REAL,
    holder_count INTEGER,
    price_usd REAL
);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    token_id INTEGER NOT NULL REFERENCES tokens(id),
    triggered_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    alert_type TEXT NOT NULL,
    alert_data JSON,
    summary TEXT,
    sent_to_telegram BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS credit_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint TEXT NOT NULL,
    credits_used INTEGER NOT NULL,
    called_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    success BOOLEAN
);

CREATE TABLE IF NOT EXISTS source_cursors (
    source TEXT PRIMARY KEY,
    last_value TEXT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_tokens_tier ON tokens(tier);
CREATE INDEX IF NOT EXISTS idx_tokens_chain ON tokens(chain);
CREATE INDEX IF NOT EXISTS idx_tokens_discovered ON tokens(discovered_at);
CREATE INDEX IF NOT EXISTS idx_volume_history_token ON volume_history(token_id, checked_at);
"""


def ensure_parent(path: str) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)


def open_connection(db_path: str) -> sqlite3.Connection:
    ensure_parent(db_path)
    conn = sqlite3.connect(db_path, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def init_db(db_path: str) -> None:
    conn = open_connection(db_path)
    try:
        conn.executescript(SCHEMA_SQL)
        conn.commit()
    finally:
        conn.close()
