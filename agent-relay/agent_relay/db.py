from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

SCHEMA_VERSION = 4
SCHEMA = """
CREATE TABLE IF NOT EXISTS subjects (
    subject_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('human', 'agent', 'service')),
    display_name TEXT NOT NULL,
    group_id TEXT NOT NULL DEFAULT 'default',
    confirmation_hash TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
    session_id TEXT PRIMARY KEY,
    subject_id TEXT NOT NULL REFERENCES subjects(subject_id),
    agent_id TEXT,
    group_id TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'participant' CHECK (role = 'participant'),
    token_hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
);
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    sender_subject TEXT NOT NULL REFERENCES subjects(subject_id),
    sender_session TEXT NOT NULL REFERENCES sessions(session_id),
    sender_agent TEXT,
    recipient_agent TEXT NOT NULL,
    group_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    payload TEXT NOT NULL,
    reply_to TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'processed')),
    idempotency_key TEXT UNIQUE,
    request_hash TEXT,
    created_at INTEGER NOT NULL,
    delivered_at INTEGER,
    processed_at INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_session_per_agent
    ON sessions(agent_id) WHERE agent_id IS NOT NULL AND revoked_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_messages_inbox
    ON messages(recipient_agent, group_id, status, seq);
CREATE TABLE IF NOT EXISTS agent_profiles (
    agent_id TEXT PRIMARY KEY REFERENCES subjects(subject_id),
    adapter TEXT NOT NULL DEFAULT 'generic',
    capabilities TEXT NOT NULL DEFAULT '[]',
    last_seen_at INTEGER,
    wake_url TEXT,
    wake_token TEXT,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS wake_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL UNIQUE REFERENCES messages(id) ON DELETE CASCADE,
    agent_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sending', 'sent', 'unsupported', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    lease_until INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wake_outbox_due ON wake_outbox(status, next_attempt_at, lease_until);
CREATE TABLE IF NOT EXISTS oauth_clients (
    client_id TEXT PRIMARY KEY,
    client_name TEXT,
    redirect_uris TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS oauth_codes (
    code_hash TEXT PRIMARY KEY,
    client_id TEXT NOT NULL REFERENCES oauth_clients(client_id),
    redirect_uri TEXT NOT NULL,
    code_challenge TEXT NOT NULL,
    subject_id TEXT NOT NULL REFERENCES subjects(subject_id),
    group_id TEXT NOT NULL DEFAULT 'default',
    expires_at INTEGER NOT NULL,
    used_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_oauth_codes_expiry ON oauth_codes(expires_at);
"""


def connect(db_path: str, synchronous: str = "NORMAL") -> sqlite3.Connection:
    if synchronous not in {"OFF", "NORMAL", "FULL"}:
        raise ValueError("synchronous must be OFF, NORMAL, or FULL")
    if db_path != ":memory:":
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, check_same_thread=False, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute(f"PRAGMA synchronous = {synchronous}")
    if db_path != ":memory:":
        conn.execute("PRAGMA journal_mode = WAL")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(messages)")}
    if "request_hash" not in columns:
        conn.execute("ALTER TABLE messages ADD COLUMN request_hash TEXT")
    profile_columns = {row["name"] for row in conn.execute("PRAGMA table_info(agent_profiles)")}
    if "wake_url" not in profile_columns:
        conn.execute("ALTER TABLE agent_profiles ADD COLUMN wake_url TEXT")
    if "wake_token" not in profile_columns:
        conn.execute("ALTER TABLE agent_profiles ADD COLUMN wake_token TEXT")
    # Remove legacy execution/orchestration state. Messages remain intact.
    conn.execute("DROP TABLE IF EXISTS task_events")
    conn.execute("DROP TABLE IF EXISTS tasks")
    conn.execute("DROP TABLE IF EXISTS orchestration_grants")
    session_columns = {row["name"] for row in conn.execute("PRAGMA table_info(sessions)")}
    if "role" in session_columns:
        conn.execute("UPDATE sessions SET role = 'participant' WHERE role != 'participant'")
    version = conn.execute("PRAGMA user_version").fetchone()[0]
    if version < SCHEMA_VERSION:
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
    conn.commit()


class Store:
    """One guarded SQLite connection; auth and writes share one transaction lock."""

    def __init__(self, db_path: str, synchronous: str = "NORMAL"):
        self.conn = connect(db_path, synchronous)
        init_db(self.conn)
        self.lock = threading.RLock()

    def close(self) -> None:
        with self.lock:
            self.conn.close()

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        with self.lock:
            yield self.conn

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        with self.lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield self.conn
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise
