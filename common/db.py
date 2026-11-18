"""SQLite connection helpers and schema management."""
from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator

# One re-entrant lock per live connection. sqlite3.Connection supports neither
# attribute assignment nor weak references, so key by id() and clean up on
# close(). Connections in this project are long-lived singletons.
_LOCKS: dict[int, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()

SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS events (
    fingerprint TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('firing', 'recovery')),
    summary     TEXT NOT NULL,
    received_at REAL NOT NULL,
    PRIMARY KEY (fingerprint, seq)
);

CREATE TABLE IF NOT EXISTS alerts (
    fingerprint     TEXT PRIMARY KEY,
    current_seq     INTEGER NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('firing', 'recovered')),
    summary         TEXT NOT NULL,
    round           INTEGER NOT NULL DEFAULT 0,
    last_event_at   REAL NOT NULL,
    updated_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS notifications (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    notification_no TEXT NOT NULL UNIQUE,
    fingerprint     TEXT NOT NULL,
    round           INTEGER NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('firing', 'recovery')),
    summary         TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'in_transit', 'delivered', 'failed')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_retry_at   REAL NOT NULL DEFAULT 0,
    enqueued_at     REAL NOT NULL,
    delivered_at    REAL,
    last_error      TEXT,
    -- Delivery lease. Exactly one worker may own an in-transit row. The
    -- monotonically increasing lease_token fences late results from a worker
    -- whose lease has expired and been reclaimed by somebody else.
    lease_owner     TEXT,
    lease_token     INTEGER NOT NULL DEFAULT 0,
    lease_expires_at REAL,
    in_transit_at   REAL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_notifications_fp_round_kind
    ON notifications(fingerprint, round, kind);
CREATE INDEX IF NOT EXISTS ix_notifications_dispatch
    ON notifications(status, next_retry_at);
-- Head-of-line checks scan earlier rows of the same fingerprint.
CREATE INDEX IF NOT EXISTS ix_notifications_fp_id
    ON notifications(fingerprint, id);

CREATE TABLE IF NOT EXISTS silences (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    until_ts   REAL NOT NULL,
    reason     TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
"""


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # WAL keeps readers working while the worker writes; foreign keys and
    # explicit transactions give us the atomicity guarantees we rely on.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    with _LOCKS_GUARD:
        _LOCKS[id(conn)] = threading.RLock()
    return conn


def close(conn: sqlite3.Connection) -> None:
    with _LOCKS_GUARD:
        _LOCKS.pop(id(conn), None)
    conn.close()


def init_db(db_path: str) -> None:
    conn = connect(db_path)
    try:
        conn.executescript(SCHEMA)
        _migrate(conn)
        conn.commit()
    finally:
        close(conn)


def _migrate(conn: sqlite3.Connection) -> None:
    """Add lease columns to databases created by older releases.

    Multiple alert instances may start at the same time against one file, so a
    concurrent migration is tolerated: ALTER failures caused by the column
    already existing are ignored, and the final UPDATE is idempotent.
    """
    existing = {
        row["name"] for row in conn.execute("PRAGMA table_info(notifications)").fetchall()
    }
    for column, ddl in (
        ("lease_owner", "TEXT"),
        ("lease_token", "INTEGER NOT NULL DEFAULT 0"),
        ("lease_expires_at", "REAL"),
        ("in_transit_at", "REAL"),
    ):
        if column in existing:
            continue
        try:
            conn.execute(f"ALTER TABLE notifications ADD COLUMN {column} {ddl}")
        except sqlite3.OperationalError as exc:
            if "duplicate column" not in str(exc).lower():
                raise
    # Rows left in_transit by a previous process have no usable lease; make
    # them immediately claimable again with their original notification_no.
    # A row without an expiry could never be reclaimed, so treat it the same.
    conn.execute(
        "UPDATE notifications SET status='pending', lease_owner=NULL, "
        "lease_expires_at=NULL, in_transit_at=NULL "
        "WHERE status='in_transit' AND (lease_owner IS NULL OR lease_expires_at IS NULL)"
    )


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Serialized write transaction with lock-retry.

    The connection's RLock makes multi-threaded ingestion on one connection
    safe; BEGIN IMMEDIATE plus the busy timeout/retry backstop handles
    multi-process contention. Application-level checks stay inside the
    transaction, making each read-check-write sequence atomic.
    """
    lock = _LOCKS.get(id(conn))
    if lock is not None:
        lock.acquire()
    attempt = 0
    try:
        while True:
            try:
                conn.execute("BEGIN IMMEDIATE")
                break
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or attempt >= 50:
                    raise
                attempt += 1
                time.sleep(0.02 * attempt)
        try:
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    finally:
        if lock is not None:
            lock.release()
