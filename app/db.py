"""SQLite persistence for the backup registry.

Every multi-statement operation runs inside an explicit transaction.  Write
transactions use ``BEGIN IMMEDIATE`` so that quota checks and inserts are
serialised across threads *and* across processes by SQLite's write lock.

Besides the raw ``refs`` ledger, the schema carries materialised accounting
state (``block_sharers`` / ``project_usage``) so that a quota check only has to
touch the blocks named by the manifest being registered, never the whole
reference set.  ``meta`` records the accounting format version; on startup a
rebuild happens only when that marker is missing or older, so restarting a
container against the same volume never rescans the registry.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS projects (
    id          TEXT PRIMARY KEY,
    quota_bytes INTEGER NOT NULL CHECK (quota_bytes >= 0)
);

CREATE TABLE IF NOT EXISTS blocks (
    digest TEXT PRIMARY KEY,
    length INTEGER NOT NULL CHECK (length >= 0)
);

CREATE TABLE IF NOT EXISTS backups (
    backup_id     TEXT PRIMARY KEY,
    project_id    TEXT NOT NULL REFERENCES projects(id),
    manifest_hash TEXT NOT NULL,
    manifest_json TEXT NOT NULL,
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS refs (
    backup_id TEXT NOT NULL REFERENCES backups(backup_id) ON DELETE CASCADE,
    digest    TEXT NOT NULL REFERENCES blocks(digest),
    PRIMARY KEY (backup_id, digest)
);
CREATE INDEX IF NOT EXISTS refs_digest_idx ON refs(digest);

-- Materialised per-block apportionment: one row per (digest, referencing
-- project).  Rows are rewritten only when a block's sharer set changes, i.e.
-- on a project's first reference or the removal of its last reference.
CREATE TABLE IF NOT EXISTS block_sharers (
    digest      TEXT NOT NULL REFERENCES blocks(digest),
    project_id  TEXT NOT NULL,
    share_bytes INTEGER NOT NULL CHECK (share_bytes >= 0),
    PRIMARY KEY (digest, project_id)
);

-- Materialised per-project totals; always equal to the sum of that project's
-- block_sharers rows.  Kept incrementally, never recomputed from refs.
CREATE TABLE IF NOT EXISTS project_usage (
    project_id TEXT PRIMARY KEY REFERENCES projects(id),
    used_bytes INTEGER NOT NULL CHECK (used_bytes >= 0)
);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class Database:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=30.0,
            isolation_level=None,  # autocommit; transactions are explicit
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 30000")
        return conn

    def initialize(self) -> None:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        conn = self.connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    @contextmanager
    def transaction(self, write: bool = False):
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
