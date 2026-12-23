"""Per-campaign prospective developer memory.

The store starts empty at T0 and only accumulates creator -> token links that
the campaign itself observed at acquisition time.  It owns a dedicated SQLite
file, never the canonical ``data/trenches.db``, and has exactly one writer:
the thread that opened it.  Readers use separate ``mode=ro`` connections and
the point-in-time ``reputation`` query, so a link written at T is invisible to
evaluations whose cutoff precedes T.
"""
from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import threading
from typing import Any, Mapping

from m3m3.storage.repositories import upsert_token
from m3m3.storage.schema import DEVELOPER_VERSIONS_DDL

from .repository import link_token, upsert_dev


DEVELOPER_MEMORY_SCHEMA_V1 = "m3m3-developer-memory/v1"
DEVELOPER_MEMORY_BUSY_TIMEOUT_MS = 5_000
# Only a verified metadata creator is a developer identity.  The update
# authority is frequently a launchpad-wide key and would merge unrelated tokens.
RECORDED_IDENTITY_TYPES = frozenset({"metadata_verified_creator"})

# Column-compatible with the canonical tokens/dev_entities/dev_tokens tables so
# ``dev_reputation.repository`` reads and writes it unchanged.
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS developer_memory_v1_metadata (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    schema_version TEXT NOT NULL,
    scope TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chain TEXT NOT NULL, address TEXT NOT NULL,
    symbol TEXT, name TEXT, creator TEXT, launchpad TEXT, launchpad_platform TEXT,
    first_seen TEXT NOT NULL, created_timestamp INTEGER, UNIQUE(chain, address)
);
CREATE TABLE IF NOT EXISTS dev_entities (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chain TEXT NOT NULL,
    address TEXT NOT NULL, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    UNIQUE(chain, address)
);
CREATE TABLE IF NOT EXISTS dev_tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT, dev_id INTEGER NOT NULL,
    token_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'creator',
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    outcome TEXT NOT NULL DEFAULT 'UNKNOWN', outcome_confidence REAL,
    outcome_reason TEXT, outcome_source TEXT, labeled_at TEXT,
    UNIQUE(dev_id, token_id, role),
    FOREIGN KEY(dev_id) REFERENCES dev_entities(id) ON DELETE CASCADE,
    FOREIGN KEY(token_id) REFERENCES tokens(id) ON DELETE CASCADE,
    CHECK(outcome IN ('RUG','DEAD','FAILED','SURVIVED','SUCCESS','UNKNOWN'))
);
CREATE INDEX IF NOT EXISTS idx_dev_tokens_dev ON dev_tokens(dev_id);
CREATE INDEX IF NOT EXISTS idx_dev_tokens_token ON dev_tokens(token_id);
"""
OWNED_TABLES = frozenset({
    "developer_memory_v1_metadata", "tokens", "dev_entities", "dev_tokens",
    "sqlite_sequence", "dev_outcome_versions", "dev_link_intake",
})


class DeveloperMemoryStoreV1:
    """Single-writer, campaign-scoped developer memory."""

    def __init__(
        self, path: str | Path, *, created_at_utc: str,
        busy_timeout_ms: int = DEVELOPER_MEMORY_BUSY_TIMEOUT_MS,
    ) -> None:
        if type(busy_timeout_ms) is not int or not 1 <= busy_timeout_ms <= 60_000:
            raise ValueError("developer memory busy timeout must be 1..60000 ms")
        self.path = Path(path)
        if self.path.name == "trenches.db":
            raise ValueError("developer memory must not use the canonical trenches database")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.busy_timeout_ms = busy_timeout_ms
        self._owner_pid = os.getpid()
        self._owner_thread_id = threading.get_ident()
        self._connection = sqlite3.connect(str(self.path), timeout=busy_timeout_ms / 1000.0)
        try:
            self._connection.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
            foreign = {
                str(row[0]) for row in self._connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            } - OWNED_TABLES
            if foreign:
                raise ValueError(
                    "developer memory refuses a database with foreign tables:"
                    + ",".join(sorted(foreign))
                )
            # Reads and writes never overlap (reads finish before the batch is
            # persisted), so a rollback journal avoids WAL/SHM sidecars.
            journal_mode = str(
                self._connection.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
            ).lower()
            if journal_mode != "delete":
                raise RuntimeError(f"developer memory journal mode unavailable:{journal_mode}")
            self._connection.execute("PRAGMA synchronous=FULL")
            self._connection.execute("PRAGMA foreign_keys=ON")
            with self._connection:
                self._connection.executescript(SCHEMA_SQL + DEVELOPER_VERSIONS_DDL)
                self._connection.execute(
                    """INSERT OR IGNORE INTO developer_memory_v1_metadata
                       (singleton,schema_version,scope,created_at_utc) VALUES(1,?,?,?)""",
                    (DEVELOPER_MEMORY_SCHEMA_V1, "per-campaign", created_at_utc),
                )
            row = self._connection.execute(
                "SELECT schema_version FROM developer_memory_v1_metadata WHERE singleton=1"
            ).fetchone()
            if row is None or row[0] != DEVELOPER_MEMORY_SCHEMA_V1:
                raise RuntimeError(f"developer memory schema incompatible:{row!r}")
        except BaseException:
            self._connection.close()
            raise

    def _assert_owner(self) -> None:
        if os.getpid() != self._owner_pid or threading.get_ident() != self._owner_thread_id:
            raise RuntimeError("developer memory SQLite owner mismatch")

    def record_creator(
        self, *, chain: str, token_address: str, identity: Mapping[str, Any],
        observed_at_utc: str, available_at_utc: str | None = None,
    ) -> bool:
        """Link a token to its at-T creator; return False when not recordable."""
        self._assert_owner()
        creator = identity.get("creator_identity")
        if identity.get("creator_identity_type") not in RECORDED_IDENTITY_TYPES:
            return False
        if not isinstance(creator, str) or not creator.strip():
            return False
        if not token_address or not observed_at_utc.endswith("Z"):
            raise ValueError("developer memory requires a token and a UTC observation time")
        with self._connection:
            token_id = upsert_token(
                self._connection, {"chain": chain, "address": token_address},
                seen_at=observed_at_utc,
            )
            dev_id = upsert_dev(
                self._connection, chain=chain, address=creator, observed_at=observed_at_utc,
            )
            link_token(
                self._connection, dev_id=dev_id, token_id=token_id,
                observed_at=observed_at_utc, available_at=available_at_utc or observed_at_utc,
                identity_type=identity["creator_identity_type"],
            )
        return True

    def counts(self) -> dict[str, int]:
        self._assert_owner()
        return {
            table: int(self._connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            for table in ("tokens", "dev_entities", "dev_tokens")
        }

    def close(self) -> None:
        self._assert_owner()
        self._connection.close()


__all__ = [
    "DEVELOPER_MEMORY_SCHEMA_V1", "DeveloperMemoryStoreV1", "RECORDED_IDENTITY_TYPES",
]
