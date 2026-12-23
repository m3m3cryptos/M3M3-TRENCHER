"""Canonical intelligence-storage schema.

This module owns tables that belong to wallet intelligence, graph analysis,
capital migration and source evidence. Core legacy token/snapshot tables remain
in ``scanner.database`` until their migration is isolated and tested.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import sqlite3

from .legacy_schema import ensure_legacy_schema


CANONICAL_SCHEMA_VERSION = "m3m3-canonical-trenches/v1"
CANONICAL_BOOTSTRAP_VERSION = "m3m3-trenches-bootstrap/v1"

CANONICAL_REQUIRED_COLUMNS = {
    "wallet_events": {
        "id", "chain", "timestamp", "wallet", "token", "event_type",
        "source", "created_at",
    },
    "capital_migrations": {
        "id", "chain", "source_token", "destination_token", "window_start",
        "window_end", "wallet_count", "repetition_count", "created_at",
    },
    "wallet_relations": {
        "id", "chain", "source_wallet", "target_wallet", "relation_type",
        "token", "first_seen", "last_seen", "observation_count", "source",
    },
    "tokens": {"id", "chain", "address", "first_seen"},
    "dev_entities": {"id", "chain", "address", "first_seen", "last_seen"},
    "dev_tokens": {
        "id", "dev_id", "token_id", "role", "first_seen", "last_seen",
        "outcome",
    },
}

LEGACY_WALLET_RELATION_COLUMNS = {
    "id", "chain", "source_address", "target_address", "token_id",
    "relation_type", "observed_at", "evidence_tags",
}


INTELLIGENCE_DDL = """
CREATE TABLE IF NOT EXISTS wallet_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chain TEXT NOT NULL, timestamp TEXT NOT NULL,
    wallet TEXT NOT NULL, token TEXT NOT NULL, event_type TEXT NOT NULL, counterparty TEXT,
    amount REAL, amount_usd REAL, tx_hash TEXT, block_number INTEGER, source TEXT NOT NULL,
    confidence REAL, evidence_json TEXT, created_at TEXT NOT NULL,
    UNIQUE(chain, tx_hash, wallet, token, event_type)
);
CREATE INDEX IF NOT EXISTS idx_wallet_events_wallet_time ON wallet_events(chain, wallet, timestamp);
CREATE INDEX IF NOT EXISTS idx_wallet_events_token_time ON wallet_events(chain, token, timestamp);
CREATE INDEX IF NOT EXISTS idx_wallet_events_tx ON wallet_events(chain, tx_hash);

CREATE TABLE IF NOT EXISTS wallet_relations (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chain TEXT NOT NULL, source_wallet TEXT NOT NULL,
    target_wallet TEXT NOT NULL, relation_type TEXT NOT NULL, token TEXT, evidence_json TEXT,
    confidence REAL, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    observation_count INTEGER NOT NULL DEFAULT 1, source TEXT NOT NULL,
    UNIQUE(chain, source_wallet, target_wallet, relation_type, token)
);
CREATE INDEX IF NOT EXISTS idx_wallet_relations_source ON wallet_relations(chain, source_wallet);
CREATE INDEX IF NOT EXISTS idx_wallet_relations_target ON wallet_relations(chain, target_wallet);

CREATE TABLE IF NOT EXISTS capital_migrations (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chain TEXT NOT NULL, source_token TEXT NOT NULL,
    destination_token TEXT NOT NULL, window_start TEXT NOT NULL, window_end TEXT NOT NULL,
    wallet_count INTEGER NOT NULL, overlap_ratio REAL, capital_usd REAL, cluster_overlap REAL,
    time_delta_seconds REAL, repetition_count INTEGER NOT NULL DEFAULT 1, confidence REAL,
    evidence_json TEXT, created_at TEXT NOT NULL,
    UNIQUE(chain, source_token, destination_token, window_start, window_end)
);
CREATE INDEX IF NOT EXISTS idx_capital_migrations_time ON capital_migrations(chain, window_start);
CREATE INDEX IF NOT EXISTS idx_capital_migrations_destination ON capital_migrations(chain, destination_token, window_start);

CREATE TRIGGER IF NOT EXISTS wallet_event_immutable_source BEFORE UPDATE OF
    id,chain,timestamp,wallet,token,event_type,amount_usd,tx_hash,block_number,source ON wallet_events
BEGIN SELECT RAISE(ABORT, 'wallet event source fields are immutable'); END;
CREATE TRIGGER IF NOT EXISTS wallet_relation_immutable_source BEFORE UPDATE OF
    id,chain,source_wallet,target_wallet,relation_type,token,first_seen,source ON wallet_relations
BEGIN SELECT RAISE(ABORT, 'wallet relation source fields are immutable'); END;
CREATE TRIGGER IF NOT EXISTS capital_migration_immutable_source BEFORE UPDATE OF
    id,chain,source_token,destination_token,window_start,window_end,wallet_count,capital_usd,confidence
    ON capital_migrations
BEGIN SELECT RAISE(ABORT, 'capital migration source fields are immutable'); END;

CREATE TABLE IF NOT EXISTS snapshot_evidence (
    id INTEGER PRIMARY KEY AUTOINCREMENT, snapshot_id INTEGER NOT NULL, source TEXT NOT NULL,
    payload_json TEXT NOT NULL, captured_at TEXT NOT NULL,
    FOREIGN KEY(snapshot_id) REFERENCES snapshots(id) ON DELETE CASCADE,
    UNIQUE(snapshot_id, source)
);
CREATE INDEX IF NOT EXISTS idx_snapshot_evidence_snapshot ON snapshot_evidence(snapshot_id);
"""

DEVELOPER_VERSIONS_DDL = """
CREATE TABLE IF NOT EXISTS dev_link_intake (
    dev_token_id INTEGER PRIMARY KEY,
    available_at TEXT NOT NULL,
    identity_type TEXT,
    FOREIGN KEY(dev_token_id) REFERENCES dev_tokens(id)
);
CREATE TRIGGER IF NOT EXISTS dev_link_intake_no_update BEFORE UPDATE ON dev_link_intake
BEGIN SELECT RAISE(ABORT, 'developer link intake is immutable'); END;
CREATE TRIGGER IF NOT EXISTS dev_token_immutable_source BEFORE UPDATE OF
    id,dev_id,token_id,role,first_seen ON dev_tokens
BEGIN SELECT RAISE(ABORT, 'developer link source fields are immutable'); END;
CREATE TRIGGER IF NOT EXISTS dev_entity_immutable_source BEFORE UPDATE OF
    id,chain,address,first_seen ON dev_entities
BEGIN SELECT RAISE(ABORT, 'developer identity source fields are immutable'); END;
CREATE TABLE IF NOT EXISTS dev_outcome_versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dev_token_id INTEGER NOT NULL,
    outcome TEXT NOT NULL, confidence REAL, reason TEXT, source TEXT,
    labeled_at TEXT, available_at TEXT NOT NULL,
    FOREIGN KEY(dev_token_id) REFERENCES dev_tokens(id)
);
CREATE INDEX IF NOT EXISTS idx_dev_outcome_versions_cut ON dev_outcome_versions(dev_token_id,available_at,id);
CREATE TRIGGER IF NOT EXISTS dev_outcome_versions_no_update BEFORE UPDATE ON dev_outcome_versions
BEGIN SELECT RAISE(ABORT, 'developer outcome versions are immutable'); END;
CREATE TRIGGER IF NOT EXISTS dev_outcome_versions_no_delete BEFORE DELETE ON dev_outcome_versions
BEGIN SELECT RAISE(ABORT, 'developer outcome versions are immutable'); END;
"""

DEVELOPER_REPUTATION_DDL = """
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
CREATE TABLE IF NOT EXISTS dev_activity_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT, dev_id INTEGER NOT NULL,
    token_id INTEGER NOT NULL, timestamp TEXT NOT NULL, token_balance REAL,
    status TEXT, buy_amount_cur REAL, buy_volume_cur REAL,
    buy_tx_count_cur INTEGER, sell_amount_cur REAL, sell_volume_cur REAL,
    sell_tx_count_cur INTEGER, current_buy_amount REAL,
    current_sell_amount REAL, current_transfer_in_amount REAL,
    current_transfer_out_amount REAL, netflow_usd REAL, netflow_amount REAL,
    realized_profit REAL, UNIQUE(dev_id, token_id, timestamp),
    FOREIGN KEY(dev_id) REFERENCES dev_entities(id) ON DELETE CASCADE,
    FOREIGN KEY(token_id) REFERENCES tokens(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_dev_tokens_dev ON dev_tokens(dev_id);
CREATE INDEX IF NOT EXISTS idx_dev_tokens_token ON dev_tokens(token_id);
CREATE INDEX IF NOT EXISTS idx_dev_activity_dev_time
    ON dev_activity_snapshots(dev_id, timestamp);

CREATE TABLE IF NOT EXISTS m3m3_schema_metadata (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    schema_version TEXT NOT NULL,
    bootstrap_version TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    code_head TEXT NOT NULL
);
"""


def _migrate_legacy_wallet_relations(connection: sqlite3.Connection) -> None:
    """Preserve the pre-canonical wallet-links table while upgrading its shape."""
    columns = {row[1] for row in connection.execute("PRAGMA table_info(wallet_relations)")}
    if not columns or "source_wallet" in columns:
        return
    required_legacy_columns = {"source_address", "target_address", "token_id", "observed_at"}
    if not required_legacy_columns.issubset(columns):
        raise RuntimeError("wallet_relations has an unsupported schema; migration aborted to preserve data")

    archive = "wallet_relations_legacy_v1"
    if connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (archive,)
    ).fetchone():
        raise RuntimeError(f"cannot migrate wallet_relations: archival table {archive} already exists")
    connection.execute(f"ALTER TABLE wallet_relations RENAME TO {archive}")
    connection.executescript(INTELLIGENCE_DDL)
    rows = connection.execute(
        f"SELECT chain, source_address, target_address, token_id, relation_type, observed_at, evidence_tags FROM {archive}"
    ).fetchall()
    for row in rows:
        token_row = connection.execute("SELECT address FROM tokens WHERE id=?", (row[3],)).fetchone()
        token = token_row[0] if token_row else str(row[3])
        raw_tags = row[6]
        try:
            tags = json.loads(raw_tags) if raw_tags else []
        except (TypeError, json.JSONDecodeError):
            tags = [str(raw_tags)]
        connection.execute(
            """INSERT OR IGNORE INTO wallet_relations
               (chain,source_wallet,target_wallet,relation_type,token,evidence_json,confidence,first_seen,last_seen,observation_count,source)
               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (row[0], row[1], row[2], row[4], token, json.dumps({"tags": tags}), None,
             row[5], row[5], 1, "legacy_wallet_relations"),
        )


def ensure_intelligence_schema(connection: sqlite3.Connection) -> None:
    """Create canonical intelligence tables and migrate the known legacy link schema."""
    _migrate_legacy_wallet_relations(connection)
    connection.executescript(INTELLIGENCE_DDL)
    connection.commit()


def ensure_canonical_schema(
    connection: sqlite3.Connection, *, created_at_utc: str | None = None,
    code_head: str = "UNKNOWN",
) -> None:
    """Create the complete canonical Trenches schema on an open connection.

    This is the single orchestration boundary for a fresh installation.  The
    lower-level helpers remain available for compatibility tests and callers
    that intentionally own only one storage sub-domain.
    """
    ensure_legacy_schema(connection)
    ensure_intelligence_schema(connection)
    connection.executescript(DEVELOPER_REPUTATION_DDL + DEVELOPER_VERSIONS_DDL)
    created = created_at_utc or datetime.now(timezone.utc).isoformat(
        timespec="seconds").replace("+00:00", "Z")
    connection.execute(
        """INSERT OR IGNORE INTO m3m3_schema_metadata
           (singleton,schema_version,bootstrap_version,created_at_utc,code_head)
           VALUES(1,?,?,?,?)""",
        (CANONICAL_SCHEMA_VERSION, CANONICAL_BOOTSTRAP_VERSION, created,
         code_head or "UNKNOWN"),
    )
    row = connection.execute(
        """SELECT schema_version,bootstrap_version
           FROM m3m3_schema_metadata WHERE singleton=1"""
    ).fetchone()
    expected = (CANONICAL_SCHEMA_VERSION, CANONICAL_BOOTSTRAP_VERSION)
    if row is None or tuple(row) != expected:
        raise RuntimeError(
            "canonical schema metadata is incompatible: "
            f"expected={expected!r} actual={tuple(row) if row else None!r}")
    connection.commit()
