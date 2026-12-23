"""Compatibility facade for the historical scanner database API.

Canonical SQLite connection policy, legacy schema DDL, migrations, and
repositories now live under ``src/m3m3/storage``. This module intentionally
keeps the old scanner-facing function names so existing scripts continue to
work while callers migrate to the canonical storage boundary.
"""
from __future__ import annotations

from datetime import datetime

from .config import DATA_DIR, DB_PATH
from m3m3.storage.legacy_migrations import (
    ensure_snapshot_columns,
    migrate_chain_aliases,
)
from m3m3.storage.legacy_schema import (
    SNAPSHOT_COMPAT_COLUMNS,
    ensure_legacy_schema,
)
from m3m3.storage.repositories import (
    save_ai_decision as _save_ai_decision,
    save_paper_trade as _save_paper_trade,
    save_score as _save_score,
    save_snapshot as _save_snapshot,
    upsert_token,
)
from m3m3.storage.sqlite import connect

DATA_DIR.mkdir(parents=True, exist_ok=True)

# Historical name retained for scanner callers and compatibility tests.
SNAPSHOT_NEW_COLUMNS = SNAPSHOT_COMPAT_COLUMNS


def get_connection():
    """Return a canonical-configured SQLite connection."""
    return connect(DB_PATH)


def init_database():
    """Create the historical scanner schema and apply legacy migrations."""
    connection = get_connection()
    try:
        ensure_legacy_schema(connection)
        migrate_chain_aliases(connection)
        connection.commit()
    finally:
        connection.close()


def get_or_create_token(token):
    """Compatibility wrapper around the canonical token repository."""
    connection = get_connection()
    try:
        token_id = upsert_token(connection, token)
        connection.commit()
        return token_id
    finally:
        connection.close()


def save_snapshot(token, timestamp=None):
    """Persist one snapshot through the canonical repository."""
    connection = get_connection()
    try:
        snapshot_id = _save_snapshot(connection, token, timestamp)
        connection.commit()
        return snapshot_id
    finally:
        connection.close()


def save_score(token, scoring):
    """Persist one score through the canonical repository."""
    connection = get_connection()
    try:
        score_id = _save_score(connection, token, scoring)
        connection.commit()
        return score_id
    finally:
        connection.close()


def save_ai_decision(
    token,
    model,
    decision,
    confidence,
    risk,
    reasons,
    raw_response=None,
):
    """Persist one AI decision through the canonical repository."""
    connection = get_connection()
    try:
        decision_id = _save_ai_decision(
            connection,
            token,
            model,
            decision,
            confidence,
            risk,
            reasons,
            raw_response,
        )
        connection.commit()
        return decision_id
    finally:
        connection.close()


def save_paper_trade(
    token,
    entry_time,
    entry_price,
    entry_market_cap,
    position_size,
    status="OPEN",
):
    """Persist one paper trade through the canonical repository."""
    connection = get_connection()
    try:
        trade_id = _save_paper_trade(
            connection,
            token,
            entry_time,
            entry_price,
            entry_market_cap,
            position_size,
            status,
        )
        connection.commit()
        return trade_id
    finally:
        connection.close()


def json_string(value):
    """Historical JSON helper retained for scanner compatibility."""
    from m3m3.storage.repositories import _json

    return _json(value)


def database_status():
    """Return application tables currently present in the database."""
    connection = get_connection()
    try:
        rows = connection.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type='table'
            ORDER BY name
            """
        ).fetchall()
        return [row["name"] for row in rows]
    finally:
        connection.close()


if __name__ == "__main__":
    print("=" * 60)
    print("M3M3 TRENCHER - DATABASE")
    print("=" * 60)
    print()
    print(f"Database: {DB_PATH}")
    init_database()
    print()
    print("Database initialized successfully.")
    print()
    print("Tables:")
    for table in database_status():
        print(f"  - {table}")
    print()
    print("SQLite database ready.")
