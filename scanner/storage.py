"""Compatibility facade for the canonical Trencher storage layer.

New code should import from ``m3m3.storage``. This module preserves the
historical scanner API while delegating persistence to canonical repositories,
schema modules, and the SQLite connection boundary.
"""
from __future__ import annotations

import sqlite3
from typing import Any

from m3m3.storage.repositories import (
    save_ai_decision as _save_ai_decision,
    save_capital_migration as _save_capital_migration,
    save_paper_trade as _save_paper_trade,
    save_score as _save_score,
    save_snapshot as _save_snapshot,
    save_snapshot_evidence as _save_snapshot_evidence,
    save_wallet_event as _save_wallet_event,
    save_wallet_relation as _save_wallet_relation,
    upsert_token as _upsert_token,
)
from m3m3.storage.schema import ensure_intelligence_schema
from m3m3.storage.sqlite import connect
from .database import init_database

EVENT_TYPES = {
    "BUY", "SELL", "TRANSFER_IN", "TRANSFER_OUT", "FUNDING",
    "MINT", "BURN", "LP_ADD", "LP_REMOVE",
}


def ensure_schema() -> None:
    """Initialize legacy scanner tables and canonical intelligence tables."""
    init_database()
    connection = connect()
    try:
        ensure_intelligence_schema(connection)
    finally:
        connection.close()


def upsert_token(conn: sqlite3.Connection, token: dict[str, Any], seen_at: str) -> int:
    return _upsert_token(conn, token, seen_at)


def save_snapshot(conn: sqlite3.Connection, token: dict[str, Any], timestamp: str) -> int | None:
    return _save_snapshot(conn, token, timestamp)


def save_score(conn: sqlite3.Connection, token: dict[str, Any], scoring: dict[str, Any]) -> int:
    return _save_score(conn, token, scoring)


def save_ai_decision(
    conn: sqlite3.Connection,
    token: dict[str, Any],
    model: str,
    decision: str,
    confidence: int | None,
    risk: int | None,
    reasons: Any,
    raw_response: str | None = None,
) -> int:
    return _save_ai_decision(conn, token, model, decision, confidence, risk, reasons, raw_response)


def save_paper_trade(
    conn: sqlite3.Connection,
    token: dict[str, Any],
    entry_time: str,
    entry_price: float | None,
    entry_market_cap: float | None,
    position_size: float | None,
    status: str = "OPEN",
) -> int:
    return _save_paper_trade(
        conn, token, entry_time, entry_price, entry_market_cap, position_size, status
    )


def save_snapshot_evidence(conn: sqlite3.Connection, snapshot_id: int, source: str, payload: Any) -> None:
    return _save_snapshot_evidence(conn, snapshot_id, source, payload)


def save_wallet_event(conn: sqlite3.Connection, event: dict[str, Any]) -> int | None:
    return _save_wallet_event(conn, event)


def save_wallet_relation(conn: sqlite3.Connection, relation: dict[str, Any]) -> int | None:
    return _save_wallet_relation(conn, relation)


def save_capital_migration(conn: sqlite3.Connection, migration: dict[str, Any]) -> int | None:
    return _save_capital_migration(conn, migration)


def connection_with_schema() -> sqlite3.Connection:
    ensure_schema()
    return connect()
