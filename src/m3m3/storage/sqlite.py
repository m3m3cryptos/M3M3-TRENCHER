"""SQLite connection boundary.

This module owns connection policy only. Schema creation and repositories stay
separate so storage mechanics do not become coupled to business logic.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

from m3m3.core.config import DB_PATH


def configure_connection(connection: sqlite3.Connection) -> sqlite3.Connection:
    """Apply the SQLite settings required by the Trencher runtime."""
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA journal_mode = WAL")
    return connection


def connect(db_path: str | Path | None = None, *, timeout: float = 30.0) -> sqlite3.Connection:
    """Open a configured SQLite connection without creating application tables."""
    path = Path(db_path).expanduser() if db_path is not None else DB_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    return configure_connection(sqlite3.connect(path, timeout=timeout))
