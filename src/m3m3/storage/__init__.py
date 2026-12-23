"""Canonical storage boundary for M3M3 Trencher."""

from pathlib import Path

from .legacy_schema import ensure_legacy_schema
from .schema import ensure_intelligence_schema
from .sqlite import connect, configure_connection


def connection_with_schema(db_path: str | Path | None = None):
    """Open a configured SQLite connection with all canonical schemas ready."""
    connection = connect(db_path)
    ensure_legacy_schema(connection)
    ensure_intelligence_schema(connection)
    return connection


__all__ = [
    "connect", "configure_connection", "connection_with_schema",
    "ensure_legacy_schema", "ensure_intelligence_schema",
]
