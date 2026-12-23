"""Durable identities for SQLite databases participating in one DB set."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import sqlite3
import uuid


DATABASE_IDENTITY_TABLE = "m3m3_database_identity_v1"
DATABASE_IDENTITY_VERSION = "m3m3-database-identity/v1"


@dataclass(frozen=True)
class DatabaseIdentityV1:
    role: str
    database_instance_id: str
    created_at_utc: str
    identity_version: str = DATABASE_IDENTITY_VERSION


def _now_utc():
    return datetime.now(timezone.utc).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def ensure_database_identity(
        connection: sqlite3.Connection, *, role: str) -> DatabaseIdentityV1:
    """Create once and validate an immutable database-instance identity."""
    if not isinstance(connection, sqlite3.Connection):
        raise ValueError("SQLite connection required")
    if not isinstance(role, str) or not role or role != role.strip():
        raise ValueError("database role required")
    connection.executescript(f"""
        CREATE TABLE IF NOT EXISTS {DATABASE_IDENTITY_TABLE} (
            identity_key TEXT PRIMARY KEY CHECK(identity_key='database'),
            role TEXT NOT NULL,
            database_instance_id TEXT NOT NULL UNIQUE,
            created_at_utc TEXT NOT NULL,
            identity_version TEXT NOT NULL
                CHECK(identity_version='{DATABASE_IDENTITY_VERSION}')
        );
        CREATE TRIGGER IF NOT EXISTS m3m3_database_identity_no_update
        BEFORE UPDATE ON {DATABASE_IDENTITY_TABLE}
        BEGIN
            SELECT RAISE(ABORT,'database identity is immutable');
        END;
        CREATE TRIGGER IF NOT EXISTS m3m3_database_identity_no_delete
        BEFORE DELETE ON {DATABASE_IDENTITY_TABLE}
        BEGIN
            SELECT RAISE(ABORT,'database identity is immutable');
        END;
    """)
    row = connection.execute(f"""
        SELECT role,database_instance_id,created_at_utc,identity_version
          FROM {DATABASE_IDENTITY_TABLE} WHERE identity_key='database'
    """).fetchone()
    if row is None:
        connection.execute(f"""
            INSERT INTO {DATABASE_IDENTITY_TABLE}(
                identity_key,role,database_instance_id,created_at_utc,
                identity_version)
            VALUES('database',?,?,?,?)
        """, (role, uuid.uuid4().hex, _now_utc(),
              DATABASE_IDENTITY_VERSION))
        row = connection.execute(f"""
            SELECT role,database_instance_id,created_at_utc,identity_version
              FROM {DATABASE_IDENTITY_TABLE} WHERE identity_key='database'
        """).fetchone()
    if (row[0] != role or row[3] != DATABASE_IDENTITY_VERSION or
            not isinstance(row[1], str) or len(row[1]) != 32):
        raise ValueError("database identity contradicts its storage role")
    connection.commit()
    return DatabaseIdentityV1(*row)
