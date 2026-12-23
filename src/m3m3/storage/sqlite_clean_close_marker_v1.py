"""Clean-close sidecar marker for single-writer SQLite state stores.

A state store that was closed normally (no exception, connection fully closed,
WAL truncated) records ``<db>.clean-close.json``.  The next open may skip its
full ``PRAGMA integrity_check`` only when that marker still describes the file
byte-for-byte at the cheap level: same resolved path, size, ``st_mtime_ns`` and
SQLite header digest, with no pending ``-wal`` / ``-journal`` content.

Fail closed: every doubt (missing/unparseable/mismatching marker, a stat or
read error, WAL content, a marker that cannot be removed) means the full
integrity check runs.  The marker is consumed (deleted) at open before the
store writes anything, so a crash after open always forces a full check.
This is an optimisation of *when* the check runs; checkpoint and finalization
integrity checks are separate and unchanged.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
from uuid import uuid4

from m3m3.core.atomic_replace_v1 import replace_with_retry

CLEAN_CLOSE_MARKER_SCHEMA_V1 = "m3m3-sqlite-clean-close-marker/v1"
CLEAN_CLOSE_MARKER_SUFFIX = ".clean-close.json"
SQLITE_HEADER_BYTES = 100
INTEGRITY_CHECK_FULL = "FULL"
INTEGRITY_CHECK_SKIPPED_CLEAN_CLOSE = "SKIPPED_CLEAN_CLOSE"


def clean_close_marker_path_v1(db_path: str | os.PathLike[str]) -> Path:
    path = Path(db_path)
    return path.with_name(path.name + CLEAN_CLOSE_MARKER_SUFFIX)


def _pending_wal_or_journal(path: Path) -> bool:
    for suffix in ("-wal", "-journal"):
        sidecar = path.with_name(path.name + suffix)
        try:
            if sidecar.stat().st_size > 0:
                return True
        except FileNotFoundError:
            continue
        except OSError:
            return True  # cannot tell: treat as pending
    return False


def _fingerprint(path: Path) -> dict[str, object] | None:
    try:
        stat = path.stat()
        with path.open("rb") as stream:
            header = stream.read(SQLITE_HEADER_BYTES)
    except OSError:
        return None
    if len(header) < SQLITE_HEADER_BYTES:
        return None
    return {
        "db_path": str(path.resolve()),
        "db_size_bytes": int(stat.st_size),
        "db_mtime_ns": int(stat.st_mtime_ns),
        "header_sha256": hashlib.sha256(header).hexdigest()[:32],
    }


def consume_clean_close_marker_v1(
    db_path: str | os.PathLike[str], *, db_schema_version: str,
) -> bool:
    """Return True when the integrity check may be skipped; always consume.

    Must be called before the database is opened or written.  The marker is
    deleted whether or not it matched.  If it cannot be deleted the answer is
    False (run the full check) and the caller continues normally.
    """
    path = Path(db_path)
    marker = clean_close_marker_path_v1(path)
    try:
        if not marker.is_file():
            return False
        try:
            document = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            document = None
        try:
            marker.unlink()
        except OSError:
            return False
    except OSError:
        return False
    if not isinstance(document, dict):
        return False
    if (
        document.get("schema_version") != CLEAN_CLOSE_MARKER_SCHEMA_V1
        or document.get("db_schema_version") != db_schema_version
    ):
        return False
    if _pending_wal_or_journal(path):
        return False
    current = _fingerprint(path)
    if current is None:
        return False
    return all(document.get(key) == value for key, value in current.items())


def write_clean_close_marker_v1(
    db_path: str | os.PathLike[str], *, db_schema_version: str,
) -> bool:
    """Atomically record the marker after the connection is fully closed.

    Returns False (and writes nothing) when WAL/journal content is pending or
    the file cannot be fingerprinted.  Never raises: a missing marker only
    costs the next open a full integrity check.
    """
    path = Path(db_path)
    marker = clean_close_marker_path_v1(path)
    temporary = marker.with_name(f".{marker.name}.{os.getpid()}.{uuid4().hex}.tmp")
    try:
        if _pending_wal_or_journal(path):
            return False
        fingerprint = _fingerprint(path)
        if fingerprint is None:
            return False
        document = {
            "schema_version": CLEAN_CLOSE_MARKER_SCHEMA_V1,
            "db_schema_version": db_schema_version,
            **fingerprint,
            "closed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        temporary.write_text(
            json.dumps(document, sort_keys=True, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        replace_with_retry(temporary, marker)
        return True
    except OSError:
        return False
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


CHECKPOINT_BUSY_TIMEOUT_MS = 2000


def checkpoint_truncate_ok(connection) -> bool:
    """``PRAGMA wal_checkpoint(TRUNCATE)`` completed (not busy) on this connection.

    The wait for concurrent readers is bounded (2 s, replacing the store's
    longer busy timeout, as the connection is about to close): a busy
    checkpoint just means no marker and a full check at the next open.
    """
    import sqlite3

    try:
        if connection.in_transaction:
            return False
        connection.execute(f"PRAGMA busy_timeout={CHECKPOINT_BUSY_TIMEOUT_MS}")
        row = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    except sqlite3.Error:
        return False
    return row is not None and int(row[0]) == 0


__all__ = [
    "CLEAN_CLOSE_MARKER_SCHEMA_V1", "CLEAN_CLOSE_MARKER_SUFFIX",
    "INTEGRITY_CHECK_FULL", "INTEGRITY_CHECK_SKIPPED_CLEAN_CLOSE",
    "checkpoint_truncate_ok", "clean_close_marker_path_v1",
    "consume_clean_close_marker_v1", "write_clean_close_marker_v1",
]
