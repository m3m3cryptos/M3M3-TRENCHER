"""Fresh-install bootstrap for the canonical local Trenches database."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import uuid

from m3m3.core.config import DB_PATH
from m3m3.storage.schema import (
    CANONICAL_BOOTSTRAP_VERSION,
    CANONICAL_REQUIRED_COLUMNS,
    CANONICAL_SCHEMA_VERSION,
    LEGACY_WALLET_RELATION_COLUMNS,
    ensure_canonical_schema,
)


class BootstrapError(RuntimeError):
    """The canonical database could not be created or safely validated."""


@dataclass(frozen=True)
class DatabaseInspection:
    path: str
    status: str
    quick_check: str | None
    integrity_check: str | None
    schema_version: str | None
    tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    missing_columns: dict[str, tuple[str, ...]]
    wal_exists: bool
    shm_exists: bool


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(
        timespec="seconds").replace("+00:00", "Z")


def _git_head(path: Path) -> str:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=path.parent,
            check=True, capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return "UNKNOWN"
    value = result.stdout.strip()
    return value if len(value) == 40 else "UNKNOWN"


def inspect_database(path: str | Path) -> DatabaseInspection:
    """Validate a database with the same read-only URI semantics as acquisition."""
    target = Path(path).expanduser().resolve()
    if not target.is_file():
        return DatabaseInspection(
            str(target), "MISSING", None, None, None, (),
            tuple(sorted(CANONICAL_REQUIRED_COLUMNS)), {},
            Path(f"{target}-wal").exists(), Path(f"{target}-shm").exists(),
        )
    try:
        connection = sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)
        try:
            quick = str(connection.execute("PRAGMA quick_check").fetchone()[0])
            integrity = str(connection.execute(
                "PRAGMA integrity_check").fetchone()[0])
            tables = tuple(sorted(row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")))
            columns = {
                table: {row[1] for row in connection.execute(
                    f'PRAGMA table_info("{table}")')}
                for table in CANONICAL_REQUIRED_COLUMNS if table in tables
            }
            metadata = connection.execute(
                """SELECT schema_version FROM m3m3_schema_metadata
                   WHERE singleton=1"""
            ).fetchone() if "m3m3_schema_metadata" in tables else None
        finally:
            connection.close()
    except sqlite3.Error as exc:
        raise BootstrapError(
            f"cannot open canonical database read-only: {target}: {exc}") from exc
    missing_tables = tuple(sorted(set(CANONICAL_REQUIRED_COLUMNS) - set(tables)))
    missing_columns = {
        table: tuple(sorted(required - columns.get(table, set())))
        for table, required in CANONICAL_REQUIRED_COLUMNS.items()
        if table in tables and required - columns.get(table, set())
    }
    wallet_columns = columns.get("wallet_relations", set())
    legacy = LEGACY_WALLET_RELATION_COLUMNS <= wallet_columns
    metadata_version = str(metadata[0]) if metadata else None
    metadata_compatible = metadata_version in {None, CANONICAL_SCHEMA_VERSION}
    current = not missing_tables and not missing_columns and metadata_compatible
    if quick != "ok" or integrity != "ok":
        status = "INCOMPATIBLE"
    elif current:
        status = "CURRENT"
    elif legacy and not (set(CANONICAL_REQUIRED_COLUMNS) - {"wallet_relations"} - set(tables)):
        status = "LEGACY_SUPPORTED"
    else:
        status = "INCOMPATIBLE"
    return DatabaseInspection(
        str(target), status, quick, integrity, metadata_version, tables, missing_tables,
        missing_columns, Path(f"{target}-wal").exists(),
        Path(f"{target}-shm").exists(),
    )


def _initialize(path: Path, *, code_head: str) -> None:
    connection = sqlite3.connect(path)
    try:
        connection.execute("PRAGMA foreign_keys=ON")
        ensure_canonical_schema(
            connection, created_at_utc=_utc_now(), code_head=code_head)
    finally:
        connection.close()


def _backup_database(source: Path, destination: Path) -> None:
    """Create a transactionally coherent SQLite backup, including WAL data."""
    reader = sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)
    writer = sqlite3.connect(destination)
    try:
        reader.backup(writer)
    finally:
        writer.close()
        reader.close()
    backup = inspect_database(destination)
    if backup.quick_check != "ok" or backup.integrity_check != "ok":
        destination.unlink(missing_ok=True)
        raise BootstrapError("legacy migration backup failed integrity validation")


def bootstrap_database(
    path: str | Path = DB_PATH, *, migrate_legacy: bool = False,
) -> dict[str, object]:
    """Create or validate the canonical database without replacing data."""
    target = Path(path).expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    created = False
    migrated = False
    backup: str | None = None
    code_head = _git_head(target)
    if not target.exists():
        temporary = target.with_name(
            f".{target.name}.bootstrap-{uuid.uuid4().hex}.tmp")
        try:
            _initialize(temporary, code_head=code_head)
            inspection = inspect_database(temporary)
            if inspection.status != "CURRENT":
                raise BootstrapError(
                    f"fresh database failed canonical validation: {inspection}")
            if target.exists():
                raise BootstrapError(
                    f"database appeared during bootstrap; refusing replacement: {target}")
            os.replace(temporary, target)
            created = True
        finally:
            temporary.unlink(missing_ok=True)
            Path(f"{temporary}-wal").unlink(missing_ok=True)
            Path(f"{temporary}-shm").unlink(missing_ok=True)
    else:
        inspection = inspect_database(target)
        if inspection.status == "LEGACY_SUPPORTED":
            if not migrate_legacy:
                raise BootstrapError(
                    "legacy canonical database requires explicit --migrate-legacy; "
                    "no changes were made")
            backup_path = target.with_name(
                f"{target.name}.pre-migration-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.bak")
            if backup_path.exists():
                raise BootstrapError(f"migration backup already exists: {backup_path}")
            _backup_database(target, backup_path)
            backup = str(backup_path)
            _initialize(target, code_head=code_head)
            migrated = True
        elif inspection.status != "CURRENT":
            raise BootstrapError(
                "existing database is incompatible; refusing to overwrite or recreate: "
                f"{target}; missing_tables={inspection.missing_tables}; "
                f"missing_columns={inspection.missing_columns}")
        else:
            _initialize(target, code_head=code_head)
    final = inspect_database(target)
    if final.status != "CURRENT" or final.quick_check != "ok" or final.integrity_check != "ok":
        raise BootstrapError(f"canonical database validation failed: {final}")
    if created and (final.wal_exists or final.shm_exists):
        raise BootstrapError("fresh bootstrap left SQLite WAL/SHM sidecars")
    return {
        "status": "PASS", "path": str(target), "created": created,
        "migrated": migrated, "migration_backup": backup,
        "schema_version": CANONICAL_SCHEMA_VERSION,
        "bootstrap_version": CANONICAL_BOOTSTRAP_VERSION,
        "quick_check": final.quick_check,
        "integrity_check": final.integrity_check,
        "required_tables": sorted(CANONICAL_REQUIRED_COLUMNS),
        "wal_exists": final.wal_exists, "shm_exists": final.shm_exists,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DB_PATH)
    parser.add_argument("--migrate-legacy", action="store_true")
    args = parser.parse_args(argv)
    try:
        report = bootstrap_database(
            args.database, migrate_legacy=args.migrate_legacy)
    except BootstrapError as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, sort_keys=True))
        return 2
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
