"""Migrations for the historical Trencher SQLite schema.

Schema DDL lives in :mod:`m3m3.storage.legacy_schema`. This module owns
in-place upgrades and data migrations that must run against an existing DB.
"""
from __future__ import annotations

import sqlite3

from .legacy_schema import SNAPSHOT_COMPAT_COLUMNS


def ensure_snapshot_columns(connection: sqlite3.Connection) -> list[str]:
    """Add compatibility columns missing from an existing snapshots table."""
    existing = {
        row[1]
        for row in connection.execute("PRAGMA table_info(snapshots)").fetchall()
    }
    added: list[str] = []
    for column, column_type in SNAPSHOT_COMPAT_COLUMNS.items():
        if column in existing:
            continue
        connection.execute(
            f"ALTER TABLE snapshots ADD COLUMN {column} {column_type}"
        )
        added.append(column)

    if added:
        print(f"Columnas nuevas añadidas a snapshots: {len(added)}")
        print("  " + ", ".join(added))
    return added


def migrate_chain_aliases(connection: sqlite3.Connection) -> tuple[int, int]:
    """Normalize legacy ``solana`` rows to canonical ``sol``.

    When the same address exists in both chains, dependent historical rows are
    moved to the canonical token before the duplicate token is removed.
    """
    cursor = connection.cursor()
    legacy = cursor.execute(
        "SELECT id, address FROM tokens WHERE lower(chain)='solana'"
    ).fetchall()
    migrated = 0
    merged = 0

    for legacy_id, address in legacy:
        target = cursor.execute(
            "SELECT id FROM tokens WHERE lower(chain)='sol' AND address=? "
            "ORDER BY id LIMIT 1",
            (address,),
        ).fetchone()

        if target:
            target_id = target[0]
            for table in ("snapshots", "scores", "ai_decisions", "paper_trades"):
                cursor.execute(
                    f"UPDATE {table} SET token_id=? WHERE token_id=?",
                    (target_id, legacy_id),
                )

            tracked_src = cursor.execute(
                "SELECT 1 FROM tracked_tokens WHERE token_id=?", (legacy_id,)
            ).fetchone()
            tracked_dst = cursor.execute(
                "SELECT 1 FROM tracked_tokens WHERE token_id=?", (target_id,)
            ).fetchone()
            if tracked_src:
                if tracked_dst:
                    cursor.execute(
                        "DELETE FROM tracked_tokens WHERE token_id=?", (legacy_id,)
                    )
                else:
                    cursor.execute(
                        "UPDATE tracked_tokens SET token_id=? WHERE token_id=?",
                        (target_id, legacy_id),
                    )

            cursor.execute("DELETE FROM tokens WHERE id=?", (legacy_id,))
            merged += 1
        else:
            cursor.execute(
                "UPDATE tokens SET chain='sol' WHERE id=?", (legacy_id,)
            )
            migrated += 1

    if legacy:
        print(
            f"Migración chain: solana -> sol | "
            f"convertidos={migrated} fusionados={merged}"
        )
    return migrated, merged


__all__ = ["ensure_snapshot_columns", "migrate_chain_aliases"]
