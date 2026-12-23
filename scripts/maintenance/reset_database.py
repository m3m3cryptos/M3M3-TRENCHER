#!/usr/bin/env python3
"""Safely reset the canonical SQLite database for a clean rebuild."""
from __future__ import annotations
import argparse, shutil, sqlite3
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
DB = DATA / "trenches.db"
BACKUPS = DATA / "db_backups"


def wal_checkpoint(db: Path) -> None:
    if not db.exists():
        return
    try:
        con = sqlite3.connect(db, timeout=30)
        con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        con.close()
    except Exception:
        pass


def counts(db: Path) -> dict[str, int]:
    if not db.exists():
        return {}
    con = sqlite3.connect(db)
    try:
        return {
            table: int(con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            for table in ("tokens", "snapshots", "tracked_tokens", "scores", "ai_decisions", "paper_trades")
            if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
        }
    finally:
        con.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--yes", action="store_true", help="confirm destructive reset")
    args = parser.parse_args()
    if not args.yes:
        print("RESET ABORTED: use --yes to confirm.")
        return 2

    DATA.mkdir(parents=True, exist_ok=True)
    BACKUPS.mkdir(parents=True, exist_ok=True)
    old_counts = counts(DB)
    if DB.exists():
        wal_checkpoint(DB)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup = BACKUPS / f"trenches_pre_reset_{stamp}.db"
        shutil.copy2(DB, backup)
        for sidecar in (DB.with_name(DB.name + "-wal"), DB.with_name(DB.name + "-shm")):
            if sidecar.exists():
                sidecar.unlink()
        DB.unlink()
        print(f"Backup: {backup}")

    from m3m3.storage import connection_with_schema
    con = connection_with_schema(DB)
    con.close()
    print("Previous counts:", old_counts)
    print("New counts     :", counts(DB))
    print("RAW preserved  : yes")
    print("Models preserved: yes")
    print("Database reset complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
