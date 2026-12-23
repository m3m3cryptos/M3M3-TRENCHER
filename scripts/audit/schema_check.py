#!/usr/bin/env python3
"""Check the canonical SQLite schema and intelligence tables."""
from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scanner.storage import connection_with_schema


def main() -> int:
    conn = connection_with_schema()
    try:
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        required = {"tokens", "snapshots", "scores", "ai_decisions", "paper_trades", "tracked_tokens",
                    "snapshot_evidence", "wallet_events", "wallet_relations", "capital_migrations"}
        missing = sorted(required - set(tables))
        print("M3M3 TRENCHER SCHEMA CHECK")
        print("==========================")
        print("Tables:", len(tables))
        for name in sorted(required):
            print(f"  [{'PASS' if name in tables else 'FAIL'}] {name}")
        if missing:
            print("Missing:", ", ".join(missing))
            return 1
        snapshots = conn.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0]
        events = conn.execute("SELECT COUNT(*) FROM wallet_events").fetchone()[0]
        evidence = conn.execute("SELECT COUNT(*) FROM snapshot_evidence").fetchone()[0]
        print(f"Snapshots: {snapshots}")
        print(f"Snapshot evidence: {evidence}")
        print(f"Wallet events: {events}")
        print("Status: PASS")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
