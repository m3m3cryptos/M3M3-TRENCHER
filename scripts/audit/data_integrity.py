#!/usr/bin/env python3
"""Strict structural data audit for the canonical M3M3 Trencher store."""
from __future__ import annotations
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DB = ROOT / "data" / "trenches.db"


def report(checks):
    print("M3M3 TRENCHER DATA INTEGRITY AUDIT")
    ok = True
    for name, passed, detail in checks:
        print(f"[{ 'PASS' if passed else 'FAIL' }] {name}: {detail}")
        ok &= passed
    print("RESULT:", "HEALTHY" if ok else "DEGRADED")
    return 0 if ok else 1


def main() -> int:
    if not DB.exists():
        return report([("database", False, "missing")])
    con = sqlite3.connect(DB)
    try:
        tokens = con.execute("select count(*) from tokens").fetchone()[0]
        snaps = con.execute("select count(*) from snapshots").fetchone()[0]
        dup = con.execute("select count(*) from (select token_id,timestamp,count(*) c from snapshots group by token_id,timestamp having c>1)").fetchone()[0]
        bad_chain = con.execute("select count(*) from tokens where lower(chain) not in ('sol','robinhood')").fetchone()[0]
        orphan = con.execute("select count(*) from snapshots s left join tokens t on t.id=s.token_id where t.id is null").fetchone()[0]
        bad_ts = con.execute("select count(*) from snapshots where timestamp is null or timestamp='' ").fetchone()[0]
        checks = [
            ("tokens", tokens >= 0, str(tokens)),
            ("snapshots", snaps >= 0, str(snaps)),
            ("duplicate_token_timestamp", dup == 0, str(dup)),
            ("valid_chains", bad_chain == 0, str(bad_chain)),
            ("no_orphans", orphan == 0, str(orphan)),
            ("timestamps_present", bad_ts == 0, str(bad_ts)),
        ]
    finally:
        con.close()
    return report(checks)


if __name__ == "__main__":
    raise SystemExit(main())
