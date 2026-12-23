#!/usr/bin/env python3
"""Run the deterministic CME over persisted wallet events.

This is research-only. It reads canonical events and writes candidate
migrations. It never executes trades.
"""
from __future__ import annotations

import argparse

from scanner.capital_migration import detect_migrations
from scanner.storage import connection_with_schema, save_capital_migration
from m3m3.storage.local_evidence_v1 import source_time_utc


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--chain", default=None)
    parser.add_argument("--window", type=int, default=900)
    parser.add_argument("--min-wallets", type=int, default=2)
    parser.add_argument("--min-capital-usd", type=float, default=0.0)
    args = parser.parse_args()

    conn = connection_with_schema()
    try:
        sql = "SELECT chain,timestamp,wallet,token,event_type,counterparty,amount,amount_usd,tx_hash,block_number,source,confidence,evidence_json FROM wallet_events"
        params = []
        if args.chain:
            sql += " WHERE lower(chain)=lower(?)"
            params.append(args.chain)
        sql += " ORDER BY timestamp"
        rows = [
            {**dict(row), "timestamp": timestamp}
            for row in conn.execute(sql, params)
            if (timestamp := source_time_utc(row["timestamp"])) is not None
        ]
        migrations = detect_migrations(rows, args.window, args.min_wallets, args.min_capital_usd)
        saved = 0
        for migration in migrations:
            # Every input above was converted to UTC. CME emits UTC without a suffix.
            episode = {**migration, **{key: source_time_utc(migration[key] + "Z")
                                      for key in ("window_start", "window_end")}}
            if save_capital_migration(conn, episode):
                saved += 1
        conn.commit()
        print(f"Wallet events: {len(rows)}")
        print(f"Migration candidates: {len(migrations)}")
        print(f"New migrations saved: {saved}")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
