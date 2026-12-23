#!/usr/bin/env python3
"""Audit the manual GMGN snapshot extension without making any API calls."""
from pathlib import Path
import sqlite3

ROOT = Path(__file__).resolve().parents[2]
DB = ROOT / "data" / "trenches.db"
REQUIRED = {
    "snapshot_source", "top5_holder_rate", "top20_holder_rate",
    "creator_token_balance", "creator_token_status", "dev_team_hold_rate",
    "smart_wallets", "fresh_wallets", "sniper_wallets", "bundler_wallets",
    "rat_trader_wallets", "renowned_wallets", "whale_wallets", "top_wallets",
    "transfer_in_wallets", "chip_avg_holding_days", "chip_transfer_received_rate",
    "chip_risk_wallet_rate", "chip_bundler_rate", "chip_sniper_rate",
    "chip_fresh_wallet_rate", "chip_top5_sell_count", "chip_top5_profitable_count",
    "chip_top5_selling_count", "chip_top5_sell_float_rate", "chip_diamond_hands_count",
    "chip_diamond_hands_rate", "chip_smart_money_count", "chip_kol_count",
    "chip_whale_count", "chip_same_source_count", "chip_same_source_rate",
    "chip_synchronized_count", "chip_synchronized_rate", "chip_high_balance_count",
    "chip_high_balance_rate", "chip_high_balance_usd", "chip_low_balance_count",
    "chip_low_balance_rate", "chip_dev_selling", "chip_dev_realized_profit",
    "chip_dev_historical_token_count", "chip_dev_migrated_token_count",
    "chip_dev_ath_market_cap",
}


def main() -> int:
    if not DB.exists():
        print(f"ERROR: DB no existe: {DB}")
        return 2
    conn = sqlite3.connect(DB)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(snapshots)")}
        missing = sorted(REQUIRED - cols)
        print("M3M3 TRENCHER - MANUAL SNAPSHOT AUDIT")
        print("=======================================")
        if missing:
            print("[FAIL] missing columns:", ", ".join(missing))
            return 1
        print(f"[PASS] manual snapshot columns: {len(REQUIRED)}")
        row = conn.execute("SELECT COUNT(*) FROM snapshots WHERE snapshot_source='gmgn_manual_analyze_token'").fetchone()
        print(f"Manual GMGN snapshots: {row[0]}")
        dup = conn.execute("""
            SELECT COUNT(*) FROM (
                SELECT token_id, timestamp, COUNT(*) c
                FROM snapshots
                GROUP BY token_id, timestamp
                HAVING c > 1
            )
        """).fetchone()[0]
        print(f"Duplicate token/timestamp groups: {dup}")
        print("RESULT:", "HEALTHY" if dup == 0 else "CHECK DUPLICATES")
        return 0 if dup == 0 else 1
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
