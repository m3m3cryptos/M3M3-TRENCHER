"""Canonical DDL for the legacy Trencher SQLite tables.

This module deliberately owns schema definition only. Token/snapshot business
operations and legacy migrations remain in ``scanner.database`` until their
parity is covered by tests and can be moved safely.
"""
from __future__ import annotations
import sqlite3

SNAPSHOT_COMPAT_COLUMNS = {
    "snapshot_source":"TEXT", "top5_holder_rate":"REAL", "top20_holder_rate":"REAL", "creator_token_balance":"REAL", "creator_token_status":"TEXT", "dev_team_hold_rate":"REAL",
    "smart_wallets":"INTEGER", "fresh_wallets":"INTEGER", "sniper_wallets":"INTEGER", "bundler_wallets":"INTEGER", "rat_trader_wallets":"INTEGER", "renowned_wallets":"INTEGER", "whale_wallets":"INTEGER", "top_wallets":"INTEGER", "transfer_in_wallets":"INTEGER",
    "chip_observed_float_rate":"REAL", "volume_1m":"REAL", "volume_5m":"REAL", "volume_6h":"REAL",
    "buy_volume_1m":"REAL", "buy_volume_5m":"REAL", "buy_volume_1h":"REAL", "buy_volume_6h":"REAL", "buy_volume_24h":"REAL",
    "sell_volume_1m":"REAL", "sell_volume_5m":"REAL", "sell_volume_1h":"REAL", "sell_volume_6h":"REAL", "sell_volume_24h":"REAL",
    "buys_1m":"INTEGER", "buys_5m":"INTEGER", "buys_1h":"INTEGER", "buys_6h":"INTEGER", "sells_1m":"INTEGER", "sells_5m":"INTEGER", "sells_1h":"INTEGER", "sells_6h":"INTEGER", "swaps_1m":"INTEGER", "swaps_5m":"INTEGER", "swaps_1h":"INTEGER", "swaps_6h":"INTEGER",
    "chip_avg_holding_days":"REAL", "chip_transfer_received_rate":"REAL", "chip_risk_wallet_rate":"REAL", "chip_bundler_rate":"REAL", "chip_sniper_rate":"REAL", "chip_fresh_wallet_rate":"REAL",
    "chip_top5_sell_count":"INTEGER", "chip_top5_profitable_count":"INTEGER", "chip_top5_selling_count":"INTEGER", "chip_top5_sell_float_rate":"REAL", "chip_diamond_hands_count":"INTEGER", "chip_diamond_hands_rate":"REAL", "chip_smart_money_count":"INTEGER", "chip_kol_count":"INTEGER", "chip_whale_count":"INTEGER",
    "chip_same_source_count":"INTEGER", "chip_same_source_rate":"REAL", "chip_synchronized_count":"INTEGER", "chip_synchronized_rate":"REAL", "chip_high_balance_count":"INTEGER", "chip_high_balance_rate":"REAL", "chip_high_balance_usd":"REAL", "chip_low_balance_count":"INTEGER", "chip_low_balance_rate":"REAL",
    "chip_dev_buying":"INTEGER", "chip_dev_buy_amount":"REAL", "chip_dev_buy_volume":"REAL", "chip_dev_buy_tx_count":"INTEGER", "chip_dev_sell_amount":"REAL", "chip_dev_sell_volume":"REAL", "chip_dev_sell_tx_count":"INTEGER", "chip_dev_netflow_usd":"REAL", "chip_dev_netflow_amount":"REAL", "chip_dev_selling":"INTEGER", "chip_dev_realized_profit":"REAL", "chip_dev_historical_token_count":"INTEGER", "chip_dev_migrated_token_count":"INTEGER", "chip_dev_ath_market_cap":"REAL",
}


def ensure_legacy_schema(connection: sqlite3.Connection) -> None:
    """Create the historical token/snapshot schema without application logic."""
    connection.executescript("""
    CREATE TABLE IF NOT EXISTS tokens (id INTEGER PRIMARY KEY AUTOINCREMENT, chain TEXT NOT NULL, address TEXT NOT NULL, symbol TEXT, name TEXT, creator TEXT, launchpad TEXT, launchpad_platform TEXT, first_seen TEXT NOT NULL, created_timestamp INTEGER, UNIQUE(chain, address));
    CREATE TABLE IF NOT EXISTS snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, token_id INTEGER NOT NULL, timestamp TEXT NOT NULL, market_cap REAL, liquidity REAL, price REAL, volume_24h REAL, volume_1h REAL, buys_24h INTEGER, sells_24h INTEGER, swaps_24h INTEGER, net_buy_24h REAL, progress REAL, holder_count INTEGER, top_10_holder_rate REAL, top70_sniper_hold_rate REAL, smart_degen_count INTEGER, renowned_count INTEGER, sniper_count INTEGER, bot_degen_rate REAL, fresh_wallet_rate REAL, rug_ratio REAL, bundler_rate REAL, insider_rate REAL, entrapment_ratio REAL, creator_balance_rate REAL, creator_created_count INTEGER, creator_created_open_count INTEGER, creator_created_open_ratio REAL, is_honeypot INTEGER, is_wash_trading INTEGER, owner_renounced INTEGER, open_source INTEGER, x_followers INTEGER, twitter_rename_count INTEGER, twitter_create_token_count INTEGER, telegram_call_count INTEGER, visiting_count INTEGER, liquidity_to_mc REAL, buy_ratio REAL, average_swap_usd REAL, gmgn_category TEXT, FOREIGN KEY(token_id) REFERENCES tokens(id) ON DELETE CASCADE);
    CREATE TABLE IF NOT EXISTS scores (id INTEGER PRIMARY KEY AUTOINCREMENT, token_id INTEGER NOT NULL, timestamp TEXT NOT NULL, score INTEGER, risk INTEGER, decision TEXT, hard_kill INTEGER, liquidity_score REAL, activity_score REAL, buy_pressure_score REAL, smart_money_score REAL, holders_score REAL, creator_score REAL, kill_reasons TEXT, FOREIGN KEY(token_id) REFERENCES tokens(id) ON DELETE CASCADE);
    CREATE TABLE IF NOT EXISTS ai_decisions (id INTEGER PRIMARY KEY AUTOINCREMENT, token_id INTEGER NOT NULL, timestamp TEXT NOT NULL, model TEXT, decision TEXT, confidence INTEGER, risk INTEGER, reasons TEXT, raw_response TEXT, FOREIGN KEY(token_id) REFERENCES tokens(id) ON DELETE CASCADE);
    CREATE TABLE IF NOT EXISTS paper_trades (id INTEGER PRIMARY KEY AUTOINCREMENT, token_id INTEGER NOT NULL, chain TEXT NOT NULL, entry_time TEXT, entry_price REAL, entry_market_cap REAL, exit_time TEXT, exit_price REAL, exit_market_cap REAL, exit_reason TEXT, position_size REAL, pnl REAL, pnl_percent REAL, status TEXT, FOREIGN KEY(token_id) REFERENCES tokens(id) ON DELETE CASCADE);
    CREATE TABLE IF NOT EXISTS tracked_tokens (id INTEGER PRIMARY KEY AUTOINCREMENT, token_id INTEGER NOT NULL, first_seen TEXT NOT NULL, last_seen TEXT, tracking_until TEXT, initial_market_cap REAL, initial_liquidity REAL, initial_score REAL, initial_risk REAL, status TEXT NOT NULL DEFAULT 'TRACKING', FOREIGN KEY(token_id) REFERENCES tokens(id) ON DELETE CASCADE, UNIQUE(token_id));
    CREATE INDEX IF NOT EXISTS idx_tokens_chain_address ON tokens(chain, address);
    CREATE INDEX IF NOT EXISTS idx_snapshots_token_time ON snapshots(token_id, timestamp);
    CREATE UNIQUE INDEX IF NOT EXISTS uq_snapshots_token_timestamp ON snapshots(token_id, timestamp);
    CREATE INDEX IF NOT EXISTS idx_scores_token_time ON scores(token_id, timestamp);
    CREATE INDEX IF NOT EXISTS idx_ai_token_time ON ai_decisions(token_id, timestamp);
    CREATE INDEX IF NOT EXISTS idx_tracked_status ON tracked_tokens(status);
    """)
    existing = {row[1] for row in connection.execute("PRAGMA table_info(snapshots)")}
    for column, column_type in SNAPSHOT_COMPAT_COLUMNS.items():
        if column not in existing:
            connection.execute(f"ALTER TABLE snapshots ADD COLUMN {column} {column_type}")
    connection.commit()
