"""Immutable row views captured by a pinned local SQLite read."""
from __future__ import annotations

from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
import sqlite3
from pathlib import Path

from m3m3.events.wallet_v1 import utc_timestamp


def wallet_window_start(evaluated_at):
    return utc_timestamp((datetime.fromisoformat(utc_timestamp(evaluated_at)) - timedelta(hours=1)).isoformat())


def wallet_window_members(rows, evaluated_at):
    end = utc_timestamp(evaluated_at)
    start = wallet_window_start(end)
    return [row for row in rows if start < utc_timestamp(row["timestamp"]) <= end]


def source_time_utc(value):
    try:
        return utc_timestamp(value)
    except (ValueError, OverflowError):
        return None


@contextmanager
def pinned_local_read(path: Path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        connection.create_function("source_time_utc", 1, source_time_utc, deterministic=True)
        connection.execute("BEGIN")
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        prefix = (
            dict(connection.execute("SELECT name,seq FROM sqlite_sequence"))
            if "sqlite_sequence" in tables else {}
        )
        yield connection, prefix


def wallet_event_metrics(rows):
    wallets = Counter(str(row["wallet"]) for row in rows)
    buys = [row for row in rows if str(row["event_type"]).upper() == "BUY"]
    sells = [row for row in rows if str(row["event_type"]).upper() == "SELL"]
    activity = {
        "event_count": len(rows), "unique_active_wallets": len(wallets),
        "buy_count": len(buys), "sell_count": len(sells),
        "buy_volume_usd": sum(float(row["amount_usd"]) for row in buys if row.get("amount_usd") is not None),
        "sell_volume_usd": sum(float(row["amount_usd"]) for row in sells if row.get("amount_usd") is not None),
    }
    wallet = {
        "wallet_count": len(wallets), "unique_active_wallets": len(wallets),
        "recent_wallet_activity": len(rows), "buy_count": len(buys), "sell_count": len(sells),
        "recent_buyer_count": len({str(row["wallet"]) for row in buys}),
        "recent_seller_count": len({str(row["wallet"]) for row in sells}),
        "recurring_wallet_count": sum(count > 1 for count in wallets.values()),
        "wallet_cohort_direction": (
            "BUY_DOMINANT" if len(buys) > len(sells)
            else "SELL_DOMINANT" if len(sells) > len(buys) else "BALANCED"
        ),
    }
    return wallet, activity


def lineage_metrics(rows):
    types = [str(row["relation_type"]).lower() for row in rows]
    return {
        "relation_count": len(rows),
        "related_wallet_count": len({str(row[key]) for row in rows for key in ("source_wallet", "target_wallet")}),
        "funding_path_count": sum("fund" in kind for kind in types),
        "same_source_count": types.count("same_source"),
        "synchronized_count": types.count("synchronized"),
    }


def migration_metrics(rows):
    return {
        "migration_episode_count": len(rows),
        "wallet_count": sum(int(row["wallet_count"]) for row in rows),
        "source_token_count": len({row["source_token"] for row in rows}),
        "capital_usd": sum(float(row["capital_usd"] or 0) for row in rows),
    }


def stored_migration_payload(rows):
    aliases = {"sol": "solana", "eth": "ethereum", "evm": "ethereum"}
    return tuple({
        "chain": aliases.get(row["chain"].lower(), row["chain"].lower()),
        "source_token": row["source_token"], "destination_token": row["destination_token"],
        "window_start": row["window_start"], "window_end": row["window_end"],
        "wallet_count": int(row["wallet_count"]), "capital_usd": float(row["capital_usd"] or 0),
        "confidence": float(row["confidence"]),
    } for row in rows)
