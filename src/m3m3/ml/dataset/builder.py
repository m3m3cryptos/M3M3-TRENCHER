"""Temporal-safe feature dataset builder.

The dataset contains only information available at the entry snapshot. Future
performance belongs to the label builder and is never mixed into feature rows.
"""
from __future__ import annotations

import csv
import json
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

from m3m3.core.config import DATASET_DIR, DB_PATH
from m3m3.core.time import parse_timestamp

OUTPUT_DIR = DATASET_DIR
WINNER_MULTIPLE = 2.0
WINDOWS = [10, 30, 60, 300, 600, 1800, 3600]
MIN_SNAPSHOTS = 2
MIN_MARKET_CAP = 0.000001

FEATURES = [
    "market_cap", "liquidity", "price", "volume_24h", "volume_1h",
    "buys_24h", "sells_24h", "swaps_24h", "net_buy_24h", "progress",
    "holder_count", "top_10_holder_rate", "top70_sniper_hold_rate",
    "smart_degen_count", "renowned_count", "sniper_count", "bot_degen_rate",
    "fresh_wallet_rate", "rug_ratio", "bundler_rate", "insider_rate",
    "entrapment_ratio", "creator_balance_rate", "creator_created_count",
    "creator_created_open_count", "creator_created_open_ratio", "is_honeypot",
    "is_wash_trading", "owner_renounced", "open_source", "x_followers",
    "twitter_rename_count", "twitter_create_token_count", "telegram_call_count",
    "visiting_count", "liquidity_to_mc", "buy_ratio", "average_swap_usd",
]
DERIVED_FEATURES = [
    "mc_change_pct", "mc_multiple", "liquidity_change_pct", "volume_change_pct",
    "buy_pressure", "sell_pressure",
]


def safe_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def format_money(value: Any) -> str:
    value = safe_float(value)
    if value is None:
        return "N/A"
    if abs(value) >= 1_000_000:
        return f"${value / 1_000_000:.2f}M"
    if abs(value) >= 1_000:
        return f"${value / 1_000:.2f}K"
    return f"${value:.2f}"


def get_connection():
    if not DB_PATH.exists():
        raise FileNotFoundError(f"Database no encontrada: {DB_PATH}")
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def get_tokens(conn):
    return conn.execute(
        "SELECT id, chain, address, symbol, name FROM tokens ORDER BY id"
    ).fetchall()


def get_snapshots(conn, token_id):
    return conn.execute(
        "SELECT * FROM snapshots WHERE token_id = ? ORDER BY timestamp ASC, id ASC",
        (token_id,),
    ).fetchall()


def prepare_snapshots(snapshots):
    result, seen = [], set()
    for row in snapshots:
        item = dict(row)
        timestamp = parse_timestamp(item.get("timestamp"))
        market_cap = safe_float(item.get("market_cap"))
        if timestamp is None or market_cap is None or market_cap <= MIN_MARKET_CAP:
            continue
        snapshot_id = item.get("id")
        identity = ("id", snapshot_id) if snapshot_id is not None else (
            "fallback", timestamp.isoformat(), market_cap, safe_float(item.get("liquidity"))
        )
        if identity in seen:
            continue
        seen.add(identity)
        item["_timestamp"] = timestamp
        item["_market_cap"] = market_cap
        result.append(item)
    result.sort(key=lambda x: (x["_timestamp"], x.get("id") or 0))
    return result


def find_first_snapshot_at_or_after(snapshots, target_time, start_index):
    for index in range(start_index, len(snapshots)):
        if snapshots[index]["_timestamp"] >= target_time:
            return snapshots[index]
    return None


def max_future_multiple(snapshots, entry_index, entry_mc, end_time=None):
    if entry_mc <= 0:
        return None, None
    entry_time = snapshots[entry_index]["_timestamp"]
    max_mc, max_snapshot = entry_mc, snapshots[entry_index]
    for snapshot in snapshots[entry_index:]:
        ts = snapshot["_timestamp"]
        if ts < entry_time:
            continue
        if end_time is not None and ts > end_time:
            break
        mc = snapshot["_market_cap"]
        if mc > max_mc:
            max_mc, max_snapshot = mc, snapshot
    return max_mc, max_snapshot


def calculate_derived_features(current, previous):
    result = {}
    current_mc = safe_float(current.get("market_cap"))
    previous_mc = safe_float(previous.get("market_cap")) if previous else None
    if current_mc is not None and previous_mc is not None and previous_mc > 0:
        result["mc_change_pct"] = (current_mc - previous_mc) / previous_mc * 100
        result["mc_multiple"] = current_mc / previous_mc
    else:
        result["mc_change_pct"] = result["mc_multiple"] = None
    current_liq = safe_float(current.get("liquidity"))
    previous_liq = safe_float(previous.get("liquidity")) if previous else None
    result["liquidity_change_pct"] = (
        (current_liq - previous_liq) / previous_liq * 100
        if current_liq is not None and previous_liq is not None and previous_liq > 0 else None
    )
    current_volume = safe_float(current.get("volume_24h"))
    previous_volume = safe_float(previous.get("volume_24h")) if previous else None
    result["volume_change_pct"] = (
        (current_volume - previous_volume) / previous_volume * 100
        if current_volume is not None and previous_volume is not None and previous_volume > 0 else None
    )
    buys, sells = safe_float(current.get("buys_24h")), safe_float(current.get("sells_24h"))
    total = (buys + sells) if buys is not None and sells is not None else 0
    result["buy_pressure"] = buys / total if total > 0 and buys is not None else None
    result["sell_pressure"] = sells / total if total > 0 and sells is not None else None
    return result


def create_dataset_row(token, snapshots, entry_index):
    entry = snapshots[entry_index]
    row = {
        "token_id": token["id"], "chain": token["chain"], "address": token["address"],
        "symbol": token["symbol"], "name": token["name"], "snapshot_id": entry.get("id"),
        "timestamp": entry["_timestamp"].isoformat(),
    }
    for feature in FEATURES:
        row[feature] = safe_float(entry.get(feature))
    row.update(calculate_derived_features(entry, snapshots[entry_index - 1] if entry_index > 0 else None))
    return row


def build_token_dataset(token, snapshots):
    snapshots = prepare_snapshots(snapshots)
    if len(snapshots) < MIN_SNAPSHOTS:
        return []
    return [create_dataset_row(token, snapshots, i) for i in range(len(snapshots))]


def build_dataset(conn):
    dataset, analyzed, skipped = [], 0, 0
    for token in get_tokens(conn):
        snapshots = prepare_snapshots(get_snapshots(conn, token["id"]))
        if len(snapshots) < MIN_SNAPSHOTS:
            skipped += 1
            continue
        rows = build_token_dataset(token, snapshots)
        if rows:
            dataset.extend(rows)
            analyzed += 1
    return dataset, analyzed, skipped


def validate_dataset_rows(dataset):
    seen, duplicates, invalid_timestamps = set(), 0, 0
    for row in dataset:
        if parse_timestamp(row.get("timestamp")) is None:
            invalid_timestamps += 1
        identity = (row.get("token_id"), row.get("snapshot_id"))
        if identity in seen:
            duplicates += 1
        seen.add(identity)
    return {"duplicate_rows": duplicates, "invalid_timestamps": invalid_timestamps, "unique_rows": len(seen)}


def dataset_statistics(dataset):
    if not dataset:
        return {}
    chain_data = {}
    for row in dataset:
        chain = row["chain"]
        chain_data.setdefault(chain, {"rows": 0, "tokens": set()})
        chain_data[chain]["rows"] += 1
        chain_data[chain]["tokens"].add(row["token_id"])
    return {
        "rows": len(dataset),
        "chains": {c: {"rows": d["rows"], "tokens": len(d["tokens"])} for c, d in chain_data.items()},
        "validation": validate_dataset_rows(dataset),
        "dataset_type": "features_only",
        "future_labels_included": False,
    }


def strip_future_columns(dataset):
    allowed = {"token_id", "chain", "address", "symbol", "name", "snapshot_id", "timestamp", *FEATURES, *DERIVED_FEATURES}
    return [{k: row.get(k) for k in allowed if k in row} for row in dataset]


def save_dataset_json(dataset, stats):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    dataset = strip_future_columns(dataset)
    output_path = OUTPUT_DIR / "latest_dataset.json"
    output_path.write_text(json.dumps({
        "generated_at": datetime.now().isoformat(), "database": str(DB_PATH),
        "configuration": {"winner_multiple": WINNER_MULTIPLE, "windows": WINDOWS, "min_snapshots": MIN_SNAPSHOTS, "features": FEATURES, "derived_features": DERIVED_FEATURES},
        "statistics": stats, "rows": dataset,
    }, indent=2, ensure_ascii=False), encoding="utf-8")
    return output_path


def save_dataset_csv(dataset):
    dataset = strip_future_columns(dataset)
    if not dataset:
        return None
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_path = OUTPUT_DIR / "latest_dataset.csv"
    fieldnames = list(dict.fromkeys(k for row in dataset for k in row))
    with output_path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(dataset)
    return output_path


def print_statistics(stats):
    print("= " * 40)
    print("DATASET STATISTICS V4")
    print(f"Filas dataset: {stats['rows']}")
    for chain, data in stats["chains"].items():
        print(f"{chain.upper()}: {data['tokens']} tokens / {data['rows']} filas")
    print(f"Duplicados: {stats['validation']['duplicate_rows']}")
    print(f"Timestamps inválidos: {stats['validation']['invalid_timestamps']}")


def print_examples(dataset, limit=20):
    for row in sorted(dataset, key=lambda x: x.get("timestamp", ""))[:limit]:
        print(row.get("chain"), row.get("symbol"), row.get("timestamp"), format_money(row.get("market_cap")), format_money(row.get("liquidity")))


def main():
    print("M3M3 TRENCHER - DATASET BUILDER V4")
    try:
        conn = get_connection()
    except Exception as error:
        print(f"ERROR: {error}")
        return
    try:
        dataset, analyzed, skipped = build_dataset(conn)
    finally:
        conn.close()
    print(f"Tokens analizados: {analyzed}")
    print(f"Tokens omitidos: {skipped}")
    print(f"Filas generadas: {len(dataset)}")
    if not dataset:
        return
    dataset = strip_future_columns(dataset)
    stats = dataset_statistics(dataset)
    print_statistics(stats)
    print_examples(dataset)
    print(f"JSON: {save_dataset_json(dataset, stats)}")
    print(f"CSV: {save_dataset_csv(dataset)}")


if __name__ == "__main__":
    main()
