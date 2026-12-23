"""Canonical GMGN RAW -> SQLite snapshot ingestor."""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from m3m3.core.config import DB_PATH, RAW_DIR
from m3m3.storage.legacy_schema import ensure_legacy_schema
from m3m3.storage.repositories import save_snapshot, save_snapshot_evidence
from m3m3.storage.sqlite import connect

GMGN_RAW_DIR = RAW_DIR / "gmgn_adapter"


def parse_ts(value):
    try:
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(float(value), tz=timezone.utc).astimezone().replace(tzinfo=None).isoformat()
        s = str(value)
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo:
            dt = dt.astimezone().replace(tzinfo=None)
        return dt.isoformat()
    except Exception:
        return None


def num(v):
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def integer(v):
    try:
        return int(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def flatten(o):
    n = o.get("normalized") or {}
    ident = n.get("identity") or {}
    market = n.get("market") or {}
    flow = n.get("flow") or {}
    creator = n.get("creator") or {}
    wallets = n.get("wallets") or {}
    launch = n.get("launchpad") or {}
    social = n.get("social") or {}
    security = n.get("security") or {}
    derived = o.get("derived") or {}
    token = {
        "chain": ident.get("chain") or o.get("chain") or "sol",
        "address": ident.get("address") or o.get("address"),
        "symbol": ident.get("symbol"),
        "name": ident.get("name"),
        "creator": creator.get("creator_address"),
        "launchpad": launch.get("launchpad"),
        "launchpad_platform": launch.get("launchpad_platform"),
        "created_timestamp": ident.get("creation_timestamp"),
        "snapshot_source": "gmgn_adapter",
        "market_cap": num(market.get("market_cap")),
        "liquidity": num(market.get("liquidity")),
        "price": num(market.get("price")),
    }
    for key in (
        "volume_1m", "volume_5m", "volume_1h", "volume_6h", "volume_24h",
        "buy_volume_1m", "buy_volume_5m", "buy_volume_1h", "buy_volume_6h", "buy_volume_24h",
        "sell_volume_1m", "sell_volume_5m", "sell_volume_1h", "sell_volume_6h", "sell_volume_24h",
    ):
        token[key] = num(flow.get(key))
    for key in (
        "buys_1m", "buys_5m", "buys_1h", "buys_24h",
        "sells_1m", "sells_5m", "sells_1h", "sells_24h",
        "swaps_1m", "swaps_5m", "swaps_1h", "swaps_24h",
    ):
        token[key] = integer(flow.get(key))
    buy24 = num(flow.get("buy_volume_24h"))
    sell24 = num(flow.get("sell_volume_24h"))
    token["net_buy_24h"] = (buy24 or 0) - (sell24 or 0) if buy24 is not None or sell24 is not None else None
    token.update({
        "progress": num(launch.get("launchpad_progress")),
        "holder_count": integer(market.get("holder_count")),
        "top_10_holder_rate": num(wallets.get("top_10_holder_rate", creator.get("top_10_holder_rate"))),
        "top70_sniper_hold_rate": num(wallets.get("top70_sniper_hold_rate")),
        "smart_degen_count": integer(wallets.get("smart_wallets")),
        "renowned_count": integer(wallets.get("renowned_wallets")),
        "sniper_count": integer(wallets.get("sniper_wallets")),
        "bot_degen_rate": num(wallets.get("bot_degen_rate")),
        "fresh_wallet_rate": num(wallets.get("fresh_wallet_rate")),
        "rug_ratio": num(derived.get("rug_ratio")),
        "bundler_rate": num(wallets.get("top_bundler_trader_percentage")),
        "insider_rate": num(derived.get("insider_rate")),
        "entrapment_ratio": num(wallets.get("top_entrapment_trader_percentage")),
        "creator_balance_rate": num(derived.get("creator_balance_rate")),
        "creator_created_count": integer(creator.get("creator_created_count")),
        "creator_created_open_count": integer(creator.get("creator_open_count")),
        "creator_created_open_ratio": num(derived.get("creator_created_open_ratio")),
        "is_honeypot": integer(bool(security.get("is_honeypot"))) if security.get("is_honeypot") is not None else None,
        "is_wash_trading": integer(bool(derived.get("is_wash_trading"))) if derived.get("is_wash_trading") is not None else None,
        "owner_renounced": integer(bool(security.get("renounced_mint"))) if security.get("renounced_mint") is not None else None,
        "open_source": integer(bool(security.get("open_source"))) if security.get("open_source") is not None else None,
        "x_followers": integer(social.get("x_followers") or social.get("twitter_followers")),
        "twitter_rename_count": integer(derived.get("twitter_rename_count")),
        "twitter_create_token_count": integer(creator.get("twitter_create_token_count")),
        "telegram_call_count": integer(derived.get("telegram_call_count")),
        "visiting_count": integer(ident.get("visiting_count")),
        "liquidity_to_mc": num(derived.get("liquidity_to_market_cap")),
        "buy_ratio": num(derived.get("buy_ratio")),
        "average_swap_usd": num(derived.get("average_swap_usd")),
        "gmgn_category": (o.get("raw_audit") or {}).get("gmgn_category"),
        "smart_wallets": integer(wallets.get("smart_wallets")),
        "fresh_wallets": integer(wallets.get("fresh_wallets")),
        "sniper_wallets": integer(wallets.get("sniper_wallets")),
        "bundler_wallets": integer(wallets.get("bundler_wallets")),
        "rat_trader_wallets": integer(wallets.get("rat_trader_wallets")),
        "renowned_wallets": integer(wallets.get("renowned_wallets")),
        "whale_wallets": integer(wallets.get("whale_wallets")),
        "top_wallets": integer(wallets.get("top_wallets")),
        "dev_team_hold_rate": num(wallets.get("dev_team_hold_rate")),
        "creator_token_balance": num(creator.get("creator_token_balance")),
        "creator_token_status": creator.get("creator_token_status"),
    })
    return token


def ingest_file(conn, path: Path):
    try:
        obj = json.loads(path.read_text(encoding="utf-8-sig"))
        token = flatten(obj)
        if not token.get("address"):
            return "skip"
        timestamp = parse_ts(obj.get("timestamp"))
        if not timestamp:
            return "skip"
        snapshot_id = save_snapshot(conn, token, timestamp)
        if snapshot_id is None:
            return "duplicate"
        raw_payload = obj.get("raw")
        if raw_payload is not None:
            save_snapshot_evidence(conn, snapshot_id, "gmgn_adapter", raw_payload)
        conn.commit()
        return "inserted"
    except Exception as exc:
        conn.rollback()
        print(f"[ERROR] {path.name}: {exc}")
        return "error"


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", default=str(GMGN_RAW_DIR))
    parser.add_argument("--since", default=None, help="Only files modified after this ISO time")
    args = parser.parse_args(argv)
    conn = connect(DB_PATH)
    ensure_legacy_schema(conn)
    raw = Path(args.raw_dir)
    files = sorted([*raw.glob("sol_*.json"), *raw.glob("robinhood_*.json")], key=lambda p: p.stat().st_mtime)
    counts = {"inserted": 0, "duplicate": 0, "skip": 0, "error": 0}
    try:
        for path in files:
            if args.since:
                try:
                    if datetime.fromtimestamp(path.stat().st_mtime) <= datetime.fromisoformat(args.since):
                        continue
                except Exception:
                    pass
            result = ingest_file(conn, path)
            counts[result] += 1
        conn.commit()
    finally:
        conn.close()
    print("=" * 100)
    print("M3M3 TRENCHER - GMGN SNAPSHOT INGESTOR")
    print("=" * 100)
    print(f"Files scanned : {len(files)}")
    print("Inserted      :", counts["inserted"])
    print("Duplicates    :", counts["duplicate"])
    print("Skipped       :", counts["skip"])
    print("Errors        :", counts["error"])
    print("SQLite        :", DB_PATH)
    return 0 if counts["error"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
