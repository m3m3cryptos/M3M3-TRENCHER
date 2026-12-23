"""Offline replay of Wallet Trade Outcome Intelligence V1."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.normalization.fused_market_price_v1 import load_fused_market_prices
from m3m3.wallet_intelligence.trade_outcome_v1 import (
    DEFAULT_HORIZONS_SECONDS, build_wallet_trade_outcome_profiles,
    evaluate_wallet_trade_history,
)


def _readonly(path):
    connection = sqlite3.connect(f"file:{Path(path).resolve().as_posix()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def replay_outcomes(trade_db, fused_db, *, wallet=None, chain=None, target=None,
                    horizons=DEFAULT_HORIZONS_SECONDS):
    with _readonly(trade_db) as connection:
        clauses, parameters = [], []
        if wallet:
            clauses.append("wallet_address=?")
            parameters.append(wallet)
        if chain:
            clauses.append("chain=?")
            parameters.append(chain)
        if target:
            clauses.append("target_identifier=?")
            parameters.append(target)
        sql = "SELECT payload_json FROM canonical_wallet_trade"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY block_timestamp_utc,event_id"
        trades = tuple(CanonicalWalletTradeV1.from_dict(json.loads(row[0]))
                       for row in connection.execute(sql, parameters))
    observations = []
    with _readonly(fused_db) as connection:
        identities = sorted({(trade.chain, trade.target.asset.identifier)
                             for trade in trades if trade.target.asset.kind == "TOKEN"})
        for chain, identifier in identities:
            observations.extend(load_fused_market_prices(
                connection, chain=chain, asset_identifier=identifier))
    outcomes = evaluate_wallet_trade_history(trades, observations, horizons)
    profiles = build_wallet_trade_outcome_profiles(outcomes)
    return {
        "schema_version": "wallet-trade-outcome-replay/v1",
        "source": "M3M3:fusion/v1", "network_access": False,
        "trade_count": len(trades), "market_price_observation_count": len(observations),
        "horizons_seconds": list(sorted(horizons)),
        "coverage_counts": {
            state: sum(item.coverage_status == state for item in outcomes)
            for state in ("COMPLETE", "PARTIAL", "INSUFFICIENT")
        },
        "outcomes": [item.to_dict() for item in outcomes],
        "profiles": [item.to_dict() for item in profiles],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trade-db", type=Path, required=True)
    parser.add_argument("--market-db", "--fused-db", dest="fused_db", type=Path, required=True)
    parser.add_argument("--wallet")
    parser.add_argument("--chain")
    parser.add_argument("--target")
    parser.add_argument("--horizons", default=",".join(map(str, DEFAULT_HORIZONS_SECONDS)))
    args = parser.parse_args(argv)
    try:
        horizons = tuple(int(item) for item in args.horizons.split(","))
        print(json.dumps(replay_outcomes(
            args.trade_db, args.fused_db, wallet=args.wallet, chain=args.chain,
            target=args.target, horizons=horizons), sort_keys=True, separators=(",", ":")))
        return 0
    except (OSError, sqlite3.Error, ValueError):
        print('{"status":"rejected","reason":"invalid offline evidence or configuration"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
