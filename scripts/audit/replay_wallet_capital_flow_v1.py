"""Replay exact trade-derived capital flows from a canonical trade database."""
import argparse
import json
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.wallet_intelligence.capital_flow_v1 import (
    project_wallet_capital_flow_history,
)


def replay_capital_flow(path, *, wallet, chain=None, start=None, end=None,
                        max_gap_seconds=300):
    with CanonicalWalletTradeStoreV1(path) as store:
        history = project_wallet_capital_flow_history(
            store, wallet=wallet, chain=chain, start=start, end=end,
            max_gap_seconds=max_gap_seconds)
    return {
        "schema_version": "wallet-capital-flow-replay/v1",
        "query": {
            "wallet_address": wallet, "chain": chain,
            "start_timestamp_utc": start, "end_timestamp_utc": end,
            "max_sequence_gap_seconds": max_gap_seconds,
        },
        "trades": [item.to_dict() for item in history["trades"]],
        "sequences": [item.to_dict() for item in history["sequences"]],
        "sequence_net_flows": [
            item.to_dict() for item in history["sequence_net_flows"]],
        "observed_capital_flow": history["observed_capital_flow"].to_dict(),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--wallet", required=True)
    parser.add_argument("--chain")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--max-gap-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    try:
        report = replay_capital_flow(
            args.db, wallet=args.wallet, chain=args.chain,
            start=args.start, end=args.end,
            max_gap_seconds=args.max_gap_seconds)
        print(json.dumps(report, sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False))
        return 0
    except (OSError, ValueError):
        print('{"status":"rejected","reason":"invalid canonical trade history or configuration"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
