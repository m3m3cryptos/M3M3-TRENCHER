"""Reconstruct deterministic wallet trade sequences from a canonical trade DB."""
import argparse
import json
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.wallet_intelligence.trade_sequence_v1 import (
    project_wallet_trade_sequences_from_store,
)


def replay_sequences(path, *, wallet, chain=None, max_gap_seconds=300):
    with CanonicalWalletTradeStoreV1(path) as store:
        sequences = project_wallet_trade_sequences_from_store(
            store, wallet=wallet, chain=chain,
            max_gap_seconds=max_gap_seconds)
    return {
        "schema_version": "wallet-trade-sequence-replay/v1",
        "wallet_address": wallet, "chain": chain,
        "max_gap_seconds": max_gap_seconds,
        "sequence_count": len(sequences),
        "sequences": [item.to_dict() for item in sequences],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--wallet", required=True)
    parser.add_argument("--chain")
    parser.add_argument("--max-gap-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    try:
        print(json.dumps(replay_sequences(
            args.db, wallet=args.wallet, chain=args.chain,
            max_gap_seconds=args.max_gap_seconds),
            sort_keys=True, separators=(",", ":"), ensure_ascii=False))
        return 0
    except (OSError, ValueError):
        print('{"status":"rejected","reason":"invalid canonical trade history or configuration"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
