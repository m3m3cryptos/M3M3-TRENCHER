"""Replay sanitized EVM fixtures locally. No RPC calls or application DB defaults."""
from __future__ import annotations

import argparse
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
from typing import Any

# Support direct invocation from a checkout without an editable install.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.ingestion.evm.wallet_v1 import EvmWalletEventAdapterV1, canonical_json, decode_json
from m3m3.storage.wallet_events_v1 import WalletEventStoreV1


def replay_fixture(raw: bytes, *, store_path: Path | None = None,
                   include_events: bool = False) -> dict[str, Any]:
    """Fixture supplies chain, watched wallets, decimals, observation time and RPC.

    Persistence is opt-in and requires a NEW path. This stricter runner policy
    prevents accidentally selecting any existing application/campaign database.
    """
    fixture = decode_json(raw)
    if not isinstance(fixture, dict):
        raise ValueError("fixture must be an object")
    adapter = EvmWalletEventAdapterV1(
        chain=fixture["chain"], observed_wallets=fixture["observed_wallets"],
        token_decimals=fixture.get("token_decimals"),
        source_identifier=fixture.get("source_identifier", "evm:receipt-transfer/v1"),
    )
    result = adapter.parse(canonical_json(fixture["rpc"]), observed_at_utc=fixture["observed_at_utc"])
    stored = 0
    if store_path is not None:
        # Exclusive creation also rejects an existing path before SQLite opens it.
        with store_path.open("xb"):
            pass
        with WalletEventStoreV1(store_path) as store:
            for event in result.events:
                store.append(event, result.raw_evidence)
                stored += 1
        with WalletEventStoreV1(store_path) as store:
            if set(store.query()) != set(result.events):
                raise ValueError("stored events did not survive replay/reload unchanged")
            if result.events and store.raw_evidence(result.events[0].raw_evidence_hash) != result.raw_evidence:
                raise ValueError("stored evidence did not survive replay/reload unchanged")
    report = result.report()
    report.update(chain=adapter.chain, observed_wallets=sorted(adapter.observed_wallets),
                  events_stored=stored, event_ids=[event.event_id for event in result.events])
    if include_events:
        report["events"] = [event.to_dict() | {"event_id": event.event_id} for event in result.events]
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--store", type=Path, help="NEW dedicated SQLite path (existing files refused)")
    target.add_argument("--temporary-store", action="store_true", help="verify persistence in an automatically removed temporary DB")
    parser.add_argument("--include-events", action="store_true")
    args = parser.parse_args(argv)
    try:
        raw = args.fixture.read_bytes()
        if args.temporary_store:
            with TemporaryDirectory(prefix="m3m3-evm-replay-") as directory:
                report = replay_fixture(raw, store_path=Path(directory) / "wallet-events.sqlite",
                                        include_events=args.include_events)
        else:
            report = replay_fixture(raw, store_path=args.store, include_events=args.include_events)
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error) as exc:
        print(canonical_json({"error": str(exc), "status": "rejected"}).decode())
        return 2
    print(canonical_json(report).decode())
    return 2 if report["rejected_logs"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
