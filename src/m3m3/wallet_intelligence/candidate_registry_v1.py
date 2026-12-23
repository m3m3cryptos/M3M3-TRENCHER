"""Manage evidence-sourced wallet candidates without assigning intelligence scores."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

from m3m3.events.wallet_candidate_registry_v1 import WalletCandidateSourceV1
from m3m3.storage.wallet_candidate_registry_v1 import WalletCandidateRegistryStoreV1


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    add = subparsers.add_parser("add")
    add.add_argument("--db", type=Path, required=True)
    add.add_argument("--chain", required=True)
    add.add_argument("--wallet", required=True)
    add.add_argument("--source-type", default="MANUAL")
    add.add_argument("--source-id", required=True)
    add.add_argument("--reason", required=True)
    add.add_argument("--discovered-at")
    add.add_argument("--disabled", action="store_true")

    for command in ("enable", "disable"):
        sub = subparsers.add_parser(command)
        sub.add_argument("--db", type=Path, required=True)
        sub.add_argument("--chain", required=True)
        sub.add_argument("--wallet", required=True)

    listing = subparsers.add_parser("list")
    listing.add_argument("--db", type=Path, required=True)
    listing.add_argument("--chain")
    listing.add_argument("--all", action="store_true")

    sources = subparsers.add_parser("sources")
    sources.add_argument("--db", type=Path, required=True)
    sources.add_argument("--chain")
    sources.add_argument("--wallet")
    sources.add_argument("--source-type")
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    with WalletCandidateRegistryStoreV1(args.db) as store:
        if args.command == "add":
            source = WalletCandidateSourceV1(
                chain=args.chain,
                wallet_address=args.wallet,
                source_type=args.source_type,
                source_id=args.source_id,
                discovered_at_utc=args.discovered_at or utc_now(),
                observation_reason=args.reason,
            )
            row = store.register(source, enabled_on_first_seen=not args.disabled)
            print(json.dumps(row.to_dict(), sort_keys=True, separators=(",", ":")))
            return 0

        if args.command in {"enable", "disable"}:
            row = store.set_enabled(
                args.chain, args.wallet, args.command == "enable")
            print(json.dumps(row.to_dict(), sort_keys=True, separators=(",", ":")))
            return 0

        if args.command == "list":
            rows = store.list_candidates(
                chain=args.chain, enabled=None if args.all else True)
            print(json.dumps({
                "summary": store.summary(),
                "candidates": [row.to_dict() for row in rows],
            }, sort_keys=True, separators=(",", ":")))
            return 0

        rows = store.list_sources(
            chain=args.chain, wallet=args.wallet, source_type=args.source_type)
        print(json.dumps(
            [row.to_dict() for row in rows],
            sort_keys=True, separators=(",", ":")))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
