"""Portable CLI for targeted market watch registration and bounded cycles."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.market_watch.targeted_v1 import register_market_watch, run_targeted_market_watch_cycle
from m3m3.storage.shadow_v1 import open_shadow_v1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _policy(args):
    return TargetedMarketWatchPolicyV1(
        cadence_seconds=args.cadence_seconds,
        duration_seconds=args.duration_seconds,
        max_active_watches=args.max_active_watches,
        max_attempts_per_cycle=args.max_attempts_per_cycle)


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in ("once", "run", "register", "status"):
        sub = subparsers.add_parser(command)
        sub.add_argument("--watch-db", type=Path, required=True)
        sub.add_argument("--cadence-seconds", type=int, default=60)
        sub.add_argument("--duration-seconds", type=int, default=2100)
        sub.add_argument("--max-active-watches", type=int, default=10)
        sub.add_argument("--max-attempts-per-cycle", type=int, default=5)
        if command in {"once", "run"}:
            sub.add_argument("--shadow-db", type=Path)
            sub.add_argument("--provider", choices=("gmgn-token-info",))
        if command == "run":
            sub.add_argument("--poll-seconds", type=float, default=10.0)
        if command == "register":
            sub.add_argument("--chain", required=True)
            sub.add_argument("--asset", required=True)
            sub.add_argument("--trigger-id")
    return parser


def _provider(name, shadow_db):
    if name is None:
        return None, None
    if shadow_db is None:
        raise ValueError("--shadow-db is required when a provider is selected")
    from m3m3.ingestion.gmgn.targeted_market_watch_v1 import GMGNTokenInfoTargetedCollectorV1
    connection = open_shadow_v1(shadow_db)
    return GMGNTokenInfoTargetedCollectorV1(connection), connection


def main(argv=None):
    args = _parser().parse_args(argv)
    policy = _policy(args)
    try:
        with TargetedMarketWatchStoreV1(args.watch_db) as store:
            if args.command == "register":
                now = _now()
                watch = register_market_watch(
                    store, chain=args.chain.lower(),
                    asset=CanonicalAssetReferenceV1.token(args.asset),
                    trigger_type="MANUAL",
                    trigger_id=args.trigger_id or f"manual:{args.chain.lower()}:{args.asset}:{now}",
                    trigger_timestamp_utc=now, now_utc=now, policy=policy)
                print(json.dumps(watch.to_dict(), sort_keys=True, separators=(",", ":")))
                return 0
            if args.command == "status":
                print(json.dumps(store.summary(now_utc=_now()), sort_keys=True, separators=(",", ":")))
                return 0
            provider, shadow = _provider(args.provider, args.shadow_db)
            try:
                while True:
                    now = _now()
                    cycle = run_targeted_market_watch_cycle(
                        store, provider=provider, now_utc=now, policy=policy)
                    output = {"cycle": cycle, "status": store.summary(now_utc=now)}
                    print(json.dumps(output, sort_keys=True, separators=(",", ":")), flush=True)
                    if args.command == "once":
                        return 0
                    if args.poll_seconds < 1:
                        raise ValueError("poll seconds must be at least one")
                    time.sleep(args.poll_seconds)
            finally:
                if shadow is not None:
                    shadow.close()
    except KeyboardInterrupt:
        return 130
    except Exception:
        print('{"status":"rejected","reason":"invalid configuration, provider, or storage; details omitted"}')
        return 2
