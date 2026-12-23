"""Register conservative pre-trade candidates into Targeted Market Watch V1."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.pretrade_candidate_v1 import (
    PreTradeCandidateSyncV1, PreTradeCandidateV1, PreTradeRegistrationV1,
)
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.market_watch.errors import MarketWatchCapacityError
from m3m3.market_watch.targeted_v1 import (
    PRETRADE_TRIGGER_TYPES, register_market_watch,
)
from m3m3.normalization.fused_market_price_v1 import CHAIN_NAMES
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1

DEFAULT_CANDIDATE_LIMIT = 5
DEFAULT_LOOKBACK_SECONDS = 300
DEFAULT_PREWATCH_DURATION_SECONDS = 300
DEFAULT_PREWATCH_POLICY = TargetedMarketWatchPolicyV1(
    duration_seconds=DEFAULT_PREWATCH_DURATION_SECONDS)
SHADOW_DISCOVERY_SOURCES = ("GMGN:market/trenches",)


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def manual_candidate(*, chain, asset_identifier, source_id, now_utc):
    return PreTradeCandidateV1(
        chain=chain, asset=CanonicalAssetReferenceV1.token(asset_identifier),
        source_type="MANUAL", source_id=source_id,
        observed_at_utc=now_utc)


def select_recent_shadow_candidates(
        shadow_connection, *, chain, now_utc, lookback_seconds=DEFAULT_LOOKBACK_SECONDS,
        limit=DEFAULT_CANDIDATE_LIMIT):
    """Select real recent Shadow observations without changing the database."""
    if not isinstance(shadow_connection, sqlite3.Connection):
        raise ValueError("SQLite Shadow connection required")
    if type(lookback_seconds) is not int or lookback_seconds < 1:
        raise ValueError("lookback must be a positive exact integer")
    if type(limit) is not int or limit < 0:
        raise ValueError("candidate limit must be an exact nonnegative integer")
    now = datetime.fromisoformat(utc_timestamp(now_utc).replace("Z", "+00:00"))
    start = (now - timedelta(seconds=lookback_seconds)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")
    end = now.isoformat(timespec="microseconds").replace("+00:00", "Z")
    shadow_chain = next((key for key, value in CHAIN_NAMES.items() if value == chain), None)
    if shadow_chain is None or limit == 0:
        return ()
    table = shadow_connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='shadow_v1_observations'").fetchone()
    if table is None:
        return ()
    rows = shadow_connection.execute("""
        SELECT observation_id,address,captured_at_utc
        FROM shadow_v1_observations
        WHERE upper(chain)=? AND source_identifier=?
          AND quality_state IN ('ACCEPT','DEGRADED')
          AND julianday(captured_at_utc)>=julianday(?)
          AND julianday(captured_at_utc)<=julianday(?)
        ORDER BY julianday(captured_at_utc) DESC,observation_id DESC,address
    """, (shadow_chain, SHADOW_DISCOVERY_SOURCES[0], start, end))
    candidates, seen = [], set()
    for observation_id, address, captured_at_utc in rows:
        if address in seen:
            continue
        try:
            candidate = PreTradeCandidateV1(
                chain=chain, asset=CanonicalAssetReferenceV1.token(address),
                source_type="SHADOW_DISCOVERY", source_id=observation_id,
                observed_at_utc=captured_at_utc,
                source_observation_id=observation_id)
        except ValueError:
            continue
        seen.add(address); candidates.append(candidate)
        if len(candidates) == limit:
            break
    return tuple(candidates)


class PreTradeCandidateCoordinatorV1:
    def __init__(self, watch_store, *, policy=DEFAULT_PREWATCH_POLICY):
        if not isinstance(watch_store, TargetedMarketWatchStoreV1):
            raise ValueError("Targeted Market Watch V1 store required")
        if not isinstance(policy, TargetedMarketWatchPolicyV1):
            raise ValueError("validated targeted watch policy required")
        self.store, self.policy = watch_store, policy

    def active_count(self):
        return sum(
            item.state == "ACTIVE" and item.trigger_type in PRETRADE_TRIGGER_TYPES
            for item in self.store.list_watches())

    def register(self, candidate, *, now_utc):
        if not isinstance(candidate, PreTradeCandidateV1):
            raise ValueError("validated pre-trade candidate required")
        if candidate.trigger_type is None:
            raise ValueError("pre-trade source type is reserved but not implemented")
        existing = self.store.get_by_asset(chain=candidate.chain, asset=candidate.asset)
        if existing is not None and candidate.source_type == "SHADOW_DISCOVERY":
            duplicate = any(
                row["trigger_type"] == candidate.trigger_type
                and row["trigger_id"] == candidate.source_id
                for row in self.store.list_triggers(existing.watch_id))
            if duplicate:
                return PreTradeRegistrationV1(
                    candidate, "UNCHANGED", existing.watch_id)
        status = "REGISTERED" if existing is None else "RENEWED"
        try:
            watch = register_market_watch(
                self.store, chain=candidate.chain, asset=candidate.asset,
                trigger_type=candidate.trigger_type, trigger_id=candidate.source_id,
                trigger_timestamp_utc=candidate.observed_at_utc,
                now_utc=now_utc, policy=self.policy)
        except MarketWatchCapacityError:
            return PreTradeRegistrationV1(candidate, "CAPACITY_REACHED", None)
        return PreTradeRegistrationV1(candidate, status, watch.watch_id)

    def sync(self, candidates, *, now_utc):
        candidates = tuple(candidates)
        registrations = tuple(self.register(item, now_utc=now_utc) for item in candidates)
        return PreTradeCandidateSyncV1(
            candidates_seen=len(candidates),
            registered=sum(item.status == "REGISTERED" for item in registrations),
            renewed=sum(item.status == "RENEWED" for item in registrations),
            capacity_rejected=sum(
                item.status == "CAPACITY_REACHED" for item in registrations),
            active=self.active_count(), registrations=registrations,
            unchanged=sum(item.status == "UNCHANGED" for item in registrations))


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    register = sub.add_parser("register")
    register.add_argument("--chain", required=True)
    register.add_argument("--asset", required=True)
    register.add_argument("--watch-db", type=Path, required=True)
    register.add_argument("--source-id", required=True)
    register.add_argument("--now")
    sync = sub.add_parser("sync-shadow")
    sync.add_argument("--chain", required=True)
    sync.add_argument("--watch-db", type=Path, required=True)
    sync.add_argument("--shadow-db", type=Path, required=True)
    sync.add_argument("--lookback-seconds", type=int, default=DEFAULT_LOOKBACK_SECONDS)
    sync.add_argument("--limit", type=int, default=DEFAULT_CANDIDATE_LIMIT)
    sync.add_argument("--now")
    return parser


def main(argv=None):
    args = _parser().parse_args(argv); now = utc_timestamp(args.now or _now())
    with TargetedMarketWatchStoreV1(args.watch_db) as store:
        coordinator = PreTradeCandidateCoordinatorV1(store)
        if args.command == "register":
            result = coordinator.sync((manual_candidate(
                chain=args.chain, asset_identifier=args.asset,
                source_id=args.source_id, now_utc=now),), now_utc=now)
        else:
            if not args.shadow_db.is_file():
                raise ValueError("Shadow DB must already exist")
            shadow = sqlite3.connect(
                f"file:{args.shadow_db.resolve().as_posix()}?mode=ro", uri=True)
            try:
                result = coordinator.sync(select_recent_shadow_candidates(
                    shadow, chain=args.chain, now_utc=now,
                    lookback_seconds=args.lookback_seconds, limit=args.limit),
                    now_utc=now)
            finally:
                shadow.close()
    print(json.dumps(result.to_dict(), sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
