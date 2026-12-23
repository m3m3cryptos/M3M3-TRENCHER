"""Optional live Solana trade detection over the wallet activity feed."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import math
import os
from pathlib import Path
import sqlite3
import time

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.solana_live_trade_v1 import (
    SolanaLiveTradeDetectionResultV1, SolanaTradeDetectionPolicyV1,
)
from m3m3.events.solana_transaction_v1 import SolanaTransactionEvidenceV1
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityObservationV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.events.solana_wallet_trade_v1 import SolanaAssetReferenceV1
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.wallet_activity_v1 import (
    DEFAULT_DISCOVERY_LIMIT, DEFAULT_DISCOVERY_PAGES, DEFAULT_POLL_SECONDS,
    DEFAULT_PUBLIC_RPC, SolanaWalletActivityRpcV1,
    poll_solana_wallet_activity_once,
)
from m3m3.ingestion.solana.wallet_trade_v1 import classify_solana_wallet_trade
from m3m3.market_watch.targeted_v1 import (
    register_trade_market_watch, trade_market_watch_is_timely,
)
from m3m3.market_watch.errors import MarketWatchCapacityError
from m3m3.normalization.solana_trade_v1 import canonicalize_solana_wallet_trade
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1


@dataclass(frozen=True)
class SolanaLiveTradePollResultV1:
    mode: str
    signatures_discovered: int
    get_transaction_calls: int
    detections: tuple[SolanaLiveTradeDetectionResultV1, ...]
    canonical_trades: tuple[CanonicalWalletTradeV1, ...]
    cursor: object | None
    market_watch_errors: tuple[str, ...] = ()
    lineage_watch_errors: tuple[str, ...] = ()

    def to_dict(self):
        value = {
            "mode": self.mode,
            "signatures_discovered": self.signatures_discovered,
            "get_transaction_calls": self.get_transaction_calls,
            "detections": [item.to_dict() for item in self.detections],
            "canonical_trades": [item.to_dict() for item in self.canonical_trades],
            "cursor": None if self.cursor is None else self.cursor.to_dict(),
        }
        if self.market_watch_errors:
            value["market_watch_errors"] = list(self.market_watch_errors)
        if self.lineage_watch_errors:
            value["lineage_watch_errors"] = list(self.lineage_watch_errors)
        return value


@dataclass(frozen=True)
class SolanaLiveTradeProcessingResultV1:
    """Functional effects for one validated evidence/observation pair."""

    detection: SolanaLiveTradeDetectionResultV1
    canonical_trade: CanonicalWalletTradeV1 | None
    trade_written: bool = False
    trade_replayed: bool = False
    market_watch_registered: bool = False
    market_watch_replayed: bool = False
    lineage_created: bool = False
    lineage_replayed: bool = False
    market_watch_errors: tuple[str, ...] = ()
    lineage_watch_errors: tuple[str, ...] = ()
    market_watch_contradiction: bool = False
    lineage_watch_contradiction: bool = False


def _result(observation, *, status, reasons, target=None, quote=None,
            classification=None, canonical=None):
    return SolanaLiveTradeDetectionResultV1(
        observation_id=observation.observation_id,
        evidence_id=observation.evidence_id,
        wallet_address=observation.wallet_address,
        signature=observation.signature,
        status=status, target_asset=target, quote_asset=quote,
        classification=None if classification is None else classification.classification,
        classification_id=(None if classification is None
                           else classification.classification_id),
        canonical_trade_event_id=None if canonical is None else canonical.event_id,
        reason_codes=tuple(sorted(set(reasons))),
    )


def detect_solana_live_trade(evidence, observation, policy):
    """Select candidates, invoke the strict classifier, and canonicalize if safe."""
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated Solana transaction evidence required")
    if not isinstance(observation, SolanaWalletActivityObservationV1):
        raise ValueError("validated wallet activity observation required")
    if not isinstance(policy, SolanaTradeDetectionPolicyV1):
        raise ValueError("validated trade detection policy required")
    if (observation.evidence_id != evidence.evidence_id
            or observation.signature != evidence.signature
            or observation.wallet_address not in {
                item.address for item in evidence.ordered_account_keys
            } | {
                owner for item in evidence.token_deltas
                for owner in (item.owner_pre, item.owner_post) if owner is not None
            }):
        raise ValueError("activity observation contradicts transaction evidence")
    if not observation.success:
        return _result(
            observation, status="FAILED_TRANSACTION",
            reasons=("TRANSACTION_FAILED",)), None, None
    if policy.require_wallet_signer and not observation.wallet_is_signer:
        return _result(
            observation, status="WALLET_NOT_SIGNER",
            reasons=("LIVE_POLICY_REQUIRES_WALLET_SIGNER",)), None, None

    assets = tuple(SolanaAssetReferenceV1(
        item.kind, item.identifier) for item in observation.asset_deltas)
    configured = set(policy.quote_assets)
    quotes = tuple(item for item in assets if item in configured)
    targets = tuple(item for item in assets if item not in configured)
    if not quotes or not targets:
        reasons = ["NO_UNAMBIGUOUS_TRADE_CANDIDATE"]
        if not quotes:
            reasons.append("NO_CONFIGURED_QUOTE_DELTA")
        if not targets:
            reasons.append("NO_NON_QUOTE_ASSET_DELTA")
        return _result(
            observation, status="NO_CANDIDATE", reasons=reasons), None, None
    if len(quotes) != 1 or len(targets) != 1:
        reasons = ["NO_UNAMBIGUOUS_TRADE_CANDIDATE"]
        if len(quotes) > 1:
            reasons.append("MULTIPLE_CONFIGURED_QUOTE_DELTAS")
        if len(targets) > 1:
            reasons.append("MULTIPLE_NON_QUOTE_ASSET_DELTAS")
        return _result(
            observation, status="AMBIGUOUS", reasons=reasons), None, None

    target, quote = targets[0], quotes[0]
    classification = classify_solana_wallet_trade(
        evidence, explicit_wallet_address=observation.wallet_address,
        target_asset=target, quote_asset=quote)
    if classification.classification == "UNKNOWN":
        return _result(
            observation, status="CLASSIFIER_UNKNOWN",
            reasons=classification.reason_codes, target=target, quote=quote,
            classification=classification), classification, None
    canonical = canonicalize_solana_wallet_trade(evidence, classification)
    return _result(
        observation, status="TRADE", reasons=classification.reason_codes,
        target=target, quote=quote, classification=classification,
        canonical=canonical), classification, canonical


def process_solana_live_trade_evidence(
        evidence, observation, trade_store, *, policy,
        market_watch_store=None, market_watch_policy=None,
        lineage_watch_store=None, lineage_watch_policy=None):
    """Run the canonical seed-trade effects without discovery or RPC.

    Optional bridge failures are returned exactly as the legacy poller reports
    them.  A caller that owns an explicit durable bridge obligation may choose
    to retry instead of treating those diagnostics as completion.
    """
    detection, _, trade = detect_solana_live_trade(
        evidence, observation, policy)
    if trade is None:
        return SolanaLiveTradeProcessingResultV1(detection, None)

    existing_trade = (next((
        item for item in trade_store.query(tx_hash=trade.tx_hash)
        if item.event_id == trade.event_id
    ), None) if hasattr(trade_store, "query") else None)
    trade_store.append(trade)
    market_registered = market_replayed = False
    lineage_created = lineage_replayed = False
    market_errors, lineage_errors = [], []
    market_contradiction = lineage_contradiction = False

    if market_watch_store is not None:
        try:
            watch_policy = (market_watch_policy
                            if market_watch_policy is not None
                            else TargetedMarketWatchPolicyV1())
            if trade_market_watch_is_timely(
                    trade, now_utc=observation.observed_at_utc,
                    policy=watch_policy):
                before = (len(market_watch_store.list_triggers())
                          if hasattr(market_watch_store, "list_triggers")
                          else None)
                register_trade_market_watch(
                    trade, market_watch_store,
                    now_utc=trade.block_timestamp_utc,
                    policy=watch_policy)
                after = (len(market_watch_store.list_triggers())
                         if before is not None else None)
                market_registered = before is None or after > before
                market_replayed = before is not None and after == before
        except Exception as error:
            market_contradiction = isinstance(
                error, (sqlite3.IntegrityError, ValueError)) and not isinstance(
                    error, MarketWatchCapacityError)
            market_errors.append(
                f"MARKET_WATCH_REGISTRATION_FAILED:{trade.event_id}")

    if lineage_watch_store is not None and trade.trade_type == "BUY":
        try:
            from m3m3.wallet_intelligence.live_lineage_v1 import \
                derive_pre_balance_evidence
            before = (len(lineage_watch_store.list_lineages())
                      if hasattr(lineage_watch_store, "list_lineages")
                      else None)
            kwargs = {
                "now_utc": observation.observed_at_utc,
                "root_slot": evidence.slot,
                "root_balance": derive_pre_balance_evidence(
                    evidence, wallet=trade.wallet_address,
                    target_asset=trade.target.asset),
            }
            if lineage_watch_policy is not None:
                kwargs["policy"] = lineage_watch_policy
            lineage_watch_store.register_root_buy(trade, **kwargs)
            after = (len(lineage_watch_store.list_lineages())
                     if before is not None else None)
            lineage_created = before is None or after > before
            lineage_replayed = before is not None and after == before
        except Exception as error:
            lineage_contradiction = isinstance(
                error, (sqlite3.IntegrityError, ValueError))
            lineage_errors.append(
                f"LINEAGE_WATCH_REGISTRATION_FAILED:{trade.event_id}")

    return SolanaLiveTradeProcessingResultV1(
        detection=detection,
        canonical_trade=trade,
        trade_written=existing_trade is None,
        trade_replayed=existing_trade is not None,
        market_watch_registered=market_registered,
        market_watch_replayed=market_replayed,
        lineage_created=lineage_created,
        lineage_replayed=lineage_replayed,
        market_watch_errors=tuple(market_errors),
        lineage_watch_errors=tuple(lineage_errors),
        market_watch_contradiction=market_contradiction,
        lineage_watch_contradiction=lineage_contradiction,
    )


def poll_solana_live_trades_once(
        rpc, activity_store, trade_store, *, wallet, policy,
        commitment="confirmed", backfill_limit=None,
        discovery_limit=DEFAULT_DISCOVERY_LIMIT,
        discovery_pages=DEFAULT_DISCOVERY_PAGES, now=None,
        market_watch_store=None, market_watch_policy=None,
        lineage_watch_store=None, lineage_watch_policy=None,
        evidence_consumer=None):
    detections, trades, market_watch_errors, lineage_watch_errors = [], [], [], []

    def process_batch(rows):
        for evidence, observation in rows:
            processed = process_solana_live_trade_evidence(
                evidence, observation, trade_store, policy=policy,
                market_watch_store=market_watch_store,
                market_watch_policy=market_watch_policy,
                lineage_watch_store=lineage_watch_store,
                lineage_watch_policy=lineage_watch_policy)
            if processed.canonical_trade is not None:
                trades.append(processed.canonical_trade)
            detections.append(processed.detection)
            market_watch_errors.extend(processed.market_watch_errors)
            lineage_watch_errors.extend(processed.lineage_watch_errors)
        if evidence_consumer is not None:
            if not callable(evidence_consumer):
                raise ValueError("evidence consumer must be callable")
            evidence_consumer(tuple(rows))

    kwargs = {}
    if now is not None:
        kwargs["now"] = now
    activity = poll_solana_wallet_activity_once(
        rpc, activity_store, wallet=wallet, commitment=commitment,
        backfill_limit=backfill_limit, discovery_limit=discovery_limit,
        discovery_pages=discovery_pages,
        batch_processor=process_batch, **kwargs)
    return SolanaLiveTradePollResultV1(
        mode=activity.mode,
        signatures_discovered=activity.signatures_discovered,
        get_transaction_calls=activity.transactions_requested,
        detections=tuple(detections), canonical_trades=tuple(trades),
        cursor=activity.cursor,
        market_watch_errors=tuple(market_watch_errors),
        lineage_watch_errors=tuple(lineage_watch_errors),
    )


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in ("once", "run"):
        sub = subparsers.add_parser(command)
        sub.add_argument("--wallet", required=True)
        sub.add_argument("--quote-spl", action="append", default=[])
        sub.add_argument("--quote-native", action="store_true")
        sub.add_argument("--commitment", choices=("confirmed", "finalized"), default="confirmed")
        sub.add_argument("--activity-db", type=Path,
                         default=Path("data/solana_live_trade_activity.sqlite3"))
        sub.add_argument("--trade-db", type=Path,
                         default=Path("data/canonical_wallet_trades.sqlite3"))
        sub.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
        sub.add_argument("--timeout", type=float, default=30.0)
        sub.add_argument("--retries", type=int, default=2)
        sub.add_argument("--discovery-limit", type=int, default=DEFAULT_DISCOVERY_LIMIT)
        if command == "once":
            sub.add_argument("--backfill-limit", type=int)
        else:
            sub.add_argument("--poll-seconds", type=float, default=DEFAULT_POLL_SECONDS)
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        policy = SolanaTradeDetectionPolicyV1.create(
            spl_mints=args.quote_spl, include_native=args.quote_native)
        endpoint = os.getenv(args.rpc_url_env, "").strip() or DEFAULT_PUBLIC_RPC
        rpc = SolanaWalletActivityRpcV1(
            endpoint, timeout=args.timeout, retries=args.retries)
        with (SolanaWalletActivityStoreV1(args.activity_db) as activity_store,
              CanonicalWalletTradeStoreV1(args.trade_db) as trade_store):
            if args.command == "once":
                result = poll_solana_live_trades_once(
                    rpc, activity_store, trade_store, wallet=args.wallet,
                    policy=policy, commitment=args.commitment,
                    backfill_limit=args.backfill_limit,
                    discovery_limit=args.discovery_limit)
                print(canonical_json(result.to_dict()).decode())
                return 0
            if not math.isfinite(args.poll_seconds) or args.poll_seconds < 1:
                raise ValueError("poll seconds must be finite and at least 1")
            while True:
                result = poll_solana_live_trades_once(
                    rpc, activity_store, trade_store, wallet=args.wallet,
                    policy=policy, commitment=args.commitment,
                    discovery_limit=args.discovery_limit)
                print(canonical_json(result.to_dict()).decode(), flush=True)
                time.sleep(args.poll_seconds)
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError, sqlite3.Error):
        print('{"status":"rejected","reason":"invalid configuration, RPC evidence, or storage; sensitive details omitted"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
