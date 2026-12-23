"""Bounded shared-wallet live orchestration for downstream token lineages."""
from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import sqlite3
import time

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.downstream_token_flow_v1 import WalletAssetBalanceEvidenceV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.events.live_downstream_lineage_v1 import (
    LiveLineagePollingPolicyV1, OBSERVABLE_LINEAGE_STATES,
    OBSERVABLE_WALLET_STATES,
)
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import CHAIN, SolanaTransactionEvidenceV1
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.events.solana_wallet_trade_v1 import SolanaAssetReferenceV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.solana.asset_transfer_v1 import extract_solana_wallet_asset_transfers
from m3m3.ingestion.solana.wallet_activity_v1 import (
    DEFAULT_PUBLIC_RPC, SolanaWalletActivityRpcV1, observe_solana_wallet_activity,
)
from m3m3.ingestion.solana.transaction_v1 import project_solana_wallet_deltas
from m3m3.ingestion.solana.wallet_trade_v1 import (
    classify_solana_wallet_trade, consolidate_solana_wallet_assets,
)
from m3m3.market_watch.targeted_v1 import (
    register_trade_market_watch, trade_market_watch_is_timely,
)
from m3m3.market_watch.errors import MarketWatchCapacityError
from m3m3.normalization.solana_trade_v1 import canonicalize_solana_wallet_trade
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.wallet_intelligence.downstream_token_flow_v1 import (
    LineageWatchPolicyV1, evaluate_wallet_token_lineage,
)


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _epoch(value):
    return int(datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00")).timestamp())


def detect_targeted_solana_trade(evidence, *, wallet, target_asset, quote_policy):
    """Select exactly one configured quote; direction remains classifier-owned."""
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated transaction evidence required")
    if (not isinstance(target_asset, CanonicalAssetReferenceV1)
            or target_asset.kind != "TOKEN"):
        raise ValueError("explicit canonical token target required")
    if not isinstance(quote_policy, SolanaTradeDetectionPolicyV1):
        raise ValueError("explicit quote policy required")
    target = SolanaAssetReferenceV1.spl(target_asset.identifier)
    projection = project_solana_wallet_deltas(evidence, wallet)
    if quote_policy.require_wallet_signer and not projection.wallet_is_signer:
        return None, None
    rows = consolidate_solana_wallet_assets(evidence, wallet)
    by_asset = {row.asset: row for row in rows}
    target_delta = by_asset.get(target)
    if target_delta is None or target_delta.raw_delta in {None, 0}:
        return None, None
    quotes = [item for item in quote_policy.quote_assets
              if item in by_asset and by_asset[item].raw_delta not in {None, 0}]
    if len(quotes) != 1:
        return None, None
    classification = classify_solana_wallet_trade(
        evidence, explicit_wallet_address=wallet,
        target_asset=target, quote_asset=quotes[0])
    if classification.classification == "UNKNOWN":
        return classification, None
    return classification, canonicalize_solana_wallet_trade(evidence, classification)


def derive_pre_balance_evidence(evidence, *, wallet, target_asset):
    """Sum explicit PRE token balances for one owner and mint in this receipt."""
    if evidence.block_time_utc is None or target_asset.kind != "TOKEN":
        return None
    rows = [row for row in evidence.pre_token_balances
            if row.owner == wallet and row.mint == target_asset.identifier]
    if not rows or len({row.decimals for row in rows}) != 1:
        return None
    return WalletAssetBalanceEvidenceV1(
        evidence.chain, wallet, target_asset, evidence.block_time_utc,
        sum(row.raw_amount for row in rows), rows[0].decimals,
        evidence.evidence_id, evidence.source_identifier)


@dataclass
class LiveLineageCycleMetricsV1:
    watched_wallets: int = 0
    active_lineages: int = 0
    signature_calls: int = 0
    signatures_discovered: int = 0
    unique_signatures: int = 0
    get_transaction_calls: int = 0
    transaction_cache_hits: int = 0
    canonical_trades: int = 0
    canonical_transfers: int = 0
    children_added: int = 0
    lineages_ambiguous: int = 0
    lineages_expired: int = 0
    bootstrap_partial_coverage_count: int = 0
    market_watch_errors: int = 0

    def to_dict(self): return dict(self.__dict__)


@dataclass(frozen=True)
class LiveLineageEvidenceProcessingResultV1:
    """Canonical effects produced for one wallet/lineage obligation."""

    canonical_trade_ids: tuple[str, ...] = ()
    canonical_transfer_ids: tuple[str, ...] = ()
    canonical_trades_written: int = 0
    canonical_transfers_written: int = 0
    children_added: int = 0
    balances_written: int = 0
    market_watches_registered: int = 0
    replayed_effects: int = 0
    market_watch_errors: tuple[str, ...] = ()
    market_watch_contradiction: bool = False
    lineage_became_ambiguous: bool = False
    skipped: bool = False
    skip_reason: str | None = None

    def __post_init__(self):
        if self.skipped != (self.skip_reason is not None):
            raise ValueError("skipped lineage evidence requires an explicit reason")


def evaluate_live_lineage(lineage, trade_store, transfer_store, lineage_store):
    roots = [item for item in trade_store.query(
        chain=lineage.chain, target_kind=lineage.asset.kind,
        target_identifier=lineage.asset.identifier, trade_type="BUY")
        if item.event_id == lineage.root_buy_event_id]
    if len(roots) != 1:
        raise ValueError("live lineage root canonical BUY is unavailable")
    transfers = transfer_store.query(
        chain=lineage.chain, asset_kind=lineage.asset.kind,
        asset_identifier=lineage.asset.identifier,
        start=lineage.root_timestamp_utc, end=lineage.expires_at_utc)
    trades = trade_store.query(
        chain=lineage.chain, target_kind=lineage.asset.kind,
        target_identifier=lineage.asset.identifier,
        start=lineage.root_timestamp_utc, end=lineage.expires_at_utc)
    return evaluate_wallet_token_lineage(
        roots[0], transfers, trades, lineage_store.list_balances(lineage.lineage_id),
        policy=LineageWatchPolicyV1(
            lineage.max_hops, lineage.max_wallets,
            int((datetime.fromisoformat(lineage.expires_at_utc.replace("Z", "+00:00"))
                 - datetime.fromisoformat(lineage.root_timestamp_utc.replace("Z", "+00:00"))).total_seconds())))


def expire_live_lineages_once(lineage_store, *, now_utc):
    """Apply legacy lineage expiration without performing any RPC work."""
    return lineage_store.expire(now_utc)


def evaluate_live_lineages_once(
        trade_store, transfer_store, lineage_store, *, lineages=None):
    """Apply legacy ambiguity evaluation without performing any RPC work."""
    ambiguous = 0
    candidates = (tuple(lineage_store.list_lineages()) if lineages is None
                  else tuple(lineages))
    for lineage in candidates:
        if lineage.state not in OBSERVABLE_LINEAGE_STATES:
            continue
        evaluation = evaluate_live_lineage(
            lineage, trade_store, transfer_store, lineage_store)
        reasons = _AMBIGUOUS_LINEAGE_REASONS.intersection(
            evaluation.status.reason_codes)
        if reasons:
            lineage_store.set_lineage_state(
                lineage.lineage_id, "AMBIGUOUS", tuple(sorted(reasons)))
            ambiguous += 1
    return ambiguous


def _discover_wallet(rpc, activity_store, lineage_store, wallet, members, *,
                     commitment, policy, metrics):
    cursor = activity_store.get_cursor(chain=CHAIN, wallet_address=wallet,
                                       commitment=commitment)
    if cursor is not None and all(item.bootstrap_complete for item in members):
        metrics.signature_calls += 1
        rows = tuple(rpc.get_signatures_for_address(
            wallet, limit=policy.discovery_limit,
            until=cursor.newest_seen_signature, commitment=commitment))
        if len(rows) >= policy.discovery_limit:
            raise ValueError("bounded live discovery limit reached")
        return rows, cursor, False, None

    state = lineage_store.processing_state(CHAIN, wallet, commitment) or {}
    before = state.get("bootstrap_before")
    newest_signature = state.get("bootstrap_newest_signature")
    newest_slot = state.get("bootstrap_newest_slot")
    min_slots = [item.watch_start_slot for item in members if item.watch_start_slot is not None]
    boundary_slot = min(min_slots) if min_slots else None
    boundary_time = min(_epoch(item.watch_start_timestamp_utc) for item in members)
    collected, reached = [], False
    for _ in range(policy.max_bootstrap_pages):
        remaining = policy.max_bootstrap_signatures_per_wallet - len(collected)
        if remaining <= 0: break
        limit = min(100, remaining)
        metrics.signature_calls += 1
        page = tuple(rpc.get_signatures_for_address(
            wallet, limit=limit, before=before, commitment=commitment))
        if page and newest_signature is None:
            newest_signature, newest_slot = page[0].signature, page[0].slot
        for row in page:
            after = (row.slot >= boundary_slot if boundary_slot is not None
                     else row.block_time is None or row.block_time >= boundary_time)
            if after: collected.append(row)
            else: reached = True
        if reached or len(page) < limit or not page:
            reached = True; break
        before = page[-1].signature
    partial = not reached
    if partial:
        lineage_store.save_processing_state(
            CHAIN, wallet, commitment, before=before,
            newest_signature=newest_signature, newest_slot=newest_slot, partial=True)
        lineage_store.mark_wallet_reason(CHAIN, wallet, "WATCH_BOOTSTRAP_COVERAGE_PARTIAL")
    else:
        lineage_store.save_processing_state(
            CHAIN, wallet, commitment, before=None,
            newest_signature=newest_signature, newest_slot=newest_slot, partial=False)
        lineage_store.mark_wallet_bootstrap_complete(CHAIN, wallet)
    return tuple(collected), None, partial, (newest_signature, newest_slot)


def _inbound_transfers(evidence, wallet, target, trades):
    if any(item.wallet_address == wallet and item.target.asset == target
           and item.tx_hash == evidence.signature for item in trades):
        return ()
    owners = {item.owner_pre for item in evidence.token_deltas
              if item.mint == target.identifier and item.raw_delta < 0
              and item.owner_pre is not None and item.owner_status == "CONSISTENT"
              and item.owner_pre != wallet}
    found = {}
    for owner in owners:
        for item in extract_solana_wallet_asset_transfers(
                evidence, source_wallet=owner, target_asset=target,
                canonical_trades=trades):
            if item.destination_wallet == wallet:
                found[item.transfer_id] = item
    return tuple(found.values())


def _persist_trade_replay_safe(store, trade):
    existing = next((item for item in store.query(tx_hash=trade.tx_hash)
                     if item.event_id == trade.event_id), None)
    # The canonical store performs identical-payload validation.  Calling it
    # even on replay prevents an event-ID collision from being hidden here.
    store.append(trade)
    return trade if existing is None else existing


def _persist_transfer_replay_safe(store, transfer):
    existing = next((item for item in store.query(tx_hash=transfer.tx_hash)
                     if item.transfer_id == transfer.transfer_id), None)
    store.append(transfer)
    return transfer if existing is None else existing


_AMBIGUOUS_LINEAGE_REASONS = frozenset({
    "AMBIGUOUS_TRANSFER_ATTRIBUTION",
    "DOWNSTREAM_SELL_ATTRIBUTION_AMBIGUOUS",
    "LINEAGE_AMOUNT_CONFLICT",
})


def process_live_lineage_evidence(
        evidence, *, wallet, lineage_id, trade_store, transfer_store,
        lineage_store, quote_policy, observed_at_utc,
        market_watch_store=None,
        market_watch_policy=TargetedMarketWatchPolicyV1(),
        evaluate_after=False, admitted_before_expiry=False):
    """Run existing lineage trade/transfer/member effects for one scope.

    Discovery, hydration, activity persistence and cursor movement are outside
    this processor.  Replays are validated by the canonical stores.
    """
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated transaction evidence required")
    if not isinstance(quote_policy, SolanaTradeDetectionPolicyV1):
        raise ValueError("explicit quote policy required")
    if type(admitted_before_expiry) is not bool:
        raise ValueError("admitted before expiry must be a boolean")
    lineage = lineage_store.get_lineage(lineage_id)
    if lineage is None:
        raise ValueError("unknown lineage scope")
    member = lineage_store.get_wallet(lineage_id, wallet)
    if member is None:
        raise LookupError("lineage member dependency is unavailable")
    if lineage.chain != evidence.chain or member.chain != evidence.chain:
        raise ValueError("lineage scope contradicts transaction chain")
    if evidence.block_time_utc is None:
        return LiveLineageEvidenceProcessingResultV1(
            skipped=True, skip_reason="LINEAGE_BLOCK_TIME_UNAVAILABLE")
    if (member.watch_start_slot is not None and
            evidence.slot < member.watch_start_slot):
        return LiveLineageEvidenceProcessingResultV1(
            skipped=True, skip_reason="LINEAGE_BEFORE_WATCH_START_SLOT")
    if (member.watch_start_slot is None and
            evidence.block_time_utc < member.watch_start_timestamp_utc):
        return LiveLineageEvidenceProcessingResultV1(
            skipped=True, skip_reason="LINEAGE_BEFORE_WATCH_START_TIME")
    if evidence.block_time_utc > lineage.expires_at_utc:
        return LiveLineageEvidenceProcessingResultV1(
            skipped=True, skip_reason="LINEAGE_AFTER_EXPIRY")

    historical_expiry_drain = bool(
        admitted_before_expiry and lineage.state == "EXPIRED" and
        member.state == "EXPIRED")
    if ((lineage.state not in OBSERVABLE_LINEAGE_STATES or
         member.state not in OBSERVABLE_WALLET_STATES) and
            not historical_expiry_drain):
        reason = (
            "LINEAGE_EXPIRED_WITHOUT_DURABLE_ADMISSION"
            if lineage.state == "EXPIRED" or member.state == "EXPIRED"
            else "LINEAGE_FUNCTIONAL_SCOPE_CLOSED")
        return LiveLineageEvidenceProcessingResultV1(
            skipped=True, skip_reason=reason)

    replayed = children = balances = watches = 0
    trades_written = transfers_written = 0
    market_errors = []
    market_contradiction = False
    trade_ids, transfer_ids = [], []
    _classification, canonical = detect_targeted_solana_trade(
        evidence, wallet=wallet, target_asset=lineage.asset,
        quote_policy=quote_policy)
    canonical_rows = ()
    if canonical is not None:
        existing = next((
            item for item in trade_store.query(tx_hash=canonical.tx_hash)
            if item.event_id == canonical.event_id
        ), None)
        canonical = _persist_trade_replay_safe(trade_store, canonical)
        canonical_rows = (canonical,)
        trade_ids.append(canonical.event_id)
        replayed += int(existing is not None)
        trades_written += int(existing is None)
        if market_watch_store is not None:
            try:
                if trade_market_watch_is_timely(
                        canonical, now_utc=observed_at_utc,
                        policy=market_watch_policy):
                    before = (len(market_watch_store.list_triggers())
                              if hasattr(market_watch_store, "list_triggers")
                              else None)
                    register_trade_market_watch(
                        canonical, market_watch_store,
                        now_utc=canonical.block_timestamp_utc,
                        policy=market_watch_policy)
                    after = (len(market_watch_store.list_triggers())
                             if before is not None else None)
                    if before is not None and after == before:
                        replayed += 1
                    else:
                        watches += 1
            except Exception as error:
                market_contradiction = isinstance(
                    error, (sqlite3.IntegrityError, ValueError)) and not \
                    isinstance(error, MarketWatchCapacityError)
                market_errors.append(
                    f"MARKET_WATCH_REGISTRATION_FAILED:{canonical.event_id}")

    outbound = extract_solana_wallet_asset_transfers(
        evidence, source_wallet=wallet, target_asset=lineage.asset,
        canonical_trades=canonical_rows)
    inbound = _inbound_transfers(
        evidence, wallet, lineage.asset, canonical_rows)
    for transfer in (*outbound, *inbound):
        existing = next((
            item for item in transfer_store.query(tx_hash=transfer.tx_hash)
            if item.transfer_id == transfer.transfer_id
        ), None)
        persisted = _persist_transfer_replay_safe(transfer_store, transfer)
        transfer_ids.append(persisted.transfer_id)
        replayed += int(existing is not None)
        transfers_written += int(existing is None)

    for transfer in outbound:
        before = lineage_store.get_wallet(
            lineage_id, transfer.destination_wallet)
        child = lineage_store.add_child(
            lineage_id, wallet_address=transfer.destination_wallet,
            parent_wallet=wallet, transfer_id=transfer.transfer_id,
            hop_depth=member.hop_depth + 1, start_slot=evidence.slot,
            start_timestamp_utc=transfer.block_timestamp_utc,
            allow_expired=historical_expiry_drain,
            source_signature=evidence.signature)
        if child is None:
            continue
        created_now = before is None
        if not created_now:
            replayed += 1
        else:
            children += 1
        # add_child() and append_balance() are intentionally separate store
        # commits.  If a crash lands between them, replay of the same creating
        # transfer must repair the balance without creating another member.
        if (created_now or
                child.discovered_by_transfer_id == transfer.transfer_id):
            balance = derive_pre_balance_evidence(
                evidence, wallet=transfer.destination_wallet,
                target_asset=lineage.asset)
            if balance is not None:
                if lineage_store.append_balance(
                        lineage_id, balance,
                        source_signature=evidence.signature,
                        source_wallets=(wallet,
                                        transfer.destination_wallet)):
                    balances += 1
                else:
                    replayed += 1

    became_ambiguous = False
    if evaluate_after:
        current = lineage_store.get_lineage(lineage_id)
        if (current.state in OBSERVABLE_LINEAGE_STATES or
                (historical_expiry_drain and current.state == "EXPIRED")):
            evaluation = evaluate_live_lineage(
                current, trade_store, transfer_store, lineage_store)
            reasons = _AMBIGUOUS_LINEAGE_REASONS.intersection(
                evaluation.status.reason_codes)
            if reasons:
                became_ambiguous = (
                    bool(set(reasons) - set(current.reason_codes))
                    if historical_expiry_drain else
                    current.state != "AMBIGUOUS")
                lineage_store.set_lineage_state(
                    lineage_id,
                    ("EXPIRED" if historical_expiry_drain else "AMBIGUOUS"),
                    tuple(sorted(reasons)),
                    source_signature=evidence.signature,
                    source_wallets=(wallet,))

    return LiveLineageEvidenceProcessingResultV1(
        canonical_trade_ids=tuple(sorted(set(trade_ids))),
        canonical_transfer_ids=tuple(sorted(set(transfer_ids))),
        canonical_trades_written=trades_written,
        canonical_transfers_written=transfers_written,
        children_added=children,
        balances_written=balances,
        market_watches_registered=watches,
        replayed_effects=replayed,
        market_watch_errors=tuple(market_errors),
        market_watch_contradiction=market_contradiction,
        lineage_became_ambiguous=became_ambiguous,
    )


def poll_live_lineages_once(
        rpc, activity_store, trade_store, transfer_store, lineage_store, *,
        quote_policy, commitment="confirmed", polling_policy=LiveLineagePollingPolicyV1(),
        now=_now, market_watch_store=None,
        market_watch_policy=TargetedMarketWatchPolicyV1(),
        shared_wallet_batches=None):
    current = now()
    metrics = LiveLineageCycleMetricsV1()
    metrics.lineages_expired = expire_live_lineages_once(
        lineage_store, now_utc=current)
    lineages = {item.lineage_id: item for item in lineage_store.list_lineages()
                if item.state in OBSERVABLE_LINEAGE_STATES}
    members_by_wallet = defaultdict(list)
    for member in lineage_store.list_wallets():
        if member.state not in OBSERVABLE_WALLET_STATES:
            continue
        if member.lineage_id in lineages:
            members_by_wallet[member.wallet_address].append(member)
    metrics.watched_wallets = len(members_by_wallet)
    metrics.active_lineages = len(lineages)

    shared_wallet_batches = {} if shared_wallet_batches is None else dict(shared_wallet_batches)
    discoveries = {}
    bootstrap = {}
    occurrence_count = defaultdict(int)
    for wallet, members in sorted(members_by_wallet.items()):
        if wallet in shared_wallet_batches:
            pairs = tuple(shared_wallet_batches[wallet])
            rows = tuple(pair[0] for pair in pairs)
            discoveries[wallet] = (rows, None, True)
            bootstrap[wallet] = (False, None)
            metrics.signatures_discovered += len(rows)
            for info in rows: occurrence_count[info.signature] += 1
            continue
        rows, old_cursor, partial, newest = _discover_wallet(
            rpc, activity_store, lineage_store, wallet, members,
            commitment=commitment, policy=polling_policy, metrics=metrics)
        unique = {row.signature: row for row in rows}
        discoveries[wallet] = (tuple(unique.values()), old_cursor, False)
        bootstrap[wallet] = (partial, newest)
        metrics.signatures_discovered += len(rows)
        for signature in unique: occurrence_count[signature] += 1
    metrics.unique_signatures = len(occurrence_count)
    metrics.transaction_cache_hits = sum(max(0, count - 1) for count in occurrence_count.values())
    evidence_cache = {evidence.signature: evidence
                      for pairs in shared_wallet_batches.values()
                      for _, evidence in pairs}
    for signature in sorted(occurrence_count):
        if signature not in evidence_cache:
            evidence_cache[signature] = rpc.get_transaction(signature, commitment=commitment)
            metrics.get_transaction_calls += 1

    counted_trade_ids, counted_transfer_ids = set(), set()

    for wallet, (rows, old_cursor, is_shared) in sorted(discoveries.items()):
        observations = []
        for info in sorted(rows, key=lambda item: (item.slot, item.signature)):
            if (not is_shared and activity_store.has_observation(
                    chain=CHAIN, wallet_address=wallet, signature=info.signature)):
                continue
            evidence = evidence_cache[info.signature]
            if evidence.slot != info.slot:
                raise ValueError("discovery slot contradicts transaction evidence")
            if not is_shared:
                observations.append(observe_solana_wallet_activity(
                    evidence, wallet, commitment=commitment, observed_at_utc=current))
            market_attempted_assets = set()
            for member in members_by_wallet[wallet]:
                asset_identity = lineages[member.lineage_id].asset.identity
                scoped_market_store = (
                    market_watch_store
                    if asset_identity not in market_attempted_assets else None)
                market_attempted_assets.add(asset_identity)
                processed = process_live_lineage_evidence(
                    evidence, wallet=wallet, lineage_id=member.lineage_id,
                    trade_store=trade_store, transfer_store=transfer_store,
                    lineage_store=lineage_store, quote_policy=quote_policy,
                    observed_at_utc=current,
                    market_watch_store=scoped_market_store,
                    market_watch_policy=market_watch_policy,
                    evaluate_after=False)
                for event_id in processed.canonical_trade_ids:
                    if event_id not in counted_trade_ids:
                        counted_trade_ids.add(event_id)
                        metrics.canonical_trades += 1
                for transfer_id in processed.canonical_transfer_ids:
                    if transfer_id not in counted_transfer_ids:
                        counted_transfer_ids.add(transfer_id)
                        metrics.canonical_transfers += 1
                metrics.children_added += processed.children_added
                metrics.market_watch_errors += len(
                    processed.market_watch_errors)
        if is_shared:
            continue
        partial, newest = bootstrap[wallet]
        if partial:
            activity_store.append_observations(observations)
        elif rows:
            signature = rows[0].signature if old_cursor is not None else newest[0]
            slot = rows[0].slot if old_cursor is not None else newest[1]
            activity_store.append_batch_and_advance(
                observations, SolanaWalletActivityCursorV1(
                    wallet, signature, slot, commitment, current))
    metrics.lineages_ambiguous = evaluate_live_lineages_once(
        trade_store, transfer_store, lineage_store,
        lineages=lineages.values())
    metrics.bootstrap_partial_coverage_count = lineage_store.summary()[
        "bootstrap_partial_coverage_count"]
    return metrics


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("once", "run"):
        item = sub.add_parser(command)
        for name in ("activity-db", "trade-db", "transfer-db", "lineage-db"):
            item.add_argument(f"--{name}", type=Path, required=True)
        item.add_argument("--quote-spl", action="append", default=[])
        item.add_argument("--quote-native", action="store_true")
        item.add_argument("--commitment", choices=("confirmed", "finalized"), default="confirmed")
        item.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
        item.add_argument("--poll-seconds", type=float, default=10.0)
        item.add_argument("--bootstrap-signatures", type=int, default=100)
        item.add_argument("--bootstrap-pages", type=int, default=5)
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        quote_policy = SolanaTradeDetectionPolicyV1.create(
            spl_mints=args.quote_spl, include_native=args.quote_native)
        polling = LiveLineagePollingPolicyV1(
            args.bootstrap_signatures, args.bootstrap_pages)
        rpc = SolanaWalletActivityRpcV1(
            os.getenv(args.rpc_url_env, "").strip() or DEFAULT_PUBLIC_RPC)
        with (SolanaWalletActivityStoreV1(args.activity_db) as activity,
              CanonicalWalletTradeStoreV1(args.trade_db) as trades,
              CanonicalWalletAssetTransferStoreV1(args.transfer_db) as transfers,
              LiveTokenLineageWatchStoreV1(args.lineage_db) as lineages):
            while True:
                result = poll_live_lineages_once(
                    rpc, activity, trades, transfers, lineages,
                    quote_policy=quote_policy, commitment=args.commitment)
                print(json.dumps(result.to_dict(), sort_keys=True, separators=(",", ":")), flush=True)
                if args.command == "once": return 0
                if not math.isfinite(args.poll_seconds) or args.poll_seconds < 1:
                    raise ValueError("poll seconds must be finite and at least one")
                time.sleep(args.poll_seconds)
    except KeyboardInterrupt: return 130
    except Exception:
        print('{"status":"rejected","reason":"invalid configuration, RPC evidence, or storage; details omitted"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
