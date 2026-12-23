"""Pure bounded token-lineage reconstruction over canonical evidence."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.downstream_token_flow_v1 import (
    CanonicalWalletAssetTransferV1, WalletAssetBalanceEvidenceV1,
    WalletTokenLineageEvaluationV1, WalletTokenLineageNodeStatusV1,
    WalletTokenLineageStatusV1, WalletTokenLineageV1,
    WalletTokenPropagationEdgeV1,
)
from m3m3.events.wallet_v1 import utc_timestamp

DEFAULT_MAX_HOPS = 3
DEFAULT_MAX_WALLETS_PER_LINEAGE = 20
DEFAULT_MAX_AGE_SECONDS = 86_400


def _micros(value):
    parsed = datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


@dataclass(frozen=True)
class LineageWatchPolicyV1:
    max_hops: int = DEFAULT_MAX_HOPS
    max_wallets_per_lineage: int = DEFAULT_MAX_WALLETS_PER_LINEAGE
    max_age_seconds: int = DEFAULT_MAX_AGE_SECONDS

    def __post_init__(self):
        if (type(self.max_hops) is not int or self.max_hops < 1
                or type(self.max_wallets_per_lineage) is not int
                or self.max_wallets_per_lineage < 1
                or type(self.max_age_seconds) is not int or self.max_age_seconds < 1):
            raise ValueError("lineage watch limits must be positive exact integers")


def create_wallet_token_lineage(trade):
    if not isinstance(trade, CanonicalWalletTradeV1):
        raise ValueError("validated canonical wallet trade required")
    if trade.trade_type != "BUY":
        raise ValueError("only a canonical BUY can create a lineage root")
    return WalletTokenLineageV1(
        chain=trade.chain, root_buy_event_id=trade.event_id,
        root_wallet=trade.wallet_address, asset=trade.target.asset,
        root_raw_amount=trade.target.raw_amount,
        root_decimals=trade.target.decimals,
        root_timestamp_utc=trade.block_timestamp_utc)


def _inventory_at(balance_evidence, lineage, wallet, timestamp,
                  receipt_evidence_id=None):
    rows = [item for item in balance_evidence
            if item.chain == lineage.chain and item.wallet_address == wallet
            and item.asset == lineage.asset and item.decimals == lineage.root_decimals
            and (_micros(item.observed_at_utc) < _micros(timestamp)
                 or (_micros(item.observed_at_utc) == _micros(timestamp)
                     and receipt_evidence_id is not None
                     and item.source_evidence_id == receipt_evidence_id))]
    if not rows:
        return "UNKNOWN", "PREEXISTING_INVENTORY_UNKNOWN"
    latest = max(rows, key=lambda item: (item.observed_at_utc, item.source_evidence_id))
    return (("CLEAN", None) if latest.raw_balance == 0
            else ("MIXED", "MIXED_INVENTORY"))


def evaluate_wallet_token_lineage(
        root_buy, transfers, canonical_trades, balance_evidence=(),
        *, policy=LineageWatchPolicyV1()):
    """Reconstruct one BUY-rooted lineage without FIFO/LIFO attribution."""
    lineage = create_wallet_token_lineage(root_buy)
    if not isinstance(policy, LineageWatchPolicyV1):
        raise ValueError("validated lineage watch policy required")
    transfers, canonical_trades, balance_evidence = (
        tuple(transfers), tuple(canonical_trades), tuple(balance_evidence))
    if any(not isinstance(item, CanonicalWalletAssetTransferV1) for item in transfers):
        raise ValueError("validated canonical transfers required")
    if any(not isinstance(item, CanonicalWalletTradeV1) for item in canonical_trades):
        raise ValueError("validated canonical trades required")
    if any(not isinstance(item, WalletAssetBalanceEvidenceV1) for item in balance_evidence):
        raise ValueError("validated wallet balance evidence required")
    by_id = {}
    for transfer in transfers:
        previous = by_id.get(transfer.transfer_id)
        if previous is not None and previous != transfer:
            raise ValueError("conflicting duplicate canonical transfer")
        by_id[transfer.transfer_id] = transfer
    transfers = tuple(by_id.values())
    root_us = _micros(lineage.root_timestamp_utc)
    expiry_us = root_us + policy.max_age_seconds * 1_000_000
    relevant_transfers = [item for item in transfers
                          if item.chain == lineage.chain and item.asset == lineage.asset
                          and item.decimals == lineage.root_decimals
                          and root_us < _micros(item.block_timestamp_utc) <= expiry_us]
    expired_transfer_exists = any(
        item.chain == lineage.chain and item.asset == lineage.asset
        and item.decimals == lineage.root_decimals
        and _micros(item.block_timestamp_utc) > expiry_us for item in transfers)
    target_trades = [item for item in canonical_trades
             if item.chain == lineage.chain and item.target.asset == lineage.asset
             and item.target.decimals == lineage.root_decimals
             and root_us < _micros(item.block_timestamp_utc) <= expiry_us]
    root_inventory, root_reason = _inventory_at(
        balance_evidence, lineage, lineage.root_wallet, lineage.root_timestamp_utc)
    state = {lineage.root_wallet: {
        "depth": 0, "received": lineage.root_raw_amount, "transferred": 0,
        "strong_sold": 0, "observed_sold": 0, "inventory": root_inventory,
        "reasons": set(() if root_reason is None else (root_reason,)),
        "first_received": lineage.root_timestamp_utc,
    }}
    edges, global_reasons, external_inbound = [], set(), set()
    if expired_transfer_exists:
        global_reasons.add("WATCH_WINDOW_EXPIRED")
    events = ([(item.block_timestamp_utc, 0, item.transfer_id, "TRANSFER", item)
               for item in relevant_transfers]
              + [(item.block_timestamp_utc, 1, item.event_id, item.trade_type, item)
                 for item in target_trades])
    for _, _, _, kind, item in sorted(events):
        if kind == "TRANSFER":
            parent = state.get(item.source_wallet)
            if parent is None:
                external_inbound.add(item.destination_wallet)
                if item.destination_wallet in state:
                    state[item.destination_wallet]["inventory"] = "MIXED"
                    state[item.destination_wallet]["reasons"].add("MULTIPLE_INBOUND_LINEAGES")
                continue
            ambiguous_transfer = parent["inventory"] != "CLEAN"
            if ambiguous_transfer:
                parent["reasons"].add(
                    "MIXED_INVENTORY" if parent["inventory"] == "MIXED"
                    else "PREEXISTING_INVENTORY_UNKNOWN")
                global_reasons.add("AMBIGUOUS_TRANSFER_ATTRIBUTION")
            depth = parent["depth"] + 1
            if depth > policy.max_hops:
                global_reasons.add("HOP_LIMIT_REACHED")
                continue
            if item.destination_wallet not in state and len(state) >= policy.max_wallets_per_lineage:
                global_reasons.add("WALLET_LIMIT_REACHED")
                continue
            available = parent["received"] - parent["transferred"] - parent["strong_sold"]
            if not ambiguous_transfer and item.raw_amount > available:
                parent["reasons"].add("LINEAGE_AMOUNT_CONFLICT")
                global_reasons.add("LINEAGE_AMOUNT_CONFLICT")
                continue
            edge = WalletTokenPropagationEdgeV1(
                lineage.lineage_id, item.transfer_id, item.source_wallet,
                item.destination_wallet, item.asset, item.raw_amount,
                item.decimals, item.block_timestamp_utc, depth)
            edges.append(edge)
            parent["transferred"] += item.raw_amount
            child = state.get(item.destination_wallet)
            if child is None:
                if ambiguous_transfer:
                    inventory, reason = "UNKNOWN", "AMBIGUOUS_TRANSFER_ATTRIBUTION"
                else:
                    inventory, reason = _inventory_at(
                        balance_evidence, lineage, item.destination_wallet,
                        item.block_timestamp_utc, item.source_evidence_id)
                if item.destination_wallet in external_inbound:
                    inventory, reason = "MIXED", "MULTIPLE_INBOUND_LINEAGES"
                child = {"depth": depth, "received": 0, "transferred": 0,
                         "strong_sold": 0, "observed_sold": 0,
                         "inventory": inventory, "reasons": set(),
                         "first_received": item.block_timestamp_utc}
                if reason:
                    child["reasons"].add(reason)
                state[item.destination_wallet] = child
            elif ambiguous_transfer:
                if child["inventory"] == "CLEAN":
                    child["inventory"] = "MIXED"
                child["reasons"].add("AMBIGUOUS_TRANSFER_ATTRIBUTION")
            child["received"] += item.raw_amount
            child["depth"] = min(child["depth"], depth)
            if item.evidence_coverage == "PARTIAL":
                child["reasons"].add("TRANSFER_EVIDENCE_PARTIAL")
                global_reasons.add("TRANSFER_EVIDENCE_PARTIAL")
        elif kind == "BUY":
            node = state.get(item.wallet_address)
            if node is not None and _micros(item.block_timestamp_utc) > _micros(
                    node["first_received"]):
                node["inventory"] = "MIXED"
                node["reasons"].add("INDEPENDENT_TARGET_BUY")
                global_reasons.add("MIXED_INVENTORY")
        else:
            node = state.get(item.wallet_address)
            if node is None or _micros(item.block_timestamp_utc) <= _micros(node["first_received"]):
                continue
            node["observed_sold"] += item.target.raw_amount
            available = node["received"] - node["transferred"] - node["strong_sold"]
            if node["inventory"] == "CLEAN" and item.target.raw_amount <= available:
                node["strong_sold"] += item.target.raw_amount
            else:
                node["reasons"].add("MIXED_INVENTORY" if node["inventory"] == "MIXED"
                                    else "DOWNSTREAM_SELL_ATTRIBUTION_AMBIGUOUS")
                global_reasons.add("DOWNSTREAM_SELL_ATTRIBUTION_AMBIGUOUS")
                if item.target.raw_amount > available:
                    node["reasons"].add("LINEAGE_AMOUNT_CONFLICT")
                    global_reasons.add("LINEAGE_AMOUNT_CONFLICT")

    node_rows = []
    for wallet, value in sorted(state.items(), key=lambda row: (row[1]["depth"], row[0])):
        has_sell = value["observed_sold"] > 0
        attribution = ("NONE" if not has_sell else "STRONG"
                       if value["strong_sold"] == value["observed_sold"] else "AMBIGUOUS")
        remaining = (value["received"] - value["transferred"] - value["strong_sold"]
                     if value["inventory"] == "CLEAN" else None)
        node_rows.append(WalletTokenLineageNodeStatusV1(
            lineage.lineage_id, wallet, value["depth"], value["received"],
            value["transferred"], value["strong_sold"], value["observed_sold"],
            remaining, value["inventory"], attribution,
            tuple(sorted(value["reasons"]))))
    edges = tuple(sorted(edges, key=lambda item: (item.timestamp_utc, item.transfer_id)))
    nodes = tuple(node_rows)
    root_node = next(item for item in nodes if item.wallet_address == lineage.root_wallet)
    recipient_nodes = [item for item in nodes if item.hop_depth > 0]
    all_reasons = set(global_reasons)
    for node in nodes:
        all_reasons.update(node.reason_codes)
    insufficient = not edges and root_node.inventory_status == "UNKNOWN"
    coverage = "INSUFFICIENT" if insufficient else "PARTIAL" if all_reasons else "COMPLETE"
    status = WalletTokenLineageStatusV1(
        lineage.lineage_id, lineage.root_buy_event_id, lineage.root_wallet,
        lineage.asset, lineage.root_raw_amount,
        sum(item.raw_amount for item in edges if item.parent_wallet == lineage.root_wallet),
        sum(item.strong_attributed_sell_raw for item in recipient_nodes),
        sum(item.transferred_downstream_raw for item in recipient_nodes),
        root_node.remaining_observed_raw,
        len({item.child_wallet for item in edges}),
        max((item.hop_depth for item in edges), default=0),
        sum(item.downstream_sell_attribution == "STRONG" for item in recipient_nodes),
        sum(item.downstream_sell_attribution == "AMBIGUOUS" for item in recipient_nodes),
        coverage, tuple(sorted(all_reasons)))
    return WalletTokenLineageEvaluationV1(lineage, edges, nodes, status)


def evaluate_downstream_token_flows(
        canonical_trades, transfers, balance_evidence=(), *, policy=LineageWatchPolicyV1()):
    """Build one isolated lineage for every canonical BUY in deterministic order."""
    trades = tuple(canonical_trades)
    if any(not isinstance(item, CanonicalWalletTradeV1) for item in trades):
        raise ValueError("validated canonical trades required")
    roots = [item for item in trades if item.trade_type == "BUY"]
    results = [evaluate_wallet_token_lineage(
        item, transfers, trades, balance_evidence, policy=policy) for item in roots]
    return tuple(sorted(results, key=lambda item: (
        item.lineage.root_timestamp_utc, item.lineage.lineage_id)))
