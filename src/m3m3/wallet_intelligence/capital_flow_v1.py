"""Pure chain-agnostic capital-flow projections from canonical trades."""
from collections import defaultdict

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.wallet_capital_flow_v1 import (
    CanonicalAssetFlowDeltaV1, WalletObservedCapitalFlowV1,
    WalletSequenceNetFlowV1,
)
from m3m3.events.wallet_trade_sequence_v1 import WalletTradeSequenceV1
from m3m3.wallet_intelligence.trade_sequence_v1 import project_wallet_trade_sequences


def _asset_sort_key(asset):
    return asset.identity


def project_trade_asset_flows(trade):
    """Return the two signed wallet deltas demonstrated by one canonical trade."""
    if not isinstance(trade, CanonicalWalletTradeV1):
        raise ValueError("validated canonical wallet trade required")
    target_sign, quote_sign = ((1, -1) if trade.trade_type == "BUY" else (-1, 1))
    result = (
        CanonicalAssetFlowDeltaV1.exact(
            asset=trade.target.asset,
            raw_delta=target_sign * trade.target.raw_amount,
            decimals=trade.target.decimals,
            contributing_event_ids=(trade.event_id,)),
        CanonicalAssetFlowDeltaV1.exact(
            asset=trade.quote.asset,
            raw_delta=quote_sign * trade.quote.raw_amount,
            decimals=trade.quote.decimals,
            contributing_event_ids=(trade.event_id,)),
    )
    return tuple(sorted(result, key=lambda item: _asset_sort_key(item.asset)))


def _aggregate(trades):
    totals = {}
    contributors = defaultdict(list)
    for trade in trades:
        for delta in project_trade_asset_flows(trade):
            current = totals.get(delta.asset)
            if current is None:
                totals[delta.asset] = [delta.raw_delta, delta.decimals]
            else:
                if current[1] != delta.decimals:
                    raise ValueError("same canonical asset has contradictory decimals")
                current[0] += delta.raw_delta
            contributors[delta.asset].append(trade.event_id)
    result = []
    for asset in sorted(totals, key=_asset_sort_key):
        raw_delta, decimals = totals[asset]
        if raw_delta == 0:
            continue
        result.append(CanonicalAssetFlowDeltaV1.exact(
            asset=asset, raw_delta=raw_delta, decimals=decimals,
            contributing_event_ids=tuple(contributors[asset])))
    return tuple(result)


def _ordered_validated_trades(trades):
    trades = tuple(trades)
    if any(not isinstance(item, CanonicalWalletTradeV1) for item in trades):
        raise ValueError("validated canonical wallet trades required")
    event_ids = tuple(item.event_id for item in trades)
    if len(set(event_ids)) != len(event_ids):
        raise ValueError("canonical trade input contains duplicate event IDs")
    return tuple(sorted(
        trades, key=lambda item: (item.block_timestamp_utc, item.event_id)))


def project_sequence_net_flow(sequence, trades):
    if not isinstance(sequence, WalletTradeSequenceV1):
        raise ValueError("validated wallet trade sequence required")
    trades = tuple(trades)
    if any(not isinstance(item, CanonicalWalletTradeV1) for item in trades):
        raise ValueError("validated canonical wallet trades required")
    by_id = {item.event_id: item for item in trades}
    if len(by_id) != len(trades) or set(by_id) != set(sequence.event_ids):
        raise ValueError("canonical trades must exactly match sequence event IDs")
    ordered = tuple(by_id[event_id] for event_id in sequence.event_ids)
    if any(item.chain != sequence.chain or item.wallet_address != sequence.wallet_address
           for item in ordered):
        raise ValueError("canonical trade scope contradicts sequence")
    flows = _aggregate(ordered)
    return WalletSequenceNetFlowV1(
        sequence_id=sequence.sequence_id, chain=sequence.chain,
        wallet_address=sequence.wallet_address,
        start_timestamp_utc=sequence.start_timestamp_utc,
        end_timestamp_utc=sequence.end_timestamp_utc,
        event_ids=sequence.event_ids, asset_net_flows=flows,
        nonzero_asset_count=len(flows),
    )


def project_wallet_observed_capital_flow(
        trades, *, chain=None, wallet=None, sequence_count=None):
    ordered = _ordered_validated_trades(trades)
    if ordered:
        scopes = {(item.chain, item.wallet_address) for item in ordered}
        if len(scopes) != 1:
            raise ValueError("observed capital flow requires one chain and one wallet")
        derived_chain, derived_wallet = next(iter(scopes))
        if chain is not None and chain != derived_chain:
            raise ValueError("requested chain contradicts canonical trades")
        if wallet is not None and wallet != derived_wallet:
            raise ValueError("requested wallet contradicts canonical trades")
        chain, wallet = derived_chain, derived_wallet
        start, end = ordered[0].block_timestamp_utc, ordered[-1].block_timestamp_utc
    else:
        if not isinstance(chain, str) or not chain or not isinstance(wallet, str) or not wallet:
            raise ValueError("empty observed flow requires explicit chain and wallet")
        start = end = None
    flows = _aggregate(ordered)
    return WalletObservedCapitalFlowV1(
        chain=chain, wallet_address=wallet,
        start_timestamp_utc=start, end_timestamp_utc=end,
        event_ids=tuple(item.event_id for item in ordered),
        asset_net_flows=flows, trade_count=len(ordered),
        sequence_count=sequence_count,
    )


def project_wallet_capital_flow_history(
        store, *, wallet, chain=None, start=None, end=None,
        max_gap_seconds=300):
    if not hasattr(store, "query") or not callable(store.query):
        raise ValueError("canonical trade store query interface required")
    trades = tuple(store.query(
        wallet=wallet, chain=chain, start=start, end=end))
    ordered = _ordered_validated_trades(trades)
    sequences = project_wallet_trade_sequences(
        ordered, max_gap_seconds=max_gap_seconds)
    by_id = {item.event_id: item for item in ordered}
    sequence_flows = tuple(project_sequence_net_flow(
        sequence, tuple(by_id[event_id] for event_id in sequence.event_ids))
        for sequence in sequences)
    resolved_chain = chain
    if resolved_chain is None and ordered:
        chains = {item.chain for item in ordered}
        if len(chains) != 1:
            raise ValueError("history without explicit chain spans multiple chains")
        resolved_chain = next(iter(chains))
    observed = project_wallet_observed_capital_flow(
        ordered, chain=resolved_chain, wallet=wallet,
        sequence_count=len(sequences))
    return {
        "trades": ordered, "sequences": sequences,
        "sequence_net_flows": sequence_flows,
        "observed_capital_flow": observed,
    }
