"""Pure chain-agnostic projections from canonical trades to sequences."""
from collections import defaultdict
from datetime import datetime, timezone

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1, exact_decimal
from m3m3.events.wallet_trade_sequence_v1 import (
    CanonicalTradeFlowV1, WalletTradeSequenceLinkV1, WalletTradeSequenceV1,
)
from m3m3.events.wallet_v1 import utc_timestamp

DEFAULT_MAX_GAP_SECONDS = 300


def _timestamp_microseconds(value):
    parsed = datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return ((delta.days * 86_400 + delta.seconds) * 1_000_000
            + delta.microseconds)


def project_canonical_trade_flow(trade):
    if not isinstance(trade, CanonicalWalletTradeV1):
        raise ValueError("validated canonical wallet trade required")
    if trade.trade_type == "BUY":
        source, destination = trade.quote, trade.target
    else:
        source, destination = trade.target, trade.quote
    return CanonicalTradeFlowV1(
        event_id=trade.event_id, chain=trade.chain,
        wallet_address=trade.wallet_address, tx_hash=trade.tx_hash,
        timestamp_utc=trade.block_timestamp_utc,
        from_asset=source.asset, from_raw_amount=source.raw_amount,
        from_decimals=source.decimals, from_exact_amount=source.amount,
        to_asset=destination.asset, to_raw_amount=destination.raw_amount,
        to_decimals=destination.decimals, to_exact_amount=destination.amount,
        trade_type=trade.trade_type,
    )


def _link(previous, following):
    if previous.to_asset != following.from_asset:
        raise ValueError("adjacent flows do not share an intermediate asset")
    if previous.to_decimals != following.from_decimals:
        raise ValueError("same intermediate asset has contradictory decimals")
    gap_microseconds = (_timestamp_microseconds(following.timestamp_utc)
                        - _timestamp_microseconds(previous.timestamp_utc))
    if gap_microseconds < 0:
        raise ValueError("adjacent flows are not chronological")
    relation = (
        "EXACT" if following.from_raw_amount == previous.to_raw_amount else
        "NEXT_INPUT_LESS_THAN_PREVIOUS_OUTPUT"
        if following.from_raw_amount < previous.to_raw_amount else
        "NEXT_INPUT_GREATER_THAN_PREVIOUS_OUTPUT"
    )
    return WalletTradeSequenceLinkV1(
        previous_event_id=previous.event_id,
        next_event_id=following.event_id,
        intermediate_asset=previous.to_asset,
        time_gap_seconds=exact_decimal(gap_microseconds, 6),
        previous_output_raw=previous.to_raw_amount,
        previous_output_decimals=previous.to_decimals,
        next_input_raw=following.from_raw_amount,
        next_input_decimals=following.from_decimals,
        amount_relation=relation,
    )


def _sequence(flows):
    flows = tuple(flows)
    links = tuple(_link(first, second) for first, second in zip(flows, flows[1:]))
    count = len(flows)
    roles = (("STANDALONE",) if count == 1 else
             ("START",) + ("INTERMEDIATE",) * (count - 2) + ("END",))
    start_us = _timestamp_microseconds(flows[0].timestamp_utc)
    end_us = _timestamp_microseconds(flows[-1].timestamp_utc)
    path = (flows[0].from_asset,) + tuple(item.to_asset for item in flows)
    return WalletTradeSequenceV1(
        chain=flows[0].chain, wallet_address=flows[0].wallet_address,
        start_timestamp_utc=flows[0].timestamp_utc,
        end_timestamp_utc=flows[-1].timestamp_utc,
        duration_seconds=exact_decimal(end_us - start_us, 6),
        event_ids=tuple(item.event_id for item in flows), trade_count=count,
        asset_path=path, links=links, structural_roles=roles,
        start_asset=path[0], end_asset=path[-1],
        is_closed_asset_loop=path[0] == path[-1],
    )


def project_wallet_trade_sequences(trades, max_gap_seconds=DEFAULT_MAX_GAP_SECONDS):
    """Deterministically link only adjacent canonical trades per chain and wallet."""
    if type(max_gap_seconds) is not int or max_gap_seconds < 0:
        raise ValueError("maximum gap must be an exact nonnegative integer number of seconds")
    trades = tuple(trades)
    if any(not isinstance(item, CanonicalWalletTradeV1) for item in trades):
        raise ValueError("validated canonical wallet trades required")
    event_ids = tuple(item.event_id for item in trades)
    if len(set(event_ids)) != len(event_ids):
        raise ValueError("canonical trade input contains duplicate event IDs")
    groups = defaultdict(list)
    for trade in trades:
        groups[(trade.chain, trade.wallet_address)].append(
            project_canonical_trade_flow(trade))
    sequences = []
    max_gap_microseconds = max_gap_seconds * 1_000_000
    for key in sorted(groups):
        flows = sorted(groups[key], key=lambda item: (item.timestamp_utc, item.event_id))
        current = []
        for flow in flows:
            if not current:
                current.append(flow)
                continue
            previous = current[-1]
            gap = (_timestamp_microseconds(flow.timestamp_utc)
                   - _timestamp_microseconds(previous.timestamp_utc))
            if previous.to_asset == flow.from_asset and gap <= max_gap_microseconds:
                if previous.to_decimals != flow.from_decimals:
                    raise ValueError("same intermediate asset has contradictory decimals")
                current.append(flow)
            else:
                sequences.append(_sequence(current))
                current = [flow]
        if current:
            sequences.append(_sequence(current))
    return tuple(sorted(
        sequences,
        key=lambda item: (
            item.start_timestamp_utc, item.event_ids[0],
            item.chain, item.wallet_address)))


def project_wallet_trade_sequences_from_store(
        store, *, wallet, chain=None, max_gap_seconds=DEFAULT_MAX_GAP_SECONDS):
    if not hasattr(store, "query") or not callable(store.query):
        raise ValueError("canonical trade store query interface required")
    return project_wallet_trade_sequences(
        store.query(wallet=wallet, chain=chain),
        max_gap_seconds=max_gap_seconds)
