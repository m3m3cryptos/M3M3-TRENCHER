"""Pure, deterministic market outcomes for canonical wallet trades."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from fractions import Fraction

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.wallet_trade_outcome_v1 import (
    CanonicalMarketPriceObservationV1,
    WalletTradeMarketOutcomeV1,
    WalletTradeOutcomeProfileV1,
)
from m3m3.events.wallet_v1 import utc_timestamp

DEFAULT_HORIZONS_SECONDS = (300, 600, 1800)
DEFAULT_ANCHOR_MAX_AGE_SECONDS = 120
DEFAULT_HORIZON_TOLERANCE_SECONDS = 60


def _microseconds(value):
    parsed = datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _fraction(value):
    sign, digits, exponent = value.as_tuple()
    coefficient = 0
    for digit in digits:
        coefficient = coefficient * 10 + digit
    if sign:
        coefficient = -coefficient
    return Fraction(coefficient * (10 ** exponent), 1) if exponent >= 0 else Fraction(coefficient, 10 ** -exponent)


def _bps(price, anchor):
    """Exact return in bps, truncated toward zero (never Decimal-context rounded)."""
    value = (_fraction(price) - _fraction(anchor)) * 10_000 / _fraction(anchor)
    return (1 if value >= 0 else -1) * (abs(value.numerator) // value.denominator)


def _reason_tuple(*groups):
    return tuple(sorted({item for group in groups for item in group}))


def _empty_outcome(trade, horizon, reasons):
    return WalletTradeMarketOutcomeV1(
        canonical_trade_event_id=trade.event_id, chain=trade.chain,
        wallet_address=trade.wallet_address, target_asset=trade.target.asset,
        trade_type=trade.trade_type, trade_timestamp_utc=trade.block_timestamp_utc,
        anchor_observation_id=None, anchor_timestamp_utc=None, anchor_price=None,
        valuation_unit=None, horizon_seconds=horizon,
        horizon_observation_id=None, horizon_timestamp_utc=None, horizon_price=None,
        max_observed_price=None, min_observed_price=None, close_return_bps=None,
        max_favorable_excursion_bps=None, max_adverse_excursion_bps=None,
        hit_plus_20pct=None, hit_plus_50pct=None, hit_plus_100pct=None,
        hit_minus_20pct=None, hit_minus_50pct=None,
        sell_followed_by_20pct_drop=None, sell_followed_by_50pct_drop=None,
        coverage_status="INSUFFICIENT", reason_codes=tuple(sorted(set(reasons))),
        price_quality_statuses=(),
    )


def evaluate_trade_market_outcome(
        trade, observations, horizon_seconds,
        *, anchor_max_age_seconds=DEFAULT_ANCHOR_MAX_AGE_SECONDS,
        horizon_tolerance_seconds=DEFAULT_HORIZON_TOLERANCE_SECONDS):
    """Evaluate one trade/horizon without IO and without looking across identities."""
    if not isinstance(trade, CanonicalWalletTradeV1):
        raise ValueError("validated canonical wallet trade required")
    if type(horizon_seconds) is not int or horizon_seconds <= 0:
        raise ValueError("horizon must be a positive integer number of seconds")
    if (type(anchor_max_age_seconds) is not int or anchor_max_age_seconds < 0
            or type(horizon_tolerance_seconds) is not int or horizon_tolerance_seconds < 0):
        raise ValueError("time limits must be exact nonnegative integer seconds")
    observations = tuple(observations)
    if any(not isinstance(item, CanonicalMarketPriceObservationV1) for item in observations):
        raise ValueError("validated canonical market observations required")
    matching = [item for item in observations
                if item.chain == trade.chain and item.asset == trade.target.asset]
    trade_us = _microseconds(trade.block_timestamp_utc)
    rejected_before = [item for item in matching
                       if item.quality_status == "REJECT" and _microseconds(item.observed_at_utc) <= trade_us]
    usable = [item for item in matching if item.quality_status != "REJECT"]
    anchors = [item for item in usable
               if 0 <= trade_us - _microseconds(item.observed_at_utc)
               <= anchor_max_age_seconds * 1_000_000]
    if not anchors:
        reasons = ["NO_ANCHOR_PRICE"]
        if rejected_before:
            reasons.append("PRICE_SOURCE_QUALITY_REJECTED")
        return _empty_outcome(trade, horizon_seconds, reasons)
    anchor = max(anchors, key=lambda item: (_microseconds(item.observed_at_utc), item.observation_id))
    endpoint_us = trade_us + horizon_seconds * 1_000_000
    same_unit = [item for item in usable if item.valuation_unit == anchor.valuation_unit]
    mismatch = any(item.valuation_unit != anchor.valuation_unit
                   and trade_us < _microseconds(item.observed_at_utc) <= endpoint_us
                   for item in usable)
    forward = [item for item in same_unit
               if trade_us < _microseconds(item.observed_at_utc) <= endpoint_us]
    close_candidates = [item for item in same_unit
                        if trade_us < _microseconds(item.observed_at_utc)
                        and abs(_microseconds(item.observed_at_utc) - endpoint_us)
                        <= horizon_tolerance_seconds * 1_000_000]
    close = min(close_candidates, key=lambda item: (
        abs(_microseconds(item.observed_at_utc) - endpoint_us),
        _microseconds(item.observed_at_utc), item.observation_id)) if close_candidates else None
    reasons = []
    if not forward:
        reasons.append("NO_FORWARD_OBSERVATIONS")
    if close is None:
        reasons.append("HORIZON_PRICE_MISSING")
    if mismatch:
        reasons.append("VALUATION_UNIT_MISMATCH")
    rejected_window = any(item.quality_status == "REJECT"
                          and trade_us < _microseconds(item.observed_at_utc) <= endpoint_us
                          for item in matching)
    if rejected_window:
        reasons.append("PRICE_SOURCE_QUALITY_REJECTED")
    used = tuple(forward) + ((close,) if close is not None and close not in forward else ()) + (anchor,)
    qualities = tuple(sorted({item.quality_status for item in used}))
    if "DEGRADED" in qualities:
        reasons.append("DEGRADED_PRICE_SOURCE")
    maximum = max((item.price_value for item in forward), default=None)
    minimum = min((item.price_value for item in forward), default=None)
    hit_up_20 = None if maximum is None else _fraction(maximum) >= _fraction(anchor.price_value) * Fraction(6, 5)
    hit_up_50 = None if maximum is None else _fraction(maximum) >= _fraction(anchor.price_value) * Fraction(3, 2)
    hit_up_100 = None if maximum is None else _fraction(maximum) >= _fraction(anchor.price_value) * 2
    hit_down_20 = None if minimum is None else _fraction(minimum) <= _fraction(anchor.price_value) * Fraction(4, 5)
    hit_down_50 = None if minimum is None else _fraction(minimum) <= _fraction(anchor.price_value) * Fraction(1, 2)
    max_return = None if maximum is None else _bps(maximum, anchor.price_value)
    min_return = None if minimum is None else _bps(minimum, anchor.price_value)
    if trade.trade_type == "BUY":
        mfe = None if max_return is None else max(0, max_return)
        mae = None if min_return is None else min(0, min_return)
    else:
        mfe = None if min_return is None else max(0, -min_return)
        mae = None if max_return is None else min(0, -max_return)
    status = "COMPLETE" if close is not None and forward and not reasons else (
        "PARTIAL" if forward else "INSUFFICIENT")
    return WalletTradeMarketOutcomeV1(
        canonical_trade_event_id=trade.event_id, chain=trade.chain,
        wallet_address=trade.wallet_address, target_asset=trade.target.asset,
        trade_type=trade.trade_type, trade_timestamp_utc=trade.block_timestamp_utc,
        anchor_observation_id=anchor.observation_id,
        anchor_timestamp_utc=anchor.observed_at_utc, anchor_price=anchor.price_value,
        valuation_unit=anchor.valuation_unit, horizon_seconds=horizon_seconds,
        horizon_observation_id=close.observation_id if close else None,
        horizon_timestamp_utc=close.observed_at_utc if close else None,
        horizon_price=close.price_value if close else None,
        max_observed_price=maximum, min_observed_price=minimum,
        close_return_bps=_bps(close.price_value, anchor.price_value) if close else None,
        max_favorable_excursion_bps=mfe, max_adverse_excursion_bps=mae,
        hit_plus_20pct=hit_up_20, hit_plus_50pct=hit_up_50,
        hit_plus_100pct=hit_up_100, hit_minus_20pct=hit_down_20,
        hit_minus_50pct=hit_down_50,
        sell_followed_by_20pct_drop=hit_down_20 if trade.trade_type == "SELL" else None,
        sell_followed_by_50pct_drop=hit_down_50 if trade.trade_type == "SELL" else None,
        coverage_status=status, reason_codes=tuple(sorted(set(reasons))),
        price_quality_statuses=qualities,
    )


def evaluate_wallet_trade_history(trades, observations, horizons=DEFAULT_HORIZONS_SECONDS, **limits):
    trades, observations, horizons = tuple(trades), tuple(observations), tuple(horizons)
    if len(set(horizons)) != len(horizons) or any(type(item) is not int or item <= 0 for item in horizons):
        raise ValueError("horizons must be unique positive integer seconds")
    outcomes = [evaluate_trade_market_outcome(trade, observations, horizon, **limits)
                for trade in trades for horizon in sorted(horizons)]
    return tuple(sorted(outcomes, key=lambda item: (
        item.trade_timestamp_utc, item.canonical_trade_event_id, item.horizon_seconds)))


evaluate_wallet_trade_outcomes = evaluate_wallet_trade_history


def build_wallet_trade_outcome_profiles(outcomes):
    """Aggregate descriptive metrics per chain/wallet, never as predictive labels."""
    groups = defaultdict(list)
    for item in outcomes:
        if not isinstance(item, WalletTradeMarketOutcomeV1):
            raise ValueError("validated wallet trade outcomes required")
        groups[(item.chain, item.wallet_address)].append(item)
    profiles = []
    for (chain, wallet), rows in sorted(groups.items()):
        by_horizon = []
        for horizon in sorted({item.horizon_seconds for item in rows}):
            subset = [item for item in rows if item.horizon_seconds == horizon]
            evaluable = [item for item in subset if item.hit_plus_20pct is not None]
            complete = [item for item in subset if item.coverage_status == "COMPLETE"]
            by_horizon.append({
                "horizon_seconds": horizon, "outcome_count": len(subset),
                "complete_count": len(complete),
                "partial_count": sum(item.coverage_status == "PARTIAL" for item in subset),
                "insufficient_count": sum(item.coverage_status == "INSUFFICIENT" for item in subset),
                "evaluable_buy_count": sum(item.trade_type == "BUY" for item in evaluable),
                "buy_plus_20_hit_count": sum(item.trade_type == "BUY" and item.hit_plus_20pct is True for item in evaluable),
                "buy_plus_50_hit_count": sum(item.trade_type == "BUY" and item.hit_plus_50pct is True for item in evaluable),
                "buy_plus_100_hit_count": sum(item.trade_type == "BUY" and item.hit_plus_100pct is True for item in evaluable),
                "evaluable_sell_count": sum(item.trade_type == "SELL" for item in evaluable),
                "sell_followed_by_20_drop_count": sum(item.sell_followed_by_20pct_drop is True for item in subset),
                "sell_followed_by_50_drop_count": sum(item.sell_followed_by_50pct_drop is True for item in subset),
            })
        profiles.append(WalletTradeOutcomeProfileV1(
            chain, wallet, len({item.canonical_trade_event_id for item in rows}),
            len({item.canonical_trade_event_id for item in rows if item.trade_type == "BUY"}),
            len({item.canonical_trade_event_id for item in rows if item.trade_type == "SELL"}),
            len(rows), tuple(by_horizon)))
    return tuple(profiles)
