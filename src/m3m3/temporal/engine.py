"""Deterministic temporal acceleration engine.

This module contains temporal comparison only. It does not fetch providers,
persist data, score tokens for execution, or place trades.
"""
from __future__ import annotations

from typing import Any


def _num(value: Any, default: float | None = 0.0) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _delta(current: Any, previous: Any) -> float | None:
    current_value = _num(current, None)
    previous_value = _num(previous, None)
    if current_value is None or previous_value is None or previous_value == 0:
        return None
    return (current_value / previous_value) - 1.0


def build_temporal(result: dict[str, Any], previous: dict[str, Any] | None, address: str = "") -> dict[str, Any]:
    """Compare two observations and emit temporal acceleration evidence."""
    current_normalized = result.get("normalized") or {}
    current_market = current_normalized.get("market") or {}
    current_flow = current_normalized.get("flow") or {}
    current_wallets = current_normalized.get("wallets") or {}
    current_derived = result.get("derived") or {}
    previous_normalized = (previous or {}).get("normalized") or {}
    previous_market = previous_normalized.get("market") or {}
    previous_flow = previous_normalized.get("flow") or {}
    previous_wallets = previous_normalized.get("wallets") or {}
    previous_derived = (previous or {}).get("derived") or {}

    price_delta = _delta(current_market.get("price"), previous_market.get("price"))
    liquidity_delta = _delta(current_market.get("liquidity"), previous_market.get("liquidity"))
    market_cap_delta = _delta(current_market.get("market_cap"), previous_market.get("market_cap"))
    holders_delta = _delta(current_market.get("holder_count"), previous_market.get("holder_count"))

    def flow_delta(window: str) -> float | None:
        return _delta(current_flow.get(f"volume_{window}"), previous_flow.get(f"volume_{window}"))

    volume_1m_delta = flow_delta("1m")
    volume_5m_delta = flow_delta("5m")
    volume_1h_delta = flow_delta("1h")
    volume_24h_delta = flow_delta("24h")
    swaps_5m_delta = _delta(current_flow.get("swaps_5m"), previous_flow.get("swaps_5m"))

    current_bp5 = current_derived.get("buy_pressure_5m")
    previous_bp5 = previous_derived.get("buy_pressure_5m")
    buy_pressure_delta = (
        None if current_bp5 is None or previous_bp5 is None
        else _num(current_bp5) - _num(previous_bp5)
    )

    wallet_changes: dict[str, float | None] = {}
    for key in ("smart_wallets", "fresh_wallets", "sniper_wallets", "bundler_wallets", "whale_wallets"):
        current_value = current_wallets.get(key)
        previous_value = previous_wallets.get(key)
        wallet_changes[key] = (
            None if current_value is None or previous_value is None
            else _num(current_value) - _num(previous_value)
        )

    flags: list[str] = []
    positive: list[str] = []
    negative: list[str] = []

    if previous is None:
        state = "BASELINE"
        score = 0.0
    else:
        if liquidity_delta is not None:
            if liquidity_delta >= 0.20:
                flags.append("liquidity_recovery")
            elif liquidity_delta <= -0.20:
                flags.append("liquidity_collapse")
        if volume_5m_delta is not None and volume_5m_delta >= 1.0 and _num(current_flow.get("volume_5m")) > 0:
            flags.append("volume_spike")
        if buy_pressure_delta is not None and buy_pressure_delta >= 0.10:
            flags.append("buy_pressure_rising")
        if holders_delta is not None and holders_delta >= 0.20:
            flags.append("holder_growth")
        if _num(current_flow.get("volume_1m")) > 0 and _num(previous_flow.get("volume_1m")) == 0:
            flags.append("flow_reactivation")
        if wallet_changes.get("smart_wallets") is not None and wallet_changes["smart_wallets"] > 0:
            flags.append("smart_wallet_arrival")
        if wallet_changes.get("sniper_wallets") is not None and wallet_changes["sniper_wallets"] > 0:
            flags.append("sniper_arrival")
        if wallet_changes.get("bundler_wallets") is not None and wallet_changes["bundler_wallets"] > 0:
            flags.append("bundler_arrival")

        current_volume_5m = _num(current_flow.get("volume_5m"))
        current_swaps_5m = _num(current_flow.get("swaps_5m"))
        current_bp5n = _num(current_bp5, -1.0) if current_bp5 is not None else -1.0
        liquidity_ok = liquidity_delta is not None and liquidity_delta >= -0.05
        price_ok = price_delta is not None and price_delta > 0.0
        volume_ok = volume_5m_delta is not None and volume_5m_delta > 0.25 and current_volume_5m > 0
        swaps_ok = swaps_5m_delta is not None and swaps_5m_delta > 0.20 and current_swaps_5m > 0
        buy_pressure_ok = buy_pressure_delta is not None and buy_pressure_delta > 0.05 and current_bp5n >= 0.50
        holders_ok = holders_delta is not None and holders_delta > 0.05
        smart_ok = wallet_changes.get("smart_wallets") is not None and wallet_changes["smart_wallets"] > 0
        fresh_ok = wallet_changes.get("fresh_wallets") is not None and wallet_changes["fresh_wallets"] > 0
        bundler_ok = wallet_changes.get("bundler_wallets") is not None and wallet_changes["bundler_wallets"] > 0

        positive = [name for name, ok in (
            ("price_rising", price_ok),
            ("volume_acceleration", volume_ok),
            ("swaps_acceleration", swaps_ok),
            ("buy_pressure_confirmation", buy_pressure_ok),
            ("liquidity_stable", liquidity_ok),
            ("holder_accumulation", holders_ok),
            ("smart_wallet_confirmation", smart_ok),
        ) if ok]
        negative = [name for name, bad in (
            ("price_falling", price_delta is not None and price_delta < -0.05),
            ("volume_decay", volume_5m_delta is not None and volume_5m_delta < -0.40),
            ("swaps_decay", swaps_5m_delta is not None and swaps_5m_delta < -0.40),
            ("buy_pressure_falling", buy_pressure_delta is not None and buy_pressure_delta < -0.08),
            ("liquidity_deteriorating", liquidity_delta is not None and liquidity_delta < -0.10),
            ("bundler_acceleration", bundler_ok and (wallet_changes.get("bundler_wallets") or 0) >= 2),
            ("sniper_acceleration", wallet_changes.get("sniper_wallets") is not None and wallet_changes["sniper_wallets"] >= 2),
        ) if bad]

        for signal in positive + negative:
            if signal not in flags:
                flags.append(signal)

        score = 0.0
        score += 8 if price_ok else 0
        score += 10 if volume_ok else 0
        score += 8 if swaps_ok else 0
        score += 12 if buy_pressure_ok else 0
        score += 6 if liquidity_ok else 0
        score += 7 if holders_ok else 0
        score += 8 if smart_ok else 0
        score += 3 if fresh_ok else 0
        score -= 12 if "price_falling" in negative else 0
        score -= 12 if "volume_decay" in negative else 0
        score -= 10 if "swaps_decay" in negative else 0
        score -= 12 if "buy_pressure_falling" in negative else 0
        score -= 25 if "liquidity_deteriorating" in negative and liquidity_delta < -0.20 else 0
        score -= 8 if "bundler_acceleration" in negative else 0
        score -= 6 if "sniper_acceleration" in negative else 0

        confluence = len([x for x in positive if x != "liquidity_stable"])
        if confluence >= 4:
            flags.append("acceleration_confluence")
            score += 8
        if confluence >= 5:
            flags.append("strong_acceleration_confluence")
            score += 7

        if liquidity_delta is not None and liquidity_delta <= -0.20:
            state = "DETERIORATING"
        elif len(negative) >= 3 or (volume_1h_delta is not None and volume_1h_delta < -0.50):
            state = "DETERIORATING"
        elif confluence >= 5 and score >= 30:
            state = "STRONG_IMPROVING"
        elif confluence >= 3 and score >= 15:
            state = "IMPROVING"
        elif any(x in flags for x in ("flow_reactivation", "volume_spike", "liquidity_recovery", "holder_growth", "smart_wallet_arrival", "buy_pressure_rising")):
            state = "IMPROVING"
        else:
            state = "STABLE"

    score = max(-100.0, min(100.0, score))
    confluence_count = len([x for x in positive if x != "liquidity_stable"]) if previous else 0
    return {
        "available": previous is not None,
        "previous_snapshot": previous is not None,
        "previous_timestamp": (previous or {}).get("timestamp"),
        "previous_saved_raw": (previous or {}).get("saved_raw"),
        "price_delta": price_delta,
        "market_cap_delta": market_cap_delta,
        "liquidity_delta": liquidity_delta,
        "holders_delta": holders_delta,
        "volume_1m_delta": volume_1m_delta,
        "volume_5m_delta": volume_5m_delta,
        "volume_1h_delta": volume_1h_delta,
        "volume_24h_delta": volume_24h_delta,
        "swaps_5m_delta": swaps_5m_delta,
        "buy_pressure_5m_delta": buy_pressure_delta,
        "wallet_changes": wallet_changes,
        "flags": flags,
        "positive_signals": positive,
        "negative_signals": negative,
        "confluence_count": confluence_count,
        "temporal_score": round(score, 2),
        "state": state,
        "engine_version": "1.8.9",
        "temporal_source": (previous or {}).get("temporal_source") if previous else None,
        "snapshot_count": int((previous or {}).get("_snapshot_count", 0) or 0),
        "acceleration": bool(previous is not None and state == "STRONG_IMPROVING"),
    }


def apply_temporal_decision(result: dict[str, Any]) -> dict[str, Any]:
    """Apply bounded temporal adjustment without overriding hard safety rejects."""
    decision = dict(result.get("decision") or {})
    temporal = result.get("temporal") or {}
    base = _num(decision.get("opportunity_score"))
    tscore = _num(temporal.get("temporal_score"))
    adjusted = max(0.0, min(100.0, base + tscore * 0.25))
    hard = bool(decision.get("hard_reject"))
    risk = _num(decision.get("risk_score"))
    status = decision.get("status", "WATCH")
    if not hard:
        if adjusted >= 72 and risk < 45 and temporal.get("state") == "STRONG_IMPROVING":
            status = "ACCELERATING_CANDIDATE"
        elif adjusted >= 70 and risk < 45:
            status = "STRONG_CANDIDATE"
        elif adjusted >= 50 and risk < 60:
            status = "CANDIDATE"
        elif adjusted >= 35:
            status = "WATCH"
        else:
            status = "REJECT"
    candidate = 0.0 if hard else adjusted
    decision.update({
        "status": status,
        "candidate_score": round(candidate, 2),
        "opportunity_score_base": round(base, 2),
        "opportunity_score": round(adjusted, 2),
        "temporal_score": round(tscore, 2),
        "temporal_state": temporal.get("state"),
        "temporal_flags": temporal.get("flags", []),
        "temporal_confluence": temporal.get("confluence_count", 0),
        "temporal_positive_signals": temporal.get("positive_signals", []),
        "temporal_negative_signals": temporal.get("negative_signals", []),
        "acceleration": temporal.get("acceleration", False),
        "engine": "v1.8.8",
    })
    return decision


__all__ = ["build_temporal", "apply_temporal_decision"]
