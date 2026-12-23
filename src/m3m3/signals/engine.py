"""Deterministic opportunity scoring extracted from the legacy GMGN adapter."""
from __future__ import annotations

from typing import Any


def _num(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def assess_opportunity(result: dict[str, Any]) -> dict[str, Any]:
    """Score a normalized observation without acquisition or execution side effects."""
    normalized = result.get("normalized") or {}
    market = normalized.get("market") or {}
    flow = normalized.get("flow") or {}
    wallets = normalized.get("wallets") or {}
    creator = normalized.get("creator") or {}
    security = normalized.get("security") or {}
    derived = result.get("derived") or {}
    risk_quality = result.get("risk_quality") or {}

    liquidity = _num(market.get("liquidity"))
    market_cap = _num(market.get("market_cap"))
    holders = _num(market.get("holder_count"))
    risk = _num(risk_quality.get("risk_score"))
    hard_reject = bool(risk_quality.get("hard_reject"))

    liquidity_ratio = _num(derived.get("liquidity_to_market_cap"))
    liquidity_change = _num(derived.get("liquidity_change"))
    volume_1m = _num(flow.get("volume_1m"))
    volume_5m = _num(flow.get("volume_5m"))
    volume_1h = _num(flow.get("volume_1h"))
    volume_24h = _num(flow.get("volume_24h"))
    swaps_1h = _num(flow.get("swaps_1h"))
    swaps_5m = _num(flow.get("swaps_5m"))
    buy_pressure_1m = derived.get("buy_pressure_1m")
    buy_pressure_5m = derived.get("buy_pressure_5m")
    buy_pressure_1h = derived.get("buy_pressure_1h")
    volume_mc_5m = _num(derived.get("volume_to_market_cap_5m"))

    smart = _num(wallets.get("smart_wallets"))
    fresh = _num(wallets.get("fresh_wallets"))
    bundler = _num(wallets.get("bundler_wallets"))
    sniper = _num(wallets.get("sniper_wallets"))
    whale = _num(wallets.get("whale_wallets"))
    smart_share = _num(derived.get("smart_wallet_share"))
    fresh_share = _num(derived.get("fresh_wallet_share"))
    bundler_share = _num(derived.get("bundler_wallet_share"))
    sniper_share = _num(derived.get("sniper_wallet_share"))
    whale_share = _num(derived.get("whale_wallet_share"))

    creator_history = bool(_num(creator.get("creator_created_count")) > 0)
    creator_zero = creator.get("creator_token_balance") == 0
    creator_status = str(creator.get("creator_token_status") or "")
    blackhole_percent = _num(security.get("lock_blackhole_percent"))
    blackhole_count = _num(security.get("lock_blackhole_count"))
    mint_renounced = security.get("renounced_mint")
    freeze_renounced = security.get("renounced_freeze_account")
    honeypot = security.get("honeypot")
    blacklist = security.get("blacklist")

    liquidity_score = 0.0
    if liquidity >= 10000:
        liquidity_score += 50
    elif liquidity >= 5000:
        liquidity_score += 42
    elif liquidity >= 1000:
        liquidity_score += 34
    elif liquidity >= 250:
        liquidity_score += 25
    elif liquidity >= 100:
        liquidity_score += 18
    elif liquidity > 0:
        liquidity_score += min(12, liquidity / 100 * 12)
    if liquidity_ratio >= 0.05:
        liquidity_score += 50
    elif liquidity_ratio >= 0.02:
        liquidity_score += 42
    elif liquidity_ratio >= 0.01:
        liquidity_score += 32
    elif liquidity_ratio >= 0.005:
        liquidity_score += 24
    elif liquidity_ratio >= 0.001:
        liquidity_score += 12
    if liquidity_change > 0.05:
        liquidity_score += 5
    elif liquidity_change < -0.50:
        liquidity_score -= 15
    liquidity_score = max(0.0, min(100.0, liquidity_score))

    flow_score = 0.0
    buy_pressure = buy_pressure_5m if buy_pressure_5m is not None else buy_pressure_1h
    if buy_pressure is not None:
        buy_pressure = _num(buy_pressure)
        flow_score += max(0.0, min(60.0, (buy_pressure - 0.40) / 0.20 * 60.0))
    if volume_mc_5m >= 0.20:
        flow_score += 30
    elif volume_mc_5m >= 0.10:
        flow_score += 22
    elif volume_mc_5m >= 0.05:
        flow_score += 15
    elif volume_5m > 0:
        flow_score += 6
    if swaps_5m >= 100:
        flow_score += 15
    elif swaps_5m >= 25:
        flow_score += 10
    elif swaps_5m >= 5:
        flow_score += 5
    flow_dead = volume_5m <= 0 and volume_1h <= 0 and swaps_1h <= 0
    flow_score = 0.0 if flow_dead else max(0.0, min(100.0, flow_score))

    momentum_score = 0.0
    if volume_5m > 0 and volume_24h > 0:
        activity_ratio = min(3.0, volume_5m / max(volume_24h, 1e-9) * 24.0 * 12.0)
        momentum_score += min(45.0, activity_ratio * 15.0)
    if buy_pressure_1m is not None:
        momentum_score += max(0.0, min(35.0, (_num(buy_pressure_1m) - 0.45) / 0.20 * 35.0))
    elif buy_pressure_5m is not None:
        momentum_score += max(0.0, min(25.0, (_num(buy_pressure_5m) - 0.45) / 0.20 * 25.0))
    if volume_1m > 0:
        momentum_score += 15
    momentum_score = max(0.0, min(100.0, momentum_score))

    wallet_score = 0.0
    if smart > 0:
        wallet_score += 35
    if whale > 0:
        wallet_score += 15
    if 0 < fresh_share < 0.50:
        wallet_score += 20
    elif fresh_share >= 0.80:
        wallet_score -= 30
    if bundler_share >= 0.20:
        wallet_score -= 25
    elif bundler_share > 0.05:
        wallet_score -= 10
    if sniper_share >= 0.30:
        wallet_score -= 20
    elif sniper_share > 0.05:
        wallet_score -= 5
    if holders >= 50:
        wallet_score += 30
    elif holders >= 20:
        wallet_score += 20
    elif holders >= 5:
        wallet_score += 10
    elif holders <= 1:
        wallet_score -= 35
    wallet_score = max(0.0, min(100.0, wallet_score))

    creator_score = 50.0
    if creator_zero:
        creator_score += 20
    if creator_history:
        creator_score -= 15
    if creator_status in ("creator_close", "creator_burn"):
        creator_score += 10
    if creator_status in ("creator_hold", "creator_open"):
        creator_score -= 20
    creator_score = max(0.0, min(100.0, creator_score))

    security_score = 50.0
    if honeypot is True or honeypot == 1:
        security_score = 0.0
    else:
        if blacklist is False or blacklist == 0:
            security_score += 15
        if mint_renounced is True:
            security_score += 15
        if freeze_renounced is True:
            security_score += 10
        if blackhole_percent >= 0.90 or blackhole_count > 0:
            security_score -= 10
    security_score = max(0.0, min(100.0, security_score))

    distribution_score = 0.0
    if holders >= 100:
        distribution_score = 100
    elif holders >= 50:
        distribution_score = 80
    elif holders >= 20:
        distribution_score = 60
    elif holders >= 5:
        distribution_score = 35
    elif holders > 1:
        distribution_score = 15

    opportunity_score = max(0.0, min(100.0,
        liquidity_score * 0.22 + flow_score * 0.20 + momentum_score * 0.18
        + wallet_score * 0.14 + creator_score * 0.08 + security_score * 0.10
        + distribution_score * 0.08
    ))

    positives: list[str] = []
    negatives: list[str] = []
    rejects: list[str] = []
    if liquidity_score >= 50: positives.append("adequate_liquidity")
    if flow_score >= 50: positives.append("healthy_flow")
    if momentum_score >= 50: positives.append("short_term_momentum")
    if smart > 0: positives.append("smart_wallet_presence")
    if creator_zero: positives.append("creator_balance_zero")
    if mint_renounced is True: positives.append("mint_renounced")
    if freeze_renounced is True: positives.append("freeze_renounced")
    if holders >= 20: positives.append("holder_distribution")
    if liquidity < 100: negatives.append("very_low_liquidity")
    elif liquidity < 1000: negatives.append("low_liquidity")
    if liquidity_ratio < 0.001 and market_cap > 0: negatives.append("extreme_liquidity_mismatch")
    if liquidity_change < -0.50: negatives.append("liquidity_collapse")
    if flow_dead: negatives.append("dead_flow")
    elif buy_pressure is not None and buy_pressure < 0.35: negatives.append("sell_pressure")
    if fresh_share >= 0.80: negatives.append("fresh_wallet_heavy")
    if bundler_share >= 0.20: negatives.append("bundler_heavy")
    if sniper_share >= 0.30: negatives.append("sniper_heavy")
    if creator_history: negatives.append("creator_has_history")
    if blackhole_percent >= 0.90 or blackhole_count > 0: negatives.append("blackhole")
    if holders <= 1: negatives.append("single_holder")
    if liquidity < 100: rejects.append("liquidity_below_100")
    if holders <= 1 and flow_dead: rejects.append("single_holder_dead_flow")
    if market_cap > 0 and liquidity_ratio < 0.001: rejects.append("liquidity_ratio_below_0.1pct")
    if honeypot is True or honeypot == 1: rejects.append("honeypot")
    if blacklist is True or blacklist == 1: rejects.append("blacklist")

    if hard_reject or rejects:
        status = "REJECT"
        hard_reject = True
    elif risk >= 65 or opportunity_score < 35:
        status = "REJECT"
    elif opportunity_score >= 70 and risk < 45:
        status = "STRONG_CANDIDATE"
    elif opportunity_score >= 50 and risk < 60:
        status = "CANDIDATE"
    else:
        status = "WATCH"

    if status == "REJECT":
        candidate_score = 0.0
        confidence = "HIGH"
    else:
        candidate_score = opportunity_score
        confidence = "HIGH" if candidate_score >= 75 else ("MEDIUM" if candidate_score >= 55 else "LOW")

    return {
        "status": status,
        "hard_reject": hard_reject,
        "candidate_score": round(candidate_score, 2),
        "opportunity_score": round(opportunity_score, 2),
        "confidence": confidence,
        "risk_score": round(risk, 2),
        "quality_score": round(_num(risk_quality.get("quality_score")), 2),
        "component_scores": {
            "liquidity": round(liquidity_score, 2), "flow": round(flow_score, 2),
            "momentum": round(momentum_score, 2), "wallet": round(wallet_score, 2),
            "creator": round(creator_score, 2), "security": round(security_score, 2),
            "distribution": round(distribution_score, 2),
        },
        "wallet_metrics": {
            "smart_count": int(smart), "fresh_count": int(fresh), "bundler_count": int(bundler),
            "sniper_count": int(sniper), "whale_count": int(whale),
            "smart_share": round(smart_share, 6), "fresh_share": round(fresh_share, 6),
            "bundler_share": round(bundler_share, 6), "sniper_share": round(sniper_share, 6),
            "whale_share": round(whale_share, 6),
        },
        "positive_factors": positives,
        "negative_factors": negatives,
        "reject_reasons": rejects,
        "engine": "v1.8.8",
    }


__all__ = ["assess_opportunity"]
