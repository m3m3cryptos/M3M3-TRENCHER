"""Deterministic risk and data-quality assessment engine."""
from __future__ import annotations

from typing import Any

from .contracts import RiskAssessment


def _num(value: Any, default: Any = 0.0) -> Any:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _first(*values: Any) -> Any:
    for value in values:
        if value is not None:
            return value
    return None


def _flag(flags: list[dict[str, Any]], name: str, severity: str, reason: str) -> None:
    flags.append({"name": name, "severity": severity, "reason": reason})


def assess(normalized: dict[str, Any], derived: dict[str, Any]) -> RiskAssessment:
    """Assess normalized observations without network or persistence access."""
    market = normalized.get("market") or {}
    flow = normalized.get("flow") or {}
    creator = normalized.get("creator") or {}
    wallets = normalized.get("wallets") or {}
    security = normalized.get("security") or {}

    flags: list[dict[str, Any]] = []
    unknown: list[str] = []
    mc = _num(market.get("market_cap"), None) if market.get("market_cap") is not None else None
    liq = _num(market.get("liquidity"), None) if market.get("liquidity") is not None else None
    holders = int(float(market["holder_count"])) if market.get("holder_count") is not None else None
    vol1h = _num(flow.get("volume_1h"), None) if flow.get("volume_1h") is not None else None
    swaps1h = int(float(flow["swaps_1h"])) if flow.get("swaps_1h") is not None else None
    top10 = _first(wallets.get("top_10_holder_rate"), creator.get("top_10_holder_rate"), security.get("top_10_holder_rate"))
    top70_sniper = wallets.get("top70_sniper_hold_rate")
    fresh_rate = wallets.get("fresh_wallet_rate")
    bundler_rate = wallets.get("top_bundler_trader_percentage")
    entrapment_rate = wallets.get("top_entrapment_trader_percentage")
    total_tax = _num(security.get("buy_tax")) + _num(security.get("sell_tax"))

    checks = {
        "liquidity": liq, "market_cap": mc, "holders": holders, "volume_1h": vol1h,
        "security_honeypot": security.get("honeypot"), "security_blacklist": security.get("blacklist"),
        "renounced_mint": security.get("renounced_mint"), "renounced_freeze_account": security.get("renounced_freeze_account"),
    }
    unknown.extend(name for name, value in checks.items() if value is None)

    if security.get("honeypot") in (1, True): _flag(flags, "honeypot", "CRITICAL", "GMGN reports honeypot")
    if security.get("blacklist") in (1, True): _flag(flags, "blacklist", "CRITICAL", "GMGN reports blacklist")
    if security.get("can_not_sell") == 1: _flag(flags, "cannot_sell", "CRITICAL", "GMGN reports cannot_sell")
    if security.get("is_show_alert") is True: _flag(flags, "gmgn_alert", "SEVERE", "GMGN security alert is active")
    if total_tax >= 10: _flag(flags, "high_tax", "CRITICAL", f"Combined buy+sell tax >= 10 ({total_tax:g})")
    elif total_tax >= 5: _flag(flags, "elevated_tax", "SEVERE", f"Combined buy+sell tax >= 5 ({total_tax:g})")

    if liq is not None:
        if liq < 100: _flag(flags, "very_low_liquidity", "SEVERE", f"Liquidity < $100 ({liq:g})")
        elif liq < 1000: _flag(flags, "low_liquidity", "SEVERE", f"Liquidity < $1,000 ({liq:g})")
        elif liq < 3000: _flag(flags, "thin_liquidity", "WARNING", f"Liquidity < $3,000 ({liq:g})")
    if mc is not None and liq is not None and mc > 0:
        lmc = liq / mc
        if lmc < 0.01: _flag(flags, "extreme_liquidity_mismatch", "SEVERE", f"Liquidity/MC < 1% ({lmc:.4%})")
        elif lmc < 0.05: _flag(flags, "low_liquidity_ratio", "WARNING", f"Liquidity/MC < 5% ({lmc:.4%})")

    if vol1h is not None and swaps1h is not None:
        if vol1h <= 0 and swaps1h <= 0: _flag(flags, "dead_flow_1h", "SEVERE", "No 1h volume and no swaps")
        elif swaps1h <= 2: _flag(flags, "very_low_flow_1h", "WARNING", f"Only {swaps1h} swaps in 1h")
    if holders is not None:
        if holders <= 1: _flag(flags, "single_holder", "SEVERE", f"Only {holders} holder")
        elif holders < 10: _flag(flags, "very_low_holder_count", "WARNING", f"Only {holders} holders")

    if fresh_rate is not None and _num(fresh_rate) >= 0.8: _flag(flags, "fresh_wallet_heavy", "WARNING", f"Fresh wallet rate >= 80% ({_num(fresh_rate):.1%})")
    if bundler_rate is not None and _num(bundler_rate) >= 0.2: _flag(flags, "bundler_activity", "SEVERE", f"Top bundler trader percentage >= 20% ({_num(bundler_rate):.1%})")
    if entrapment_rate is not None and _num(entrapment_rate) >= 0.2: _flag(flags, "entrapment_activity", "SEVERE", f"Top entrapment trader percentage >= 20% ({_num(entrapment_rate):.1%})")
    if top10 is not None and _num(top10) >= 0.5: _flag(flags, "high_top10_concentration", "SEVERE", f"Top 10 holder rate >= 50% ({_num(top10):.1%})")
    if top70_sniper is not None and _num(top70_sniper) >= 0.5: _flag(flags, "high_sniper_share", "SEVERE", f"Top 70 sniper hold rate >= 50% ({_num(top70_sniper):.1%})")

    created = creator.get("creator_created_count")
    creator_balance = creator.get("creator_token_balance")
    if created is not None and int(float(created)) > 0: _flag(flags, "creator_has_history", "INFO", f"Creator has created {int(float(created))} token(s)")
    if creator_balance is not None and _num(creator_balance) == 0: _flag(flags, "creator_balance_zero", "INFO", "Creator token balance is zero")
    if security.get("renounced_mint") in (False, 0): _flag(flags, "mint_not_renounced", "SEVERE", "Mint authority is not renounced")
    if security.get("renounced_freeze_account") in (False, 0): _flag(flags, "freeze_not_renounced", "SEVERE", "Freeze authority is not renounced")
    if _num(security.get("lock_blackhole_count")) > 0: _flag(flags, "blackhole", "INFO", f"Blackhole entries: {security.get('lock_blackhole_count')}")

    severe = [f for f in flags if f["severity"] == "SEVERE"]
    critical = [f for f in flags if f["severity"] == "CRITICAL"]
    warning = [f for f in flags if f["severity"] == "WARNING"]
    rejects = [f["name"] for f in critical]
    if liq is not None and liq < 100: rejects.append("liquidity_below_100")
    if holders is not None and holders <= 1 and vol1h is not None and vol1h <= 0: rejects.append("single_holder_dead_flow")
    lmc = liq / mc if mc and liq is not None and mc > 0 else None
    if lmc is not None and lmc < 0.001: rejects.append("liquidity_ratio_below_0.1pct")
    rejects = list(dict.fromkeys(rejects))
    hard_reject = bool(rejects)

    risk_score = sum({"CRITICAL": 35, "SEVERE": 15, "WARNING": 5, "INFO": 0}.get(f["severity"], 0) for f in flags)
    if len(severe) >= 3: risk_score += 10
    risk_score = min(100.0, risk_score)

    quality_score = 100.0
    if liq is None: quality_score -= 25
    elif liq < 100: quality_score -= 60
    elif liq < 1000: quality_score -= 40
    elif liq < 3000: quality_score -= 20
    elif liq < 10000: quality_score -= 5
    if holders is None: quality_score -= 10
    elif holders <= 1: quality_score -= 30
    elif holders < 10: quality_score -= 20
    elif holders < 50: quality_score -= 5
    if vol1h is None: quality_score -= 10
    elif vol1h <= 0: quality_score -= 30
    elif swaps1h is not None and swaps1h < 5: quality_score -= 10
    if lmc is None: quality_score -= 10
    elif lmc < 0.01: quality_score -= 30
    elif lmc < 0.05: quality_score -= 15
    elif lmc < 0.10: quality_score -= 5
    if derived.get("buy_pressure_1h") is None: quality_score -= 5
    smart = wallets.get("smart_wallets")
    if smart is not None and int(float(smart)) > 0: quality_score += min(10.0, int(float(smart)) * 2.0)
    quality_score = max(0.0, min(100.0, quality_score))

    risk_level = "CRITICAL" if hard_reject or risk_score >= 70 else "HIGH" if risk_score >= 40 else "MEDIUM" if risk_score >= 20 else "LOW"
    return RiskAssessment(
        status="REJECT" if hard_reject else "WATCH",
        hard_reject=hard_reject,
        risk_score=round(risk_score, 2), quality_score=round(quality_score, 2), reject_reasons=tuple(rejects),
        components={"flag_count": float(len(flags))},
        metadata={
            "risk_level": risk_level, "flag_count": len(flags), "unknown_count": len(unknown),
            "unknown_flags": tuple(unknown), "true_flags": tuple(f["name"] for f in flags),
            "critical_flags": tuple(f["name"] for f in critical), "severe_flags": tuple(f["name"] for f in severe),
            "warning_flags": tuple(f["name"] for f in warning), "info_flags": tuple(f["name"] for f in flags if f["severity"] == "INFO"),
            "flags": tuple(tuple(sorted(f.items())) for f in flags), "engine_version": "1.4",
        },
    )


__all__ = ["assess"]
