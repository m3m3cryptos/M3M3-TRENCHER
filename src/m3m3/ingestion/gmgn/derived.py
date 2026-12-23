"""Pure GMGN-derived metrics.

Derived metrics are intentionally separate from provider extraction and from
risk/scoring. The optional ``now`` argument keeps token-age calculations
replayable in tests and historical processing.
"""
from __future__ import annotations

import time
from typing import Any

from .extractors import to_float, to_int


def ratio(
    numerator: float | int | None,
    denominator: float | int | None,
) -> float | None:
    """Return numerator / denominator, or None when unavailable/invalid."""
    if numerator is None or denominator is None or denominator == 0:
        return None
    try:
        return numerator / denominator
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def buy_pressure(flow: dict[str, Any], window: str) -> float | None:
    """Return buy-volume share for a flow window."""
    buy = to_float(flow.get(f"buy_volume_{window}"))
    sell = to_float(flow.get(f"sell_volume_{window}"))
    if buy is None and sell is None:
        return None
    total = (buy or 0.0) + (sell or 0.0)
    if total <= 0:
        return None
    return buy / total


def _wallet_share(count: Any, holders: int | None) -> float | None:
    count_value = to_float(count)
    if holders is None or holders <= 0 or count_value is None:
        return None
    return count_value / max(1, holders)


def build_derived(
    normalized: dict[str, Any],
    *,
    now: float | None = None,
) -> dict[str, Any]:
    """Build the legacy adapter's derived metrics without provider access."""
    market = normalized.get("market") or {}
    flow = normalized.get("flow") or {}
    pool = normalized.get("pool") or {}
    creator = normalized.get("creator") or {}
    wallets = normalized.get("wallets") or {}
    launchpad = normalized.get("launchpad") or {}
    security = normalized.get("security") or {}
    identity = normalized.get("identity") or {}

    current_time = time.time() if now is None else float(now)
    creation_ts = to_float(identity.get("creation_timestamp"))
    age_seconds = max(0.0, current_time - creation_ts) if creation_ts else None

    mc = to_float(market.get("market_cap"))
    liq = to_float(market.get("liquidity"))
    initial_liq = to_float(pool.get("initial_liquidity"))
    holders = to_int(market.get("holder_count"))

    derived: dict[str, Any] = {
        "token_age_seconds": age_seconds,
        "liquidity_to_market_cap": ratio(liq, mc),
        "market_cap_to_liquidity": ratio(mc, liq),
        "holders_per_1k_market_cap": ratio(holders, ratio(mc, 1000.0)),
        "liquidity_to_initial": ratio(liq, initial_liq),
        "liquidity_change": (
            (liq / initial_liq) - 1.0
            if liq is not None and initial_liq not in (None, 0)
            else None
        ),
        "buy_pressure_1m": buy_pressure(flow, "1m"),
        "buy_pressure_5m": buy_pressure(flow, "5m"),
        "buy_pressure_1h": buy_pressure(flow, "1h"),
        "buy_pressure_6h": buy_pressure(flow, "6h"),
        "buy_pressure_24h": buy_pressure(flow, "24h"),
    }

    for window in ("1m", "5m", "1h", "6h", "24h"):
        derived[f"volume_to_market_cap_{window}"] = ratio(
            flow.get(f"volume_{window}"), mc
        )
        buy = to_float(flow.get(f"buy_volume_{window}")) or 0.0
        sell = to_float(flow.get(f"sell_volume_{window}")) or 0.0
        derived[f"net_buy_to_market_cap_{window}"] = ratio(buy - sell, mc)

    derived.update(
        {
            "smart_wallet_share": _wallet_share(wallets.get("smart_wallets"), holders),
            "fresh_wallet_share": _wallet_share(wallets.get("fresh_wallets"), holders),
            "bundler_wallet_share": _wallet_share(wallets.get("bundler_wallets"), holders),
            "sniper_wallet_share": _wallet_share(wallets.get("sniper_wallets"), holders),
            "creator_history": (creator.get("creator_created_count") or 0) > 0,
            "creator_balance_zero": creator.get("creator_token_balance") == 0,
            "launchpad_progress_percent": (
                to_float(launchpad.get("launchpad_progress")) * 100.0
                if launchpad.get("launchpad_progress") is not None
                else None
            ),
            "total_tax": sum(
                x
                for x in (
                    to_float(security.get("buy_tax")),
                    to_float(security.get("sell_tax")),
                )
                if x is not None
            ),
            "can_sell": security.get("can_sell"),
            "cannot_sell": security.get("can_not_sell"),
        }
    )

    can_sell = security.get("can_sell")
    cannot_sell = security.get("can_not_sell")
    if can_sell == 1 and cannot_sell != 1:
        derived["sellability"] = "YES"
    elif cannot_sell == 1 and can_sell != 1:
        derived["sellability"] = "NO"
    else:
        derived["sellability"] = "UNKNOWN"

    return derived


__all__ = ["buy_pressure", "build_derived", "ratio"]
