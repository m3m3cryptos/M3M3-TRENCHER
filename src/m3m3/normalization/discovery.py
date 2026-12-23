"""GMGN discovery normalization bridge for the legacy SQLite schema."""
from __future__ import annotations

from typing import Any

from .contracts import normalize_observation


def _num(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def normalize_discovery_token(payload: dict[str, Any], chain: str) -> dict[str, Any]:
    """Return the canonical flat snapshot fields needed by current SQLite.

    The canonical TokenSnapshot is built first. The flat dictionary exists only
    as a persistence compatibility boundary until the storage schema is fully
    domain-native.
    """
    snapshot = normalize_observation(payload, chain=chain, source="gmgn_discovery")
    market, flow = snapshot.market, snapshot.flow
    wallets, creator = snapshot.wallets, snapshot.creator
    derived = snapshot.derived

    buy24 = _num(flow.get("buy_volume_24h"))
    sell24 = _num(flow.get("sell_volume_24h"))

    record: dict[str, Any] = {
        "chain": snapshot.identity.chain,
        "address": snapshot.identity.address,
        "symbol": snapshot.identity.symbol,
        "name": snapshot.identity.name,
        "creator": payload.get("creator") or creator.get("creator_address"),
        "launchpad": payload.get("launchpad"),
        "launchpad_platform": payload.get("launchpad_platform"),
        "created_timestamp": _int(payload.get("created_timestamp")),
        "snapshot_source": "gmgn_discovery",
        "market_cap": _num(market.get("market_cap")),
        "liquidity": _num(market.get("liquidity")),
        "price": _num(market.get("price")),
        "volume_24h": _num(flow.get("volume_24h")),
        "volume_1h": _num(flow.get("volume_1h")),
        "buys_24h": _int(flow.get("buys_24h")),
        "sells_24h": _int(flow.get("sells_24h")),
        "swaps_24h": _int(flow.get("swaps_24h")),
        "net_buy_24h": buy24 - sell24 if buy24 is not None and sell24 is not None else None,
        "progress": _num(payload.get("progress")),
        "holder_count": _int(market.get("holder_count")),
        "top_10_holder_rate": _num(wallets.get("top_10_holder_rate") if wallets.get("top_10_holder_rate") is not None else payload.get("top_10_holder_rate")),
        "top70_sniper_hold_rate": _num(wallets.get("top70_sniper_hold_rate") if wallets.get("top70_sniper_hold_rate") is not None else payload.get("top70_sniper_hold_rate")),
        "smart_degen_count": _int(wallets.get("smart_wallets") if wallets.get("smart_wallets") is not None else payload.get("smart_degen_count")),
        "renowned_count": _int(wallets.get("renowned_wallets") if wallets.get("renowned_wallets") is not None else payload.get("renowned_count")),
        "sniper_count": _int(wallets.get("sniper_wallets") if wallets.get("sniper_wallets") is not None else payload.get("sniper_count")),
        "bot_degen_rate": _num(payload.get("bot_degen_rate")),
        "fresh_wallet_rate": _num(payload.get("fresh_wallet_rate")),
        "rug_ratio": _num(derived.get("rug_ratio") if derived.get("rug_ratio") is not None else payload.get("rug_ratio")),
        "bundler_rate": _num(payload.get("bundler_trader_amount_rate") if payload.get("bundler_trader_amount_rate") is not None else payload.get("bundler_rate")),
        "insider_rate": _num(payload.get("suspected_insider_hold_rate") if payload.get("suspected_insider_hold_rate") is not None else payload.get("insider_rate")),
        "entrapment_ratio": _num(payload.get("entrapment_ratio")),
        "creator_balance_rate": _num(payload.get("creator_balance_rate") if payload.get("creator_balance_rate") is not None else payload.get("creator_hold_rate")),
        "creator_created_count": _int(creator.get("creator_created_count")),
        "creator_created_open_count": _int(creator.get("creator_created_open_count")),
        "creator_created_open_ratio": _num(creator.get("creator_created_open_ratio")),
        "is_honeypot": _int(payload.get("is_honeypot")),
        "is_wash_trading": _int(payload.get("is_wash_trading")),
        "owner_renounced": _int(payload.get("owner_renounced")),
        "open_source": _int(payload.get("open_source")),
        "x_followers": _int(payload.get("x_followers") if payload.get("x_followers") is not None else payload.get("x_user_follower")),
        "twitter_rename_count": _int(payload.get("twitter_rename_count")),
        "twitter_create_token_count": _int(payload.get("twitter_create_token_count")),
        "telegram_call_count": _int(payload.get("tg_call_count") if payload.get("tg_call_count") is not None else payload.get("telegram_call_count")),
        "visiting_count": _int(payload.get("visiting_count")),
        "liquidity_to_mc": _num(derived.get("liquidity_to_market_cap")),
        "buy_ratio": _num(derived.get("buy_ratio")),
        "average_swap_usd": _num(derived.get("average_swap_usd")),
        "gmgn_category": payload.get("_gmgn_category"),
    }

    for key in (
        "volume_1m", "volume_5m", "volume_6h",
        "buy_volume_1m", "buy_volume_5m", "buy_volume_1h", "buy_volume_6h", "buy_volume_24h",
        "sell_volume_1m", "sell_volume_5m", "sell_volume_1h", "sell_volume_6h", "sell_volume_24h",
        "buys_1m", "buys_5m", "buys_1h", "sells_1m", "sells_5m", "sells_1h", "swaps_1m", "swaps_5m", "swaps_6h",
    ):
        if key in flow:
            record[key] = flow[key]
    for key in (
        "smart_wallets", "fresh_wallets", "sniper_wallets", "bundler_wallets",
        "rat_trader_wallets", "renowned_wallets", "whale_wallets", "top_wallets", "transfer_in_wallets",
    ):
        if key in wallets:
            record[key] = wallets[key]
    return record


__all__ = ["normalize_discovery_token"]
