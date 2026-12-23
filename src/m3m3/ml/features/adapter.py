"""Stable conversion from canonical adapter observations to ML features."""
from __future__ import annotations
from typing import Any


def _g(d: Any, *keys: str, default=None):
    for key in keys:
        if isinstance(d, dict) and key in d and d[key] is not None:
            return d[key]
    return default


def adapter_to_features(obj: dict[str, Any]) -> dict[str, Any]:
    n = obj.get("normalized", {})
    ident, market, flow = n.get("identity", {}), n.get("market", {}), n.get("flow", {})
    creator, wallets, launch, security = n.get("creator", {}), n.get("wallets", {}), n.get("launchpad", {}), n.get("security", {})
    d, temporal = obj.get("derived", {}), obj.get("temporal", {})
    prev = bool(temporal.get("previous_snapshot"))
    def pct(x): return float(x) * 100.0 if x is not None else None
    mc_delta = _g(temporal, "market_cap_delta")
    liq_delta = _g(temporal, "liquidity_delta")
    vol_delta = _g(temporal, "volume_24h_delta")
    raw_info = obj.get("raw", {}).get("info", {}) if isinstance(obj.get("raw"), dict) else {}
    return {
        "average_swap_usd": float(_g(flow,"volume_24h",default=0) or 0) / max(float(_g(flow,"swaps_24h",default=0) or 0),1),
        "bot_degen_rate": _g(wallets,"bot_degen_rate"), "bundler_rate": _g(wallets,"top_bundler_trader_percentage"),
        "buy_pressure": _g(d,"buy_pressure_24h"), "buy_ratio": float(_g(flow,"buy_volume_24h",default=0) or 0) / max(float(_g(flow,"volume_24h",default=0) or 0),1e-12),
        "buys_24h": _g(flow,"buys_24h"), "creator_balance_rate": _g(wallets,"creator_hold_rate",default=_g(creator,"creator_balance_rate")),
        "creator_created_count": _g(creator,"creator_created_count"), "creator_created_open_count": _g(creator,"creator_open_count"),
        "creator_created_open_ratio": float(_g(creator,"creator_open_count",default=0) or 0) / max(float(_g(creator,"creator_created_count",default=0) or 0),1) if _g(creator,"creator_created_count") is not None else None,
        "entrapment_ratio": _g(wallets,"top_entrapment_trader_percentage"), "fresh_wallet_rate": _g(wallets,"fresh_wallet_rate"), "holder_count": _g(market,"holder_count"),
        "insider_rate": None, "is_honeypot": _g(security,"is_honeypot"), "is_wash_trading": None, "liquidity": _g(market,"liquidity"),
        "liquidity_change_pct": pct(liq_delta) if prev else None, "liquidity_to_mc": _g(d,"liquidity_to_market_cap"), "market_cap": _g(market,"market_cap"),
        "mc_change_pct": pct(mc_delta) if prev else None, "mc_multiple": 1.0 + float(mc_delta) if prev and mc_delta is not None else None,
        "net_buy_24h": float(_g(flow,"buy_volume_24h",default=0) or 0) - float(_g(flow,"sell_volume_24h",default=0) or 0), "open_source": _g(security,"open_source"),
        "owner_renounced": _g(security,"renounced_mint"), "price": _g(market,"price"), "progress": _g(launch,"launchpad_progress"),
        "renowned_count": _g(wallets,"renowned_wallets"), "rug_ratio": None, "sell_pressure": 1.0-float(_g(d,"buy_pressure_24h")) if _g(d,"buy_pressure_24h") is not None else None,
        "sells_24h": _g(flow,"sells_24h"), "smart_degen_count": _g(wallets,"smart_wallets"), "sniper_count": _g(wallets,"sniper_wallets"), "swaps_24h": _g(flow,"swaps_24h"),
        "telegram_call_count": _g(wallets,"degen_call_count"), "top70_sniper_hold_rate": _g(wallets,"top70_sniper_hold_rate"), "top_10_holder_rate": _g(creator,"top_10_holder_rate",default=_g(market,"top_10_holder_rate")),
        "twitter_create_token_count": _g(creator,"twitter_create_token_count"), "twitter_rename_count": len(_g(creator,"twitter_name_change_history",default=[]) or []), "visiting_count": _g(ident,"visiting_count"),
        "volume_1h": _g(flow,"volume_1h"), "volume_24h": _g(flow,"volume_24h"), "volume_change_pct": pct(vol_delta) if prev else None, "x_followers": _g(raw_info,"x_followers"),
    }
