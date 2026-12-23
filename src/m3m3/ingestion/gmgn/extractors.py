"""Pure GMGN field extractors.

These functions preserve provider evidence without scoring, persistence or
trading decisions. They are the migration seam for the legacy adapter.
"""
from __future__ import annotations

from typing import Any


def first_value(*values: Any) -> Any:
    for value in values:
        if value is not None:
            return value
    return None


def safe_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def safe_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def to_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def extract_market(info: dict[str, Any]) -> dict[str, Any]:
    price = safe_dict(info.get("price"))
    circulating = to_float(info.get("circulating_supply"))
    total = to_float(info.get("total_supply"))
    current_price = to_float(price.get("price"))
    direct = to_float(first_value(info.get("market_cap"), info.get("mc")))
    if direct is not None:
        market_cap, source = direct, "gmgn_direct"
    elif current_price is not None and circulating is not None:
        market_cap, source = current_price * circulating, "price_circulating_supply"
    elif current_price is not None and total is not None:
        market_cap, source = current_price * total, "price_total_supply"
    else:
        market_cap, source = None, None
    liquidity = to_float(info.get("liquidity"))
    return {
        "price": current_price,
        "market_cap": market_cap,
        "market_cap_source": source,
        "circulating_supply": circulating,
        "total_supply": total,
        "max_supply": to_float(info.get("max_supply")),
        "liquidity": liquidity,
        "liquidity_source": "gmgn_token_liquidity" if liquidity is not None else None,
        "holder_count": to_int(info.get("holder_count")),
        "ath_price": to_float(info.get("ath_price")),
        "locked_ratio": to_float(info.get("locked_ratio")),
    }


def extract_flow(info: dict[str, Any]) -> dict[str, Any]:
    price = safe_dict(info.get("price"))
    result: dict[str, Any] = {}
    for window in ("1m", "5m", "1h", "6h", "24h"):
        result[f"price_{window}"] = to_float(price.get(f"price_{window}"))
        result[f"buys_{window}"] = to_int(price.get(f"buys_{window}"))
        result[f"sells_{window}"] = to_int(price.get(f"sells_{window}"))
        result[f"volume_{window}"] = to_float(price.get(f"volume_{window}"))
        result[f"buy_volume_{window}"] = to_float(price.get(f"buy_volume_{window}"))
        result[f"sell_volume_{window}"] = to_float(price.get(f"sell_volume_{window}"))
        result[f"swaps_{window}"] = to_int(price.get(f"swaps_{window}"))
    result["hot_level"] = to_int(price.get("hot_level"))
    return result


def extract_creator(info: dict[str, Any]) -> dict[str, Any]:
    dev = safe_dict(info.get("dev"))
    stat = safe_dict(info.get("stat"))
    ath = safe_dict(dev.get("ath_token_info"))
    return {
        "creator_address": dev.get("creator_address"),
        "creator_token_balance": to_float(dev.get("creator_token_balance")),
        "creator_token_status": dev.get("creator_token_status"),
        "top_10_holder_rate": to_float(dev.get("top_10_holder_rate")),
        "creator_open_count": to_int(dev.get("creator_open_count")),
        "creator_created_count": to_int(stat.get("creator_created_count")),
        "twitter_create_token_count": to_int(dev.get("twitter_create_token_count")),
        "twitter_del_post_token_count": to_int(dev.get("twitter_del_post_token_count")),
        "twitter_name_change_history": dev.get("twitter_name_change_history"),
        "fund_from": dev.get("fund_from"),
        "fund_from_ts": dev.get("fund_from_ts"),
        "offchain": dev.get("offchain"),
        "dexscr_ad": dev.get("dexscr_ad"),
        "dexscr_update_link": dev.get("dexscr_update_link"),
        "dexscr_boost_fee": to_float(dev.get("dexscr_boost_fee")),
        "dexscr_trending_bar": dev.get("dexscr_trending_bar"),
        "cto_flag": dev.get("cto_flag"),
        "creator_ath_token": ath.get("ath_token"),
        "creator_ath_mc": to_float(ath.get("ath_mc")),
        "creator_ath_symbol": ath.get("symbol"),
        "creator_ath_name": ath.get("name"),
        "creator_ath_creation_timestamp": ath.get("creation_timestamp"),
    }


def extract_wallets(info: dict[str, Any]) -> dict[str, Any]:
    wallet = safe_dict(info.get("wallet_tags_stat"))
    stat = safe_dict(info.get("stat"))
    result: dict[str, Any] = {}
    for key in ("smart_wallets", "fresh_wallets", "renowned_wallets", "creator_wallets",
                "sniper_wallets", "rat_trader_wallets", "whale_wallets", "top_wallets",
                "bundler_wallets"):
        result[key] = to_int(wallet.get(key))
    for key in ("top_rat_trader_percentage", "top_bundler_trader_percentage",
                "top_entrapment_trader_percentage", "top_bot_degen_percentage",
                "bot_degen_rate", "fresh_wallet_rate", "private_vault_hold_rate",
                "top_10_holder_rate", "dev_team_hold_rate", "creator_hold_rate",
                "creator_token_balance", "top70_sniper_hold_rate"):
        result[key] = to_float(stat.get(key))
    for key in ("bot_degen_count", "signal_count", "degen_call_count"):
        result[key] = to_int(stat.get(key))
    return result


def extract_identity(info: dict[str, Any], chain: str, address: str) -> dict[str, Any]:
    return {
        "chain": chain,
        "address": first_value(info.get("address"), address),
        "symbol": info.get("symbol"),
        "name": info.get("name"),
        "decimals": to_int(info.get("decimals")),
        "logo": info.get("logo"),
        "banner": info.get("banner"),
        "biggest_pool_address": info.get("biggest_pool_address"),
        "creation_timestamp": info.get("creation_timestamp"),
        "standard": info.get("standard"),
        "og": info.get("og"),
        "image_dup_count": to_int(info.get("image_dup_count")),
        "visiting_count": to_int(info.get("visiting_count")),
        "trade_fee": to_float(info.get("trade_fee")),
        "total_fee": to_float(info.get("total_fee")),
    }


def extract_pool(info: dict[str, Any]) -> dict[str, Any]:
    pool = safe_dict(info.get("pool"))
    liquidity = to_float(pool.get("liquidity"))
    return {
        "pool_address": pool.get("pool_address"), "quote_address": pool.get("quote_address"),
        "quote_symbol": pool.get("quote_symbol"), "liquidity": liquidity,
        "liquidity_source": "gmgn_pool_liquidity" if liquidity is not None else None,
        "initial_liquidity": to_float(pool.get("initial_liquidity")),
        "base_reserve": to_float(pool.get("base_reserve")),
        "quote_reserve": to_float(pool.get("quote_reserve")),
        "initial_base_reserve": to_float(pool.get("initial_base_reserve")),
        "initial_quote_reserve": to_float(pool.get("initial_quote_reserve")),
        "base_reserve_value": to_float(pool.get("base_reserve_value")),
        "quote_reserve_value": to_float(pool.get("quote_reserve_value")),
        "quote_vault_address": pool.get("quote_vault_address"),
        "base_vault_address": pool.get("base_vault_address"),
        "creator": pool.get("creator"), "exchange": pool.get("exchange"),
        "token0_address": pool.get("token0_address"), "token1_address": pool.get("token1_address"),
        "base_address": pool.get("base_address"), "fee_ratio": to_float(pool.get("fee_ratio")),
        "creation_timestamp": pool.get("creation_timestamp"),
    }


def extract_launchpad(info: dict[str, Any]) -> dict[str, Any]:
    return {k: info.get(k) for k in ("launchpad", "launchpad_status", "launchpad_platform",
                                     "migrated_pool", "migrated_timestamp", "migration_market_cap_quote",
                                     "open_timestamp")} | {
        "launchpad_progress": to_float(info.get("launchpad_progress")),
        "migration_market_cap": to_float(info.get("migration_market_cap")),
    }


def extract_social(info: dict[str, Any]) -> dict[str, Any]:
    link = safe_dict(info.get("link"))
    keys = ("twitter_username", "website", "telegram", "discord", "instagram", "tiktok",
            "youtube", "github", "reddit", "medium", "facebook", "linkedin", "bitbucket",
            "description", "gmgn_url", "geckoterminal_url")
    result = {key: link.get(key) for key in keys}
    result["verify_status"] = to_int(link.get("verify_status"))
    result["gmgn_url"] = link.get("gmgn")
    result["geckoterminal_url"] = link.get("geckoterminal")
    return result


def extract_security(security: dict[str, Any]) -> dict[str, Any]:
    lock_summary = safe_dict(security.get("lock_summary"))
    details = safe_list(lock_summary.get("lock_detail"))
    blackhole_count = 0
    blackhole_percent = 0.0
    for item in details:
        row = safe_dict(item)
        if row.get("is_blackhole") is True:
            blackhole_count += 1
        percent = to_float(row.get("percent"))
        if percent is not None:
            blackhole_percent += percent
    result: dict[str, Any] = {}
    for key in ("is_show_alert", "burn_status", "is_open_source", "open_source", "is_blacklist",
                "blacklist", "is_honeypot", "honeypot", "is_renounced", "renounced",
                "renounced_freeze_account", "renounced_mint", "flags", "hide_risk"):
        result[key] = security.get(key)
    for key in ("top_10_holder_rate", "burn_ratio", "dev_token_burn_amount", "dev_token_burn_ratio",
                "buy_tax", "sell_tax", "average_tax", "high_tax"):
        result[key] = to_float(security.get(key))
    for key in ("can_sell", "can_not_sell"):
        result[key] = to_int(security.get(key))
    result.update({
        "lock_is_locked": lock_summary.get("is_locked"),
        "lock_percent": to_float(lock_summary.get("lock_percent")),
        "left_lock_percent": to_float(lock_summary.get("left_lock_percent")),
        "lock_detail": details,
        "lock_blackhole_count": blackhole_count,
        "lock_blackhole_percent": blackhole_percent,
    })
    return result


def extract_fees(info: dict[str, Any]) -> dict[str, Any]:
    fee = safe_dict(info.get("fee_distribution"))
    platform = safe_dict(fee.get("platform_data"))
    fee_list = safe_list(platform.get("list"))
    bonus = safe_list(platform.get("bonus_category"))
    creators = sum(1 for item in fee_list if safe_dict(item).get("is_creator") is True)
    return {
        "fee_launchpad": fee.get("launchpad"), "fee_authority": platform.get("fee_authority"),
        "fee_is_locked": platform.get("is_locked"), "fee_show": platform.get("show"),
        "fee_is_charity": platform.get("is_charity"), "fee_bonus_category": bonus,
        "fee_list": fee_list, "creator_reward_detected": "creator_reward" in bonus,
        "creator_fee_entries": creators,
    }


def extract_all(info: dict[str, Any], security: dict[str, Any], chain: str, address: str) -> dict[str, Any]:
    return {
        "identity": extract_identity(info, chain, address),
        "market": extract_market(info), "flow": extract_flow(info), "pool": extract_pool(info),
        "creator": extract_creator(info), "wallets": extract_wallets(info),
        "launchpad": extract_launchpad(info), "social": extract_social(info),
        "security": extract_security(security), "fees": extract_fees(info),
    }
