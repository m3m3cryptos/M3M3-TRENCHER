"""Pure Top-100 holder/chip analytics extracted from the manual analyzer.

The layer computes observed holder features only. It does not score tokens,
persist data, or infer individual wallet events that are not present in source.
"""
from __future__ import annotations

import re
from typing import Any


def _num(value: Any) -> float | None:
    try:
        if value is None or isinstance(value, bool):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _get(data: Any, *keys: str, default: Any = None) -> Any:
    if not isinstance(data, dict):
        return default
    for key in keys:
        if key in data and data[key] is not None:
            return data[key]
    return default


def _rows(raw: Any) -> list[dict[str, Any]]:
    data = raw
    if isinstance(data, dict):
        for key in ("holders", "list", "items", "rows"):
            value = data.get(key)
            if isinstance(value, list):
                data = value
                break
            if isinstance(value, dict):
                for subkey in ("holders", "list", "items", "rows"):
                    sub = value.get(subkey)
                    if isinstance(sub, list):
                        data = sub
                        break
                if isinstance(data, list):
                    break
        if isinstance(data, dict):
            nested = data.get("data")
            if isinstance(nested, list):
                data = nested
    return [item for item in data if isinstance(item, dict)] if isinstance(data, list) else []


def _tags(holder: dict[str, Any]) -> set[str]:
    values: list[Any] = []
    for key in ("tags", "tag", "wallet_tags", "labels", "maker_token_tags", "maker_tags"):
        raw = holder.get(key, [])
        if isinstance(raw, dict):
            raw = list(raw.keys())
        if isinstance(raw, str):
            raw = re.split(r"[,|\\s]+", raw)
        if isinstance(raw, list):
            values.extend(raw)
    return {
        str(value).strip().lower().replace("-", "_").replace(" ", "_")
        for value in values if str(value).strip()
    }


def _pct(holder: dict[str, Any]) -> float | None:
    value = _num(_get(holder, "amount_percentage", "amount_percent", "percentage", "share", "hold_rate", "holding_percentage"))
    if value is None:
        return None
    return value * 100 if abs(value) <= 1 else value


def _duration_days(holder: dict[str, Any], snapshot_epoch: float | None) -> float | None:
    value = _num(_get(holder, "holding_days", "hold_days", "holding_duration_days", "avg_holding_days", "holding_age_days"))
    if value is not None:
        return value
    value = _num(_get(holder, "holding_seconds", "hold_seconds", "holding_duration_seconds"))
    if value is not None:
        return value / 86400.0
    value = _num(_get(holder, "holding_duration", "hold_duration", "holding_age"))
    if value is not None:
        return value / 86400.0 if value > 365 else value
    start = _num(_get(holder, "start_holding_at", "holding_start_at"))
    if start is not None and snapshot_epoch is not None and snapshot_epoch >= start:
        return (snapshot_epoch - start) / 86400.0
    return None


def _money(holder: dict[str, Any], *keys: str) -> float | None:
    return _num(_get(holder, *keys))


def _sell(holder: dict[str, Any]) -> float:
    return _money(holder, "sell_volume_cur", "sell_volume", "sell_amount", "sold_amount", "total_sell", "sell_usd", "realized_sell_usd") or 0.0


def _buy(holder: dict[str, Any]) -> float:
    return _money(holder, "buy_volume_cur", "buy_volume", "buy_amount", "total_buy", "buy_usd", "invested_usd", "cost") or 0.0


def _profit(holder: dict[str, Any]) -> float | None:
    return _money(holder, "realized_profit", "realized_pnl", "realized_pnl_usd", "profit", "pnl_realized")


def _has(tags: set[str], *names: str) -> bool:
    return any(name in tags for name in names)


def holder_metrics(raw: Any, creator_address: str | None = None, snapshot_epoch: float | None = None) -> dict[str, Any]:
    """Compute holder concentration, chip and dev-activity features."""
    rows = _rows(raw)
    if not rows:
        return {}

    wallet_rows = [row for row in rows if _num(_get(row, "addr_type")) != 2]
    if wallet_rows:
        rows = wallet_rows
    rows.sort(key=lambda row: (_pct(row) if _pct(row) is not None else -1), reverse=True)
    pcts = [_pct(row) for row in rows]
    valid = [value for value in pcts if value is not None]
    observed = sum(valid) if valid else None
    durations = [_duration_days(row, snapshot_epoch) for row in rows]
    valid_durations = [value for value in durations if value is not None]

    def float_rate(indices: list[int]) -> float | None:
        if observed in (None, 0):
            return None
        return sum(pcts[i] or 0 for i in indices) / observed

    tag_counts = {key: 0 for key in (
        "bundler", "sniper", "fresh_wallet", "rat_trader", "transfer_in",
        "smart_degen", "renowned", "dev", "smart_money", "kol", "whale",
        "same_source", "synchronized", "diamond_hands"
    )}
    risk, bundlers, snipers, fresh, transfers = [], [], [], [], []
    smart, kol, whale, same_source, synchronized, diamond = [], [], [], [], [], []
    top5_selling = top5_profitable = top5_sell = 0
    top5_sell_pct = 0.0
    dev_selling = dev_buying = False
    dev_realized_profit = None
    dev_activity: dict[str, Any] = {}

    aliases = {
        "bundler": ("bundler", "bundle"), "sniper": ("sniper", "snipers"),
        "fresh_wallet": ("fresh_wallet", "fresh", "freshwallet"),
        "rat_trader": ("rat_trader", "rat", "insider"),
        "transfer_in": ("transfer_in", "transfer_received", "transferred", "transfer"),
        "smart_degen": ("smart_degen", "smartdegen", "degen"),
        "renowned": ("renowned", "renowned_wallet"), "dev": ("dev", "creator", "developer", "dev_team"),
        "smart_money": ("smart_money", "smart", "smart_wallet"), "kol": ("kol", "k_o_l"),
        "whale": ("whale", "whale_wallet"),
        "same_source": ("same_source", "same_source_fund", "same_funder"),
        "synchronized": ("synchronized", "synchronised", "float_synchronized"),
    }

    for i, holder in enumerate(rows):
        tags = _tags(holder)
        for key, names in aliases.items():
            if _has(tags, *names):
                tag_counts[key] += 1
        if _has(tags, "bundler", "bundle"): bundlers.append(i)
        if _has(tags, "sniper", "snipers"): snipers.append(i)
        if _has(tags, "fresh_wallet", "fresh", "freshwallet"): fresh.append(i)
        if _has(tags, "transfer_in", "transfer_received", "transferred", "transfer"): transfers.append(i)
        if _has(tags, "smart_money", "smart", "smart_wallet"): smart.append(i)
        if _has(tags, "kol", "k_o_l"): kol.append(i)
        if _has(tags, "whale", "whale_wallet"): whale.append(i)
        if _has(tags, "same_source", "same_source_fund", "same_funder"): same_source.append(i)
        if _has(tags, "synchronized", "synchronised", "float_synchronized"): synchronized.append(i)
        if _has(tags, "bundler", "bundle", "sniper", "snipers", "fresh_wallet", "fresh", "freshwallet", "rat_trader", "rat", "insider", "phishing", "risk"):
            risk.append(i)

        sell = _sell(holder)
        buy = _buy(holder)
        sell_tx = _num(_get(holder, "sell_tx_count_cur", "sell_tx_count", "sell_count")) or 0.0
        status = str(_get(holder, "sell_status", "position_status", "status", "behavior", "behaviour", default="")).lower()
        selling = sell > 0 or sell_tx > 0 or any(value in status for value in ("sell", "partial_exit", "selling", "trim"))
        profitable = (_profit(holder) or 0) > 0 or any(value in status for value in ("profit", "profitable"))
        if buy > 0 and sell <= 0 and sell_tx <= 0 and not any(value in status for value in ("sell", "exit", "sold")):
            diamond.append(i)

        is_dev = _has(tags, "dev", "creator", "developer", "dev_team")
        address = str(_get(holder, "address", "wallet", "holder_address", "owner", default=""))
        if creator_address and address and address == creator_address:
            is_dev = True
        if is_dev:
            dev_selling |= selling
            buy_tx = _num(_get(holder, "buy_tx_count_cur", "buy_tx_count", "buy_count")) or 0.0
            dev_buying |= buy > 0 or buy_tx > 0
            profit = _profit(holder)
            if profit is not None: dev_realized_profit = profit
            dev_activity = {
                "buy_amount": buy, "buy_volume": _num(_get(holder, "buy_volume_cur")), "buy_tx_count": int(buy_tx) if buy_tx else 0,
                "sell_amount": sell, "sell_volume": _num(_get(holder, "sell_volume_cur")), "sell_tx_count": int(sell_tx) if sell_tx else 0,
                "current_buy_amount": _num(_get(holder, "current_buy_amount")), "current_sell_amount": _num(_get(holder, "current_sell_amount")),
                "current_transfer_in_amount": _num(_get(holder, "current_transfer_in_amount")), "current_transfer_out_amount": _num(_get(holder, "current_transfer_out_amount")),
                "netflow_usd": _num(_get(holder, "netflow_usd")), "netflow_amount": _num(_get(holder, "netflow_amount")),
            }
        if i < 5:
            if selling: top5_selling += 1; top5_sell_pct += pcts[i] or 0
            if profitable: top5_profitable += 1
            if sell > 0: top5_sell += 1

    return {
        "returned_holders": len(rows), "top5_concentration": sum(pcts[:5]) if valid else 0.0,
        "top10_concentration": sum(pcts[:10]) if valid else 0.0, "top20_concentration": sum(pcts[:20]) if valid else 0.0,
        "observed_float_rate": observed / 100.0 if observed is not None else None,
        "avg_holding_days": sum(valid_durations) / len(valid_durations) if valid_durations else None,
        "tag_counts": tag_counts, "risk_wallet_count": len(risk), "risk_wallet_rate": float_rate(risk),
        "bundler_rate": float_rate(bundlers), "sniper_rate": float_rate(snipers), "fresh_wallet_rate": float_rate(fresh),
        "transfer_received_rate": float_rate(transfers), "smart_money_count": len(smart), "kol_count": len(kol), "whale_count": len(whale),
        "same_source_count": len(same_source), "same_source_rate": float_rate(same_source), "synchronized_count": len(synchronized), "synchronized_rate": float_rate(synchronized),
        "diamond_hands_count": len(diamond), "diamond_hands_rate": float_rate(diamond), "top5_sell_count": top5_sell,
        "top5_profitable_count": top5_profitable, "top5_selling_count": top5_selling,
        "top5_sell_float_rate": top5_sell_pct / 100.0, "dev_selling": dev_selling, "dev_buying": dev_buying,
        "dev_activity": dev_activity, "dev_realized_profit": dev_realized_profit,
        "high_balance_count": None, "high_balance_rate": None, "high_balance_usd": None,
        "low_balance_count": None, "low_balance_rate": None,
    }


__all__ = ["holder_metrics"]
