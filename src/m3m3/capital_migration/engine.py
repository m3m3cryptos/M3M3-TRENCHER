"""Deterministic Capital Migration Engine.

Only observed wallet events are accepted. No holder aggregates, scores or
future labels are used as event substitutes.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable


def _dt(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def detect_migrations(
    events: Iterable[dict[str, Any]],
    window_seconds: int = 900,
    min_wallets: int = 2,
    min_capital_usd: float = 0.0,
) -> list[dict[str, Any]]:
    """Detect bounded SELL(A) -> BUY(B) migration episodes.

    BUY events are indexed by wallet and timestamp. This avoids scanning every
    destination token for every SELL and keeps the hot path proportional to the
    number of candidate wallet events inside the migration window.
    """
    if window_seconds < 0 or min_wallets < 1 or min_capital_usd < 0:
        raise ValueError("invalid CME thresholds")

    sells_by_wallet: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    buys_by_wallet: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        event_type = str(event.get("event_type", "")).upper()
        chain, token, wallet = event.get("chain"), event.get("token"), event.get("wallet")
        timestamp = event.get("timestamp")
        if not chain or not token or not wallet or not timestamp:
            continue
        try:
            parsed_time = _dt(str(timestamp))
        except (TypeError, ValueError):
            continue
        normalized = dict(event)
        normalized["_cme_time"] = parsed_time
        key = (str(chain), str(wallet))
        if event_type == "SELL":
            sells_by_wallet[key].append(normalized)
        elif event_type == "BUY":
            buys_by_wallet[key].append(normalized)

    for values in (*sells_by_wallet.values(), *buys_by_wallet.values()):
        values.sort(key=lambda e: e["_cme_time"])

    transitions: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for (chain, wallet), sell_events in sells_by_wallet.items():
        buy_events = buys_by_wallet.get((chain, wallet), [])
        if not buy_events:
            continue
        buy_times = [event["_cme_time"] for event in buy_events]

        for sell in sell_events:
            sell_time = sell["_cme_time"]
            start = bisect_left(buy_times, sell_time)
            end = bisect_right(buy_times, sell_time + timedelta(seconds=window_seconds))
            source_token = str(sell["token"])
            for buy in buy_events[start:end]:
                destination_token = str(buy["token"])
                if destination_token == source_token:
                    continue
                buy_time = buy["_cme_time"]
                delta = (buy_time - sell_time).total_seconds()
                sell_usd = float(sell.get("amount_usd") or 0)
                buy_usd = float(buy.get("amount_usd") or 0)
                capital = min(sell_usd, buy_usd) if sell_usd and buy_usd else max(sell_usd, buy_usd)
                if capital < min_capital_usd:
                    continue
                transitions[(chain, source_token, destination_token)].append({
                    "wallet": wallet,
                    "sell_time": sell_time,
                    "buy_time": buy_time,
                    "delta": delta,
                    "capital": capital,
                    "sell_tx": sell.get("tx_hash"),
                    "buy_tx": buy.get("tx_hash"),
                })

    result: list[dict[str, Any]] = []
    for (chain, source, destination), items in transitions.items():
        items.sort(key=lambda item: item["sell_time"])
        episode: list[dict[str, Any]] = []

        def flush(current: list[dict[str, Any]]) -> None:
            if not current:
                return
            wallets = sorted({item["wallet"] for item in current})
            if len(wallets) < min_wallets:
                return
            deltas = [item["delta"] for item in current]
            result.append({
                "chain": chain,
                "source_token": source,
                "destination_token": destination,
                "window_start": min(item["sell_time"] for item in current).isoformat(),
                "window_end": max(item["buy_time"] for item in current).isoformat(),
                "wallet_count": len(wallets),
                "overlap_ratio": None,
                "capital_usd": sum(item["capital"] for item in current),
                "cluster_overlap": None,
                "time_delta_seconds": sum(deltas) / len(deltas),
                "repetition_count": len(current),
                "confidence": min(1.0, 0.25 + 0.15 * len(wallets) + (0.10 if len(current) > 1 else 0)),
                "evidence": {
                    "wallets": wallets,
                    "pair_events": len(current),
                    "transitions": [
                        {
                            "wallet": item["wallet"],
                            "sell_timestamp": item["sell_time"].isoformat(),
                            "buy_timestamp": item["buy_time"].isoformat(),
                            "delta_seconds": item["delta"],
                            "capital_usd": item["capital"],
                            "sell_tx": item["sell_tx"], "buy_tx": item["buy_tx"],
                        }
                        for item in current
                    ],
                },
            })

        for item in items:
            if episode:
                episode_start = min(x["sell_time"] for x in episode)
                if (item["buy_time"] - episode_start).total_seconds() > window_seconds:
                    flush(episode)
                    episode = []
            episode.append(item)
        flush(episode)

    result.sort(key=lambda item: (item["window_start"], item["source_token"], item["destination_token"]))
    return result
