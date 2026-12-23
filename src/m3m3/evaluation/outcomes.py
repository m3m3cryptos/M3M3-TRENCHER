"""Deterministic realized-outcome calculations from observed snapshots.

This layer evaluates what actually happened between observations. It does not
create training labels and does not perform trading or execution.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from statistics import mean, median
from typing import Any


def pct_change(start: float | None, end: float | None) -> float | None:
    if start is None or end is None or start == 0:
        return None
    return (end / start) - 1.0


def build_token_groups(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        address = row.get("ca") or row.get("address")
        if not address:
            continue
        chain = str(row.get("chain") or "sol").lower()
        groups[f"{chain}|{address}"].append(row)
    for items in groups.values():
        items.sort(key=lambda x: x.get("timestamp") or datetime.min)
    return dict(groups)


def outcomes_for_group(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Compare each observation with the next observed snapshot only."""
    outcomes = []
    for base, nxt in zip(items, items[1:]):
        start_mc, end_mc = base.get("mc"), nxt.get("mc")
        if start_mc is None or end_mc is None:
            continue
        start_ts, end_ts = base.get("timestamp"), nxt.get("timestamp")
        elapsed = None
        if start_ts and end_ts:
            elapsed = (end_ts - start_ts).total_seconds() / 60
        outcomes.append({
            "base": base,
            "next": nxt,
            "mc_return": pct_change(start_mc, end_mc),
            "liq_return": pct_change(base.get("liq"), nxt.get("liq")),
            "holder_return": pct_change(base.get("holders"), nxt.get("holders")),
            "elapsed_min": elapsed,
        })
    return outcomes


def aggregate(outcomes: list[dict[str, Any]]) -> dict[str, Any] | None:
    returns = [row["mc_return"] for row in outcomes if row.get("mc_return") is not None]
    if not returns:
        return None
    return {
        "n": len(returns),
        "avg": mean(returns),
        "median": median(returns),
        "win20": sum(value >= 0.20 for value in returns) / len(returns),
        "win50": sum(value >= 0.50 for value in returns) / len(returns),
        "win100": sum(value >= 1.00 for value in returns) / len(returns),
        "loss20": sum(value <= -0.20 for value in returns) / len(returns),
    }
