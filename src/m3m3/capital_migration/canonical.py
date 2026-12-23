"""Explicit offline bridge from canonical V1 to the existing CME algorithm."""
from __future__ import annotations

import math
from typing import Any, Iterable

from m3m3.events import CanonicalWalletEventV1
from m3m3.wallet_intelligence.activity import activity_timeline
from .engine import detect_migrations


def detect_canonical_migrations(
    events: Iterable[CanonicalWalletEventV1], window_seconds: int = 900,
    min_wallets: int = 2, min_capital_usd: float = 0.0,
) -> list[dict[str, Any]]:
    """Keep CME thresholds/scoring; reject unpriced trades explicitly.

    Legacy CME uses floats and a zero fallback. Canonical unknown values must
    never enter that fallback. Transfers are retained upstream, ignored here.
    """
    rows = []
    references = {}
    for event in activity_timeline(events):
        if event.event_type not in {"BUY", "SELL"}:
            continue
        if event.usd_value is None:
            raise ValueError(f"CME requires known usd_value: {event.event_id}")
        amount = float(event.usd_value)
        if not math.isfinite(amount) or (amount == 0 and event.usd_value != 0):
            raise ValueError("usd_value is outside legacy CME float range")
        references[event.event_id] = event
        rows.append({"chain": event.chain, "wallet": event.wallet_address,
                     "token": event.token_address, "timestamp": event.block_timestamp_utc,
                     "event_type": event.event_type, "amount_usd": amount,
                     "tx_hash": event.event_id})
    result = detect_migrations(rows, window_seconds, min_wallets, min_capital_usd)
    for migration in result:
        for transition in migration["evidence"]["transitions"]:
            for side in ("sell", "buy"):
                event = references[transition[f"{side}_tx"]]
                transition[f"{side}_tx"] = event.tx_hash
                transition[f"{side}_event_id"] = event.event_id
                transition[f"{side}_raw_evidence_hash"] = event.raw_evidence_hash
    return result
