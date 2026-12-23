"""Normalization contracts shared by acquisition adapters.

The legacy scanner currently has multiple payload shapes. This module defines
one canonical shape without changing the legacy acquisition path yet.
"""
from __future__ import annotations

from typing import Any

from m3m3.core.models import Provenance, TokenIdentity, TokenSnapshot
from m3m3.core.time import canonical_timestamp


def _dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _first(mapping: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        value = mapping.get(key)
        if value is not None:
            return value
    return None


def _first_from(*mappings: dict[str, Any], keys: tuple[str, ...]) -> Any:
    """Return the first non-None value, preserving valid zero/False values."""
    for mapping in mappings:
        value = _first(mapping, *keys)
        if value is not None:
            return value
    return None


def normalize_observation(
    payload: dict[str, Any],
    *,
    chain: str,
    observed_at: str | None = None,
    source: str = "unknown",
    raw_ref: str | None = None,
) -> TokenSnapshot:
    """Convert a GMGN-like observation into the canonical domain model.

    No future information is calculated here. Missing fields remain missing.
    Timestamps are canonicalized to UTC-naive ISO strings at this boundary.
    """
    if not isinstance(payload, dict):
        raise TypeError("payload must be a dict")

    info = _dict(payload.get("info"))
    price = _dict(payload.get("price"))
    stat = _dict(payload.get("stat"))
    dev = _dict(payload.get("dev"))
    security = _dict(payload.get("security"))
    normalized = _dict(payload.get("normalized"))

    identity_data = _dict(normalized.get("identity"))
    market = _dict(normalized.get("market"))
    flow = _dict(normalized.get("flow"))
    wallets = _dict(normalized.get("wallets"))
    creator = _dict(normalized.get("creator"))
    normalized_security = _dict(normalized.get("security"))
    derived = _dict(payload.get("derived")) or _dict(normalized.get("derived"))

    address = _first_from(identity_data, info, payload, keys=("address", "token_address"))
    symbol = _first_from(identity_data, info, payload, keys=("symbol",))
    name = _first_from(identity_data, info, payload, keys=("name",))

    market = dict(market)
    flow = dict(flow)
    wallets = dict(wallets)
    creator = dict(creator)
    normalized_security = dict(normalized_security)

    for key in ("market_cap", "price", "liquidity", "holder_count", "circulating_supply"):
        if key not in market:
            # GMGN represents quote data in a nested ``price`` mapping.  It
            # must be consulted before the top-level payload, otherwise the
            # mapping itself is incorrectly stored as the scalar price.
            value = _first_from(price, payload, stat, keys=(key,))
            if value is not None:
                market[key] = value

    for key in ("volume_1m", "volume_5m", "volume_1h", "volume_6h", "volume_24h",
                "buy_volume_1m", "buy_volume_5m", "buy_volume_1h", "buy_volume_6h", "buy_volume_24h",
                "sell_volume_1m", "sell_volume_5m", "sell_volume_1h", "sell_volume_6h", "sell_volume_24h",
                "buys_1m", "buys_5m", "buys_1h", "buys_6h", "buys_24h",
                "sells_1m", "sells_5m", "sells_1h", "sells_6h", "sells_24h",
                "swaps_1m", "swaps_5m", "swaps_1h", "swaps_6h", "swaps_24h"):
        if key not in flow:
            value = _first_from(payload, price, stat, keys=(key,))
            if value is not None:
                flow[key] = value

    for key in ("smart_wallets", "fresh_wallets", "sniper_wallets", "bundler_wallets",
                "rat_trader_wallets", "renowned_wallets", "whale_wallets", "top_wallets",
                "transfer_in_wallets"):
        if key not in wallets:
            value = _first(payload, key)
            if value is not None:
                wallets[key] = value

    for key in ("creator_token_balance", "creator_token_status", "creator_created_count",
                "creator_created_open_count", "creator_created_open_ratio"):
        if key not in creator:
            value = _first_from(payload, dev, keys=(key,))
            if value is not None:
                creator[key] = value

    for key in ("honeypot", "blacklist", "renounced_mint", "renounced_freeze_account"):
        if key not in normalized_security:
            value = _first_from(payload, security, keys=(key,))
            if value is not None:
                normalized_security[key] = value

    raw_timestamp = observed_at if observed_at is not None else _first(payload, "observed_at", "timestamp")
    if raw_timestamp is None:
        from m3m3.core.time import utc_now
        raw_timestamp = utc_now()
    timestamp = canonical_timestamp(raw_timestamp)

    identity = TokenIdentity(
        chain=chain,
        address=str(address or ""),
        symbol=symbol,
        name=name,
    ).canonical()

    snapshot = TokenSnapshot(
        identity=identity,
        observed_at=timestamp,
        market=market,
        flow=flow,
        wallets=wallets,
        creator=creator,
        security=normalized_security,
        derived=derived,
        provenance=Provenance(source=source, observed_at=timestamp, raw_ref=raw_ref),
        raw=payload,
    )
    snapshot.validate()
    return snapshot
