"""Canonical ML feature registry and availability contract.

The dataset remains flat for backward compatibility. This registry records
whether a feature is expected to be broadly available, chain-dependent, or
provider-dependent so audits and future feature pipelines can reason about
missing values without silently treating them as zero.

This metadata describes the current M3M3 feature contract. It does not claim
that a source currently supplies provenance timestamps for every field.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

Availability = Literal["universal", "chain_dependent", "provider_dependent"]
SourceKind = Literal["gmgn", "derived"]


@dataclass(frozen=True)
class FeatureSpec:
    name: str
    kind: Literal["raw", "derived"]
    availability: Availability
    source: SourceKind
    chains: tuple[str, ...] = ()
    nullable: bool = True
    derived_from: tuple[str, ...] = ()


FEATURES: tuple[str, ...] = (
    "market_cap", "liquidity", "price", "volume_24h", "volume_1h",
    "buys_24h", "sells_24h", "swaps_24h", "net_buy_24h", "progress",
    "holder_count", "top_10_holder_rate", "top70_sniper_hold_rate",
    "smart_degen_count", "renowned_count", "sniper_count", "bot_degen_rate",
    "fresh_wallet_rate", "rug_ratio", "bundler_rate", "insider_rate",
    "entrapment_ratio", "creator_balance_rate", "creator_created_count",
    "creator_created_open_count", "creator_created_open_ratio", "is_honeypot",
    "is_wash_trading", "owner_renounced", "open_source", "x_followers",
    "twitter_rename_count", "twitter_create_token_count", "telegram_call_count",
    "visiting_count", "liquidity_to_mc", "buy_ratio", "average_swap_usd",
)

DERIVED_FEATURES: tuple[str, ...] = (
    "mc_change_pct", "mc_multiple", "liquidity_change_pct", "volume_change_pct",
    "buy_pressure", "sell_pressure",
)

_CHAIN_DEPENDENT = frozenset({
    "volume_1h", "net_buy_24h", "smart_degen_count", "sniper_count",
    "is_honeypot", "owner_renounced", "open_source", "x_followers",
    "visiting_count", "liquidity_to_mc", "buy_ratio", "average_swap_usd",
})

_PROVIDER_DEPENDENT = frozenset({
    "rug_ratio", "insider_rate", "creator_balance_rate",
    "creator_created_count", "creator_created_open_count",
    "creator_created_open_ratio", "is_wash_trading", "twitter_rename_count",
    "twitter_create_token_count", "telegram_call_count",
})


def _build_registry() -> dict[str, FeatureSpec]:
    registry: dict[str, FeatureSpec] = {}
    for name in FEATURES:
        if name in _PROVIDER_DEPENDENT:
            availability: Availability = "provider_dependent"
        elif name in _CHAIN_DEPENDENT:
            availability = "chain_dependent"
        else:
            availability = "universal"
        registry[name] = FeatureSpec(
            name=name,
            kind="raw",
            availability=availability,
            source="gmgn",
        )

    derived_sources = {
        "mc_change_pct": ("market_cap",),
        "mc_multiple": ("market_cap",),
        "liquidity_change_pct": ("liquidity",),
        "volume_change_pct": ("volume_24h",),
        "buy_pressure": ("buys_24h", "sells_24h"),
        "sell_pressure": ("buys_24h", "sells_24h"),
    }
    for name in DERIVED_FEATURES:
        registry[name] = FeatureSpec(
            name=name,
            kind="derived",
            availability="universal",
            source="derived",
            derived_from=derived_sources[name],
        )
    return registry


FEATURE_REGISTRY = _build_registry()


def feature_metadata(name: str) -> FeatureSpec:
    """Return the canonical contract for one feature."""
    try:
        return FEATURE_REGISTRY[name]
    except KeyError as exc:
        raise KeyError(f"Unknown M3M3 ML feature: {name}") from exc


def availability_for(chain: str, name: str) -> FeatureSpec:
    """Return metadata for a feature in a normalized chain context.

    Chain-dependent means availability may differ by chain. The registry does
    not assert that a chain-dependent feature is unavailable on any specific
    chain, only that consumers must not assume universal coverage.
    """
    normalized_chain = chain.lower().strip()
    if normalized_chain not in {"sol", "robinhood"}:
        raise ValueError(f"Unsupported chain: {chain!r}")
    return feature_metadata(name)
