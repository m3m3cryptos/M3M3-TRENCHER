"""Immutable contracts for exact market-price observations and trade outcomes."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import re

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.wallet_v1 import utc_timestamp

MARKET_PRICE_SCHEMA_VERSION = "canonical-market-price-observation/v1"
OUTCOME_SCHEMA_VERSION = "wallet-trade-market-outcome/v1"
PROFILE_SCHEMA_VERSION = "wallet-trade-outcome-profile/v1"
QUALITY_STATES = frozenset({"ACCEPT", "DEGRADED", "REJECT"})
COVERAGE_STATES = frozenset({"COMPLETE", "PARTIAL", "INSUFFICIENT"})


def _nonempty(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")


def _decimal_string(value):
    return None if value is None else format(value, "f")


@dataclass(frozen=True)
class CanonicalMarketPriceObservationV1:
    chain: str
    asset: CanonicalAssetReferenceV1
    observed_at_utc: str
    price_value: Decimal
    valuation_unit: str
    source_identifier: str
    source_observation_id: str
    quality_status: str
    schema_version: str = MARKET_PRICE_SCHEMA_VERSION

    def __post_init__(self):
        _nonempty(self.chain, "chain")
        if self.chain != self.chain.lower() or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain):
            raise ValueError("chain must use a canonical lowercase namespace")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        if (not isinstance(self.price_value, Decimal) or not self.price_value.is_finite()
                or self.price_value <= 0):
            raise ValueError("price must be an exact positive finite Decimal")
        if (not isinstance(self.valuation_unit, str)
                or not re.fullmatch(r"[A-Z][A-Z0-9_]*_REFERENCE", self.valuation_unit)
                or self.valuation_unit == "USDC_REFERENCE"):
            raise ValueError("valuation unit must be an explicit reference unit; USD is USD_REFERENCE")
        for name in ("source_identifier", "source_observation_id"):
            _nonempty(getattr(self, name), name)
        if self.quality_status not in QUALITY_STATES:
            raise ValueError("unsupported quality status")
        if self.schema_version != MARKET_PRICE_SCHEMA_VERSION:
            raise ValueError("unsupported market price schema")
        object.__setattr__(self, "observed_at_utc", utc_timestamp(self.observed_at_utc))

    @property
    def observation_id(self):
        payload = [self.schema_version, self.chain, self.asset.identity,
                   self.observed_at_utc, format(self.price_value, "f"), self.valuation_unit,
                   self.source_identifier, self.source_observation_id, self.quality_status]
        return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {
            "chain": self.chain, "asset": self.asset.to_dict(),
            "observed_at_utc": self.observed_at_utc,
            "price_value": format(self.price_value, "f"),
            "valuation_unit": self.valuation_unit,
            "source_identifier": self.source_identifier,
            "source_observation_id": self.source_observation_id,
            "quality_status": self.quality_status,
            "schema_version": self.schema_version, "observation_id": self.observation_id,
        }


@dataclass(frozen=True)
class WalletTradeMarketOutcomeV1:
    canonical_trade_event_id: str
    chain: str
    wallet_address: str
    target_asset: CanonicalAssetReferenceV1
    trade_type: str
    trade_timestamp_utc: str
    anchor_observation_id: str | None
    anchor_timestamp_utc: str | None
    anchor_price: Decimal | None
    valuation_unit: str | None
    horizon_seconds: int
    horizon_observation_id: str | None
    horizon_timestamp_utc: str | None
    horizon_price: Decimal | None
    max_observed_price: Decimal | None
    min_observed_price: Decimal | None
    close_return_bps: int | None
    max_favorable_excursion_bps: int | None
    max_adverse_excursion_bps: int | None
    hit_plus_20pct: bool | None
    hit_plus_50pct: bool | None
    hit_plus_100pct: bool | None
    hit_minus_20pct: bool | None
    hit_minus_50pct: bool | None
    sell_followed_by_20pct_drop: bool | None
    sell_followed_by_50pct_drop: bool | None
    coverage_status: str
    reason_codes: tuple[str, ...]
    price_quality_statuses: tuple[str, ...]
    schema_version: str = OUTCOME_SCHEMA_VERSION

    def __post_init__(self):
        if not re.fullmatch(r"[0-9a-f]{64}", self.canonical_trade_event_id):
            raise ValueError("canonical event ID must be lowercase SHA-256")
        _nonempty(self.chain, "chain")
        _nonempty(self.wallet_address, "wallet address")
        if not isinstance(self.target_asset, CanonicalAssetReferenceV1):
            raise ValueError("validated target asset required")
        if self.trade_type not in {"BUY", "SELL"}:
            raise ValueError("unsupported trade type")
        if type(self.horizon_seconds) is not int or self.horizon_seconds <= 0:
            raise ValueError("horizon must be a positive integer number of seconds")
        if self.coverage_status not in COVERAGE_STATES:
            raise ValueError("unsupported coverage status")
        if self.reason_codes != tuple(sorted(set(self.reason_codes))):
            raise ValueError("coverage reasons must be sorted and unique")
        if self.price_quality_statuses != tuple(sorted(set(self.price_quality_statuses))):
            raise ValueError("price quality statuses must be sorted and unique")
        if any(item not in QUALITY_STATES for item in self.price_quality_statuses):
            raise ValueError("unsupported outcome price quality status")
        for name in ("anchor_price", "horizon_price", "max_observed_price", "min_observed_price"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, Decimal)
                                      or not value.is_finite() or value <= 0):
                raise ValueError(f"{name} must be an exact positive finite Decimal or None")
        for name in ("close_return_bps", "max_favorable_excursion_bps", "max_adverse_excursion_bps"):
            value = getattr(self, name)
            if value is not None and type(value) is not int:
                raise ValueError(f"{name} must be an exact integer or None")
        for name in ("hit_plus_20pct", "hit_plus_50pct", "hit_plus_100pct",
                     "hit_minus_20pct", "hit_minus_50pct",
                     "sell_followed_by_20pct_drop", "sell_followed_by_50pct_drop"):
            value = getattr(self, name)
            if value is not None and type(value) is not bool:
                raise ValueError(f"{name} must be boolean or None")
        if self.schema_version != OUTCOME_SCHEMA_VERSION:
            raise ValueError("unsupported outcome schema")
        object.__setattr__(self, "trade_timestamp_utc", utc_timestamp(self.trade_timestamp_utc))
        if self.anchor_timestamp_utc is not None:
            object.__setattr__(self, "anchor_timestamp_utc", utc_timestamp(self.anchor_timestamp_utc))
        if self.horizon_timestamp_utc is not None:
            object.__setattr__(self, "horizon_timestamp_utc", utc_timestamp(self.horizon_timestamp_utc))

    @property
    def outcome_id(self):
        payload = [self.schema_version, self.canonical_trade_event_id, self.horizon_seconds]
        return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {
            "outcome_id": self.outcome_id, "canonical_trade_event_id": self.canonical_trade_event_id,
            "chain": self.chain, "wallet_address": self.wallet_address,
            "target_asset": self.target_asset.to_dict(), "trade_type": self.trade_type,
            "trade_timestamp_utc": self.trade_timestamp_utc,
            "anchor_observation_id": self.anchor_observation_id,
            "anchor_timestamp_utc": self.anchor_timestamp_utc,
            "anchor_price": _decimal_string(self.anchor_price), "valuation_unit": self.valuation_unit,
            "horizon_seconds": self.horizon_seconds,
            "horizon_observation_id": self.horizon_observation_id,
            "horizon_timestamp_utc": self.horizon_timestamp_utc,
            "horizon_price": _decimal_string(self.horizon_price),
            "max_observed_price": _decimal_string(self.max_observed_price),
            "min_observed_price": _decimal_string(self.min_observed_price),
            "close_return_bps": self.close_return_bps,
            "max_favorable_excursion_bps": self.max_favorable_excursion_bps,
            "max_adverse_excursion_bps": self.max_adverse_excursion_bps,
            "hit_plus_20pct": self.hit_plus_20pct, "hit_plus_50pct": self.hit_plus_50pct,
            "hit_plus_100pct": self.hit_plus_100pct,
            "hit_minus_20pct": self.hit_minus_20pct, "hit_minus_50pct": self.hit_minus_50pct,
            "sell_followed_by_20pct_drop": self.sell_followed_by_20pct_drop,
            "sell_followed_by_50pct_drop": self.sell_followed_by_50pct_drop,
            "coverage_status": self.coverage_status,
            "reason_codes": list(self.reason_codes),
            "price_quality_statuses": list(self.price_quality_statuses),
            "schema_version": self.schema_version,
        }


@dataclass(frozen=True)
class WalletTradeOutcomeProfileV1:
    chain: str
    wallet_address: str
    evaluated_trade_count: int
    evaluated_buy_count: int
    evaluated_sell_count: int
    outcome_count: int
    by_horizon: tuple[dict, ...]
    schema_version: str = PROFILE_SCHEMA_VERSION

    def to_dict(self):
        return {"chain": self.chain, "wallet_address": self.wallet_address,
                "evaluated_trade_count": self.evaluated_trade_count,
                "evaluated_buy_count": self.evaluated_buy_count,
                "evaluated_sell_count": self.evaluated_sell_count,
                "outcome_count": self.outcome_count,
                "by_horizon": list(self.by_horizon), "schema_version": self.schema_version}
