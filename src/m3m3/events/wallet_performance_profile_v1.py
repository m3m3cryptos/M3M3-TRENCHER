"""Immutable descriptive Wallet Performance Profile V1 contracts."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import re

from m3m3.events.wallet_v1 import utc_timestamp


SCHEMA_VERSION = "wallet-performance-profile/v1"
HORIZON_SCHEMA_VERSION = "wallet-horizon-performance/v1"


def _nonnegative_exact(value: int, name: str) -> None:
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be an exact nonnegative integer")


def _ratio_bps(value: int | None, name: str) -> None:
    if value is None:
        return
    if type(value) is not int or not 0 <= value <= 10_000:
        raise ValueError(f"{name} must be integer basis points in [0,10000] or None")


def _decimal_or_none(value: Decimal | None, name: str) -> None:
    if value is not None and (
        not isinstance(value, Decimal) or not value.is_finite()
    ):
        raise ValueError(f"{name} must be finite Decimal or None")


@dataclass(frozen=True)
class WalletHorizonPerformanceV1:
    horizon_seconds: int
    trade_count: int
    matured_count: int
    pending_count: int
    complete_count: int
    partial_count: int
    insufficient_count: int
    close_evaluable_count: int
    close_coverage_bps: int | None
    positive_directional_close_count: int
    flat_directional_close_count: int
    negative_directional_close_count: int
    positive_directional_close_rate_bps: int | None
    median_directional_close_return_bps: Decimal | None
    median_max_favorable_excursion_bps: Decimal | None
    median_max_adverse_excursion_bps: Decimal | None
    buy_evaluable_count: int
    buy_plus_20_hit_count: int
    buy_plus_50_hit_count: int
    buy_plus_100_hit_count: int
    sell_evaluable_count: int
    sell_followed_by_20_drop_count: int
    sell_followed_by_50_drop_count: int
    largest_abs_directional_return_share_bps: int | None
    degraded_price_outcome_count: int
    reason_counts: tuple[tuple[str, int], ...]
    schema_version: str = HORIZON_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if type(self.horizon_seconds) is not int or self.horizon_seconds <= 0:
            raise ValueError("horizon_seconds must be a positive exact integer")
        for name in (
            "trade_count",
            "matured_count",
            "pending_count",
            "complete_count",
            "partial_count",
            "insufficient_count",
            "close_evaluable_count",
            "positive_directional_close_count",
            "flat_directional_close_count",
            "negative_directional_close_count",
            "buy_evaluable_count",
            "buy_plus_20_hit_count",
            "buy_plus_50_hit_count",
            "buy_plus_100_hit_count",
            "sell_evaluable_count",
            "sell_followed_by_20_drop_count",
            "sell_followed_by_50_drop_count",
            "degraded_price_outcome_count",
        ):
            _nonnegative_exact(getattr(self, name), name)
        for name in (
            "close_coverage_bps",
            "positive_directional_close_rate_bps",
            "largest_abs_directional_return_share_bps",
        ):
            _ratio_bps(getattr(self, name), name)
        for name in (
            "median_directional_close_return_bps",
            "median_max_favorable_excursion_bps",
            "median_max_adverse_excursion_bps",
        ):
            _decimal_or_none(getattr(self, name), name)
        if self.matured_count + self.pending_count != self.trade_count:
            raise ValueError("matured + pending must equal trade_count")
        if (
            self.complete_count
            + self.partial_count
            + self.insufficient_count
            != self.matured_count
        ):
            raise ValueError("coverage counts must equal matured_count")
        if (
            self.positive_directional_close_count
            + self.flat_directional_close_count
            + self.negative_directional_close_count
            != self.close_evaluable_count
        ):
            raise ValueError("directional close counts must equal close_evaluable_count")
        if self.close_evaluable_count > self.matured_count:
            raise ValueError("close_evaluable_count cannot exceed matured_count")
        if self.matured_count == 0 and self.close_coverage_bps is not None:
            raise ValueError("close_coverage_bps must be None with no matured trades")
        if self.matured_count > 0 and self.close_coverage_bps is None:
            raise ValueError("close_coverage_bps required when matured trades exist")
        if (
            self.close_evaluable_count == 0
            and self.positive_directional_close_rate_bps is not None
        ):
            raise ValueError(
                "positive directional close rate must be None without evaluable closes"
            )
        if (
            self.close_evaluable_count > 0
            and self.positive_directional_close_rate_bps is None
        ):
            raise ValueError(
                "positive directional close rate required with evaluable closes"
            )
        if max(
            self.buy_plus_20_hit_count,
            self.buy_plus_50_hit_count,
            self.buy_plus_100_hit_count,
        ) > self.buy_evaluable_count:
            raise ValueError("BUY hit counts cannot exceed buy_evaluable_count")
        if max(
            self.sell_followed_by_20_drop_count,
            self.sell_followed_by_50_drop_count,
        ) > self.sell_evaluable_count:
            raise ValueError("SELL drop counts cannot exceed sell_evaluable_count")
        if self.degraded_price_outcome_count > self.matured_count:
            raise ValueError(
                "degraded_price_outcome_count cannot exceed matured_count"
            )
        if self.reason_counts != tuple(sorted(self.reason_counts)):
            raise ValueError("reason_counts must be sorted")
        if len({name for name, _ in self.reason_counts}) != len(self.reason_counts):
            raise ValueError("reason_counts names must be unique")
        for name, count in self.reason_counts:
            if not isinstance(name, str) or not name:
                raise ValueError("reason code must be a nonempty string")
            _nonnegative_exact(count, "reason count")
        if self.schema_version != HORIZON_SCHEMA_VERSION:
            raise ValueError("unsupported wallet horizon performance schema")

    def to_dict(self) -> dict:
        return {
            "schema_version": self.schema_version,
            "horizon_seconds": self.horizon_seconds,
            "trade_count": self.trade_count,
            "matured_count": self.matured_count,
            "pending_count": self.pending_count,
            "complete_count": self.complete_count,
            "partial_count": self.partial_count,
            "insufficient_count": self.insufficient_count,
            "close_evaluable_count": self.close_evaluable_count,
            "close_coverage_bps": self.close_coverage_bps,
            "positive_directional_close_count": self.positive_directional_close_count,
            "flat_directional_close_count": self.flat_directional_close_count,
            "negative_directional_close_count": self.negative_directional_close_count,
            "positive_directional_close_rate_bps": self.positive_directional_close_rate_bps,
            "median_directional_close_return_bps": (
                None
                if self.median_directional_close_return_bps is None
                else format(self.median_directional_close_return_bps, "f")
            ),
            "median_max_favorable_excursion_bps": (
                None
                if self.median_max_favorable_excursion_bps is None
                else format(self.median_max_favorable_excursion_bps, "f")
            ),
            "median_max_adverse_excursion_bps": (
                None
                if self.median_max_adverse_excursion_bps is None
                else format(self.median_max_adverse_excursion_bps, "f")
            ),
            "buy_evaluable_count": self.buy_evaluable_count,
            "buy_plus_20_hit_count": self.buy_plus_20_hit_count,
            "buy_plus_50_hit_count": self.buy_plus_50_hit_count,
            "buy_plus_100_hit_count": self.buy_plus_100_hit_count,
            "sell_evaluable_count": self.sell_evaluable_count,
            "sell_followed_by_20_drop_count": self.sell_followed_by_20_drop_count,
            "sell_followed_by_50_drop_count": self.sell_followed_by_50_drop_count,
            "largest_abs_directional_return_share_bps": (
                self.largest_abs_directional_return_share_bps
            ),
            "degraded_price_outcome_count": self.degraded_price_outcome_count,
            "reason_counts": {
                name: count for name, count in self.reason_counts
            },
        }


@dataclass(frozen=True)
class WalletPerformanceProfileV1:
    chain: str
    wallet_address: str
    trade_count: int
    buy_count: int
    sell_count: int
    unique_target_count: int
    first_trade_at_utc: str
    last_trade_at_utc: str
    horizons: tuple[WalletHorizonPerformanceV1, ...]
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        if (
            not isinstance(self.chain, str)
            or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain)
        ):
            raise ValueError("chain must be canonical lowercase namespace")
        if (
            not isinstance(self.wallet_address, str)
            or not self.wallet_address
            or self.wallet_address != self.wallet_address.strip()
        ):
            raise ValueError("wallet_address must be a nonempty trimmed string")
        for name in ("trade_count", "buy_count", "sell_count", "unique_target_count"):
            _nonnegative_exact(getattr(self, name), name)
        if self.buy_count + self.sell_count != self.trade_count:
            raise ValueError("buy_count + sell_count must equal trade_count")
        if self.trade_count <= 0:
            raise ValueError("wallet performance profile requires at least one trade")
        if self.unique_target_count <= 0:
            raise ValueError("unique_target_count must be positive")
        if self.unique_target_count > self.trade_count:
            raise ValueError("unique_target_count cannot exceed trade_count")
        first = utc_timestamp(self.first_trade_at_utc)
        last = utc_timestamp(self.last_trade_at_utc)
        if first > last:
            raise ValueError("first trade cannot be after last trade")
        object.__setattr__(self, "first_trade_at_utc", first)
        object.__setattr__(self, "last_trade_at_utc", last)
        if (
            not isinstance(self.horizons, tuple)
            or not self.horizons
            or any(
                not isinstance(item, WalletHorizonPerformanceV1)
                for item in self.horizons
            )
        ):
            raise ValueError("validated horizon performance tuple required")
        values = [item.horizon_seconds for item in self.horizons]
        if values != sorted(set(values)):
            raise ValueError("horizons must be sorted and unique")
        if any(item.trade_count != self.trade_count for item in self.horizons):
            raise ValueError("each horizon must describe all profile trades")
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported wallet performance profile schema")

    def to_dict(self) -> dict:
        return {
            "schema_version": self.schema_version,
            "chain": self.chain,
            "wallet_address": self.wallet_address,
            "trade_count": self.trade_count,
            "buy_count": self.buy_count,
            "sell_count": self.sell_count,
            "unique_target_count": self.unique_target_count,
            "first_trade_at_utc": self.first_trade_at_utc,
            "last_trade_at_utc": self.last_trade_at_utc,
            "horizons": [item.to_dict() for item in self.horizons],
        }


__all__ = [
    "HORIZON_SCHEMA_VERSION",
    "SCHEMA_VERSION",
    "WalletHorizonPerformanceV1",
    "WalletPerformanceProfileV1",
]
