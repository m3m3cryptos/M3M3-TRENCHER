"""Observed-value states and core derivations for the feature contract."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from numbers import Real
from typing import Any, Mapping

from .features import DERIVATION_VERSION, FeatureDefinition


class Availability(str, Enum):
    """Meaning of a field independently from its numeric value."""

    VALUE = "VALUE"
    UNKNOWN = "UNKNOWN"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    INVALID = "INVALID"


def _valid_timestamp(value: str | None) -> bool:
    if value is None:
        return True
    try:
        text = value[:-1] + "+00:00" if value.endswith("Z") else value
        return datetime.fromisoformat(text).tzinfo is not None
    except (TypeError, ValueError):
        return False


@dataclass(frozen=True)
class ObservationValue:
    """A value plus its availability, source and quality metadata.

    A non-VALUE status always has ``value=None``.  Consequently an observed
    zero is unambiguously represented by ``VALUE, value=0``.
    """

    value: Any | None
    availability: Availability
    unit: str | None = None
    source_path: str | None = None
    observed_at: str | None = None
    derivation_version: str | None = None
    quality_status: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.availability, Availability):
            object.__setattr__(self, "availability", Availability(self.availability))
        if self.availability is Availability.VALUE and self.value is None:
            raise ValueError("VALUE availability requires a non-None value")
        if self.availability is not Availability.VALUE and self.value is not None:
            raise ValueError("non-VALUE availability requires value=None")
        if not _valid_timestamp(self.observed_at):
            raise ValueError("observed_at must be an ISO-8601 timestamp with timezone")

    @classmethod
    def observed(cls, value: Any, *, unit: str, source_path: str | None = None,
                 observed_at: str | None = None, derivation_version: str | None = None,
                 quality_status: str | None = "OBSERVED") -> "ObservationValue":
        return cls(value, Availability.VALUE, unit, source_path, observed_at, derivation_version, quality_status)

    @classmethod
    def unknown(cls, *, unit: str | None = None, source_path: str | None = None,
                observed_at: str | None = None, quality_status: str | None = "UNKNOWN") -> "ObservationValue":
        return cls(None, Availability.UNKNOWN, unit, source_path, observed_at, None, quality_status)

    @classmethod
    def not_applicable(cls, *, unit: str | None = None, source_path: str | None = None,
                       quality_status: str | None = "NOT_APPLICABLE") -> "ObservationValue":
        return cls(None, Availability.NOT_APPLICABLE, unit, source_path, None, None, quality_status)

    @classmethod
    def invalid(cls, *, unit: str | None = None, source_path: str | None = None,
                quality_status: str | None = "INVALID") -> "ObservationValue":
        return cls(None, Availability.INVALID, unit, source_path, None, None, quality_status)


def _is_number(value: Any) -> bool:
    return isinstance(value, Real) and not isinstance(value, bool)


def validate_observation_value(definition: FeatureDefinition, value: ObservationValue) -> tuple[str, ...]:
    """Return deterministic contract violations for one feature value."""
    if value.availability is Availability.INVALID:
        return ("availability is INVALID",)
    if value.availability is not Availability.VALUE:
        return ()
    errors: list[str] = []
    if value.unit != definition.unit:
        errors.append(f"unit must be {definition.unit!r}, got {value.unit!r}")
    raw = value.value
    if definition.dtype == "integer" and (not isinstance(raw, int) or isinstance(raw, bool)):
        errors.append("value must be an integer")
    elif definition.dtype in {"number", "ratio"} and not _is_number(raw):
        errors.append("value must be a finite number")
    elif definition.dtype == "boolean" and not isinstance(raw, bool):
        errors.append("value must be a boolean")
    if _is_number(raw):
        numeric = float(raw)
        if numeric != numeric or numeric in {float("inf"), float("-inf")}:
            errors.append("value must be finite")
        if numeric < 0 and definition.dtype in {"integer", "number", "ratio"}:
            errors.append("value must not be negative")
        if numeric == 0 and not definition.zero_is_valid:
            errors.append("zero is not valid for this feature")
        if definition.dtype == "ratio" and not 0 <= numeric <= 1:
            errors.append("ratio must be between 0 and 1")
    return tuple(errors)


def _derived_unknown(unit: str, source_path: str, observed_at: str | None) -> ObservationValue:
    return ObservationValue.unknown(unit=unit, source_path=source_path, observed_at=observed_at,
                                    quality_status="DERIVATION_INPUT_UNKNOWN")


def _derived_invalid(unit: str, source_path: str) -> ObservationValue:
    return ObservationValue.invalid(unit=unit, source_path=source_path,
                                    quality_status="DERIVATION_INPUT_INVALID")


def _observed_at(values: tuple[ObservationValue, ...]) -> str | None:
    stamps = {value.observed_at for value in values if value.observed_at}
    return next(iter(stamps)) if len(stamps) == 1 else None


def derive_core_features(values: Mapping[str, ObservationValue]) -> dict[str, ObservationValue]:
    """Derive the two CORE ratios without imputing missing data with zero."""
    buy = values.get("buy_count_24h")
    sell = values.get("sell_count_24h")
    volume = values.get("volume_24h_usd")
    swaps = values.get("swap_count_24h")
    result: dict[str, ObservationValue] = {}

    buy_source = "derived:buy_tx_share_24h"
    if buy is None or sell is None or buy.availability is not Availability.VALUE or sell.availability is not Availability.VALUE:
        result["buy_tx_share_24h"] = _derived_unknown("ratio", buy_source, _observed_at(tuple(v for v in (buy, sell) if v)))
    elif not _is_number(buy.value) or not _is_number(sell.value) or buy.value < 0 or sell.value < 0:
        result["buy_tx_share_24h"] = _derived_invalid("ratio", buy_source)
    elif buy.value + sell.value <= 0:
        result["buy_tx_share_24h"] = _derived_unknown("ratio", buy_source, _observed_at((buy, sell)))
    else:
        result["buy_tx_share_24h"] = ObservationValue.observed(
            buy.value / (buy.value + sell.value), unit="ratio", source_path=buy_source,
            observed_at=_observed_at((buy, sell)), derivation_version=DERIVATION_VERSION,
            quality_status="DERIVED",
        )

    average_source = "derived:average_swap_usd_24h"
    if volume is None or swaps is None or volume.availability is not Availability.VALUE or swaps.availability is not Availability.VALUE:
        result["average_swap_usd_24h"] = _derived_unknown("USD", average_source, _observed_at(tuple(v for v in (volume, swaps) if v)))
    elif not _is_number(volume.value) or not _is_number(swaps.value) or volume.value < 0 or swaps.value < 0:
        result["average_swap_usd_24h"] = _derived_invalid("USD", average_source)
    elif swaps.value <= 0:
        result["average_swap_usd_24h"] = _derived_unknown("USD", average_source, _observed_at((volume, swaps)))
    else:
        result["average_swap_usd_24h"] = ObservationValue.observed(
            volume.value / swaps.value, unit="USD", source_path=average_source,
            observed_at=_observed_at((volume, swaps)), derivation_version=DERIVATION_VERSION,
            quality_status="DERIVED",
        )
    return result


def derive_market_cap_delta_pct(current: ObservationValue | None,
                                previous: ObservationValue | None) -> ObservationValue:
    """Derive a temporal delta only from two observed, positive market caps."""
    source = "derived:market_cap_delta_pct"
    if current is None or previous is None or current.availability is not Availability.VALUE or previous.availability is not Availability.VALUE:
        return _derived_unknown("percent", source, _observed_at(tuple(v for v in (current, previous) if v)))
    if (not _is_number(current.value) or not _is_number(previous.value)
            or current.value <= 0 or previous.value <= 0):
        return _derived_invalid("percent", source)
    return ObservationValue.observed(
        ((current.value / previous.value) - 1.0) * 100.0,
        unit="percent",
        source_path=source,
        observed_at=_observed_at((current, previous)),
        derivation_version="temporal-derived/v1",
        quality_status="DERIVED",
    )


__all__ = [
    "Availability", "ObservationValue", "derive_core_features", "derive_market_cap_delta_pct",
    "validate_observation_value",
]
