from __future__ import annotations

from m3m3.data_contract import Availability, ObservationValue, derive_core_features
from m3m3.data_contract.observation import derive_market_cap_delta_pct, validate_observation_value
from m3m3.data_contract.features import FEATURE_REGISTRY
from m3m3.ml.labels.builder import build_labels


def observed(value, unit):
    return ObservationValue.observed(value, unit=unit, source_path="provider.field", observed_at="2026-01-01T00:00:00Z")


def test_observed_count_and_volume_zero_are_not_unknown():
    count = observed(0, "count")
    volume = observed(0.0, "USD")
    assert count.availability is Availability.VALUE
    assert volume.availability is Availability.VALUE
    assert count.value == 0 and volume.value == 0.0
    assert ObservationValue.unknown(unit="count").availability is Availability.UNKNOWN
    assert not validate_observation_value(FEATURE_REGISTRY["buy_count_24h"], count)
    assert not validate_observation_value(FEATURE_REGISTRY["volume_24h_usd"], volume)


def test_zero_price_and_market_cap_are_invalid_for_their_contract_definitions():
    zero_price = observed(0.0, "USD")
    zero_market_cap = observed(0.0, "USD")
    assert "zero is not valid for this feature" in validate_observation_value(FEATURE_REGISTRY["price_usd"], zero_price)
    assert "zero is not valid for this feature" in validate_observation_value(FEATURE_REGISTRY["market_cap_usd"], zero_market_cap)


def test_core_ratios_do_not_turn_missing_or_zero_denominators_into_zero():
    derived = derive_core_features({
        "buy_count_24h": observed(2, "count"),
        "sell_count_24h": ObservationValue.unknown(unit="count"),
        "volume_24h_usd": observed(100.0, "USD"),
        "swap_count_24h": observed(0, "count"),
    })
    assert derived["buy_tx_share_24h"].availability is Availability.UNKNOWN
    assert derived["average_swap_usd_24h"].availability is Availability.UNKNOWN


def test_core_derivations_preserve_observed_zero_numerator():
    derived = derive_core_features({
        "buy_count_24h": observed(0, "count"),
        "sell_count_24h": observed(4, "count"),
        "volume_24h_usd": observed(0.0, "USD"),
        "swap_count_24h": observed(4, "count"),
    })
    assert derived["buy_tx_share_24h"].value == 0.0
    assert derived["average_swap_usd_24h"].value == 0.0
    assert all(value.derivation_version == "core-derived/v1" for value in derived.values())


def test_delta_without_previous_observation_is_unknown():
    current = observed(120.0, "USD")
    assert derive_market_cap_delta_pct(current, None).availability is Availability.UNKNOWN


def test_security_unknown_is_not_false_and_not_applicable_is_not_unknown():
    security = ObservationValue.unknown(unit="boolean")
    false_value = observed(False, "boolean")
    not_applicable = ObservationValue.not_applicable(unit="boolean")
    assert security.availability is Availability.UNKNOWN
    assert false_value.availability is Availability.VALUE and false_value.value is False
    assert not_applicable.availability is Availability.NOT_APPLICABLE
    assert not_applicable.availability is not security.availability


def test_label_unavailable_remains_distinct_from_negative_target():
    dataset = [{"token_id": 1, "snapshot_id": 1, "timestamp": "2026-01-01T00:00:00", "chain": "sol"}]
    labels, _ = build_labels(dataset, [{"id": 1, "token_id": 1, "timestamp": "2026-01-01T00:00:00", "market_cap": 100.0}])
    assert labels[0]["future_300s_available"] == 0
    assert labels[0]["future_300s_hit_20pct"] == 0
    assert "future_300s_available" in labels[0]
