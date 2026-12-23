from __future__ import annotations

from datetime import datetime, timezone

from m3m3.data_contract import (
    FEATURE_CONTRACT_ID,
    NORMALIZATION_SCHEMA_VERSION,
    NormalizedObservationV1,
    ObservationIdentity,
    ObservationProvenance,
    ObservationTimes,
    ObservationValue,
    QualityState,
    derive_core_features,
    evaluate_data_quality,
)
from m3m3.data_contract.quality import FreshnessPolicy, FreshnessState, QualityThresholds


def _base_features():
    features = {
        "liquidity_usd": ObservationValue.observed(1_000.0, unit="USD", source_path="market.liquidity"),
        "holder_count": ObservationValue.observed(10, unit="count", source_path="market.holders"),
        "volume_24h_usd": ObservationValue.observed(500.0, unit="USD", source_path="flow.volume_24h"),
        "volume_1h_usd": ObservationValue.observed(100.0, unit="USD", source_path="flow.volume_1h"),
        "buy_count_24h": ObservationValue.observed(6, unit="count", source_path="flow.buys_24h"),
        "sell_count_24h": ObservationValue.observed(4, unit="count", source_path="flow.sells_24h"),
        "swap_count_24h": ObservationValue.observed(10, unit="count", source_path="flow.swaps_24h"),
    }
    features.update(derive_core_features(features))
    return features


def _observation(features=None):
    return NormalizedObservationV1(
        identity=ObservationIdentity("obs-1", "sol", "address-1"),
        time=ObservationTimes("2026-01-01T00:00:00Z", None, "2026-01-01T00:00:01Z"),
        provenance=ObservationProvenance(
            "gmgn", "token/info", "parser/v1", "raw/v1", NORMALIZATION_SCHEMA_VERSION, FEATURE_CONTRACT_ID,
        ),
        features=features or _base_features(),
    )


def test_quality_accepts_complete_valid_core_with_provenance():
    report = evaluate_data_quality(_observation())
    assert report.state is QualityState.ACCEPT
    assert report.core_feature_coverage_ratio == 1.0
    assert report.source_provenance_complete is True
    assert report.freshness.state is FreshnessState.NOT_EVALUATED


def test_quality_degrades_when_one_noncritical_core_feature_is_unknown():
    features = _base_features()
    features["volume_1h_usd"] = ObservationValue.unknown(unit="USD")
    report = evaluate_data_quality(_observation(features))
    assert report.state is QualityState.DEGRADED
    assert report.core_feature_coverage_ratio == 8 / 9
    assert report.missing_core_features == ("volume_1h_usd",)


def test_quality_rejects_missing_critical_core_and_invalid_units():
    features = _base_features()
    features["liquidity_usd"] = ObservationValue.unknown(unit="USD")
    features["price_usd"] = ObservationValue.observed(0.0, unit="USD")
    report = evaluate_data_quality(_observation(features))
    assert report.state is QualityState.REJECT
    assert "liquidity_usd" in report.missing_core_features
    assert any(item.startswith("price_usd:") for item in report.invalid_feature_types)


def test_source_specific_freshness_is_configurable_not_universal():
    report = evaluate_data_quality(
        _observation(),
        freshness_policy=FreshnessPolicy({"gmgn": 30.0}),
        now=datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc),
    )
    assert report.freshness.state is FreshnessState.STALE
    assert report.state is QualityState.ACCEPT
    rejecting = evaluate_data_quality(
        _observation(),
        thresholds=QualityThresholds(reject_stale_when_policy_configured=True),
        freshness_policy=FreshnessPolicy({"gmgn": 30.0}),
        now=datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc),
    )
    assert rejecting.state is QualityState.REJECT
