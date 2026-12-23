from __future__ import annotations

from m3m3.data_contract import (
    FEATURE_CONTRACT_ID,
    NORMALIZATION_SCHEMA_VERSION,
    NormalizedObservationV1,
    ObservationIdentity,
    ObservationProvenance,
    ObservationTimes,
    ObservationValue,
    derive_core_features,
)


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


def _observation(features=None, *, chain="sol", contract=FEATURE_CONTRACT_ID):
    return NormalizedObservationV1(
        identity=ObservationIdentity("obs-1", chain, "address-1", symbol="M3"),
        time=ObservationTimes("2026-01-01T00:00:00Z", None, "2026-01-01T00:00:01Z"),
        provenance=ObservationProvenance("gmgn", "token/info", "parser/v1", "raw/v1", NORMALIZATION_SCHEMA_VERSION, contract),
        features=features or _base_features(),
    )


def test_normalized_observation_v1_validates_complete_core_observation():
    assert _observation().validate() == ()


def test_normalized_observation_reports_identity_chain_and_core_errors():
    features = _base_features()
    del features["volume_1h_usd"]
    errors = _observation(features, chain="unknown").validate()
    assert "identity.chain is unsupported" in errors
    assert "missing core feature: volume_1h_usd" in errors


def test_normalized_observation_reports_incompatible_provenance_contract():
    errors = _observation(contract="another-contract/v1").validate()
    assert "provenance is incomplete or references an incompatible contract version" in errors
