from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path

import pytest

from m3m3.data_contract import (
    Availability,
    FEATURE_CONTRACT_ID,
    NORMALIZATION_SCHEMA_VERSION,
    QualityState,
)
from m3m3.ingestion.gmgn.v1 import (
    GMGN_DISCOVERY_RAW_SCHEMA_VERSION,
    GMGN_TOKEN_INFO_DIRECT_RAW_SCHEMA_VERSION,
    GMGN_TOKEN_INFO_RAW_SCHEMA_VERSION,
    GMGN_V1_PARSER_VERSION,
    canonical_raw_json,
    normalize_gmgn_payload_v1,
    raw_payload_hash,
)


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def payload(name: str):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def normalize(data, **kwargs):
    return normalize_gmgn_payload_v1(
        data,
        captured_at_utc="2026-01-01T00:00:00Z",
        ingested_at_utc="2026-01-01T00:00:01Z",
        **kwargs,
    )


def test_sol_adapter_extracts_numeric_strings_nested_price_and_provenance():
    data = payload("gmgn_v1_sol_adapter.json")
    data["provider_observed_at"] = "2025-12-31T23:59:59+00:00"
    candidate = normalize(data)
    observation = candidate.observation
    assert observation.identity.chain == "sol"
    assert observation.provenance.source_provider == "GMGN"
    assert observation.provenance.source_identifier == "GMGN:token/info"
    assert observation.provenance.parser_version == GMGN_V1_PARSER_VERSION
    assert observation.provenance.raw_schema_version == GMGN_TOKEN_INFO_RAW_SCHEMA_VERSION
    assert observation.provenance.normalization_schema_version == NORMALIZATION_SCHEMA_VERSION
    assert observation.provenance.feature_contract_version == FEATURE_CONTRACT_ID
    assert observation.time.captured_at_utc == "2026-01-01T00:00:00Z"
    assert observation.time.provider_observed_at == "2025-12-31T23:59:59Z"
    assert observation.time.ingested_at_utc == "2026-01-01T00:00:01Z"
    assert observation.features["liquidity_usd"].value == 1250.5
    assert observation.features["liquidity_usd"].quality_status == "COERCED_STRING"
    assert observation.features["price_usd"].value == 0.0000125
    assert observation.features["price_usd"].source_path == "$.normalized.market.price.price"
    assert observation.features["market_cap_usd"].availability is Availability.UNKNOWN
    assert observation.features["buy_tx_share_24h"].value == 0.6
    assert observation.features["average_swap_usd_24h"].value == 60.0
    assert candidate.quality.state is QualityState.ACCEPT


def test_robinhood_adapter_uses_scalar_price_and_preserves_explicit_zero():
    candidate = normalize(payload("gmgn_v1_robinhood_adapter.json"))
    features = candidate.observation.features
    assert candidate.observation.identity.chain == "robinhood"
    assert candidate.observation.provenance.raw_schema_version == GMGN_TOKEN_INFO_RAW_SCHEMA_VERSION
    assert features["price_usd"].source_path == "$.normalized.market.price"
    assert features["price_usd"].value == 0.00042
    assert features["market_cap_usd"].value == 15000.25
    assert features["holder_count"].availability is Availability.VALUE and features["holder_count"].value == 0
    assert features["volume_24h_usd"].availability is Availability.VALUE and features["volume_24h_usd"].value == 0.0
    assert features["liquidity_usd"].availability is Availability.INVALID
    assert features["buy_tx_share_24h"].availability is Availability.UNKNOWN
    assert candidate.quality.state is QualityState.REJECT


def test_discovery_mapping_uses_flat_real_payload_paths_without_legacy_fallbacks():
    candidate = normalize(payload("gmgn_v1_sol_discovery.json"))
    features = candidate.observation.features
    assert candidate.observation.provenance.raw_schema_version == GMGN_DISCOVERY_RAW_SCHEMA_VERSION
    assert features["liquidity_usd"].source_path == "$.liquidity"
    assert features["volume_1h_usd"].availability is Availability.UNKNOWN
    assert features["price_usd"].source_path == "$.price"
    assert features["market_cap_usd"].source_path == "$.market_cap"
    assert candidate.quality.state is QualityState.DEGRADED


def test_missing_and_wrong_typed_fields_are_not_coerced_to_zero():
    data = payload("gmgn_v1_sol_adapter.json")
    del data["normalized"]["flow"]["volume_24h"]
    data["normalized"]["market"]["holder_count"] = {"unexpected": 12}
    candidate = normalize(data)
    features = candidate.observation.features
    assert features["volume_24h_usd"].availability is Availability.UNKNOWN
    assert features["holder_count"].availability is Availability.INVALID
    assert candidate.quality.state is QualityState.REJECT


def test_raw_hash_is_deterministic_and_observation_identity_is_stable():
    data = payload("gmgn_v1_sol_adapter.json")
    reordered = {key: data[key] for key in reversed(list(data))}
    assert canonical_raw_json(data) == canonical_raw_json(reordered)
    assert raw_payload_hash(data) == raw_payload_hash(reordered)
    first = normalize(data)
    second = normalize(reordered)
    assert first.raw_hash == second.raw_hash
    assert first.observation.identity.observation_id == second.observation.identity.observation_id


def test_normalizer_rejects_conflicting_explicit_chain():
    with pytest.raises(ValueError, match="does not match"):
        normalize(payload("gmgn_v1_sol_adapter.json"), chain="robinhood")


def test_normalizer_requires_an_explicit_timezone_aware_capture_time():
    with pytest.raises(ValueError, match="UTC offset"):
        normalize_gmgn_payload_v1(
            payload("gmgn_v1_sol_adapter.json"),
            captured_at_utc="2026-01-01T00:00:00",
            ingested_at_utc="2026-01-01T00:00:01Z",
        )


def test_direct_sol_token_info_maps_nested_flow_and_explicit_market_cap():
    candidate = normalize(payload("gmgn_v1_sol_token_info.json"), chain="sol")
    observation = candidate.observation
    features = observation.features
    assert observation.provenance.source_identifier == "GMGN:token/info"
    assert observation.provenance.raw_schema_version == GMGN_TOKEN_INFO_DIRECT_RAW_SCHEMA_VERSION
    assert features["volume_24h_usd"].source_path == "$.price.volume_24h"
    assert features["volume_1h_usd"].source_path == "$.price.volume_1h"
    assert features["volume_1h_usd"].value == 80.0
    assert features["price_usd"].source_path == "$.price.price"
    assert features["market_cap_usd"].value == 25000.25
    assert features["buy_tx_share_24h"].value == 0.6
    assert features["average_swap_usd_24h"].value == 60.0
    assert candidate.quality.state is QualityState.ACCEPT


def test_direct_robinhood_token_info_preserves_explicit_zero_and_missing_market_cap():
    candidate = normalize(payload("gmgn_v1_robinhood_token_info.json"), chain="robinhood")
    features = candidate.observation.features
    assert candidate.observation.provenance.source_identifier == "GMGN:token/info"
    assert features["volume_1h_usd"].availability is Availability.VALUE
    assert features["volume_1h_usd"].value == 0.0
    assert features["liquidity_usd"].availability is Availability.INVALID
    assert features["price_usd"].availability is Availability.INVALID
    assert features["market_cap_usd"].availability is Availability.UNKNOWN
