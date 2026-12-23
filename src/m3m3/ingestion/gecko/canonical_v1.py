"""Adapt Gecko DEX pool evidence to the canonical shadow market contract."""
from __future__ import annotations

from hashlib import sha256
from dataclasses import replace
import json
from typing import Any, Mapping

from m3m3.data_contract import (
    FEATURE_CONTRACT_ID,
    NORMALIZATION_SCHEMA_VERSION,
    NormalizedObservationV1,
    ObservationIdentity,
    ObservationProvenance,
    ObservationTimes,
    ObservationValue,
    derive_core_features,
    evaluate_data_quality,
)
from m3m3.ingestion.market_provider_v1 import (
    CanonicalMarketObservationCandidateV1,
    MarketDiscoveryObservationV1,
    MarketProviderInvalidObservationV1,
)
from m3m3.data_contract.features import GECKO_SWAP_COUNT_REDUCER

from .normalizer import GeckoPoolObservation, SCHEMA_VERSION


GECKO_CANONICAL_PARSER_VERSION = "gecko-canonical-market/v1"
GECKO_POOL_SOURCE_IDENTIFIER = "GECKO:pool"
GECKO_PROVIDER_VERSION = "geckoterminal-public-api/20230203"


def _canonical_json(value: Mapping[str, Any]) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False,
    )


def _value(
    value: Any | None, *, unit: str, path: str, observed_at: str,
) -> ObservationValue:
    if value is None:
        return ObservationValue.unknown(
            unit=unit, source_path=path, observed_at=observed_at,
            quality_status="GECKO_SOURCE_MISSING",
        )
    return ObservationValue.observed(
        value, unit=unit, source_path=path, observed_at=observed_at,
        quality_status="GECKO_OBSERVED",
    )


def discovery_observation_v1(
    observation: GeckoPoolObservation,
    *, available_at_utc: str | None = None,
) -> MarketDiscoveryObservationV1:
    fields = {
        "price_usd": observation.base_token_price_usd,
        "market_cap_usd": observation.market_cap_usd,
        "liquidity_usd": observation.reserve_usd,
        "volume_1h_usd": observation.volume_h1_usd,
        "volume_24h_usd": observation.volume_h24_usd,
        "buy_count_24h": observation.buys_h24,
        "sell_count_24h": observation.sells_h24,
        "swap_count_24h": (
            None
            if observation.buys_h24 is None or observation.sells_h24 is None
            else observation.buys_h24 + observation.sells_h24
        ),
        "holder_count": None,
    }
    paths = {
        "price_usd": "$.data[].attributes.base_token_price_usd",
        "market_cap_usd": "$.data[].attributes.market_cap_usd",
        "liquidity_usd": "$.data[].attributes.reserve_in_usd",
        "volume_1h_usd": "$.data[].attributes.volume_usd.h1",
        "volume_24h_usd": "$.data[].attributes.volume_usd.h24",
        "buy_count_24h": "$.data[].attributes.transactions.h24.buys",
        "sell_count_24h": "$.data[].attributes.transactions.h24.sells",
        "swap_count_24h": "$.data[].attributes.transactions.h24",
        "holder_count": "$.data[].attributes.holder_count",
    }
    if not observation.base_token_address:
        raise MarketProviderInvalidObservationV1(
            "Gecko pool observation lacks base token identity provenance",
        )
    return MarketDiscoveryObservationV1(
        source_name="GECKOTERMINAL",
        source_version=GECKO_PROVIDER_VERSION,
        source_identity=observation.pool_id,
        chain=observation.chain,
        network=observation.network,
        token_address=observation.base_token_address,
        observed_at_utc=observation.observed_at_utc,
        available_at_utc=available_at_utc or observation.observed_at_utc,
        fields=fields,
        field_provenance=paths,
        quality_metadata={
            "view": observation.view,
            "pool_id": observation.pool_id,
            "pool_address": observation.pool_address,
            "dex_id": observation.dex_id,
        },
    )


def normalize_gecko_pool_v1(
    observation: GeckoPoolObservation,
    *,
    raw_payload: Mapping[str, Any],
    available_at_utc: str | None = None,
) -> CanonicalMarketObservationCandidateV1:
    """Create a canonical observation without imputing absent Gecko fields."""
    source = discovery_observation_v1(observation, available_at_utc=available_at_utc)
    units = {
        "liquidity_usd": "USD",
        "holder_count": "count",
        "volume_24h_usd": "USD",
        "volume_1h_usd": "USD",
        "buy_count_24h": "count",
        "sell_count_24h": "count",
        "swap_count_24h": "count",
        "price_usd": "USD",
        "market_cap_usd": "USD",
    }
    features = {
        name: _value(
            source.fields[name], unit=unit,
            path=source.field_provenance[name],
            observed_at=source.observed_at_utc,
        )
        for name, unit in units.items()
    }
    if source.fields["swap_count_24h"] is not None:
        features["swap_count_24h"] = replace(features["swap_count_24h"], derivation_version=GECKO_SWAP_COUNT_REDUCER)
    features.update(derive_core_features(features))
    normalized = NormalizedObservationV1(
        identity=ObservationIdentity(
            observation_id=observation.observation_id,
            chain=observation.chain,
            address=source.token_address,
            symbol=observation.base_token_symbol,
            name=observation.base_token_name,
            provider_token_id=source.token_address,
        ),
        time=ObservationTimes(
            source.observed_at_utc,
            source.observed_at_utc,
            source.available_at_utc,
        ),
        provenance=ObservationProvenance(
            source_provider=source.source_name,
            source_identifier=GECKO_POOL_SOURCE_IDENTIFIER,
            parser_version=GECKO_CANONICAL_PARSER_VERSION,
            raw_schema_version=SCHEMA_VERSION,
            normalization_schema_version=NORMALIZATION_SCHEMA_VERSION,
            feature_contract_version=FEATURE_CONTRACT_ID,
        ),
        features=features,
    )
    raw_json = _canonical_json(raw_payload)
    raw_hash = sha256(raw_json.encode("utf-8")).hexdigest()
    if raw_hash != observation.raw_hash:
        raise ValueError("Gecko raw evidence hash mismatch")
    return CanonicalMarketObservationCandidateV1(
        normalized,
        evaluate_data_quality(normalized),
        raw_hash,
        raw_json,
        observation.raw_reference,
        source_stream_id=observation.pool_address,
    )


__all__ = [
    "GECKO_CANONICAL_PARSER_VERSION",
    "GECKO_POOL_SOURCE_IDENTIFIER",
    "GECKO_PROVIDER_VERSION",
    "discovery_observation_v1",
    "normalize_gecko_pool_v1",
]
