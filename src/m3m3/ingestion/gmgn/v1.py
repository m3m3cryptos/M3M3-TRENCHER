"""GMGN-to-normalized-observation V1 shadow normalizer.

This module deliberately does not alter the legacy adapter, its SQLite
snapshots, ranking or trading decisions.  Callers provide a capture timestamp
and may persist the returned candidate through ``m3m3.storage.shadow_v1``.
"""
from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
import json
from numbers import Real
from typing import Any, Mapping
from uuid import NAMESPACE_URL, uuid5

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
from m3m3.data_contract.features import FEATURE_REGISTRY
from m3m3.data_contract.observation import validate_observation_value
from m3m3.data_contract.quality import DataQualityEvaluation, FreshnessPolicy, QualityThresholds
from m3m3.ingestion.market_provider_v1 import CanonicalMarketObservationCandidateV1


GMGN_V1_PARSER_VERSION = "gmgn-v1-extractor/v1"
GMGN_DISCOVERY_RAW_SCHEMA_VERSION = "gmgn-discovery-flat/v1"
GMGN_TOKEN_INFO_RAW_SCHEMA_VERSION = "gmgn-token-info-envelope/v1"
GMGN_TOKEN_INFO_DIRECT_RAW_SCHEMA_VERSION = "gmgn-token-info-direct/v1"


ShadowObservationCandidate = CanonicalMarketObservationCandidateV1


def canonical_raw_json(payload: Mapping[str, Any]) -> str:
    """Serialize GMGN JSON deterministically for traceability, never using mtime."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def raw_payload_hash(payload: Mapping[str, Any]) -> str:
    """Return the deterministic SHA-256 evidence hash of a JSON payload."""
    return sha256(canonical_raw_json(payload).encode("utf-8")).hexdigest()


def _canonical_utc(value: str | datetime) -> str:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    else:
        raise TypeError("timestamp must be an ISO-8601 string or datetime")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a UTC offset")
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _optional_utc(value: Any) -> str | None:
    if value is None:
        return None
    try:
        return _canonical_utc(value)
    except (TypeError, ValueError):
        return None


def _path(payload: Mapping[str, Any], path: str) -> tuple[bool, Any]:
    current: Any = payload
    for part in path.removeprefix("$.").split("."):
        if not isinstance(current, Mapping) or part not in current:
            return False, None
        current = current[part]
    return True, current


def _is_adapter_payload(payload: Mapping[str, Any]) -> bool:
    return isinstance(payload.get("normalized"), Mapping)


def _is_direct_token_info_payload(payload: Mapping[str, Any]) -> bool:
    """Recognize the current direct ``gmgn-cli token info --raw`` response."""
    return (
        isinstance(payload.get("price"), Mapping)
        and any(key in payload for key in ("liquidity", "holder_count", "stat"))
    )


def _source_paths(payload: Mapping[str, Any]) -> dict[str, tuple[str, ...]]:
    """Return only semantically equivalent paths for the detected payload shape."""
    if _is_adapter_payload(payload):
        return {
            "address": ("$.normalized.identity.address",), "chain": ("$.normalized.identity.chain",),
            "symbol": ("$.normalized.identity.symbol",), "name": ("$.normalized.identity.name",),
            "liquidity_usd": ("$.normalized.market.liquidity",), "holder_count": ("$.normalized.market.holder_count",),
            "volume_24h_usd": ("$.normalized.flow.volume_24h",), "volume_1h_usd": ("$.normalized.flow.volume_1h",),
            "buy_count_24h": ("$.normalized.flow.buys_24h",), "sell_count_24h": ("$.normalized.flow.sells_24h",),
            "swap_count_24h": ("$.normalized.flow.swaps_24h",),
            # Both forms are the same GMGN price field represented differently by
            # known adapter payloads.  The scalar form has explicit precedence.
            "price_usd": ("$.normalized.market.price", "$.normalized.market.price.price"),
            "market_cap_usd": ("$.normalized.market.market_cap",),
            "provider_observed_at": ("$.provider_observed_at",),
        }
    if _is_direct_token_info_payload(payload):
        return {
            "address": ("$.address",), "chain": ("$.chain",), "symbol": ("$.symbol",), "name": ("$.name",),
            "liquidity_usd": ("$.liquidity",),
            # The top-level field is the provider's direct holder count; the
            # stat copy is used only when that direct field is omitted.
            "holder_count": ("$.holder_count", "$.stat.holder_count"),
            "volume_24h_usd": ("$.price.volume_24h",), "volume_1h_usd": ("$.price.volume_1h",),
            "buy_count_24h": ("$.price.buys_24h",), "sell_count_24h": ("$.price.sells_24h",),
            "swap_count_24h": ("$.price.swaps_24h",), "price_usd": ("$.price.price",),
            # Do not derive market cap from supply and price. ``mc`` is only a
            # documented provider synonym when GMGN returns it explicitly.
            "market_cap_usd": ("$.market_cap", "$.mc"),
            "provider_observed_at": ("$.provider_observed_at",),
        }
    else:
        return {
            "address": ("$.address",), "chain": ("$.chain",), "symbol": ("$.symbol",), "name": ("$.name",),
            "liquidity_usd": ("$.liquidity",), "holder_count": ("$.holder_count",),
            "volume_24h_usd": ("$.volume_24h",), "volume_1h_usd": ("$.volume_1h",),
            "buy_count_24h": ("$.buys_24h",), "sell_count_24h": ("$.sells_24h",),
            "swap_count_24h": ("$.swaps_24h",), "price_usd": ("$.price",),
            "market_cap_usd": ("$.market_cap",), "provider_observed_at": ("$.provider_observed_at",),
        }


def _first_present(payload: Mapping[str, Any], paths: tuple[str, ...]) -> tuple[str | None, Any]:
    for path in paths:
        present, value = _path(payload, path)
        if present:
            return path, value
    return None, None


def _number(raw: Any, dtype: str) -> int | float | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, Real):
        numeric = float(raw)
    elif isinstance(raw, str) and raw.strip():
        try:
            numeric = float(raw.strip())
        except ValueError:
            return None
    else:
        return None
    if numeric != numeric or numeric in {float("inf"), float("-inf")}:
        return None
    if dtype == "integer":
        return int(numeric) if numeric.is_integer() else None
    return numeric


def _extract_value(payload: Mapping[str, Any], name: str, paths: tuple[str, ...], *, observed_at: str) -> ObservationValue:
    definition = FEATURE_REGISTRY[name]
    path: str | None = None
    raw: Any = None
    for candidate_path in paths:
        present, candidate = _path(payload, candidate_path)
        # ``normalized.market.price`` is legitimately either a scalar or a
        # container whose scalar lives at ``.price``.  A container is not an
        # invalid price by itself, so continue only to that documented child.
        if present and isinstance(candidate, Mapping) and candidate_path != paths[-1]:
            continue
        if present:
            path, raw = candidate_path, candidate
            break
    if path is None or raw is None:
        return ObservationValue.unknown(unit=definition.unit, source_path=path, observed_at=observed_at)
    numeric = _number(raw, definition.dtype)
    if numeric is None:
        return ObservationValue.invalid(unit=definition.unit, source_path=path, quality_status="SOURCE_TYPE_INVALID")
    value = ObservationValue.observed(
        numeric,
        unit=definition.unit,
        source_path=path,
        observed_at=observed_at,
        quality_status="COERCED_STRING" if isinstance(raw, str) else "OBSERVED",
    )
    if validate_observation_value(definition, value):
        return ObservationValue.invalid(unit=definition.unit, source_path=path, quality_status="SOURCE_VALUE_INVALID")
    return value


def _text(payload: Mapping[str, Any], paths: tuple[str, ...]) -> str | None:
    _, raw = _first_present(payload, paths)
    return raw.strip() if isinstance(raw, str) and raw.strip() else None


def _detected_endpoint(payload: Mapping[str, Any]) -> str:
    return "GMGN:token/info" if (_is_adapter_payload(payload) or _is_direct_token_info_payload(payload)) else "GMGN:market/trenches"


def _raw_schema_version(payload: Mapping[str, Any]) -> str:
    if _is_adapter_payload(payload):
        return GMGN_TOKEN_INFO_RAW_SCHEMA_VERSION
    if _is_direct_token_info_payload(payload):
        return GMGN_TOKEN_INFO_DIRECT_RAW_SCHEMA_VERSION
    return GMGN_DISCOVERY_RAW_SCHEMA_VERSION


def normalize_gmgn_payload_v1(
    payload: Mapping[str, Any],
    *,
    captured_at_utc: str | datetime,
    chain: str | None = None,
    provider_observed_at: str | datetime | None = None,
    ingested_at_utc: str | datetime | None = None,
    endpoint: str | None = None,
    raw_reference: str | None = None,
    thresholds: QualityThresholds = QualityThresholds(),
    freshness_policy: FreshnessPolicy | None = None,
) -> ShadowObservationCandidate:
    """Normalize a real GMGN payload in shadow mode without legacy side effects."""
    if not isinstance(payload, Mapping):
        raise TypeError("GMGN payload must be a mapping")
    captured = _canonical_utc(captured_at_utc)
    ingested = _canonical_utc(ingested_at_utc or datetime.now(timezone.utc))
    paths = _source_paths(payload)
    payload_chain = _text(payload, paths["chain"])
    selected_chain = str(chain or payload_chain or "").lower()
    if chain is not None and payload_chain is not None and selected_chain != payload_chain.lower():
        raise ValueError("explicit chain does not match payload chain")
    address = _text(payload, paths["address"]) or ""
    raw_json = canonical_raw_json(payload)
    raw_hash = sha256(raw_json.encode("utf-8")).hexdigest()
    observation_id = str(uuid5(NAMESPACE_URL, f"{raw_hash}|{selected_chain}|{address}|{captured}|{endpoint or _detected_endpoint(payload)}"))
    provider_time = _optional_utc(provider_observed_at)
    if provider_time is None:
        _, raw_provider_time = _first_present(payload, paths["provider_observed_at"])
        provider_time = _optional_utc(raw_provider_time)
    features = {
        name: _extract_value(payload, name, paths[name], observed_at=captured)
        for name in (
            "liquidity_usd", "holder_count", "volume_24h_usd", "volume_1h_usd",
            "buy_count_24h", "sell_count_24h", "swap_count_24h", "price_usd", "market_cap_usd",
        )
    }
    features.update(derive_core_features(features))
    observation = NormalizedObservationV1(
        identity=ObservationIdentity(
            observation_id=observation_id,
            chain=selected_chain,
            address=address,
            symbol=_text(payload, paths["symbol"]),
            name=_text(payload, paths["name"]),
            provider_token_id=address or None,
        ),
        time=ObservationTimes(captured, provider_time, ingested),
        provenance=ObservationProvenance(
            source_provider="GMGN",
            source_identifier=endpoint or _detected_endpoint(payload),
            parser_version=GMGN_V1_PARSER_VERSION,
            raw_schema_version=_raw_schema_version(payload),
            normalization_schema_version=NORMALIZATION_SCHEMA_VERSION,
            feature_contract_version=FEATURE_CONTRACT_ID,
        ),
        features=features,
    )
    quality = evaluate_data_quality(observation, thresholds=thresholds, freshness_policy=freshness_policy)
    return ShadowObservationCandidate(observation, quality, raw_hash, raw_json, raw_reference)


__all__ = [
    "GMGN_DISCOVERY_RAW_SCHEMA_VERSION", "GMGN_TOKEN_INFO_DIRECT_RAW_SCHEMA_VERSION",
    "GMGN_TOKEN_INFO_RAW_SCHEMA_VERSION", "GMGN_V1_PARSER_VERSION",
    "ShadowObservationCandidate", "canonical_raw_json", "normalize_gmgn_payload_v1", "raw_payload_hash",
]
