"""Versioned contracts for source-independent shadow market discovery.

The contracts in this module are deliberately read-only.  A discovery
provider may describe market evidence, but it cannot expose signing, order, or
transaction-submission capabilities.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType
from typing import Any, Mapping, Protocol, runtime_checkable

from m3m3.data_contract import NormalizedObservationV1
from m3m3.data_contract.quality import DataQualityEvaluation
from m3m3.events.wallet_v1 import utc_timestamp


MARKET_PROVIDER_SCHEMA_V1 = "m3m3-market-discovery-provider/v1"


class MarketProviderStatusV1(str, Enum):
    AVAILABLE = "AVAILABLE"
    DEGRADED = "DEGRADED"
    UNAVAILABLE = "UNAVAILABLE"
    DISABLED = "DISABLED"
    INVALID = "INVALID"


class MarketProviderWarningCodeV1(str, Enum):
    GMGN_PROVIDER_DISABLED = "GMGN_PROVIDER_DISABLED"
    GMGN_AUTH_FAILED = "GMGN_AUTH_FAILED"
    GMGN_RATE_LIMITED = "GMGN_RATE_LIMITED"
    GMGN_PROVIDER_DEGRADED = "GMGN_PROVIDER_DEGRADED"
    NATIVE_DISCOVERY_FAILED = "NATIVE_DISCOVERY_FAILED"
    ALL_DISCOVERY_PROVIDERS_UNAVAILABLE = "ALL_DISCOVERY_PROVIDERS_UNAVAILABLE"
    FUSION_INPUT_INSUFFICIENT = "FUSION_INPUT_INSUFFICIENT"
    SOURCE_PROVENANCE_MISSING = "SOURCE_PROVENANCE_MISSING"


class MarketProviderInvalidObservationV1(ValueError):
    """Fail-closed provider evidence that cannot establish source identity."""

    warning_code = MarketProviderWarningCodeV1.SOURCE_PROVENANCE_MISSING


@dataclass(frozen=True)
class MarketDiscoveryObservationV1:
    """Provider-neutral market observation prior to canonical normalization."""

    source_name: str
    source_version: str
    source_identity: str
    chain: str
    network: str
    token_address: str
    observed_at_utc: str
    available_at_utc: str
    fields: Mapping[str, Any]
    field_provenance: Mapping[str, str]
    quality_metadata: Mapping[str, Any]
    schema_version: str = MARKET_PROVIDER_SCHEMA_V1

    def __post_init__(self) -> None:
        for name in (
            "source_name", "source_version", "source_identity", "chain",
            "network", "token_address",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} is required")
        object.__setattr__(self, "observed_at_utc", utc_timestamp(self.observed_at_utc))
        object.__setattr__(self, "available_at_utc", utc_timestamp(self.available_at_utc))
        if self.schema_version != MARKET_PROVIDER_SCHEMA_V1:
            raise ValueError("unsupported market discovery provider schema")
        object.__setattr__(self, "fields", MappingProxyType(dict(self.fields)))
        object.__setattr__(
            self, "field_provenance", MappingProxyType(dict(self.field_provenance)),
        )
        object.__setattr__(
            self, "quality_metadata", MappingProxyType(dict(self.quality_metadata)),
        )


@dataclass(frozen=True)
class MarketDiscoveryBatchV1:
    provider_name: str
    provider_version: str
    status: MarketProviderStatusV1
    observations: tuple[MarketDiscoveryObservationV1, ...]
    attempts: int = 0
    failures: int = 0
    rate_limits: int = 0
    auth_failures: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.status, MarketProviderStatusV1):
            object.__setattr__(self, "status", MarketProviderStatusV1(self.status))
        if any(value < 0 for value in (
            self.attempts, self.failures, self.rate_limits, self.auth_failures,
        )):
            raise ValueError("provider counters must be nonnegative")
        object.__setattr__(self, "observations", tuple(self.observations))


@runtime_checkable
class MarketDiscoveryProviderV1(Protocol):
    """Minimal provider interface; implementations perform read-only discovery."""

    provider_name: str
    provider_version: str

    def discover(self, *, chain: str, lane: str) -> MarketDiscoveryBatchV1: ...


@dataclass(frozen=True)
class CanonicalMarketObservationCandidateV1:
    """Fully traceable normalized observation ready for shadow persistence."""

    observation: NormalizedObservationV1
    quality: DataQualityEvaluation
    raw_hash: str
    canonical_raw_json: str
    raw_reference: str | None
    source_stream_id: str | None = None


__all__ = [
    "CanonicalMarketObservationCandidateV1",
    "MARKET_PROVIDER_SCHEMA_V1",
    "MarketDiscoveryBatchV1",
    "MarketDiscoveryObservationV1",
    "MarketDiscoveryProviderV1",
    "MarketProviderInvalidObservationV1",
    "MarketProviderStatusV1",
    "MarketProviderWarningCodeV1",
]
