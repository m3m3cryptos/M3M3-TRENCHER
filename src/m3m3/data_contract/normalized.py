"""Normalized observation V1, intentionally isolated from legacy adapters."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Mapping

from .features import CORE_FEATURE_NAMES, FEATURE_CONTRACT_ID, FEATURE_REGISTRY, SUPPORTED_CHAINS
from .observation import ObservationValue, validate_observation_value


NORMALIZATION_SCHEMA_VERSION = "m3m3-normalized-observation/v1"


def _is_utc(value: str | None) -> bool:
    if not value:
        return False
    try:
        text = value[:-1] + "+00:00" if value.endswith("Z") else value
        return datetime.fromisoformat(text).utcoffset() == timedelta(0)
    except ValueError:
        return False


@dataclass(frozen=True)
class ObservationIdentity:
    observation_id: str
    chain: str
    address: str
    symbol: str | None = None
    name: str | None = None
    provider_token_id: str | None = None

    def validate(self) -> tuple[str, ...]:
        errors: list[str] = []
        if not isinstance(self.observation_id, str) or not self.observation_id.strip():
            errors.append("identity.observation_id is required")
        if not isinstance(self.chain, str) or self.chain.upper() not in SUPPORTED_CHAINS:
            errors.append("identity.chain is unsupported")
        if not isinstance(self.address, str) or not self.address.strip():
            errors.append("identity.address is required")
        return tuple(errors)


@dataclass(frozen=True)
class ObservationTimes:
    captured_at_utc: str
    provider_observed_at: str | None
    ingested_at_utc: str

    def validate(self) -> tuple[str, ...]:
        errors: list[str] = []
        if not _is_utc(self.captured_at_utc):
            errors.append("time.captured_at_utc must be timezone-aware ISO-8601")
        if self.provider_observed_at is not None and not _is_utc(self.provider_observed_at):
            errors.append("time.provider_observed_at must be timezone-aware ISO-8601")
        if not _is_utc(self.ingested_at_utc):
            errors.append("time.ingested_at_utc must be timezone-aware ISO-8601")
        return tuple(errors)


@dataclass(frozen=True)
class ObservationProvenance:
    source_provider: str
    source_identifier: str
    parser_version: str
    raw_schema_version: str
    normalization_schema_version: str
    feature_contract_version: str

    def complete(self) -> bool:
        fields = (
            self.source_provider, self.source_identifier, self.parser_version, self.raw_schema_version,
            self.normalization_schema_version, self.feature_contract_version,
        )
        return all(isinstance(value, str) and value.strip() for value in fields) and (
            self.normalization_schema_version == NORMALIZATION_SCHEMA_VERSION
            and self.feature_contract_version == FEATURE_CONTRACT_ID
        )

    def validate(self) -> tuple[str, ...]:
        if self.complete():
            return ()
        return ("provenance is incomplete or references an incompatible contract version",)


@dataclass(frozen=True)
class NormalizedObservationV1:
    """The extensible V1 payload for future collection and inference.

    It accepts unavailable core values so a quality evaluator can classify the
    observation; it never silently upgrades such an observation to acceptable.
    """

    identity: ObservationIdentity
    time: ObservationTimes
    provenance: ObservationProvenance
    features: Mapping[str, ObservationValue]

    def __post_init__(self) -> None:
        object.__setattr__(self, "features", MappingProxyType(dict(self.features)))

    def validate(self) -> tuple[str, ...]:
        errors = list(self.identity.validate()) + list(self.time.validate()) + list(self.provenance.validate())
        for name in CORE_FEATURE_NAMES:
            if name not in self.features:
                errors.append(f"missing core feature: {name}")
        chain = self.identity.chain.upper() if isinstance(self.identity.chain, str) else ""
        for name, value in self.features.items():
            definition = FEATURE_REGISTRY.get(name)
            if definition is None:
                errors.append(f"unknown feature: {name}")
                continue
            if chain in SUPPORTED_CHAINS and chain not in definition.applicable_chains:
                errors.append(f"feature not applicable to chain: {name}")
            errors.extend(f"{name}: {error}" for error in validate_observation_value(definition, value))
        return tuple(errors)


__all__ = [
    "NORMALIZATION_SCHEMA_VERSION", "NormalizedObservationV1", "ObservationIdentity",
    "ObservationProvenance", "ObservationTimes",
]
