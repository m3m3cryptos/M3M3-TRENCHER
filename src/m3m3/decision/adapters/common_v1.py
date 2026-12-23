"""Shared, side-effect-free source binding primitives for V6.7.1b."""
from __future__ import annotations

from dataclasses import dataclass, fields, is_dataclass
from datetime import datetime
from decimal import Decimal
from enum import Enum
import hashlib
import json
import math
from numbers import Real
import re
from typing import Any, Mapping

from m3m3.decision.signal_contract_v1 import (
    SUPPORTED_IDENTITIES,
    SignalNamespaceV1,
    SignalStatus,
    SignalValueV1,
    canonical_utc,
    parse_utc,
)


SOURCE_BINDING_SCHEMA_VERSION = "m3m3-signal-source-binding/v1"
CHAIN_ALIASES = {
    "sol": "solana",
    "solana": "solana",
    "solana:mainnet": "solana",
    "robinhood": "robinhood",
    "robinhood:mainnet": "robinhood",
}


class SignalSourceIdentityError(ValueError):
    """A source cannot be safely attached to the requested evaluation identity."""


@dataclass(frozen=True)
class SignalEvaluationIdentityV1:
    chain: str
    network: str
    token_address: str

    def __post_init__(self) -> None:
        chain = canonical_source_chain(self.chain)
        network = str(self.network or "").strip().lower()
        token = str(self.token_address or "").strip()
        if (chain, network) not in SUPPORTED_IDENTITIES:
            raise ValueError("unsupported signal evaluation identity")
        if not token:
            raise ValueError("token_address is required")
        object.__setattr__(self, "chain", chain)
        object.__setattr__(self, "network", network)
        object.__setattr__(self, "token_address", token)


@dataclass(frozen=True)
class SignalSourceBindingV1:
    """Explicit identity/time/provenance envelope for one existing source."""

    chain: str
    network: str
    token_address: str
    observed_at_utc: str | None
    source_name: str
    source_version: str
    source_identity: str
    payload: Any
    source_digest: str | None = None
    schema_version: str = SOURCE_BINDING_SCHEMA_VERSION
    projection_references: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        identity = SignalEvaluationIdentityV1(self.chain, self.network, self.token_address)
        object.__setattr__(self, "chain", identity.chain)
        object.__setattr__(self, "network", identity.network)
        object.__setattr__(self, "token_address", identity.token_address)
        for name in ("source_name", "source_version", "source_identity"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or value != value.strip():
                raise ValueError(f"{name} must be a nonempty trimmed string")
        if self.observed_at_utc is not None:
            object.__setattr__(self, "observed_at_utc", canonical_utc(self.observed_at_utc))
        if self.source_digest is not None and not re.fullmatch(r"[0-9a-f]{64}", self.source_digest):
            raise ValueError("source_digest must be lowercase SHA-256 or None")
        if self.schema_version != SOURCE_BINDING_SCHEMA_VERSION:
            raise ValueError("unsupported source binding schema")

    @property
    def digest(self) -> str:
        return self.source_digest or canonical_source_digest(self.payload)


@dataclass(frozen=True)
class SignalAdapterPolicyV1:
    adapter_version: str
    stale_after_seconds: float
    direct_confidence: float = 0.95
    derived_confidence: float = 0.80
    heuristic_confidence: float = 0.60
    canonical_quality: float = 1.0
    partial_quality: float = 0.75
    applicable_chains: frozenset[str] = frozenset({"solana", "robinhood"})

    def __post_init__(self) -> None:
        if not isinstance(self.adapter_version, str) or not self.adapter_version.strip():
            raise ValueError("adapter_version is required")
        for name in ("stale_after_seconds", "direct_confidence", "derived_confidence",
                     "heuristic_confidence", "canonical_quality", "partial_quality"):
            value = getattr(self, name)
            if (isinstance(value, bool) or not isinstance(value, Real)
                    or not math.isfinite(float(value))):
                raise ValueError(f"{name} must be finite")
            object.__setattr__(self, name, float(value))
        if self.stale_after_seconds < 0:
            raise ValueError("stale_after_seconds must be nonnegative")
        for name in ("direct_confidence", "derived_confidence", "heuristic_confidence",
                     "canonical_quality", "partial_quality"):
            if not 0 <= getattr(self, name) <= 1:
                raise ValueError(f"{name} must be between 0 and 1")
        chains = frozenset(canonical_source_chain(value) for value in self.applicable_chains)
        if not chains <= {chain for chain, _ in SUPPORTED_IDENTITIES}:
            raise ValueError("unsupported adapter chain")
        object.__setattr__(self, "applicable_chains", chains)


@dataclass(frozen=True)
class PreparedSignalSourceV1:
    binding: SignalSourceBindingV1
    evaluated_at_utc: str
    policy: SignalAdapterPolicyV1
    status: SignalStatus
    age_seconds: float | None
    source_reference: str


def canonical_source_chain(value: str) -> str:
    chain = str(value or "").strip().lower()
    return CHAIN_ALIASES.get(chain, chain)


def _canonical_payload(value: Any) -> Any:
    if hasattr(value, "to_dict") and callable(value.to_dict):
        return _canonical_payload(value.to_dict())
    if is_dataclass(value):
        return _canonical_payload({field.name: getattr(value, field.name) for field in fields(value)})
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("source Decimal must be finite")
        return format(value, "f")
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("source float must be finite")
        return value
    if isinstance(value, Mapping):
        return {str(key): _canonical_payload(item) for key, item in sorted(value.items(), key=lambda row: str(row[0]))}
    if isinstance(value, (list, tuple, set, frozenset)):
        rows = [_canonical_payload(item) for item in value]
        return sorted(rows, key=lambda item: json.dumps(
            item, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
        ))
    raise ValueError(f"unsupported source payload type: {type(value).__name__}")


def canonical_source_digest(value: Any) -> str:
    payload = json.dumps(
        _canonical_payload(value), sort_keys=True, separators=(",", ":"),
        ensure_ascii=True, allow_nan=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def source_is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, (Mapping, list, tuple, set, frozenset)) and not value)


def _source_reference(binding: SignalSourceBindingV1, policy: SignalAdapterPolicyV1) -> str:
    return (
        f"{binding.source_name}@{binding.source_version}"
        f"|adapter:{policy.adapter_version}"
        f"|identity:{binding.source_identity}"
        f"|sha256:{binding.digest}"
    )


def missing_namespace(component: str) -> SignalNamespaceV1:
    return SignalNamespaceV1(scores={f"{component}_score": SignalValueV1.missing()})


def invalid_namespace(component: str, *, source: str | None = None) -> SignalNamespaceV1:
    return SignalNamespaceV1(scores={f"{component}_score": SignalValueV1.invalid(source=source)})


def not_applicable_namespace(component: str) -> SignalNamespaceV1:
    return SignalNamespaceV1(scores={f"{component}_score": SignalValueV1.not_applicable()})


def prepare_source(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1, component: str,
) -> PreparedSignalSourceV1 | SignalNamespaceV1:
    evaluated = canonical_utc(evaluated_at_utc)
    if identity.chain not in policy.applicable_chains:
        return not_applicable_namespace(component)
    if source is None:
        return missing_namespace(component)
    if not isinstance(source, SignalSourceBindingV1):
        return invalid_namespace(component)
    if (source.chain, source.network, source.token_address) != (
            identity.chain, identity.network, identity.token_address):
        raise SignalSourceIdentityError("source identity does not match signal evaluation identity")
    if source_is_empty(source.payload):
        return missing_namespace(component)
    if source.observed_at_utc is None:
        return invalid_namespace(component, source=f"{source.source_name}@{source.source_version}")
    age = (parse_utc(evaluated) - parse_utc(source.observed_at_utc)).total_seconds()
    if age < 0:
        return invalid_namespace(component, source=f"{source.source_name}@{source.source_version}")
    status = SignalStatus.STALE if age > policy.stale_after_seconds else SignalStatus.AVAILABLE
    try:
        reference = _source_reference(source, policy)
    except (TypeError, ValueError):
        return invalid_namespace(component, source=f"{source.source_name}@{source.source_version}")
    return PreparedSignalSourceV1(source, evaluated, policy, status, age, reference)


def source_signal(
    prepared: PreparedSignalSourceV1, *, value: str | int | float | bool | None = None,
    normalized_score: float | None = None, confidence: float, quality: float,
    observed_at_utc: str | None = None,
) -> SignalValueV1:
    observed = canonical_utc(observed_at_utc or prepared.binding.observed_at_utc)
    age = (parse_utc(prepared.evaluated_at_utc) - parse_utc(observed)).total_seconds()
    if age < 0:
        return SignalValueV1.invalid(source=prepared.source_reference)
    status = SignalStatus.STALE if (
        prepared.status is SignalStatus.STALE or age > prepared.policy.stale_after_seconds
    ) else SignalStatus.AVAILABLE
    return SignalValueV1(
        value, normalized_score, confidence, observed, prepared.source_reference,
        quality, age, status,
    )


def finite_number(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, Real | Decimal):
        raise ValueError(f"{name} must be numeric")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{name} must be finite")
    return result


def verify_nested_identity(
    *, source_chain: str, token_address: str, identity: SignalEvaluationIdentityV1,
) -> None:
    if (canonical_source_chain(source_chain), token_address) != (identity.chain, identity.token_address):
        raise SignalSourceIdentityError("nested source identity does not match signal evaluation identity")


def namespace_status(namespace: SignalNamespaceV1) -> str:
    statuses = [value.status for value in (*namespace.facts.values(), *namespace.scores.values())]
    if any(value is SignalStatus.INVALID for value in statuses):
        return "INVALID"
    if any(value is SignalStatus.AVAILABLE for value in statuses):
        return "CONNECTED"
    if any(value is SignalStatus.STALE for value in statuses):
        return "STALE"
    if statuses and all(value is SignalStatus.NOT_APPLICABLE for value in statuses):
        return "NOT_APPLICABLE"
    return "MISSING"


def merge_namespaces(*namespaces: SignalNamespaceV1) -> SignalNamespaceV1:
    facts = {}
    scores = {}
    extensions = {}
    negative = set()
    positive = set()
    for namespace in namespaces:
        if not isinstance(namespace, SignalNamespaceV1):
            raise ValueError("validated signal namespaces required")
        for target, values, label in (
            (facts, namespace.facts, "fact"),
            (scores, namespace.scores, "score"),
            (extensions, namespace.extensions, "extension"),
        ):
            collisions = set(target) & set(values)
            if collisions:
                raise ValueError(f"duplicate {label} signals: {sorted(collisions)}")
            target.update(values)
        negative.update(namespace.hard_negative_flags)
        positive.update(namespace.hard_positive_flags)
    return SignalNamespaceV1(
        facts=facts, scores=scores, extensions=extensions,
        hard_negative_flags=tuple(sorted(negative)), hard_positive_flags=tuple(sorted(positive)),
    )


__all__ = [
    "SOURCE_BINDING_SCHEMA_VERSION", "PreparedSignalSourceV1", "SignalAdapterPolicyV1",
    "SignalEvaluationIdentityV1", "SignalSourceBindingV1", "SignalSourceIdentityError",
    "canonical_source_chain", "canonical_source_digest", "finite_number", "invalid_namespace",
    "merge_namespaces", "missing_namespace", "namespace_status", "not_applicable_namespace", "prepare_source",
    "source_signal", "verify_nested_identity",
]
