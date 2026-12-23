"""Configurable data-quality evaluation for normalized observation V1."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Mapping

from .features import CORE_FEATURE_NAMES, FEATURE_REGISTRY
from .normalized import NormalizedObservationV1
from .observation import Availability, validate_observation_value


class QualityState(str, Enum):
    ACCEPT = "ACCEPT"
    DEGRADED = "DEGRADED"
    REJECT = "REJECT"


class FreshnessState(str, Enum):
    NOT_EVALUATED = "NOT_EVALUATED"
    NOT_CONFIGURED = "NOT_CONFIGURED"
    FRESH = "FRESH"
    STALE = "STALE"
    UNKNOWN = "UNKNOWN"


DEFAULT_CRITICAL_CORE_FEATURES = frozenset({
    "liquidity_usd", "holder_count", "volume_24h_usd", "buy_count_24h",
    "sell_count_24h", "swap_count_24h",
})


@dataclass(frozen=True)
class FreshnessPolicy:
    """Optional source-specific TTL policy; no universal TTL is assumed."""

    max_age_seconds_by_source: Mapping[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class QualityThresholds:
    """Versionable policy inputs rather than hidden classification constants."""

    accept_core_coverage: float = 0.95
    degraded_core_coverage: float = 0.85
    critical_core_features: frozenset[str] = DEFAULT_CRITICAL_CORE_FEATURES
    reject_stale_when_policy_configured: bool = False

    def __post_init__(self) -> None:
        if not 0 <= self.degraded_core_coverage <= self.accept_core_coverage <= 1:
            raise ValueError("coverage thresholds must satisfy 0 <= degraded <= accept <= 1")
        unknown = set(self.critical_core_features) - set(CORE_FEATURE_NAMES)
        if unknown:
            raise ValueError(f"critical core features are not CORE features: {sorted(unknown)}")


@dataclass(frozen=True)
class FreshnessEvaluation:
    state: FreshnessState
    age_seconds: float | None
    configured_max_age_seconds: float | None


@dataclass(frozen=True)
class DataQualityEvaluation:
    feature_coverage_ratio: float
    core_feature_coverage_ratio: float
    optional_feature_coverage_ratio: float
    missing_core_features: tuple[str, ...]
    invalid_feature_types: tuple[str, ...]
    source_provenance_complete: bool
    freshness: FreshnessEvaluation
    state: QualityState
    rejection_reasons: tuple[str, ...]


def evaluate_freshness(observation: NormalizedObservationV1, policy: FreshnessPolicy | None = None,
                       *, now: datetime | None = None) -> FreshnessEvaluation:
    """Evaluate freshness only when a policy names this source provider."""
    if policy is None:
        return FreshnessEvaluation(FreshnessState.NOT_EVALUATED, None, None)
    limit = policy.max_age_seconds_by_source.get(observation.provenance.source_provider)
    if limit is None:
        return FreshnessEvaluation(FreshnessState.NOT_CONFIGURED, None, None)
    try:
        raw = observation.time.captured_at_utc.replace("Z", "+00:00")
        captured = datetime.fromisoformat(raw)
        reference = now or datetime.now(timezone.utc)
        age = max(0.0, (reference - captured.astimezone(timezone.utc)).total_seconds())
    except (TypeError, ValueError):
        return FreshnessEvaluation(FreshnessState.UNKNOWN, None, float(limit))
    return FreshnessEvaluation(FreshnessState.FRESH if age <= limit else FreshnessState.STALE, age, float(limit))


def _is_valid_value(name: str, observation: NormalizedObservationV1) -> bool:
    definition = FEATURE_REGISTRY[name]
    value = observation.features.get(name)
    return value is not None and value.availability is Availability.VALUE and not validate_observation_value(definition, value)


def evaluate_data_quality(observation: NormalizedObservationV1, *,
                          thresholds: QualityThresholds = QualityThresholds(),
                          freshness_policy: FreshnessPolicy | None = None,
                          now: datetime | None = None) -> DataQualityEvaluation:
    """Classify an observation without modifying it or applying trading policy."""
    chain = observation.identity.chain.upper() if isinstance(observation.identity.chain, str) else ""
    applicable = [definition for definition in FEATURE_REGISTRY.values() if chain in definition.applicable_chains]
    core = [definition for definition in applicable if definition.canonical_name in CORE_FEATURE_NAMES]
    optional = [definition for definition in applicable if definition.role.value == "OPTIONAL"]
    valid_names = {definition.canonical_name for definition in applicable if _is_valid_value(definition.canonical_name, observation)}
    invalid: list[str] = []
    for name, value in observation.features.items():
        definition = FEATURE_REGISTRY.get(name)
        if definition is None:
            invalid.append(f"{name}: unknown feature")
        else:
            if chain not in definition.applicable_chains:
                invalid.append(f"{name}: feature is not applicable to chain")
            invalid.extend(f"{name}: {error}" for error in validate_observation_value(definition, value))
    missing_core = tuple(definition.canonical_name for definition in core if definition.canonical_name not in valid_names)
    ratio = lambda items: len([item for item in items if item.canonical_name in valid_names]) / len(items) if items else 1.0
    core_coverage = ratio(core)
    optional_coverage = ratio(optional)
    feature_coverage = ratio(applicable)
    provenance_complete = observation.provenance.complete()
    freshness = evaluate_freshness(observation, freshness_policy, now=now)
    identity_errors = observation.identity.validate()
    time_errors = observation.time.validate()
    rejection_reasons: list[str] = []
    if identity_errors:
        rejection_reasons.extend(identity_errors)
    if time_errors:
        rejection_reasons.extend(time_errors)
    if invalid:
        rejection_reasons.append("invalid feature types or units")
    if core_coverage < thresholds.degraded_core_coverage:
        rejection_reasons.append("core feature coverage below degraded threshold")
    critical_missing = set(thresholds.critical_core_features) & set(missing_core)
    required_for_accept = {definition.canonical_name for definition in core if definition.required_for_accept}
    if critical_missing:
        rejection_reasons.append(f"critical core features missing: {', '.join(sorted(critical_missing))}")
    if thresholds.reject_stale_when_policy_configured and freshness.state is FreshnessState.STALE:
        rejection_reasons.append("observation is stale under configured source policy")
    if rejection_reasons:
        state = QualityState.REJECT
    elif core_coverage >= thresholds.accept_core_coverage and provenance_complete and not (set(missing_core) & required_for_accept):
        state = QualityState.ACCEPT
    else:
        state = QualityState.DEGRADED
    return DataQualityEvaluation(
        feature_coverage_ratio=feature_coverage,
        core_feature_coverage_ratio=core_coverage,
        optional_feature_coverage_ratio=optional_coverage,
        missing_core_features=missing_core,
        invalid_feature_types=tuple(invalid),
        source_provenance_complete=provenance_complete,
        freshness=freshness,
        state=state,
        rejection_reasons=tuple(rejection_reasons),
    )


__all__ = [
    "DEFAULT_CRITICAL_CORE_FEATURES", "DataQualityEvaluation", "FreshnessEvaluation",
    "FreshnessPolicy", "FreshnessState", "QualityState", "QualityThresholds",
    "evaluate_data_quality", "evaluate_freshness",
]
