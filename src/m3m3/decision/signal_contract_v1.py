"""Canonical V1 contracts for chain-agnostic signal fusion."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from hashlib import sha256
import json
import math
from numbers import Real
from types import MappingProxyType
from typing import Any, Mapping

from m3m3.core.identity import abbreviate_address


SIGNAL_VALUE_SCHEMA_VERSION = "m3m3-signal-value/v1"
SIGNAL_INPUT_SCHEMA_VERSION = "m3m3-signal-fusion-input/v1"
SIGNAL_RESULT_SCHEMA_VERSION = "m3m3-signal-fusion-result/v1"
SUPPORTED_IDENTITIES = frozenset({("solana", "mainnet"), ("robinhood", "mainnet")})


class SignalStatus(str, Enum):
    AVAILABLE = "AVAILABLE"
    MISSING = "MISSING"
    STALE = "STALE"
    INVALID = "INVALID"
    NOT_APPLICABLE = "NOT_APPLICABLE"


def canonical_utc(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("timestamp must be a nonempty ISO-8601 UTC string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("timestamp must be ISO-8601") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(canonical_utc(value).replace("Z", "+00:00"))


def _finite_ratio(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, Real):
        raise ValueError(f"{name} must be a finite number between 0 and 1")
    result = float(value)
    if not math.isfinite(result) or not 0.0 <= result <= 1.0:
        raise ValueError(f"{name} must be a finite number between 0 and 1")
    return result


def _json_scalar(value: Any, name: str) -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float) and math.isfinite(value):
        return
    raise ValueError(f"{name} must be a finite JSON scalar")


def _text(value: Any, name: str, *, optional: bool = False) -> str | None:
    if optional and value is None:
        return None
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


def _sorted_unique(values: tuple[str, ...], name: str) -> tuple[str, ...]:
    result = tuple(values)
    if any(not isinstance(value, str) or not value.strip() or value != value.strip() for value in result):
        raise ValueError(f"{name} entries must be nonempty trimmed strings")
    if result != tuple(sorted(set(result))):
        raise ValueError(f"{name} must be sorted and unique")
    return result


def canonical_json(value: Mapping[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def canonical_digest(value: Mapping[str, Any]) -> str:
    return sha256(canonical_json(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class SignalValueV1:
    """One normalized fact or score without missing-value imputation.

    Normalized scores use the positive-quality convention: 0 is strongly
    negative, 0.5 is known-neutral and 1 is strongly positive. A raw risk
    score whose 1 means high risk must therefore remain a fact or be inverted
    explicitly by its versioned source adapter; fusion never guesses polarity.
    """

    value: str | int | float | bool | None
    normalized_score: float | None
    confidence: float
    observed_at_utc: str | None
    source: str | None
    quality: float
    freshness_seconds: float | None
    status: SignalStatus
    schema_version: str = SIGNAL_VALUE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.status, SignalStatus):
            object.__setattr__(self, "status", SignalStatus(self.status))
        if self.schema_version != SIGNAL_VALUE_SCHEMA_VERSION:
            raise ValueError("unsupported signal value schema")
        _json_scalar(self.value, "value")
        object.__setattr__(self, "confidence", _finite_ratio(self.confidence, "confidence"))
        object.__setattr__(self, "quality", _finite_ratio(self.quality, "quality"))
        if self.normalized_score is not None:
            object.__setattr__(self, "normalized_score", _finite_ratio(self.normalized_score, "normalized_score"))
        value_bearing = self.status in {SignalStatus.AVAILABLE, SignalStatus.STALE}
        if value_bearing and self.value is None and self.normalized_score is None:
            raise ValueError("available or stale signals require a value or normalized score")
        if not value_bearing and (self.value is not None or self.normalized_score is not None):
            raise ValueError("non-value signal status requires value and normalized_score to be None")
        if value_bearing:
            object.__setattr__(self, "observed_at_utc", canonical_utc(
                _text(self.observed_at_utc, "observed_at_utc")
            ))
            _text(self.source, "source")
        elif self.observed_at_utc is not None:
            object.__setattr__(self, "observed_at_utc", canonical_utc(self.observed_at_utc))
        if self.source is not None:
            _text(self.source, "source")
        if self.freshness_seconds is not None:
            if (isinstance(self.freshness_seconds, bool)
                    or not isinstance(self.freshness_seconds, Real)
                    or not math.isfinite(float(self.freshness_seconds))
                    or float(self.freshness_seconds) < 0):
                raise ValueError("freshness_seconds must be a finite nonnegative number or None")
            object.__setattr__(self, "freshness_seconds", float(self.freshness_seconds))

    @classmethod
    def available(
        cls, *, value: str | int | float | bool | None = None,
        normalized_score: float | None = None, confidence: float = 1.0,
        observed_at_utc: str, source: str, quality: float = 1.0,
    ) -> "SignalValueV1":
        return cls(value, normalized_score, confidence, observed_at_utc, source, quality, None,
                   SignalStatus.AVAILABLE)

    @classmethod
    def stale(
        cls, *, value: str | int | float | bool | None = None,
        normalized_score: float | None = None, confidence: float = 1.0,
        observed_at_utc: str, source: str, quality: float = 1.0,
    ) -> "SignalValueV1":
        return cls(value, normalized_score, confidence, observed_at_utc, source, quality, None,
                   SignalStatus.STALE)

    @classmethod
    def missing(cls) -> "SignalValueV1":
        return cls(None, None, 0.0, None, None, 0.0, None, SignalStatus.MISSING)

    @classmethod
    def invalid(cls, *, source: str | None = None) -> "SignalValueV1":
        return cls(None, None, 0.0, None, source, 0.0, None, SignalStatus.INVALID)

    @classmethod
    def not_applicable(cls) -> "SignalValueV1":
        return cls(None, None, 0.0, None, None, 0.0, None, SignalStatus.NOT_APPLICABLE)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "value": self.value,
            "normalized_score": self.normalized_score,
            "confidence": self.confidence,
            "observed_at_utc": self.observed_at_utc,
            "source": self.source,
            "quality": self.quality,
            "freshness_seconds": self.freshness_seconds,
            "status": self.status.value,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SignalValueV1":
        return cls(
            value.get("value"), value.get("normalized_score"), value["confidence"],
            value.get("observed_at_utc"), value.get("source"), value["quality"],
            value.get("freshness_seconds"), SignalStatus(value["status"]),
            value.get("schema_version", SIGNAL_VALUE_SCHEMA_VERSION),
        )


@dataclass(frozen=True)
class SignalNamespaceV1:
    """Typed namespace: facts stay distinct from normalized component scores."""

    facts: Mapping[str, SignalValueV1] = field(default_factory=dict)
    scores: Mapping[str, SignalValueV1] = field(default_factory=dict)
    hard_negative_flags: tuple[str, ...] = ()
    hard_positive_flags: tuple[str, ...] = ()
    extensions: Mapping[str, str | int | float | bool | None] = field(default_factory=dict)

    def __post_init__(self) -> None:
        facts = dict(self.facts)
        scores = dict(self.scores)
        if set(facts) & set(scores):
            raise ValueError("a signal name cannot be both fact and score")
        for group_name, values in (("facts", facts), ("scores", scores)):
            for name, signal in values.items():
                _text(name, f"{group_name} signal name")
                if not isinstance(signal, SignalValueV1):
                    raise ValueError(f"{group_name} entries must be SignalValueV1")
                if (group_name == "scores"
                        and signal.status in {SignalStatus.AVAILABLE, SignalStatus.STALE}
                        and signal.normalized_score is None):
                    raise ValueError("available score signals require normalized_score")
        extensions = dict(self.extensions)
        for name, value in extensions.items():
            _text(name, "extension name")
            _json_scalar(value, f"extension {name}")
        object.__setattr__(self, "facts", MappingProxyType(dict(sorted(facts.items()))))
        object.__setattr__(self, "scores", MappingProxyType(dict(sorted(scores.items()))))
        object.__setattr__(self, "extensions", MappingProxyType(dict(sorted(extensions.items()))))
        object.__setattr__(self, "hard_negative_flags", _sorted_unique(
            self.hard_negative_flags, "hard_negative_flags"
        ))
        object.__setattr__(self, "hard_positive_flags", _sorted_unique(
            self.hard_positive_flags, "hard_positive_flags"
        ))

    def to_dict(self) -> dict[str, Any]:
        items = (*self.facts.items(), *self.scores.items())
        return {
            "facts": {name: value.to_dict() for name, value in self.facts.items()},
            "scores": {name: value.to_dict() for name, value in self.scores.items()},
            "quality": {name: value.quality for name, value in items},
            "freshness": {name: value.freshness_seconds for name, value in items},
            "availability": {name: value.status.value for name, value in items},
            "hard_negative_flags": list(self.hard_negative_flags),
            "hard_positive_flags": list(self.hard_positive_flags),
            "extensions": dict(self.extensions),
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SignalNamespaceV1":
        return cls(
            facts={name: SignalValueV1.from_dict(signal) for name, signal in value.get("facts", {}).items()},
            scores={name: SignalValueV1.from_dict(signal) for name, signal in value.get("scores", {}).items()},
            hard_negative_flags=tuple(value.get("hard_negative_flags", ())),
            hard_positive_flags=tuple(value.get("hard_positive_flags", ())),
            extensions=value.get("extensions", {}),
        )


@dataclass(frozen=True)
class SignalFusionInputV1:
    chain: str
    network: str
    token_address: str
    observed_at_utc: str
    evaluation_id: str
    token_symbol: str | None = None
    wallet: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    holder: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    developer: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    lineage: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    migration: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    market: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    liquidity: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    activity: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    security: SignalNamespaceV1 = field(default_factory=SignalNamespaceV1)
    source_versions: Mapping[str, str] = field(default_factory=dict)
    schema_version: str = SIGNAL_INPUT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        chain = _text(self.chain, "chain").lower()
        network = _text(self.network, "network").lower()
        if (chain, network) not in SUPPORTED_IDENTITIES:
            raise ValueError("unsupported chain and network identity")
        object.__setattr__(self, "chain", chain)
        object.__setattr__(self, "network", network)
        _text(self.token_address, "token_address")
        _text(self.evaluation_id, "evaluation_id")
        if self.token_symbol is not None:
            _text(self.token_symbol, "token_symbol")
        object.__setattr__(self, "observed_at_utc", canonical_utc(self.observed_at_utc))
        if self.schema_version != SIGNAL_INPUT_SCHEMA_VERSION:
            raise ValueError("unsupported signal fusion input schema")
        for name in self.component_names():
            if not isinstance(getattr(self, name), SignalNamespaceV1):
                raise ValueError(f"{name} must be SignalNamespaceV1")
        versions = dict(self.source_versions)
        for source, version in versions.items():
            _text(source, "source version name")
            _text(version, "source version")
        object.__setattr__(self, "source_versions", MappingProxyType(dict(sorted(versions.items()))))

    @staticmethod
    def component_names() -> tuple[str, ...]:
        return ("wallet", "holder", "developer", "lineage", "migration", "market",
                "liquidity", "activity", "security")

    @property
    def token_display(self) -> str:
        return abbreviate_address(self.token_address)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "identity": {
                "chain": self.chain,
                "network": self.network,
                "token_address": self.token_address,
                "token_display": self.token_display,
                "token_symbol": self.token_symbol,
                "observed_at_utc": self.observed_at_utc,
                "evaluation_id": self.evaluation_id,
            },
            "signals": {name: getattr(self, name).to_dict() for name in self.component_names()},
            "source_versions": dict(self.source_versions),
        }

    @property
    def input_digest(self) -> str:
        return canonical_digest(self.to_dict())

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SignalFusionInputV1":
        identity = value["identity"]
        signals = value["signals"]
        return cls(
            chain=identity["chain"], network=identity["network"],
            token_address=identity["token_address"], token_symbol=identity.get("token_symbol"),
            observed_at_utc=identity["observed_at_utc"], evaluation_id=identity["evaluation_id"],
            **{name: SignalNamespaceV1.from_dict(signals.get(name, {})) for name in cls.component_names()},
            source_versions=value.get("source_versions", {}),
            schema_version=value.get("schema_version", SIGNAL_INPUT_SCHEMA_VERSION),
        )

    @classmethod
    def from_json(cls, value: str) -> "SignalFusionInputV1":
        return cls.from_dict(json.loads(value))


@dataclass(frozen=True)
class SignalComponentResultV1:
    score: float | None
    confidence: float
    coverage_ratio: float
    freshness_state: str
    availability: SignalStatus
    available_count: int
    degraded_count: int
    stale_count: int
    missing_count: int
    invalid_count: int
    not_applicable_count: int
    enabled: bool
    coverage_status: str = "MISSING"
    reason_codes: tuple[str, ...] = ()
    source_references: tuple[str, ...] = ()
    component_name: str = ""
    observed_at: str | None = None
    source_cutoff: str | None = None
    feature_values: Mapping[str, Any] = field(default_factory=dict)
    policy_version: str = ""
    policy_digest: str = ""
    effective_weight: float = 0.0

    def __post_init__(self) -> None:
        if self.score is not None:
            object.__setattr__(self, "score", _finite_ratio(self.score, "component score"))
        object.__setattr__(self, "confidence", _finite_ratio(self.confidence, "component confidence"))
        object.__setattr__(self, "coverage_ratio", _finite_ratio(self.coverage_ratio, "component coverage"))
        if not isinstance(self.availability, SignalStatus):
            object.__setattr__(self, "availability", SignalStatus(self.availability))
        allowed = {"FRESH", "DEGRADED", "STALE", "MISSING", "INVALID", "NOT_APPLICABLE", "DISABLED"}
        if self.freshness_state not in allowed:
            raise ValueError("unsupported component freshness state")
        for name in ("available_count", "degraded_count", "stale_count", "missing_count",
                     "invalid_count", "not_applicable_count"):
            if type(getattr(self, name)) is not int or getattr(self, name) < 0:
                raise ValueError("component counts must be exact nonnegative integers")
        if type(self.enabled) is not bool:
            raise ValueError("component enabled must be boolean")
        if self.coverage_status not in {
            "AVAILABLE", "PARTIAL", "DEGRADED", "STALE", "MISSING",
            "INVALID", "NOT_APPLICABLE", "DISABLED",
        }:
            raise ValueError("unsupported component coverage status")
        object.__setattr__(self, "reason_codes", _sorted_unique(
            self.reason_codes, "component reason_codes",
        ))
        object.__setattr__(self, "source_references", _sorted_unique(
            self.source_references, "component source_references",
        ))
        if self.component_name:
            _text(self.component_name, "component_name")
            if self.observed_at is not None:
                object.__setattr__(self, "observed_at", canonical_utc(self.observed_at))
            if self.source_cutoff is None:
                raise ValueError("component source_cutoff is required")
            object.__setattr__(self, "source_cutoff", canonical_utc(self.source_cutoff))
            _text(self.policy_version, "component policy_version")
            if len(self.policy_digest) != 64:
                raise ValueError("component policy_digest must be sha256")
        feature_values = dict(self.feature_values)
        object.__setattr__(self, "feature_values", MappingProxyType(
            dict(sorted(feature_values.items()))
        ))
        if (isinstance(self.effective_weight, bool)
                or not isinstance(self.effective_weight, (int, float))
                or not math.isfinite(float(self.effective_weight))
                or float(self.effective_weight) < 0):
            raise ValueError("component effective_weight must be finite and nonnegative")
        object.__setattr__(self, "effective_weight", float(self.effective_weight))

    def to_dict(self) -> dict[str, Any]:
        result = {
            **self.__dict__, "availability": self.availability.value,
            "feature_values": dict(self.feature_values),
        }
        if self.component_name:
            contract_status = (
                self.coverage_status
                if self.coverage_status in {"AVAILABLE", "PARTIAL", "MISSING", "DEGRADED"}
                else "DEGRADED"
                if self.coverage_status in {"STALE", "INVALID"}
                else "MISSING"
            )
            result.update({
                "status": contract_status,
                "coverage": self.coverage_ratio,
                "freshness": self.freshness_state,
                "source": list(self.source_references),
                "provenance": {
                    "source_references": list(self.source_references),
                    "source_cutoff": self.source_cutoff,
                },
            })
        return result

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SignalComponentResultV1":
        fields = dict(value)
        for alias in ("status", "coverage", "freshness", "source", "provenance"):
            fields.pop(alias, None)
        fields["availability"] = SignalStatus(fields["availability"])
        return cls(**fields)


@dataclass(frozen=True)
class SignalFusionResultIdentityV1:
    chain: str
    network: str
    token_address: str
    token_display: str
    token_symbol: str | None
    evaluation_id: str
    evaluated_at_utc: str

    def __post_init__(self) -> None:
        if (self.chain, self.network) not in SUPPORTED_IDENTITIES:
            raise ValueError("unsupported result identity")
        for name in ("token_address", "token_display", "evaluation_id"):
            _text(getattr(self, name), name)
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass(frozen=True)
class SignalFusionProvenanceV1:
    source_versions: Mapping[str, str]
    input_digest: str
    policy_version: str
    policy_digest: str
    result_digest: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_versions", MappingProxyType(dict(sorted(dict(
            self.source_versions
        ).items()))))
        for name in ("input_digest", "policy_digest", "result_digest"):
            value = getattr(self, name)
            valid = isinstance(value, str) and (not value or (
                len(value) == 64 and all(character in "0123456789abcdef" for character in value)
            ))
            if not valid:
                raise ValueError(f"{name} must be empty during construction or lowercase SHA-256")
        _text(self.policy_version, "policy_version")

    def to_dict(self, *, include_result_digest: bool = True) -> dict[str, Any]:
        result = {
            "source_versions": dict(self.source_versions), "input_digest": self.input_digest,
            "policy_version": self.policy_version, "policy_digest": self.policy_digest,
        }
        if include_result_digest:
            result["result_digest"] = self.result_digest
        return result


@dataclass(frozen=True)
class SignalFusionResultV1:
    identity: SignalFusionResultIdentityV1
    wallet_score: float | None
    holder_score: float | None
    developer_score: float | None
    lineage_score: float | None
    migration_score: float | None
    market_score: float | None
    liquidity_score: float | None
    activity_score: float | None
    security_score: float | None
    components: Mapping[str, SignalComponentResultV1]
    aggregate_score: float | None
    aggregate_confidence: float
    coverage_ratio: float
    stale_ratio: float
    missing_required_signals: tuple[str, ...]
    warnings: tuple[str, ...]
    hard_negative_flags: tuple[str, ...]
    hard_positive_flags: tuple[str, ...]
    provenance: SignalFusionProvenanceV1
    evaluation_latency_ms: float
    schema_version: str = SIGNAL_RESULT_SCHEMA_VERSION
    component_contributions: Mapping[str, float] = field(default_factory=dict)
    effective_weight_sum: float = 0.0
    agreement_score: float = 0.0

    def __post_init__(self) -> None:
        if not isinstance(self.identity, SignalFusionResultIdentityV1):
            raise ValueError("validated result identity required")
        for name in SignalFusionInputV1.component_names():
            score = getattr(self, f"{name}_score")
            if score is not None:
                object.__setattr__(self, f"{name}_score", _finite_ratio(score, f"{name}_score"))
        if self.aggregate_score is not None:
            object.__setattr__(self, "aggregate_score", _finite_ratio(self.aggregate_score, "aggregate_score"))
        object.__setattr__(self, "aggregate_confidence", _finite_ratio(
            self.aggregate_confidence, "aggregate_confidence"
        ))
        object.__setattr__(self, "coverage_ratio", _finite_ratio(self.coverage_ratio, "coverage_ratio"))
        object.__setattr__(self, "stale_ratio", _finite_ratio(self.stale_ratio, "stale_ratio"))
        if (isinstance(self.evaluation_latency_ms, bool)
                or not isinstance(self.evaluation_latency_ms, Real)
                or not math.isfinite(float(self.evaluation_latency_ms))
                or self.evaluation_latency_ms < 0):
            raise ValueError("evaluation latency must be finite and nonnegative")
        components = dict(self.components)
        if set(components) != set(SignalFusionInputV1.component_names()):
            raise ValueError("result must contain exactly the canonical components")
        if any(not isinstance(value, SignalComponentResultV1) for value in components.values()):
            raise ValueError("validated component results required")
        object.__setattr__(self, "components", MappingProxyType(dict(sorted(components.items()))))
        for name in ("missing_required_signals", "warnings", "hard_negative_flags", "hard_positive_flags"):
            object.__setattr__(self, name, _sorted_unique(getattr(self, name), name))
        if self.schema_version != SIGNAL_RESULT_SCHEMA_VERSION:
            raise ValueError("unsupported signal fusion result schema")
        contributions = dict(self.component_contributions)
        if set(contributions) - set(SignalFusionInputV1.component_names()):
            raise ValueError("component contributions must use canonical components")
        for name, value in contributions.items():
            if isinstance(value, bool) or not isinstance(value, Real) or not math.isfinite(float(value)):
                raise ValueError(f"component contribution {name} must be finite")
            contributions[name] = float(value)
        object.__setattr__(self, "component_contributions", MappingProxyType(
            dict(sorted(contributions.items()))
        ))
        for name in ("effective_weight_sum", "agreement_score"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, Real) or not math.isfinite(float(value)):
                raise ValueError(f"{name} must be finite")
            if name == "effective_weight_sum" and float(value) < 0:
                raise ValueError("effective_weight_sum must be nonnegative")
            if name == "agreement_score" and not 0 <= float(value) <= 1:
                raise ValueError("agreement_score must be between zero and one")
            object.__setattr__(self, name, float(value))

    def to_dict(self, *, semantic: bool = False) -> dict[str, Any]:
        result = {
            "schema_version": self.schema_version,
            "identity": self.identity.to_dict(),
            "component_scores": {
                name: getattr(self, f"{name}_score") for name in SignalFusionInputV1.component_names()
            },
            "components": {name: value.to_dict() for name, value in self.components.items()},
            "meta": {
                "aggregate_score": self.aggregate_score,
                "aggregate_confidence": self.aggregate_confidence,
                "coverage_ratio": self.coverage_ratio,
                "stale_ratio": self.stale_ratio,
                "missing_required_signals": list(self.missing_required_signals),
                "warnings": list(self.warnings),
                "hard_negative_flags": list(self.hard_negative_flags),
                "hard_positive_flags": list(self.hard_positive_flags),
                "component_contributions": dict(self.component_contributions),
                "effective_weight_sum": self.effective_weight_sum,
                "agreement_score": self.agreement_score,
            },
            "provenance": self.provenance.to_dict(include_result_digest=not semantic),
        }
        if not semantic:
            result["observability"] = {"evaluation_latency_ms": self.evaluation_latency_ms}
        return result

    @property
    def calculated_result_digest(self) -> str:
        return canonical_digest(self.to_dict(semantic=True))

    def validate_digest(self) -> None:
        if self.provenance.result_digest != self.calculated_result_digest:
            raise ValueError("signal fusion result digest mismatch")

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SignalFusionResultV1":
        identity = SignalFusionResultIdentityV1(**value["identity"])
        scores = value["component_scores"]
        meta = value["meta"]
        provenance = value["provenance"]
        return cls(
            identity=identity,
            **{f"{name}_score": scores.get(name) for name in SignalFusionInputV1.component_names()},
            components={name: SignalComponentResultV1.from_dict(item)
                        for name, item in value["components"].items()},
            aggregate_score=meta.get("aggregate_score"),
            aggregate_confidence=meta["aggregate_confidence"], coverage_ratio=meta["coverage_ratio"],
            stale_ratio=meta["stale_ratio"],
            missing_required_signals=tuple(meta.get("missing_required_signals", ())),
            warnings=tuple(meta.get("warnings", ())),
            hard_negative_flags=tuple(meta.get("hard_negative_flags", ())),
            hard_positive_flags=tuple(meta.get("hard_positive_flags", ())),
            provenance=SignalFusionProvenanceV1(
                provenance.get("source_versions", {}), provenance["input_digest"],
                provenance["policy_version"], provenance["policy_digest"], provenance["result_digest"],
            ),
            evaluation_latency_ms=value.get("observability", {}).get("evaluation_latency_ms", 0.0),
            schema_version=value.get("schema_version", SIGNAL_RESULT_SCHEMA_VERSION),
            component_contributions=meta.get("component_contributions", {}),
            effective_weight_sum=meta.get("effective_weight_sum", 0.0),
            agreement_score=meta.get("agreement_score", 0.0),
        )

    @classmethod
    def from_json(cls, value: str) -> "SignalFusionResultV1":
        result = cls.from_dict(json.loads(value))
        result.validate_digest()
        return result


__all__ = [
    "SIGNAL_INPUT_SCHEMA_VERSION", "SIGNAL_RESULT_SCHEMA_VERSION", "SIGNAL_VALUE_SCHEMA_VERSION",
    "SUPPORTED_IDENTITIES", "SignalComponentResultV1", "SignalFusionInputV1",
    "SignalFusionProvenanceV1", "SignalFusionResultIdentityV1", "SignalFusionResultV1",
    "SignalNamespaceV1", "SignalStatus", "SignalValueV1", "canonical_digest", "canonical_json",
    "canonical_utc", "parse_utc",
]
