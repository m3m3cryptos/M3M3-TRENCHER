"""Versioned, descriptive contracts for post-decision outcome observation.

This layer records what durable market evidence showed after an immutable
shadow decision.  It deliberately does not classify the outcome, update the
decision, or feed any value back into a decision policy.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum
from types import MappingProxyType
from typing import Any, Mapping

from .signal_contract_v1 import canonical_digest, canonical_utc, parse_utc


OUTCOME_OBSERVATION_SCHEMA_V1 = "m3m3-outcome-observation/v1"
OUTCOME_OBSERVATION_POLICY_V1 = "m3m3-outcome-observation-policy/v1"
OUTCOME_EVIDENCE_SCHEMA_V1 = "m3m3-outcome-evidence-point/v1"
CANONICAL_FUSED_SOURCE_V1 = "m3m3-canonical-fused-snapshot/v1"
WATCH_SOURCE_V1 = "m3m3-admitted-token-watch-price/v1"
WATCH_TARGET_SOURCES_V1 = (CANONICAL_FUSED_SOURCE_V1, WATCH_SOURCE_V1)
DEFAULT_OUTCOME_HORIZONS_V1 = (300, 600, 1800, 3600)


class OutcomeObservationStatusV1(str, Enum):
    COMPLETE = "COMPLETE"
    PARTIAL = "PARTIAL"
    MISSING_INPUT = "MISSING_INPUT"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    INVALID = "INVALID"


class OutcomeSchedulerStateV1(str, Enum):
    PENDING = "PENDING"
    WAITING_HORIZON = "WAITING_HORIZON"
    OBSERVABLE = "OBSERVABLE"
    RECORDED = "RECORDED"
    MISSING_INPUT = "MISSING_INPUT"
    FAILED = "FAILED"


class OutcomeReplayStatusV1(str, Enum):
    MATCH = "MATCH"
    DIVERGED = "DIVERGED"
    MISSING_INPUT = "MISSING_INPUT"


class OutcomeObservationContradictionCodeV1(str, Enum):
    LOGICAL_IDENTITY_PAYLOAD_MISMATCH = "LOGICAL_IDENTITY_PAYLOAD_MISMATCH"
    SOURCE_EVIDENCE_IDENTITY_MISMATCH = "SOURCE_EVIDENCE_IDENTITY_MISMATCH"


class OutcomeObservationContradictionV1(ValueError):
    def __init__(self, code: OutcomeObservationContradictionCodeV1, identity: str):
        self.code = code
        self.identity = identity
        super().__init__(f"{code.value}:{identity}")


def _text(value: Any, name: str, *, optional: bool = False) -> str | None:
    if optional and value is None:
        return None
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


def _sha(value: Any, name: str, *, optional: bool = False) -> str | None:
    if optional and value is None:
        return None
    if not isinstance(value, str) or len(value) != 64 or any(
        character not in "0123456789abcdef" for character in value
    ):
        raise ValueError(f"{name} must be lowercase SHA-256")
    return value


def _decimal(value: Decimal | str | int | None, name: str) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, bool) or isinstance(value, float):
        raise ValueError(f"{name} must not be a binary float")
    try:
        result = value if isinstance(value, Decimal) else Decimal(value)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a finite decimal") from exc
    if not result.is_finite():
        raise ValueError(f"{name} must be a finite decimal")
    return result


def decimal_text(value: Decimal | None) -> str | None:
    if value is None:
        return None
    if value == 0:
        return "0"
    return format(value.normalize(), "f")


def _sorted_codes(values: tuple[str, ...], name: str) -> tuple[str, ...]:
    result = tuple(values)
    if result != tuple(sorted(set(result))) or any(
        not isinstance(value, str) or not value.strip() for value in result
    ):
        raise ValueError(f"{name} must be sorted unique nonempty strings")
    return result


@dataclass(frozen=True)
class OutcomeObservationPolicyV1:
    horizons_seconds: tuple[int, ...] = DEFAULT_OUTCOME_HORIZONS_V1
    reference_tolerance_seconds: int = 120
    target_tolerance_seconds: int = 120
    source_priority: tuple[str, ...] = (CANONICAL_FUSED_SOURCE_V1,)
    minimum_excursion_points: int = 3
    policy_version: str = OUTCOME_OBSERVATION_POLICY_V1

    def __post_init__(self) -> None:
        horizons = tuple(self.horizons_seconds)
        if horizons != tuple(sorted(set(horizons))) or any(
            type(value) is not int or value <= 0 for value in horizons
        ):
            raise ValueError("outcome horizons must be sorted unique positive integers")
        if not horizons:
            raise ValueError("at least one outcome horizon is required")
        object.__setattr__(self, "horizons_seconds", horizons)
        for name in ("reference_tolerance_seconds", "target_tolerance_seconds"):
            if type(getattr(self, name)) is not int or getattr(self, name) < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        if type(self.minimum_excursion_points) is not int or self.minimum_excursion_points < 2:
            raise ValueError("minimum_excursion_points must be at least two")
        priority = tuple(self.source_priority)
        if priority not in ((CANONICAL_FUSED_SOURCE_V1,), WATCH_TARGET_SOURCES_V1):
            raise ValueError("V1 source priority is exclusively canonical fused snapshots unless fixture targets are enabled")
        _text(self.policy_version, "policy_version")

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "horizons_seconds": list(self.horizons_seconds),
            "reference_tolerance_seconds": self.reference_tolerance_seconds,
            "target_tolerance_seconds": self.target_tolerance_seconds,
            "source_priority": list(self.source_priority),
            "minimum_excursion_points": self.minimum_excursion_points,
        }

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())


@dataclass(frozen=True)
class OutcomeEvidencePointV1:
    evidence_id: str
    source_name: str
    source_version: str
    source_digest: str
    chain: str
    network: str
    token_address: str
    observed_at_utc: str
    price_usd: Decimal | str | int | None
    market_cap_usd: Decimal | str | int | None
    liquidity_usd: Decimal | str | int | None
    schema_version: str = OUTCOME_EVIDENCE_SCHEMA_V1
    source_observation_id: str | None = None
    available_at_utc: str | None = None

    def __post_init__(self) -> None:
        _text(self.evidence_id, "evidence_id")
        _text(self.source_name, "source_name")
        _text(self.source_version, "source_version")
        _sha(self.source_digest, "source_digest")
        object.__setattr__(self, "chain", _text(self.chain, "chain").lower())
        object.__setattr__(self, "network", _text(self.network, "network").lower())
        _text(self.token_address, "token_address")
        object.__setattr__(self, "observed_at_utc", canonical_utc(self.observed_at_utc))
        if self.source_observation_id is not None:
            _text(self.source_observation_id, "source_observation_id")
        if self.available_at_utc is not None:
            available = canonical_utc(self.available_at_utc)
            if available < self.observed_at_utc:
                raise ValueError("evidence availability precedes observation")
            object.__setattr__(self, "available_at_utc", available)
        for name in ("price_usd", "market_cap_usd", "liquidity_usd"):
            value = _decimal(getattr(self, name), name)
            if value is not None and value < 0:
                raise ValueError(f"{name} cannot be negative")
            object.__setattr__(self, name, value)
        if self.schema_version != OUTCOME_EVIDENCE_SCHEMA_V1:
            raise ValueError("unsupported outcome evidence schema")

    def to_dict(self) -> dict[str, Any]:
        value = {
            "schema_version": self.schema_version,
            "evidence_id": self.evidence_id,
            "source_name": self.source_name,
            "source_version": self.source_version,
            "source_digest": self.source_digest,
            "identity": {
                "chain": self.chain, "network": self.network,
                "token_address": self.token_address,
            },
            "observed_at_utc": self.observed_at_utc,
            "metrics": {
                "price_usd": decimal_text(self.price_usd),
                "market_cap_usd": decimal_text(self.market_cap_usd),
                "liquidity_usd": decimal_text(self.liquidity_usd),
            },
        }
        if self.source_observation_id is not None:
            value["source_observation_id"] = self.source_observation_id
        if self.available_at_utc is not None:
            value["available_at_utc"] = self.available_at_utc
        return value

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "OutcomeEvidencePointV1":
        identity = value["identity"]
        metrics = value["metrics"]
        return cls(
            value["evidence_id"], value["source_name"], value["source_version"],
            value["source_digest"], identity["chain"], identity["network"],
            identity["token_address"], value["observed_at_utc"],
            metrics.get("price_usd"), metrics.get("market_cap_usd"),
            metrics.get("liquidity_usd"),
            value.get("schema_version", OUTCOME_EVIDENCE_SCHEMA_V1),
            value.get("source_observation_id"), value.get("available_at_utc"),
        )


@dataclass(frozen=True)
class OutcomeObservationV1:
    observation_id: str
    ledger_entry_id: str
    evaluation_id: str
    chain: str
    network: str
    token_address: str
    decision: str
    risk_decision: str
    decision_digest: str
    risk_digest: str
    ledger_entry_hash: str
    decision_evaluated_at_utc: str
    horizon_seconds: int
    target_at_utc: str
    evaluation_boundary_utc: str
    recorded_at_utc: str
    status: OutcomeObservationStatusV1
    reason_codes: tuple[str, ...]
    reference: OutcomeEvidencePointV1 | None
    target: OutcomeEvidencePointV1 | None
    price_ratio: Decimal | str | int | None
    market_cap_ratio: Decimal | str | int | None
    liquidity_ratio: Decimal | str | int | None
    maximum_upside_ratio: Decimal | str | int | None
    maximum_drawdown_ratio: Decimal | str | int | None
    series_point_count: int
    policy_version: str
    policy_digest: str
    source_priority: tuple[str, ...]
    supersedes_observation_id: str | None = None
    schema_version: str = OUTCOME_OBSERVATION_SCHEMA_V1
    observation_hash: str = ""

    def __post_init__(self) -> None:
        for name in (
            "ledger_entry_id", "decision_digest", "risk_digest",
            "ledger_entry_hash", "policy_digest",
        ):
            _sha(getattr(self, name), name)
        for name in ("evaluation_id", "token_address", "decision", "risk_decision", "policy_version"):
            _text(getattr(self, name), name)
        object.__setattr__(self, "chain", _text(self.chain, "chain").lower())
        object.__setattr__(self, "network", _text(self.network, "network").lower())
        for name in (
            "decision_evaluated_at_utc", "target_at_utc", "evaluation_boundary_utc",
            "recorded_at_utc",
        ):
            object.__setattr__(self, name, canonical_utc(getattr(self, name)))
        if type(self.horizon_seconds) is not int or self.horizon_seconds <= 0:
            raise ValueError("horizon_seconds must be a positive integer")
        if type(self.series_point_count) is not int or self.series_point_count < 0:
            raise ValueError("series_point_count must be a nonnegative integer")
        if parse_utc(self.target_at_utc) <= parse_utc(self.decision_evaluated_at_utc):
            raise ValueError("target time must follow decision evaluation")
        if not isinstance(self.status, OutcomeObservationStatusV1):
            object.__setattr__(self, "status", OutcomeObservationStatusV1(self.status))
        object.__setattr__(self, "reason_codes", _sorted_codes(self.reason_codes, "reason_codes"))
        priority = tuple(self.source_priority)
        if priority not in ((CANONICAL_FUSED_SOURCE_V1,), WATCH_TARGET_SOURCES_V1):
            raise ValueError("observation source priority mismatch")
        object.__setattr__(self, "source_priority", priority)
        for point, allowed_sources in ((self.reference, (CANONICAL_FUSED_SOURCE_V1,)), (self.target, priority)):
            if point is not None:
                if not isinstance(point, OutcomeEvidencePointV1):
                    raise ValueError("validated outcome evidence required")
                if (point.chain, point.network, point.token_address) != (
                    self.chain, self.network, self.token_address,
                ):
                    raise OutcomeObservationContradictionV1(
                        OutcomeObservationContradictionCodeV1.SOURCE_EVIDENCE_IDENTITY_MISMATCH,
                        point.evidence_id,
                    )
                if point.source_name not in allowed_sources:
                    raise ValueError("unsupported outcome evidence source")
        for name in (
            "price_ratio", "market_cap_ratio", "liquidity_ratio",
            "maximum_upside_ratio", "maximum_drawdown_ratio",
        ):
            object.__setattr__(self, name, _decimal(getattr(self, name), name))
        _sha(self.supersedes_observation_id, "supersedes_observation_id", optional=True)
        if self.schema_version != OUTCOME_OBSERVATION_SCHEMA_V1:
            raise ValueError("unsupported outcome observation schema")
        calculated_id = self.calculated_observation_id
        if not self.observation_id:
            object.__setattr__(self, "observation_id", calculated_id)
        else:
            _sha(self.observation_id, "observation_id")
            if self.observation_id != calculated_id:
                raise ValueError("outcome observation identity mismatch")
        calculated_hash = canonical_digest(self.semantic_dict())
        if not self.observation_hash:
            object.__setattr__(self, "observation_hash", calculated_hash)
        else:
            _sha(self.observation_hash, "observation_hash")
            if self.observation_hash != calculated_hash:
                raise ValueError("outcome observation hash mismatch")

    @property
    def calculated_observation_id(self) -> str:
        evidence = [
            {
                "role": role, "identity": point.evidence_id,
                "version": point.source_version, "digest": point.source_digest,
            }
            for role, point in (("reference", self.reference), ("target", self.target))
            if point is not None
        ]
        if self.status is OutcomeObservationStatusV1.MISSING_INPUT or not evidence:
            evidence.append({
                "role": "missing_evidence_boundary",
                "identity": self.evaluation_boundary_utc,
                "version": self.policy_version,
                "digest": self.policy_digest,
            })
        return canonical_digest({
            "schema_version": OUTCOME_OBSERVATION_SCHEMA_V1,
            "ledger_entry_id": self.ledger_entry_id,
            "horizon_seconds": self.horizon_seconds,
            "source_evidence": evidence,
            "policy_digest": self.policy_digest,
        })

    @property
    def outcome_observation_id(self) -> str:
        return self.observation_id

    @property
    def analytical_decision(self) -> str:
        return self.decision

    @property
    def risk_decision_digest(self) -> str:
        return self.risk_digest

    @property
    def target_observed_at_utc(self) -> str | None:
        return None if self.target is None else self.target.observed_at_utc

    @property
    def reference_delta_seconds(self) -> Decimal | None:
        if self.reference is None:
            return None
        return Decimal(str((
            parse_utc(self.reference.observed_at_utc)
            - parse_utc(self.decision_evaluated_at_utc)
        ).total_seconds()))

    @property
    def target_observation_delay_seconds(self) -> Decimal | None:
        if self.target is None:
            return None
        return Decimal(str((
            parse_utc(self.target.observed_at_utc) - parse_utc(self.target_at_utc)
        ).total_seconds()))

    @property
    def price_return_ratio(self) -> Decimal | None:
        return self.price_ratio

    @property
    def price_return_pct(self) -> Decimal | None:
        return None if self.price_ratio is None else self.price_ratio * Decimal("100")

    @property
    def market_cap_return_ratio(self) -> Decimal | None:
        return self.market_cap_ratio

    @property
    def liquidity_change_ratio(self) -> Decimal | None:
        return self.liquidity_ratio

    @property
    def max_upside_if_available(self) -> Decimal | None:
        return self.maximum_upside_ratio

    @property
    def max_drawdown_if_available(self) -> Decimal | None:
        return self.maximum_drawdown_ratio

    def semantic_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "identity": {
                "outcome_observation_id": self.observation_id,
                "ledger_entry_id": self.ledger_entry_id,
                "evaluation_id": self.evaluation_id,
                "chain": self.chain,
                "network": self.network,
                "token_address": self.token_address,
                "decision_evaluated_at_utc": self.decision_evaluated_at_utc,
                "horizon_seconds": self.horizon_seconds,
                "target_observed_at_utc": self.target_observed_at_utc,
            },
            "decision_refs": {
                "analytical_decision": self.decision,
                "risk_decision": self.risk_decision,
                "decision_digest": self.decision_digest,
                "risk_decision_digest": self.risk_digest,
                "ledger_entry_hash": self.ledger_entry_hash,
            },
            "time": {
                "target_at_utc": self.target_at_utc,
                "evaluation_boundary_utc": self.evaluation_boundary_utc,
            },
            "status": self.status.value,
            "reason_codes": list(self.reason_codes),
            "reference_evidence": {
                "point": None if self.reference is None else self.reference.to_dict(),
                "reference_price": None if self.reference is None else decimal_text(self.reference.price_usd),
                "reference_market_cap": None if self.reference is None else decimal_text(self.reference.market_cap_usd),
                "reference_liquidity": None if self.reference is None else decimal_text(self.reference.liquidity_usd),
                "reference_source_identity": None if self.reference is None else self.reference.evidence_id,
                "reference_observed_at": None if self.reference is None else self.reference.observed_at_utc,
                "reference_delta_seconds": decimal_text(self.reference_delta_seconds),
            },
            "target_evidence": {
                "point": None if self.target is None else self.target.to_dict(),
                "observed_price": None if self.target is None else decimal_text(self.target.price_usd),
                "observed_market_cap": None if self.target is None else decimal_text(self.target.market_cap_usd),
                "observed_liquidity": None if self.target is None else decimal_text(self.target.liquidity_usd),
                "target_source_identity": None if self.target is None else self.target.evidence_id,
                "observed_at": None if self.target is None else self.target.observed_at_utc,
                "observation_delay_seconds": decimal_text(self.target_observation_delay_seconds),
            },
            "derived": {
                "price_return_ratio": decimal_text(self.price_return_ratio),
                "price_return_pct": decimal_text(self.price_return_pct),
                "market_cap_return_ratio": decimal_text(self.market_cap_return_ratio),
                "liquidity_change_ratio": decimal_text(self.liquidity_change_ratio),
                "max_upside_if_available": decimal_text(self.max_upside_if_available),
                "max_drawdown_if_available": decimal_text(self.max_drawdown_if_available),
                "series_point_count": self.series_point_count,
            },
            "provenance": {
                "policy_version": self.policy_version,
                "policy_digest": self.policy_digest,
                "source_priority": list(self.source_priority),
                "supersedes_observation_id": self.supersedes_observation_id,
            },
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.semantic_dict(),
            "recorded_at_utc": self.recorded_at_utc,
            "integrity": {"observation_hash": self.observation_hash},
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "OutcomeObservationV1":
        identity = value["identity"]
        decision = value["decision_refs"]
        time = value["time"]
        reference = value["reference_evidence"]
        target = value["target_evidence"]
        derived = value["derived"]
        provenance = value["provenance"]
        return cls(
            identity["outcome_observation_id"], identity["ledger_entry_id"], identity["evaluation_id"],
            identity["chain"], identity["network"], identity["token_address"],
            decision["analytical_decision"], decision["risk_decision"],
            decision["decision_digest"], decision["risk_decision_digest"],
            decision["ledger_entry_hash"], identity["decision_evaluated_at_utc"],
            identity["horizon_seconds"], time["target_at_utc"],
            time["evaluation_boundary_utc"], value["recorded_at_utc"],
            OutcomeObservationStatusV1(value["status"]), tuple(value["reason_codes"]),
            None if reference["point"] is None else OutcomeEvidencePointV1.from_dict(
                reference["point"]
            ),
            None if target["point"] is None else OutcomeEvidencePointV1.from_dict(
                target["point"]
            ),
            derived.get("price_return_ratio"), derived.get("market_cap_return_ratio"),
            derived.get("liquidity_change_ratio"), derived.get("max_upside_if_available"),
            derived.get("max_drawdown_if_available"), derived["series_point_count"],
            provenance["policy_version"], provenance["policy_digest"],
            tuple(provenance["source_priority"]),
            provenance.get("supersedes_observation_id"),
            value.get("schema_version", OUTCOME_OBSERVATION_SCHEMA_V1),
            value["integrity"]["observation_hash"],
        )


@dataclass(frozen=True)
class OutcomeReplayReportV1:
    status: OutcomeReplayStatusV1
    observation_id: str
    expected_hash: str | None
    actual_hash: str | None
    reason_codes: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.status, OutcomeReplayStatusV1):
            object.__setattr__(self, "status", OutcomeReplayStatusV1(self.status))
        _sha(self.observation_id, "observation_id")
        _sha(self.expected_hash, "expected_hash", optional=True)
        _sha(self.actual_hash, "actual_hash", optional=True)
        object.__setattr__(self, "reason_codes", _sorted_codes(
            self.reason_codes, "reason_codes"
        ))


@dataclass(frozen=True)
class OutcomeTelemetryV1:
    evaluated_boundary_utc: str
    counts_by_status: Mapping[str, int]
    counts_by_horizon: Mapping[str, int]
    counts_by_source: Mapping[str, int]
    observable_delays_seconds: tuple[Decimal, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "evaluated_boundary_utc", canonical_utc(
            self.evaluated_boundary_utc
        ))
        for name in ("counts_by_status", "counts_by_horizon", "counts_by_source"):
            values = dict(getattr(self, name))
            if any(not isinstance(key, str) or type(value) is not int or value < 0
                   for key, value in values.items()):
                raise ValueError(f"{name} must contain exact nonnegative counts")
            object.__setattr__(self, name, MappingProxyType(dict(sorted(values.items()))))
        delays = tuple(_decimal(value, "observable_delay") for value in self.observable_delays_seconds)
        if any(value is None or value < 0 for value in delays):
            raise ValueError("observable delays must be nonnegative")
        object.__setattr__(self, "observable_delays_seconds", delays)


__all__ = [
    "CANONICAL_FUSED_SOURCE_V1", "DEFAULT_OUTCOME_HORIZONS_V1",
    "OUTCOME_EVIDENCE_SCHEMA_V1", "OUTCOME_OBSERVATION_POLICY_V1",
    "OUTCOME_OBSERVATION_SCHEMA_V1", "OutcomeEvidencePointV1",
    "OutcomeObservationContradictionCodeV1", "OutcomeObservationContradictionV1",
    "OutcomeObservationPolicyV1", "OutcomeObservationStatusV1",
    "OutcomeObservationV1", "OutcomeReplayReportV1", "OutcomeReplayStatusV1",
    "OutcomeSchedulerStateV1", "OutcomeTelemetryV1", "decimal_text",
]
