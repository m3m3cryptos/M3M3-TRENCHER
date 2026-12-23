"""Typed, replayable contracts for the V6.7.2 analytical decision gate."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import json
import math
import re
from typing import Any, Mapping

from .signal_contract_v1 import (
    SignalFusionResultV1, canonical_digest, canonical_utc,
)


DECISION_INPUT_SCHEMA_V1 = "m3m3-decision-input/v1"
DECISION_SCHEMA_V1 = "m3m3-decision/v1"


class DecisionStateV1(str, Enum):
    ENTER = "ENTER"
    WATCH = "WATCH"
    REJECT = "REJECT"


class DecisionReasonCodeV1(str, Enum):
    AGGREGATE_SCORE_MISSING = "AGGREGATE_SCORE_MISSING"
    AMBIGUOUS_SIGNAL_SET = "AMBIGUOUS_SIGNAL_SET"
    CRITICAL_HARD_NEGATIVE = "CRITICAL_HARD_NEGATIVE"
    ENTER_POLICY_SATISFIED = "ENTER_POLICY_SATISFIED"
    HARD_POSITIVE_PRESENT = "HARD_POSITIVE_PRESENT"
    HIGH_AGGREGATE_SCORE = "HIGH_AGGREGATE_SCORE"
    INPUT_INVALID = "INPUT_INVALID"
    INTERMEDIATE_AGGREGATE_SCORE = "INTERMEDIATE_AGGREGATE_SCORE"
    LOW_AGGREGATE_SCORE = "LOW_AGGREGATE_SCORE"
    LOW_CONFIDENCE = "LOW_CONFIDENCE"
    LOW_COVERAGE = "LOW_COVERAGE"
    OPTIONAL_COMPONENT_MISSING = "OPTIONAL_COMPONENT_MISSING"
    PARTIAL_SOURCE_COVERAGE = "PARTIAL_SOURCE_COVERAGE"
    REQUIRED_COMPONENT_INVALID = "REQUIRED_COMPONENT_INVALID"
    REQUIRED_COMPONENT_MISSING = "REQUIRED_COMPONENT_MISSING"
    REQUIRED_COMPONENT_STALE = "REQUIRED_COMPONENT_STALE"
    UNMAPPED_HARD_NEGATIVE = "UNMAPPED_HARD_NEGATIVE"
    PROBABILITY_UNCALIBRATED_PROXY = "PROBABILITY_UNCALIBRATED_PROXY"


class DecisionRiskFlagV1(str, Enum):
    AUTHORITY_SECURITY_HAZARD = "AUTHORITY_SECURITY_HAZARD"
    INPUT_INTEGRITY_FAILURE = "INPUT_INTEGRITY_FAILURE"
    KNOWN_DEVELOPER_RUG_PATTERN = "KNOWN_DEVELOPER_RUG_PATTERN"
    LIQUIDITY_BELOW_HARD_FLOOR = "LIQUIDITY_BELOW_HARD_FLOOR"
    SYNCHRONIZED_WALLET_CLUSTER = "SYNCHRONIZED_WALLET_CLUSTER"
    UNMAPPED_HARD_NEGATIVE = "UNMAPPED_HARD_NEGATIVE"


class DecisionInputErrorV1(ValueError):
    """The gate cannot safely identify or interpret the supplied input."""


def _ratio(value: float, name: str) -> float:
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(float(value)) or not 0 <= float(value) <= 1):
        raise ValueError(f"{name} must be finite and between 0 and 1")
    return float(value)


def _sha(value: str, name: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"{name} must be lowercase SHA-256")
    return value


@dataclass(frozen=True)
class DecisionInputV1:
    fusion_result: SignalFusionResultV1
    evaluated_at_utc: str
    schema_version: str = DECISION_INPUT_SCHEMA_V1

    def __post_init__(self) -> None:
        if not isinstance(self.fusion_result, SignalFusionResultV1):
            raise DecisionInputErrorV1("validated SignalFusionResultV1 required")
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))
        if self.schema_version != DECISION_INPUT_SCHEMA_V1:
            raise DecisionInputErrorV1("unsupported decision input schema")

    @property
    def input_digest(self) -> str:
        return canonical_digest({
            "schema_version": self.schema_version,
            "source_fusion_digest": self.fusion_result.provenance.result_digest,
            "evaluated_at_utc": self.evaluated_at_utc,
        })


@dataclass(frozen=True)
class DecisionV1:
    chain: str
    network: str
    token_address: str
    evaluation_id: str
    evaluated_at_utc: str
    decision: DecisionStateV1
    probability: float
    confidence: float
    coverage_ratio: float
    aggregate_score: float | None
    reason_codes: tuple[DecisionReasonCodeV1, ...]
    risk_flags: tuple[DecisionRiskFlagV1, ...]
    missing_required: tuple[str, ...]
    missing_optional: tuple[str, ...]
    source_fusion_digest: str
    policy_version: str
    policy_digest: str
    decision_digest: str
    decision_latency_ms: float
    schema_version: str = DECISION_SCHEMA_V1
    probability_kind: str = "UNCALIBRATED_PROXY"

    def __post_init__(self) -> None:
        for name in ("chain", "network", "token_address", "evaluation_id", "policy_version"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or value != value.strip():
                raise ValueError(f"{name} must be a nonempty trimmed string")
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))
        if not isinstance(self.decision, DecisionStateV1):
            object.__setattr__(self, "decision", DecisionStateV1(self.decision))
        for name in ("probability", "confidence", "coverage_ratio"):
            object.__setattr__(self, name, _ratio(getattr(self, name), name))
        if self.aggregate_score is not None:
            object.__setattr__(self, "aggregate_score", _ratio(
                self.aggregate_score, "aggregate_score",
            ))
        reasons = tuple(sorted(
            {DecisionReasonCodeV1(value) for value in self.reason_codes},
            key=lambda value: value.value,
        ))
        risks = tuple(sorted(
            {DecisionRiskFlagV1(value) for value in self.risk_flags},
            key=lambda value: value.value,
        ))
        missing = tuple(sorted(set(self.missing_required)))
        optional = tuple(sorted(set(self.missing_optional)))
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (*missing, *optional)
        ):
            raise ValueError("missing component values must be nonempty strings")
        if set(missing) & set(optional):
            raise ValueError("a component cannot be both required and optional")
        object.__setattr__(self, "reason_codes", reasons)
        object.__setattr__(self, "risk_flags", risks)
        object.__setattr__(self, "missing_required", missing)
        object.__setattr__(self, "missing_optional", optional)
        _sha(self.source_fusion_digest, "source_fusion_digest")
        _sha(self.policy_digest, "policy_digest")
        if self.decision_digest:
            _sha(self.decision_digest, "decision_digest")
        if (isinstance(self.decision_latency_ms, bool)
                or not isinstance(self.decision_latency_ms, (int, float))
                or not math.isfinite(float(self.decision_latency_ms))
                or self.decision_latency_ms < 0):
            raise ValueError("decision latency must be finite and nonnegative")
        object.__setattr__(self, "decision_latency_ms", round(
            float(self.decision_latency_ms), 6,
        ))
        if self.schema_version != DECISION_SCHEMA_V1:
            raise ValueError("unsupported decision schema")
        if self.probability_kind != "UNCALIBRATED_PROXY":
            raise ValueError("probability must be explicitly typed UNCALIBRATED_PROXY")
        if self.decision_digest and self.decision_digest != self.calculated_decision_digest:
            raise ValueError("decision digest mismatch")

    def to_dict(self, *, semantic: bool = False) -> dict[str, Any]:
        result = {
            "schema_version": self.schema_version,
            "identity": {
                "chain": self.chain,
                "network": self.network,
                "token_address": self.token_address,
                "evaluation_id": self.evaluation_id,
                "evaluated_at_utc": self.evaluated_at_utc,
            },
            "decision": self.decision.value,
            "probability": self.probability,
            "probability_kind": self.probability_kind,
            "confidence": self.confidence,
            "coverage_ratio": self.coverage_ratio,
            "aggregate_score": self.aggregate_score,
            "reason_codes": [value.value for value in self.reason_codes],
            "risk_flags": [value.value for value in self.risk_flags],
            "missing_required": list(self.missing_required),
            "missing_optional": list(self.missing_optional),
            "source_fusion_digest": self.source_fusion_digest,
            "policy_version": self.policy_version,
            "policy_digest": self.policy_digest,
        }
        if not semantic:
            result["decision_digest"] = self.decision_digest
            result["observability"] = {"decision_latency_ms": self.decision_latency_ms}
        return result

    @property
    def calculated_decision_digest(self) -> str:
        return canonical_digest(self.to_dict(semantic=True))

    def validate_digest(self) -> None:
        if self.decision_digest != self.calculated_decision_digest:
            raise ValueError("decision digest mismatch")

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(), sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        )

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "DecisionV1":
        identity = value["identity"]
        return cls(
            chain=identity["chain"], network=identity["network"],
            token_address=identity["token_address"],
            evaluation_id=identity["evaluation_id"],
            evaluated_at_utc=identity["evaluated_at_utc"],
            decision=DecisionStateV1(value["decision"]),
            probability=value["probability"], confidence=value["confidence"],
            coverage_ratio=value["coverage_ratio"],
            aggregate_score=value.get("aggregate_score"),
            reason_codes=tuple(DecisionReasonCodeV1(item) for item in value["reason_codes"]),
            risk_flags=tuple(DecisionRiskFlagV1(item) for item in value["risk_flags"]),
            missing_required=tuple(value.get("missing_required", ())),
            missing_optional=tuple(value.get("missing_optional", ())),
            source_fusion_digest=value["source_fusion_digest"],
            policy_version=value["policy_version"], policy_digest=value["policy_digest"],
            decision_digest=value["decision_digest"],
            decision_latency_ms=value.get("observability", {}).get("decision_latency_ms", 0.0),
            schema_version=value.get("schema_version", DECISION_SCHEMA_V1),
            probability_kind=value.get("probability_kind", "UNCALIBRATED_PROXY"),
        )

    @classmethod
    def from_json(cls, value: str) -> "DecisionV1":
        result = cls.from_dict(json.loads(value))
        result.validate_digest()
        return result


__all__ = [
    "DECISION_INPUT_SCHEMA_V1", "DECISION_SCHEMA_V1", "DecisionInputErrorV1",
    "DecisionInputV1", "DecisionReasonCodeV1", "DecisionRiskFlagV1",
    "DecisionStateV1", "DecisionV1",
]
