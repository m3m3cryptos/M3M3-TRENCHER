"""Versioned conservative policy for the V6.7.2 fast decision gate."""
from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
import math
from types import MappingProxyType
from typing import Any, Mapping

from .decision_contract_v1 import DecisionRiskFlagV1, DecisionStateV1
from .signal_contract_v1 import canonical_digest
from .signal_policy_v1 import COMPONENT_NAMES


DECISION_POLICY_VERSION_V1 = "m3m3-fast-decision-policy/v2"


class DecisionPolicyErrorV1(ValueError):
    """A policy cannot be executed safely or deterministically."""


def _critical_rules() -> dict[str, DecisionRiskFlagV1]:
    return {
        "legacy_risk:authority_hazard": DecisionRiskFlagV1.AUTHORITY_SECURITY_HAZARD,
        "known_developer_rug_history": DecisionRiskFlagV1.KNOWN_DEVELOPER_RUG_PATTERN,
        "synchronized_wallet_evidence": DecisionRiskFlagV1.SYNCHRONIZED_WALLET_CLUSTER,
        "liquidity_below_hard_floor": DecisionRiskFlagV1.LIQUIDITY_BELOW_HARD_FLOOR,
    }


def _partial_penalties() -> dict[str, float]:
    return {"wallet": 0.03, "security": 0.02, "holder": 0.03, "developer": 0.03}


def _finite_ratio(value: float, name: str) -> float:
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(float(value)) or not 0 <= float(value) <= 1):
        raise DecisionPolicyErrorV1(f"{name} must be finite and between 0 and 1")
    return float(value)


@dataclass(frozen=True)
class DecisionPolicyV1:
    enter_score_threshold: float = 0.72
    reject_score_threshold: float = 0.30
    minimum_enter_confidence: float = 0.70
    minimum_enter_coverage: float = 0.75
    minimum_watch_confidence: float = 0.25
    required_components: tuple[str, ...] = ("liquidity", "market")
    critical_hard_negative_rules: Mapping[str, DecisionRiskFlagV1] = field(
        default_factory=_critical_rules
    )
    partial_source_penalties: Mapping[str, float] = field(default_factory=_partial_penalties)
    missing_required_behavior: DecisionStateV1 = DecisionStateV1.WATCH
    invalid_required_behavior: DecisionStateV1 = DecisionStateV1.WATCH
    stale_required_behavior: DecisionStateV1 = DecisionStateV1.WATCH
    unknown_hard_negative_behavior: DecisionStateV1 = DecisionStateV1.WATCH
    hard_positive_handling: str = "BOUNDED_PROBABILITY_BONUS"
    hard_positive_probability_bonus: float = 0.02
    critical_hard_negative_probability_factor: float = 0.25
    unknown_hard_negative_probability_factor: float = 0.50
    policy_version: str = DECISION_POLICY_VERSION_V1

    def __post_init__(self) -> None:
        for name in (
            "enter_score_threshold", "reject_score_threshold",
            "minimum_enter_confidence", "minimum_enter_coverage",
            "minimum_watch_confidence", "hard_positive_probability_bonus",
            "critical_hard_negative_probability_factor",
            "unknown_hard_negative_probability_factor",
        ):
            object.__setattr__(self, name, _finite_ratio(getattr(self, name), name))
        if not self.reject_score_threshold < self.enter_score_threshold:
            raise DecisionPolicyErrorV1(
                "thresholds must satisfy reject < enter",
            )
        required = tuple(sorted(set(self.required_components)))
        if not required or set(required) - set(COMPONENT_NAMES):
            raise DecisionPolicyErrorV1("required components must be canonical and nonempty")
        object.__setattr__(self, "required_components", required)
        rules = {}
        for flag, risk in dict(self.critical_hard_negative_rules).items():
            if not isinstance(flag, str) or not flag.strip() or flag != flag.strip():
                raise DecisionPolicyErrorV1("hard negative flags must be nonempty strings")
            rules[flag] = DecisionRiskFlagV1(risk)
        object.__setattr__(self, "critical_hard_negative_rules", MappingProxyType(
            dict(sorted(rules.items())),
        ))
        penalties = {}
        for component, penalty in dict(self.partial_source_penalties).items():
            if component not in COMPONENT_NAMES:
                raise DecisionPolicyErrorV1("partial source component must be canonical")
            penalties[component] = _finite_ratio(penalty, f"partial penalty {component}")
        if sum(penalties.values()) >= 1:
            raise DecisionPolicyErrorV1("partial source penalties must leave positive confidence")
        object.__setattr__(self, "partial_source_penalties", MappingProxyType(
            dict(sorted(penalties.items())),
        ))
        for name in (
            "missing_required_behavior", "invalid_required_behavior",
            "stale_required_behavior", "unknown_hard_negative_behavior",
        ):
            value = DecisionStateV1(getattr(self, name))
            if value not in {DecisionStateV1.WATCH, DecisionStateV1.REJECT}:
                raise DecisionPolicyErrorV1(f"{name} cannot permit ENTER")
            object.__setattr__(self, name, value)
        if self.hard_positive_handling != "BOUNDED_PROBABILITY_BONUS":
            raise DecisionPolicyErrorV1("unsupported hard positive handling")
        if not isinstance(self.policy_version, str) or not self.policy_version.strip():
            raise DecisionPolicyErrorV1("policy_version is required")

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "enter_score_threshold": self.enter_score_threshold,
            "reject_score_threshold": self.reject_score_threshold,
            "minimum_enter_confidence": self.minimum_enter_confidence,
            "minimum_enter_coverage": self.minimum_enter_coverage,
            "minimum_watch_confidence": self.minimum_watch_confidence,
            "required_components": list(self.required_components),
            "critical_hard_negative_rules": {
                name: risk.value for name, risk in self.critical_hard_negative_rules.items()
            },
            "partial_source_penalties": dict(self.partial_source_penalties),
            "missing_required_behavior": self.missing_required_behavior.value,
            "invalid_required_behavior": self.invalid_required_behavior.value,
            "stale_required_behavior": self.stale_required_behavior.value,
            "unknown_hard_negative_behavior": self.unknown_hard_negative_behavior.value,
            "hard_positive_handling": self.hard_positive_handling,
            "hard_positive_probability_bonus": self.hard_positive_probability_bonus,
            "critical_hard_negative_probability_factor": self.critical_hard_negative_probability_factor,
            "unknown_hard_negative_probability_factor": self.unknown_hard_negative_probability_factor,
        }

    @cached_property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "DecisionPolicyV1":
        return cls(
            enter_score_threshold=value["enter_score_threshold"],
            reject_score_threshold=value["reject_score_threshold"],
            minimum_enter_confidence=value["minimum_enter_confidence"],
            minimum_enter_coverage=value["minimum_enter_coverage"],
            minimum_watch_confidence=value["minimum_watch_confidence"],
            required_components=tuple(value["required_components"]),
            critical_hard_negative_rules={
                name: DecisionRiskFlagV1(risk)
                for name, risk in value["critical_hard_negative_rules"].items()
            },
            partial_source_penalties=value["partial_source_penalties"],
            missing_required_behavior=DecisionStateV1(value["missing_required_behavior"]),
            invalid_required_behavior=DecisionStateV1(value["invalid_required_behavior"]),
            stale_required_behavior=DecisionStateV1(value["stale_required_behavior"]),
            unknown_hard_negative_behavior=DecisionStateV1(value["unknown_hard_negative_behavior"]),
            hard_positive_handling=value["hard_positive_handling"],
            hard_positive_probability_bonus=value["hard_positive_probability_bonus"],
            critical_hard_negative_probability_factor=value[
                "critical_hard_negative_probability_factor"
            ],
            unknown_hard_negative_probability_factor=value[
                "unknown_hard_negative_probability_factor"
            ],
            policy_version=value.get("policy_version", DECISION_POLICY_VERSION_V1),
        )


__all__ = [
    "DECISION_POLICY_VERSION_V1", "DecisionPolicyErrorV1", "DecisionPolicyV1",
]
