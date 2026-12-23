"""Versioned, auditable V1 policy for signal fusion (not decision policy)."""
from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
from types import MappingProxyType
from typing import Any, Mapping

from .signal_contract_v1 import canonical_digest


SIGNAL_FUSION_POLICY_VERSION = "m3m3-signal-fusion-policy/v3"
COMPONENT_NAMES = (
    "wallet", "holder", "developer", "lineage", "migration", "market",
    "liquidity", "activity", "security",
)


@dataclass(frozen=True)
class ComponentFusionPolicyV1:
    weight: float
    required: bool
    minimum_coverage: float
    fresh_for_seconds: float
    stale_after_seconds: float
    confidence_floor: float
    enabled: bool = True
    degraded_factor: float = 0.5
    stale_factor: float = 0.1

    def __post_init__(self) -> None:
        for name in ("weight", "minimum_coverage", "fresh_for_seconds", "stale_after_seconds",
                     "confidence_floor", "degraded_factor", "stale_factor"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{name} must be numeric")
            object.__setattr__(self, name, float(value))
        if self.weight < 0:
            raise ValueError("component weight must be nonnegative")
        if not 0 <= self.minimum_coverage <= 1 or not 0 <= self.confidence_floor <= 1:
            raise ValueError("coverage and confidence floor must be between 0 and 1")
        if self.fresh_for_seconds < 0 or self.stale_after_seconds < self.fresh_for_seconds:
            raise ValueError("freshness thresholds must satisfy 0 <= fresh <= stale")
        if not 0 <= self.degraded_factor <= 1 or not 0 <= self.stale_factor <= self.degraded_factor:
            raise ValueError("freshness factors must satisfy 0 <= stale <= degraded <= 1")
        if type(self.required) is not bool or type(self.enabled) is not bool:
            raise ValueError("required and enabled must be booleans")

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "ComponentFusionPolicyV1":
        return cls(**value)


def _defaults() -> dict[str, ComponentFusionPolicyV1]:
    # Fast market/activity inputs decay sooner than holder/developer history.
    # These are reliability thresholds, never trading gates.
    return {
        # Static priors: the two canonical at-T components carry most weight.
        # Optional evidence can improve confidence but its absence is never
        # silently imputed as a neutral score.
        "wallet": ComponentFusionPolicyV1(0.04, False, 0.5, 900, 3600, 0.1),
        "holder": ComponentFusionPolicyV1(0.03, False, 0.5, 3600, 21600, 0.1),
        "developer": ComponentFusionPolicyV1(0.03, False, 0.5, 86400, 604800, 0.1),
        "lineage": ComponentFusionPolicyV1(0.02, False, 0.5, 300, 1800, 0.1),
        "migration": ComponentFusionPolicyV1(0.02, False, 0.5, 900, 3600, 0.1),
        "market": ComponentFusionPolicyV1(0.40, True, 0.25, 60, 300, 0.1),
        "liquidity": ComponentFusionPolicyV1(0.30, True, 0.5, 60, 300, 0.1),
        "activity": ComponentFusionPolicyV1(0.08, False, 0.5, 120, 600, 0.1),
        "security": ComponentFusionPolicyV1(0.08, False, 0.5, 3600, 86400, 0.1),
    }


@dataclass(frozen=True)
class SignalActivationPolicyV1:
    """Static, outcome-independent normalization and confidence contract."""

    policy_version: str = "m3m3-signal-activation-policy/v1"
    market_volume_floor_usd: float = 100.0
    market_volume_ceiling_usd: float = 1_000_000.0
    market_swaps_floor: float = 1.0
    market_swaps_ceiling: float = 10_000.0
    liquidity_floor_usd: float = 100.0
    liquidity_ceiling_usd: float = 1_000_000.0
    liquidity_ratio_ceiling: float = 0.20
    disagreement_penalty: float = 0.20

    def __post_init__(self) -> None:
        if not isinstance(self.policy_version, str) or not self.policy_version.strip():
            raise ValueError("activation policy_version is required")
        for name in (
            "market_volume_floor_usd", "market_volume_ceiling_usd",
            "market_swaps_floor", "market_swaps_ceiling", "liquidity_floor_usd",
            "liquidity_ceiling_usd", "liquidity_ratio_ceiling", "disagreement_penalty",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{name} must be numeric")
            object.__setattr__(self, name, float(value))
        if not (0 < self.market_volume_floor_usd < self.market_volume_ceiling_usd):
            raise ValueError("market volume bounds must be positive and ordered")
        if not (0 < self.market_swaps_floor < self.market_swaps_ceiling):
            raise ValueError("market swap bounds must be positive and ordered")
        if not (0 < self.liquidity_floor_usd < self.liquidity_ceiling_usd):
            raise ValueError("liquidity bounds must be positive and ordered")
        if self.liquidity_ratio_ceiling <= 0 or not 0 <= self.disagreement_penalty <= 1:
            raise ValueError("activation ratios must be bounded")

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SignalActivationPolicyV1":
        return cls(**value)


@dataclass(frozen=True)
class SignalFusionPolicyV1:
    components: Mapping[str, ComponentFusionPolicyV1] = field(default_factory=_defaults)
    activation: SignalActivationPolicyV1 | None = field(default_factory=SignalActivationPolicyV1)
    policy_version: str = SIGNAL_FUSION_POLICY_VERSION

    def __post_init__(self) -> None:
        values = dict(self.components)
        if set(values) != set(COMPONENT_NAMES):
            raise ValueError("fusion policy must define exactly the canonical components")
        if any(not isinstance(value, ComponentFusionPolicyV1) for value in values.values()):
            raise ValueError("component policies must be ComponentFusionPolicyV1")
        if not isinstance(self.policy_version, str) or not self.policy_version.strip():
            raise ValueError("policy_version is required")
        if not any(value.enabled and value.weight > 0 for value in values.values()):
            raise ValueError("at least one weighted component must be enabled")
        object.__setattr__(self, "components", MappingProxyType(dict(sorted(values.items()))))
        if self.activation is not None and not isinstance(self.activation, SignalActivationPolicyV1):
            raise ValueError("validated activation policy required")

    def to_dict(self) -> dict[str, Any]:
        result = {
            "policy_version": self.policy_version,
            "components": {name: self.components[name].to_dict() for name in COMPONENT_NAMES},
        }
        if self.activation is not None:
            result["activation"] = self.activation.to_dict()
        return result

    @cached_property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "SignalFusionPolicyV1":
        return cls(
            components={name: ComponentFusionPolicyV1.from_dict(item)
                        for name, item in value["components"].items()},
            activation=(SignalActivationPolicyV1.from_dict(value["activation"])
                        if "activation" in value else None),
            policy_version=value.get("policy_version", SIGNAL_FUSION_POLICY_VERSION),
        )


__all__ = [
    "COMPONENT_NAMES", "SIGNAL_FUSION_POLICY_VERSION", "ComponentFusionPolicyV1",
    "SignalActivationPolicyV1", "SignalFusionPolicyV1",
]
