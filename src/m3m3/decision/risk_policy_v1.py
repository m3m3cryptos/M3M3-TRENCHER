"""Versioned conservative policy for the V6.7.3 reflex/risk gate."""
from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
import math
from typing import Any, Mapping

from .risk_contract_v1 import MoneyValueV1, RiskDecisionStateV1
from .signal_contract_v1 import canonical_digest


RISK_POLICY_VERSION_V1 = "m3m3-reflex-risk-policy/v1"


class RiskPolicyErrorV1(ValueError):
    """Risk policy cannot be evaluated safely."""


def _usd(amount: str) -> MoneyValueV1:
    return MoneyValueV1(amount, "USD")


def _ratio(value: Any, name: str) -> float:
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(float(value)) or not 0 <= float(value) <= 1):
        raise RiskPolicyErrorV1(f"{name} must be finite and between 0 and 1")
    return float(value)


def _nonnegative(value: Any, name: str, *, positive: bool = False) -> float:
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(float(value)) or float(value) < 0
            or (positive and float(value) == 0)):
        qualifier = "positive" if positive else "nonnegative"
        raise RiskPolicyErrorV1(f"{name} must be finite and {qualifier}")
    return float(value)


@dataclass(frozen=True)
class RiskPolicyV1:
    max_daily_loss_absolute: MoneyValueV1 = field(default_factory=lambda: _usd("500"))
    max_daily_loss_ratio: float = 0.05
    max_total_exposure_ratio: float = 0.50
    max_token_exposure_ratio: float = 0.10
    allow_position_increase: bool = False
    token_cooldown_seconds: float = 3600.0
    min_liquidity_absolute: MoneyValueV1 = field(default_factory=lambda: _usd("50000"))
    min_liquidity_to_position_ratio: float = 20.0
    max_quote_age_seconds: float = 30.0
    max_market_age_seconds: float = 60.0
    max_liquidity_age_seconds: float = 60.0
    max_slippage_bps: float = 100.0
    max_price_impact_bps: float = 200.0
    max_fee_absolute: MoneyValueV1 = field(default_factory=lambda: _usd("25"))
    max_fee_to_position_ratio: float = 0.01
    missing_liquidity_behavior: RiskDecisionStateV1 = RiskDecisionStateV1.DEFER
    missing_quote_behavior: RiskDecisionStateV1 = RiskDecisionStateV1.DEFER
    missing_slippage_behavior: RiskDecisionStateV1 = RiskDecisionStateV1.DEFER
    missing_price_impact_behavior: RiskDecisionStateV1 = RiskDecisionStateV1.DEFER
    missing_fee_behavior: RiskDecisionStateV1 = RiskDecisionStateV1.DEFER
    stale_market_behavior: RiskDecisionStateV1 = RiskDecisionStateV1.DEFER
    calibration_status: str = "CALIBRATION_REQUIRED"
    policy_version: str = RISK_POLICY_VERSION_V1

    def __post_init__(self) -> None:
        for name in (
            "max_daily_loss_absolute", "min_liquidity_absolute", "max_fee_absolute",
        ):
            value = getattr(self, name)
            if not isinstance(value, MoneyValueV1) or value.amount < 0:
                raise RiskPolicyErrorV1(f"{name} must be nonnegative MoneyValueV1")
        if self.min_liquidity_absolute.amount == 0:
            raise RiskPolicyErrorV1("min_liquidity_absolute must be positive")
        for name in (
            "max_daily_loss_ratio", "max_total_exposure_ratio",
            "max_token_exposure_ratio", "max_fee_to_position_ratio",
        ):
            object.__setattr__(self, name, _ratio(getattr(self, name), name))
        for name in (
            "token_cooldown_seconds", "max_quote_age_seconds",
            "max_market_age_seconds", "max_liquidity_age_seconds",
            "max_slippage_bps", "max_price_impact_bps",
        ):
            object.__setattr__(self, name, _nonnegative(getattr(self, name), name))
        object.__setattr__(self, "min_liquidity_to_position_ratio", _nonnegative(
            self.min_liquidity_to_position_ratio,
            "min_liquidity_to_position_ratio", positive=True,
        ))
        if type(self.allow_position_increase) is not bool:
            raise RiskPolicyErrorV1("allow_position_increase must be boolean")
        for name in (
            "missing_liquidity_behavior", "missing_quote_behavior",
            "missing_slippage_behavior", "missing_price_impact_behavior",
            "missing_fee_behavior", "stale_market_behavior",
        ):
            value = RiskDecisionStateV1(getattr(self, name))
            if value not in {RiskDecisionStateV1.DEFER, RiskDecisionStateV1.BLOCK}:
                raise RiskPolicyErrorV1(f"{name} must fail closed to DEFER or BLOCK")
            object.__setattr__(self, name, value)
        if self.calibration_status != "CALIBRATION_REQUIRED":
            raise RiskPolicyErrorV1("V1 defaults must remain CALIBRATION_REQUIRED")
        if not isinstance(self.policy_version, str) or not self.policy_version.strip():
            raise RiskPolicyErrorV1("policy_version is required")

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "calibration_status": self.calibration_status,
            "max_daily_loss_absolute": self.max_daily_loss_absolute.to_dict(),
            "max_daily_loss_ratio": self.max_daily_loss_ratio,
            "max_total_exposure_ratio": self.max_total_exposure_ratio,
            "max_token_exposure_ratio": self.max_token_exposure_ratio,
            "allow_position_increase": self.allow_position_increase,
            "token_cooldown_seconds": self.token_cooldown_seconds,
            "min_liquidity_absolute": self.min_liquidity_absolute.to_dict(),
            "min_liquidity_to_position_ratio": self.min_liquidity_to_position_ratio,
            "max_quote_age_seconds": self.max_quote_age_seconds,
            "max_market_age_seconds": self.max_market_age_seconds,
            "max_liquidity_age_seconds": self.max_liquidity_age_seconds,
            "max_slippage_bps": self.max_slippage_bps,
            "max_price_impact_bps": self.max_price_impact_bps,
            "max_fee_absolute": self.max_fee_absolute.to_dict(),
            "max_fee_to_position_ratio": self.max_fee_to_position_ratio,
            "missing_liquidity_behavior": self.missing_liquidity_behavior.value,
            "missing_quote_behavior": self.missing_quote_behavior.value,
            "missing_slippage_behavior": self.missing_slippage_behavior.value,
            "missing_price_impact_behavior": self.missing_price_impact_behavior.value,
            "missing_fee_behavior": self.missing_fee_behavior.value,
            "stale_market_behavior": self.stale_market_behavior.value,
        }

    @cached_property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())

    def threshold_snapshot(self) -> dict[str, Any]:
        """Stable policy subset copied to RiskDecisionV1 for observability."""
        return {
            name: value for name, value in self.to_dict().items()
            if name not in {
                "policy_version", "calibration_status",
                "missing_liquidity_behavior", "missing_quote_behavior",
                "missing_slippage_behavior", "missing_price_impact_behavior",
                "missing_fee_behavior", "stale_market_behavior",
            }
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "RiskPolicyV1":
        return cls(
            max_daily_loss_absolute=MoneyValueV1.from_dict(value["max_daily_loss_absolute"]),
            max_daily_loss_ratio=value["max_daily_loss_ratio"],
            max_total_exposure_ratio=value["max_total_exposure_ratio"],
            max_token_exposure_ratio=value["max_token_exposure_ratio"],
            allow_position_increase=value["allow_position_increase"],
            token_cooldown_seconds=value["token_cooldown_seconds"],
            min_liquidity_absolute=MoneyValueV1.from_dict(value["min_liquidity_absolute"]),
            min_liquidity_to_position_ratio=value["min_liquidity_to_position_ratio"],
            max_quote_age_seconds=value["max_quote_age_seconds"],
            max_market_age_seconds=value["max_market_age_seconds"],
            max_liquidity_age_seconds=value["max_liquidity_age_seconds"],
            max_slippage_bps=value["max_slippage_bps"],
            max_price_impact_bps=value["max_price_impact_bps"],
            max_fee_absolute=MoneyValueV1.from_dict(value["max_fee_absolute"]),
            max_fee_to_position_ratio=value["max_fee_to_position_ratio"],
            missing_liquidity_behavior=RiskDecisionStateV1(value["missing_liquidity_behavior"]),
            missing_quote_behavior=RiskDecisionStateV1(value["missing_quote_behavior"]),
            missing_slippage_behavior=RiskDecisionStateV1(value["missing_slippage_behavior"]),
            missing_price_impact_behavior=RiskDecisionStateV1(
                value["missing_price_impact_behavior"]
            ),
            missing_fee_behavior=RiskDecisionStateV1(value["missing_fee_behavior"]),
            stale_market_behavior=RiskDecisionStateV1(value["stale_market_behavior"]),
            calibration_status=value.get("calibration_status", "CALIBRATION_REQUIRED"),
            policy_version=value.get("policy_version", RISK_POLICY_VERSION_V1),
        )


__all__ = ["RISK_POLICY_VERSION_V1", "RiskPolicyErrorV1", "RiskPolicyV1"]
