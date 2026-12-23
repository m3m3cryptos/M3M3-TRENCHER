"""Versioned, deterministic contracts for calibration-readiness reporting.

The report is descriptive and read-only.  It cannot fit a model, change a
threshold, or authorize execution.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import json
from types import MappingProxyType
from typing import Any, Mapping

from .signal_contract_v1 import canonical_digest, canonical_json


CALIBRATION_READINESS_REPORT_SCHEMA_V1 = "m3m3-calibration-readiness-report/v1"
CALIBRATION_READINESS_POLICY_SCHEMA_V1 = "m3m3-calibration-readiness-policy/v1"
CALIBRATION_READINESS_AUDIT_SCHEMA_V1 = "m3m3-calibration-readiness-audit/v1"


class CalibrationReadinessVerdictV1(str, Enum):
    NOT_READY = "NOT_READY"
    READY_FOR_CALIBRATION = "READY_FOR_CALIBRATION"
    READY_FOR_PAPER_TRADING = "READY_FOR_PAPER_TRADING"


class CalibrationReadinessBlockerV1(str, Enum):
    INTEGRITY_FATAL = "INTEGRITY_FATAL"
    LEAKAGE_DETECTED = "LEAKAGE_DETECTED"
    DUPLICATE_IDENTITIES = "DUPLICATE_IDENTITIES"
    INSUFFICIENT_USABLE_OUTCOMES = "INSUFFICIENT_USABLE_OUTCOMES"
    INSUFFICIENT_UNIQUE_TOKENS = "INSUFFICIENT_UNIQUE_TOKENS"
    TOKEN_CONCENTRATION_TOO_HIGH = "TOKEN_CONCENTRATION_TOO_HIGH"
    INSUFFICIENT_TEMPORAL_SPAN = "INSUFFICIENT_TEMPORAL_SPAN"
    INSUFFICIENT_TEMPORAL_FOLDS = "INSUFFICIENT_TEMPORAL_FOLDS"
    ANALYTIC_CLASS_COLLAPSE = "ANALYTIC_CLASS_COLLAPSE"
    AGGREGATE_SCORE_MISSING = "AGGREGATE_SCORE_MISSING"
    AGGREGATE_SCORE_DEGENERATE = "AGGREGATE_SCORE_DEGENERATE"
    COMPONENT_SCORE_MISSING = "COMPONENT_SCORE_MISSING"
    CONFIDENCE_MISSING = "CONFIDENCE_MISSING"
    CONFIDENCE_DEGENERATE = "CONFIDENCE_DEGENERATE"
    PROBABILITY_MISSING = "PROBABILITY_MISSING"
    PROBABILITY_DEGENERATE = "PROBABILITY_DEGENERATE"
    REQUIRED_COMPONENT_COVERAGE_LOW = "REQUIRED_COMPONENT_COVERAGE_LOW"
    OUTCOME_COVERAGE_LOW = "OUTCOME_COVERAGE_LOW"
    MARKET_CAP_COVERAGE_LOW = "MARKET_CAP_COVERAGE_LOW"
    PRICE_OUTLIER_UNRESOLVED = "PRICE_OUTLIER_UNRESOLVED"
    PROVIDER_COVERAGE_INSUFFICIENT = "PROVIDER_COVERAGE_INSUFFICIENT"
    PAPER_TRADING_INFRASTRUCTURE_MISSING = "PAPER_TRADING_INFRASTRUCTURE_MISSING"


class PaperCapabilityStatusV1(str, Enum):
    EXISTS = "EXISTS"
    PARTIAL = "PARTIAL"
    MISSING = "MISSING"


PAPER_CAPABILITY_NAMES_V1 = (
    "quote_source", "deterministic_intent", "slippage_model", "fee_model",
    "price_impact", "requote", "simulated_fills", "fill_reconciliation",
    "virtual_portfolio", "position_sizing", "circuit_breakers",
    "post_buy_monitor", "pnl_accounting",
)


@dataclass(frozen=True)
class CalibrationReadinessPolicyV1:
    score_presence_minimum: float = 0.95
    confidence_presence_minimum: float = 0.95
    probability_presence_minimum: float = 0.95
    minimum_analytic_classes: int = 2
    minimum_independent_tokens_per_class_horizon: int = 385
    minimum_usable_evaluation_clusters: int = 1000
    minimum_temporal_span_days: int = 30
    minimum_weekly_folds: int = 4
    required_components: tuple[str, ...] = ("activity", "security")
    required_component_coverage_minimum: float = 0.95
    usable_outcome_coverage_minimum: float = 0.80
    top_n_concentration_n: int = 10
    top_n_concentration_maximum: float = 0.20
    market_cap_coverage_minimum: float = 0.95
    primary_horizons: tuple[int, ...] = (300, 600, 1800, 3600)
    minimum_distinct_providers: int = 2
    absolute_price_return_outlier: float = 100.0
    policy_version: str = CALIBRATION_READINESS_POLICY_SCHEMA_V1

    def __post_init__(self) -> None:
        if self.policy_version != CALIBRATION_READINESS_POLICY_SCHEMA_V1:
            raise ValueError("unsupported calibration-readiness policy")
        ratios = (
            "score_presence_minimum", "confidence_presence_minimum",
            "probability_presence_minimum", "required_component_coverage_minimum",
            "usable_outcome_coverage_minimum", "top_n_concentration_maximum",
            "market_cap_coverage_minimum",
        )
        for name in ratios:
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 1:
                raise ValueError(f"{name} must be between zero and one")
        positives = (
            "minimum_analytic_classes", "minimum_independent_tokens_per_class_horizon",
            "minimum_usable_evaluation_clusters", "minimum_temporal_span_days",
            "minimum_weekly_folds", "top_n_concentration_n",
            "minimum_distinct_providers",
        )
        for name in positives:
            if type(getattr(self, name)) is not int or getattr(self, name) <= 0:
                raise ValueError(f"{name} must be a positive integer")
        components = tuple(sorted(set(self.required_components)))
        if not components or any(not isinstance(value, str) or not value for value in components):
            raise ValueError("required_components must be nonempty strings")
        object.__setattr__(self, "required_components", components)
        horizons = tuple(sorted(set(self.primary_horizons)))
        if not horizons or any(type(value) is not int or value <= 0 for value in horizons):
            raise ValueError("primary_horizons must be positive integers")
        object.__setattr__(self, "primary_horizons", horizons)
        if self.absolute_price_return_outlier <= 0:
            raise ValueError("absolute_price_return_outlier must be positive")

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "score_presence_minimum": self.score_presence_minimum,
            "confidence_presence_minimum": self.confidence_presence_minimum,
            "probability_presence_minimum": self.probability_presence_minimum,
            "minimum_analytic_classes": self.minimum_analytic_classes,
            "minimum_independent_tokens_per_class_horizon": (
                self.minimum_independent_tokens_per_class_horizon
            ),
            "minimum_usable_evaluation_clusters": self.minimum_usable_evaluation_clusters,
            "minimum_temporal_span_days": self.minimum_temporal_span_days,
            "minimum_weekly_folds": self.minimum_weekly_folds,
            "required_components": list(self.required_components),
            "required_component_coverage_minimum": self.required_component_coverage_minimum,
            "usable_outcome_coverage_minimum": self.usable_outcome_coverage_minimum,
            "top_n_concentration_n": self.top_n_concentration_n,
            "top_n_concentration_maximum": self.top_n_concentration_maximum,
            "market_cap_coverage_minimum": self.market_cap_coverage_minimum,
            "primary_horizons": list(self.primary_horizons),
            "minimum_distinct_providers": self.minimum_distinct_providers,
            "absolute_price_return_outlier": self.absolute_price_return_outlier,
        }

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())


@dataclass(frozen=True)
class CalibrationReadinessReportV1:
    payload: Mapping[str, Any]

    def __post_init__(self) -> None:
        normalized = json.loads(canonical_json(dict(self.payload)))
        if normalized.get("schema_version") != CALIBRATION_READINESS_REPORT_SCHEMA_V1:
            raise ValueError("unsupported calibration-readiness report schema")
        try:
            CalibrationReadinessVerdictV1(normalized["readiness"]["verdict"])
            blockers = normalized["readiness"]["blockers"]
            if blockers != sorted(set(blockers)):
                raise ValueError("readiness blockers must be sorted and unique")
            for blocker in blockers:
                CalibrationReadinessBlockerV1(blocker)
        except (KeyError, TypeError) as exc:
            raise ValueError("invalid calibration-readiness report") from exc
        digest = normalized.get("report_digest")
        semantic = {key: value for key, value in normalized.items() if key != "report_digest"}
        expected = canonical_digest(semantic)
        if digest is None:
            normalized["report_digest"] = expected
        elif digest != expected:
            raise ValueError("calibration-readiness report digest mismatch")
        canonical_json(normalized)
        object.__setattr__(self, "payload", MappingProxyType(normalized))

    @property
    def report_digest(self) -> str:
        return str(self.payload["report_digest"])

    @property
    def verdict(self) -> CalibrationReadinessVerdictV1:
        return CalibrationReadinessVerdictV1(self.payload["readiness"]["verdict"])

    def to_dict(self) -> dict[str, Any]:
        return json.loads(canonical_json(dict(self.payload)))

    def to_json(self) -> str:
        return canonical_json(self.to_dict())


__all__ = [
    "CALIBRATION_READINESS_AUDIT_SCHEMA_V1",
    "CALIBRATION_READINESS_POLICY_SCHEMA_V1",
    "CALIBRATION_READINESS_REPORT_SCHEMA_V1",
    "PAPER_CAPABILITY_NAMES_V1", "CalibrationReadinessBlockerV1",
    "CalibrationReadinessPolicyV1", "CalibrationReadinessReportV1",
    "CalibrationReadinessVerdictV1", "PaperCapabilityStatusV1",
]
