"""Versioned contracts for prospective, shadow-only evidence capture.

This layer schedules descriptive outcome observations.  It deliberately has no
decision, risk, fusion, admission, execution, provider, or feedback policy.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from .outcome_observation_contract_v1 import DEFAULT_OUTCOME_HORIZONS_V1
from .signal_contract_v1 import canonical_digest


PROSPECTIVE_CAPTURE_POLICY_V1 = "m3m3-prospective-evidence-capture-policy/v1"
PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1 = "m3m3-prospective-evidence-capture-task/v1"
CALIBRATION_READINESS_POLICY_V1 = "m3m3-calibration-readiness-policy/v1"


class ProspectiveCaptureStateV1(str, Enum):
    DISCOVERED = "DISCOVERED"
    WAITING_REFERENCE = "WAITING_REFERENCE"
    WAITING_HORIZON = "WAITING_HORIZON"
    OBSERVABLE = "OBSERVABLE"
    OUTCOME_RECORDED = "OUTCOME_RECORDED"
    DATASET_RECORDED = "DATASET_RECORDED"
    MISSING_INPUT = "MISSING_INPUT"
    FAILED = "FAILED"


class ProspectiveCaptureWarningCodeV1(str, Enum):
    DECISION_LEDGER_INVALID = "DECISION_LEDGER_INVALID"
    FUSED_SOURCE_UNAVAILABLE = "FUSED_SOURCE_UNAVAILABLE"
    REFERENCE_MISSING = "REFERENCE_MISSING"
    OUTCOME_LATE = "OUTCOME_LATE"
    OUTCOME_MISSING = "OUTCOME_MISSING"
    CAPTURE_BACKLOG_GROWING = "CAPTURE_BACKLOG_GROWING"
    CAPTURE_NO_PROGRESS = "CAPTURE_NO_PROGRESS"
    OUTCOME_REPLAY_DIVERGED = "OUTCOME_REPLAY_DIVERGED"
    DATASET_AUDIT_FAILED = "DATASET_AUDIT_FAILED"
    SOURCE_MUTATED = "SOURCE_MUTATED"
    FORBIDDEN_EXECUTION_CAPABILITY = "FORBIDDEN_EXECUTION_CAPABILITY"


@dataclass(frozen=True)
class ProspectiveCapturePolicyV1:
    horizons_seconds: tuple[int, ...] = DEFAULT_OUTCOME_HORIZONS_V1
    reference_tolerance_seconds: int = 120
    target_tolerance_seconds: int = 120
    max_scheduled_pending: int = 10_000
    max_observations_per_cycle: int = 100
    max_decisions_discovered_per_cycle: int = 100
    warning_repeat_cycles: int = 3
    warning_cooldown_cycles: int = 30
    policy_version: str = PROSPECTIVE_CAPTURE_POLICY_V1

    def __post_init__(self) -> None:
        horizons = tuple(self.horizons_seconds)
        if not horizons or horizons != tuple(sorted(set(horizons))) or any(
            type(value) is not int or value <= 0 for value in horizons
        ):
            raise ValueError("capture horizons must be sorted unique positive integers")
        object.__setattr__(self, "horizons_seconds", horizons)
        for name in (
            "reference_tolerance_seconds", "target_tolerance_seconds",
        ):
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        for name in (
            "max_scheduled_pending", "max_observations_per_cycle",
            "max_decisions_discovered_per_cycle", "warning_repeat_cycles",
            "warning_cooldown_cycles",
        ):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.max_scheduled_pending < len(horizons):
            raise ValueError("max scheduled pending must fit one decision")
        if self.policy_version != PROSPECTIVE_CAPTURE_POLICY_V1:
            raise ValueError("unsupported prospective capture policy")

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "horizons_seconds": list(self.horizons_seconds),
            "reference_tolerance_seconds": self.reference_tolerance_seconds,
            "target_tolerance_seconds": self.target_tolerance_seconds,
            "max_scheduled_pending": self.max_scheduled_pending,
            "max_observations_per_cycle": self.max_observations_per_cycle,
            "max_decisions_discovered_per_cycle": self.max_decisions_discovered_per_cycle,
            "warning_repeat_cycles": self.warning_repeat_cycles,
            "warning_cooldown_cycles": self.warning_cooldown_cycles,
        }

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())


@dataclass(frozen=True)
class CalibrationReadinessPolicyV1:
    """Inactive hook for a future, explicitly configured readiness gate.

    V1 intentionally carries no thresholds and therefore cannot emit a
    calibration-ready verdict.
    """

    enabled: bool = False
    policy_version: str = CALIBRATION_READINESS_POLICY_V1

    def __post_init__(self) -> None:
        if self.enabled:
            raise ValueError("calibration readiness thresholds are not active in V1")
        if self.policy_version != CALIBRATION_READINESS_POLICY_V1:
            raise ValueError("unsupported calibration readiness policy")

    def to_dict(self) -> dict[str, Any]:
        return {"policy_version": self.policy_version, "enabled": False}

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())


def prospective_capture_task_id_v1(
    ledger_entry_id: str, horizon_seconds: int, policy_digest: str,
) -> str:
    return canonical_digest({
        "schema_version": PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1,
        "ledger_entry_id": ledger_entry_id,
        "horizon_seconds": horizon_seconds,
        "policy_digest": policy_digest,
    })


__all__ = [
    "CALIBRATION_READINESS_POLICY_V1", "PROSPECTIVE_CAPTURE_POLICY_V1",
    "PROSPECTIVE_CAPTURE_TASK_SCHEMA_V1", "CalibrationReadinessPolicyV1",
    "ProspectiveCapturePolicyV1", "ProspectiveCaptureStateV1",
    "ProspectiveCaptureWarningCodeV1", "prospective_capture_task_id_v1",
]
