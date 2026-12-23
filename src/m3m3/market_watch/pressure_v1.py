"""Deterministic queue-pressure classification for market-watch diagnostics."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


PRESSURE_STATES = ("NORMAL", "PRESSURE", "CRITICAL")


@dataclass(frozen=True)
class QueuePressurePolicyV1:
    """Hysteresis thresholds for one latency-sensitive watch lane."""

    pressure_due_age_trigger_seconds: int = 60
    pressure_due_age_clear_seconds: int = 30
    critical_due_age_trigger_seconds: int = 120
    critical_due_age_clear_seconds: int = 60
    deferred_trigger_count: int = 1
    deferred_clear_count: int = 0

    def __post_init__(self) -> None:
        values = (
            self.pressure_due_age_trigger_seconds,
            self.pressure_due_age_clear_seconds,
            self.critical_due_age_trigger_seconds,
            self.critical_due_age_clear_seconds,
            self.deferred_trigger_count,
            self.deferred_clear_count,
        )
        if any(type(value) is not int or value < 0 for value in values):
            raise ValueError("queue pressure thresholds must be exact nonnegative integers")
        if self.pressure_due_age_clear_seconds >= self.pressure_due_age_trigger_seconds:
            raise ValueError("pressure clear threshold must be below trigger threshold")
        if self.critical_due_age_clear_seconds >= self.critical_due_age_trigger_seconds:
            raise ValueError("critical clear threshold must be below trigger threshold")
        if self.pressure_due_age_trigger_seconds >= self.critical_due_age_trigger_seconds:
            raise ValueError("pressure trigger must be below critical trigger")
        if self.deferred_clear_count >= self.deferred_trigger_count:
            raise ValueError("deferred clear threshold must be below trigger threshold")


def _state(value: str) -> str:
    if value not in PRESSURE_STATES:
        raise ValueError("unsupported queue pressure state")
    return value


def evaluate_lane_pressure(
    *,
    oldest_due_seconds: int | None,
    deferred_count: int,
    previous_state: str = "NORMAL",
    policy: QueuePressurePolicyV1 = QueuePressurePolicyV1(),
) -> dict[str, Any]:
    """Evaluate one lane using deadline age plus backlog with hysteresis."""
    previous = _state(previous_state)
    if oldest_due_seconds is not None and (
        type(oldest_due_seconds) is not int or oldest_due_seconds < 0
    ):
        raise ValueError("oldest due age must be a nonnegative exact integer or None")
    if type(deferred_count) is not int or deferred_count < 0:
        raise ValueError("deferred count must be a nonnegative exact integer")

    age = 0 if oldest_due_seconds is None else oldest_due_seconds
    critical_triggered = age >= policy.critical_due_age_trigger_seconds
    pressure_triggered = (
        age >= policy.pressure_due_age_trigger_seconds
        or deferred_count >= policy.deferred_trigger_count
    )
    fully_cleared = (
        age <= policy.pressure_due_age_clear_seconds
        and deferred_count <= policy.deferred_clear_count
    )
    critical_cleared = age <= policy.critical_due_age_clear_seconds

    if critical_triggered:
        state = "CRITICAL"
    elif previous == "CRITICAL":
        if fully_cleared:
            state = "NORMAL"
        elif critical_cleared:
            state = "PRESSURE"
        else:
            state = "CRITICAL"
    elif previous == "PRESSURE":
        state = "NORMAL" if fully_cleared else "PRESSURE"
    else:
        state = "PRESSURE" if pressure_triggered else "NORMAL"

    reasons: list[str] = []
    if oldest_due_seconds is not None:
        if age >= policy.critical_due_age_trigger_seconds:
            reasons.append("DUE_AGE_EXCEEDS_CRITICAL_DEADLINE")
        elif age >= policy.pressure_due_age_trigger_seconds:
            reasons.append("DUE_AGE_PRESSURE")
    if deferred_count >= policy.deferred_trigger_count:
        reasons.append("DEFERRED_BACKLOG_PRESENT")
    if not reasons and state != "NORMAL":
        reasons.append("HYSTERESIS_HOLDS_PRESSURE")

    return {
        "state": state,
        "previous_state": previous,
        "oldest_due_seconds": oldest_due_seconds,
        "deferred_count": deferred_count,
        "reason_codes": reasons,
        "policy": {
            "pressure_due_age_trigger_seconds": policy.pressure_due_age_trigger_seconds,
            "pressure_due_age_clear_seconds": policy.pressure_due_age_clear_seconds,
            "critical_due_age_trigger_seconds": policy.critical_due_age_trigger_seconds,
            "critical_due_age_clear_seconds": policy.critical_due_age_clear_seconds,
            "deferred_trigger_count": policy.deferred_trigger_count,
            "deferred_clear_count": policy.deferred_clear_count,
        },
    }


def evaluate_pretrade_pressure(
    current_queue: Mapping[str, Any],
    *,
    previous_state: str = "NORMAL",
    policy: QueuePressurePolicyV1 = QueuePressurePolicyV1(),
) -> dict[str, Any]:
    """Adapt Queue Diagnostic V1 output to the pressure state machine."""
    oldest = current_queue.get("oldest_due_pretrade_seconds")
    deferred = current_queue.get("deferred_pretrade")
    if oldest is not None and type(oldest) is not int:
        raise ValueError("queue oldest pretrade due age must be an integer or None")
    if type(deferred) is not int:
        raise ValueError("queue deferred pretrade count must be an integer")
    return evaluate_lane_pressure(
        oldest_due_seconds=oldest,
        deferred_count=deferred,
        previous_state=previous_state,
        policy=policy,
    )


__all__ = [
    "PRESSURE_STATES",
    "QueuePressurePolicyV1",
    "evaluate_lane_pressure",
    "evaluate_pretrade_pressure",
]
