from __future__ import annotations

import pytest

from m3m3.market_watch.pressure_v1 import (
    QueuePressurePolicyV1,
    evaluate_lane_pressure,
    evaluate_pretrade_pressure,
)


def test_pressure_policy_defaults_match_anchor_budget():
    policy = QueuePressurePolicyV1()
    assert policy.pressure_due_age_trigger_seconds == 60
    assert policy.pressure_due_age_clear_seconds == 30
    assert policy.critical_due_age_trigger_seconds == 120
    assert policy.critical_due_age_clear_seconds == 60


def test_normal_pressure_and_critical_transitions_are_deterministic():
    normal = evaluate_lane_pressure(
        oldest_due_seconds=20,
        deferred_count=0,
    )
    assert normal["state"] == "NORMAL"

    pressure = evaluate_lane_pressure(
        oldest_due_seconds=75,
        deferred_count=0,
    )
    assert pressure["state"] == "PRESSURE"
    assert "DUE_AGE_PRESSURE" in pressure["reason_codes"]

    critical = evaluate_lane_pressure(
        oldest_due_seconds=121,
        deferred_count=0,
    )
    assert critical["state"] == "CRITICAL"
    assert "DUE_AGE_EXCEEDS_CRITICAL_DEADLINE" in critical["reason_codes"]


def test_deferred_backlog_triggers_pressure_before_deadline_breach():
    result = evaluate_lane_pressure(
        oldest_due_seconds=10,
        deferred_count=2,
    )
    assert result["state"] == "PRESSURE"
    assert result["reason_codes"] == ["DEFERRED_BACKLOG_PRESENT"]


def test_hysteresis_prevents_pressure_flapping():
    held = evaluate_lane_pressure(
        oldest_due_seconds=45,
        deferred_count=0,
        previous_state="PRESSURE",
    )
    assert held["state"] == "PRESSURE"
    assert held["reason_codes"] == ["HYSTERESIS_HOLDS_PRESSURE"]

    cleared = evaluate_lane_pressure(
        oldest_due_seconds=30,
        deferred_count=0,
        previous_state="PRESSURE",
    )
    assert cleared["state"] == "NORMAL"


def test_critical_state_clears_through_pressure_zone():
    held = evaluate_lane_pressure(
        oldest_due_seconds=90,
        deferred_count=0,
        previous_state="CRITICAL",
    )
    assert held["state"] == "CRITICAL"

    stepped_down = evaluate_lane_pressure(
        oldest_due_seconds=50,
        deferred_count=1,
        previous_state="CRITICAL",
    )
    assert stepped_down["state"] == "PRESSURE"


def test_queue_adapter_uses_pretrade_fields():
    result = evaluate_pretrade_pressure(
        {
            "oldest_due_pretrade_seconds": 231,
            "deferred_pretrade": 11,
        }
    )
    assert result["state"] == "CRITICAL"
    assert result["oldest_due_seconds"] == 231
    assert result["deferred_count"] == 11


@pytest.mark.parametrize(
    "kwargs",
    [
        {"oldest_due_seconds": -1, "deferred_count": 0},
        {"oldest_due_seconds": 1, "deferred_count": -1},
    ],
)
def test_invalid_runtime_values_fail_closed(kwargs):
    with pytest.raises(ValueError):
        evaluate_lane_pressure(**kwargs)


def test_invalid_policy_hysteresis_is_rejected():
    with pytest.raises(ValueError):
        QueuePressurePolicyV1(
            pressure_due_age_trigger_seconds=30,
            pressure_due_age_clear_seconds=30,
        )
