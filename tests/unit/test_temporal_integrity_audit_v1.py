"""Regression tests for Temporal Integrity Audit V1."""
from __future__ import annotations

from m3m3.temporal.audit_v1 import (
    audit_lookahead,
    audit_warmup_sensitivity,
    run_temporal_integrity_audit,
)


ROWS = [
    {"timestamp": f"2026-09-20T00:0{i}:00Z", "price": float(i + 1)}
    for i in range(6)
]


def _causal_builder(rows):
    running = 0.0
    output = []
    for index, row in enumerate(rows, start=1):
        running += float(row["price"])
        output.append(
            {
                "price": float(row["price"]),
                "running_mean": running / index,
            }
        )
    return output


def _leaky_builder(rows):
    future_final = float(rows[-1]["price"])
    return [
        {
            "price": float(row["price"]),
            "future_distance": future_final - float(row["price"]),
        }
        for row in rows
    ]


def _point_in_time_builder(rows):
    return [{"price": float(row["price"])} for row in rows]


def test_lookahead_audit_passes_for_causal_builder():
    report = audit_lookahead(
        ROWS,
        _causal_builder,
        fields=("price", "running_mean"),
    )

    assert report["status"] == "PASS"
    assert report["checked_cutoffs"] == 4
    assert report["violation_count"] == 0


def test_lookahead_audit_detects_future_leakage():
    report = audit_lookahead(
        ROWS,
        _leaky_builder,
        fields=("future_distance",),
    )

    assert report["status"] == "FAIL"
    assert report["violation_count"] == 4
    assert report["violations"][0]["future_rows_hidden"] > 0
    assert report["violations"][0]["field"] == "future_distance"


def test_warmup_audit_is_stable_for_point_in_time_feature():
    report = audit_warmup_sensitivity(
        ROWS,
        _point_in_time_builder,
        windows=(1, 2, 3, 6),
        fields=("price",),
    )

    assert report["status"] == "PASS"
    assert report["sensitive"] is False
    assert report["minimum_stable_window"] == 1


def test_warmup_audit_reports_history_sensitive_feature():
    report = audit_warmup_sensitivity(
        ROWS,
        _causal_builder,
        windows=(2, 3, 6),
        fields=("running_mean",),
    )

    assert report["status"] == "WARN"
    assert report["sensitive"] is True
    assert report["minimum_stable_window"] == 6
    assert report["drift_count"] == 2


def test_combined_audit_fails_when_lookahead_is_present():
    report = run_temporal_integrity_audit(
        ROWS,
        _leaky_builder,
        warmup_windows=(2, 6),
        fields=("future_distance",),
    )

    assert report["schema_version"] == "temporal-integrity-audit/v1"
    assert report["status"] == "FAIL"
    assert report["lookahead"]["status"] == "FAIL"


def test_builder_alignment_is_enforced():
    def broken_builder(rows):
        return [{"value": 1.0}]

    try:
        audit_lookahead(ROWS, broken_builder)
    except ValueError as exc:
        assert "one snapshot per input row" in str(exc)
    else:
        raise AssertionError("misaligned builder output must be rejected")
