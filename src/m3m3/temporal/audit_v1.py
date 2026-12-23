"""Offline temporal-integrity audits for replayable feature builders.

The audit is deliberately provider-free and storage-free. A caller supplies an
ordered sequence of historical rows plus a deterministic builder that returns
one feature snapshot per input row.

Two failure classes are checked:

* look-ahead leakage: a value calculated for a historical cutoff changes when
  future rows are removed;
* warm-up sensitivity: the value at one cutoff changes materially when the
  amount of prior history changes.

The module never reads live campaign databases and is safe to run against
fixtures, exported snapshots, or replay datasets.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import math
from numbers import Real
from typing import Any

Row = Mapping[str, Any]
Snapshot = Mapping[str, Any]
FeatureBuilder = Callable[[Sequence[Row]], Sequence[Snapshot]]

_MISSING = object()


def _validate_builder_output(rows: Sequence[Row], output: Sequence[Snapshot]) -> tuple[Snapshot, ...]:
    snapshots = tuple(output)
    if len(snapshots) != len(rows):
        raise ValueError(
            "temporal audit builder must return exactly one snapshot per input row "
            f"({len(snapshots)} != {len(rows)})"
        )
    if any(not isinstance(item, Mapping) for item in snapshots):
        raise TypeError("temporal audit builder outputs must be mappings")
    return snapshots


def _equivalent(left: Any, right: Any, *, abs_tol: float, rel_tol: float) -> bool:
    if left is _MISSING or right is _MISSING:
        return left is right
    if isinstance(left, bool) or isinstance(right, bool):
        return left == right
    if isinstance(left, Real) and isinstance(right, Real):
        lf = float(left)
        rf = float(right)
        if math.isnan(lf) and math.isnan(rf):
            return True
        return math.isclose(lf, rf, abs_tol=abs_tol, rel_tol=rel_tol)
    return left == right


def _field_names(
    left: Snapshot,
    right: Snapshot,
    *,
    fields: Sequence[str] | None,
    ignore_fields: Sequence[str],
) -> tuple[str, ...]:
    if fields is not None:
        return tuple(dict.fromkeys(str(field) for field in fields))
    ignored = set(ignore_fields)
    return tuple(sorted((set(left) | set(right)) - ignored))


def _diff_snapshots(
    reference: Snapshot,
    candidate: Snapshot,
    *,
    fields: Sequence[str] | None,
    ignore_fields: Sequence[str],
    abs_tol: float,
    rel_tol: float,
) -> list[dict[str, Any]]:
    differences: list[dict[str, Any]] = []
    for field in _field_names(reference, candidate, fields=fields, ignore_fields=ignore_fields):
        reference_value = reference.get(field, _MISSING)
        candidate_value = candidate.get(field, _MISSING)
        if _equivalent(reference_value, candidate_value, abs_tol=abs_tol, rel_tol=rel_tol):
            continue
        differences.append(
            {
                "field": field,
                "reference": None if reference_value is _MISSING else reference_value,
                "candidate": None if candidate_value is _MISSING else candidate_value,
                "reference_missing": reference_value is _MISSING,
                "candidate_missing": candidate_value is _MISSING,
            }
        )
    return differences


def _sample_cutoffs(indices: Sequence[int], max_cutoffs: int | None) -> tuple[int, ...]:
    values = tuple(indices)
    if max_cutoffs is None or max_cutoffs >= len(values):
        return values
    if max_cutoffs < 1:
        raise ValueError("max_cutoffs must be >= 1")
    if max_cutoffs == 1:
        return (values[-1],)
    last = len(values) - 1
    selected = {
        values[round(position * last / (max_cutoffs - 1))]
        for position in range(max_cutoffs)
    }
    return tuple(sorted(selected))


def audit_lookahead(
    rows: Sequence[Row],
    builder: FeatureBuilder,
    *,
    timestamp_key: str = "timestamp",
    fields: Sequence[str] | None = None,
    ignore_fields: Sequence[str] = (),
    min_prefix_rows: int = 2,
    max_cutoffs: int | None = None,
    max_violation_details: int = 100,
    abs_tol: float = 1e-12,
    rel_tol: float = 1e-9,
) -> dict[str, Any]:
    """Detect feature values that change when future rows are removed.

    The builder is first run against the complete sequence. It is then rerun
    against historical prefixes. For each cutoff the feature snapshot produced
    in the full run is compared with the snapshot that could actually have been
    produced at that cutoff.

    A causal builder must produce equivalent values at every checked cutoff.
    """
    history = tuple(dict(row) for row in rows)
    if min_prefix_rows < 1:
        raise ValueError("min_prefix_rows must be >= 1")
    if max_violation_details < 0:
        raise ValueError("max_violation_details must be >= 0")
    if len(history) <= min_prefix_rows:
        return {
            "schema_version": "temporal-lookahead-audit/v1",
            "status": "INSUFFICIENT",
            "row_count": len(history),
            "checked_cutoffs": 0,
            "compared_values": 0,
            "violation_count": 0,
            "violation_rate": 0.0,
            "violations": [],
            "details_truncated": False,
        }

    full_output = _validate_builder_output(history, builder(history))
    candidate_cutoffs = range(min_prefix_rows - 1, len(history) - 1)
    cutoffs = _sample_cutoffs(tuple(candidate_cutoffs), max_cutoffs)

    violations: list[dict[str, Any]] = []
    violation_count = 0
    compared_values = 0

    for cutoff in cutoffs:
        prefix = history[: cutoff + 1]
        prefix_output = _validate_builder_output(prefix, builder(prefix))
        reference = full_output[cutoff]
        candidate = prefix_output[-1]
        names = _field_names(reference, candidate, fields=fields, ignore_fields=ignore_fields)
        compared_values += len(names)
        differences = _diff_snapshots(
            reference,
            candidate,
            fields=fields,
            ignore_fields=ignore_fields,
            abs_tol=abs_tol,
            rel_tol=rel_tol,
        )
        violation_count += len(differences)
        for difference in differences:
            if len(violations) >= max_violation_details:
                break
            violations.append(
                {
                    "cutoff_index": cutoff,
                    "cutoff_timestamp": history[cutoff].get(timestamp_key),
                    "future_rows_hidden": len(history) - cutoff - 1,
                    **difference,
                }
            )

    return {
        "schema_version": "temporal-lookahead-audit/v1",
        "status": "PASS" if violation_count == 0 else "FAIL",
        "row_count": len(history),
        "checked_cutoffs": len(cutoffs),
        "compared_values": compared_values,
        "violation_count": violation_count,
        "violation_rate": (violation_count / compared_values) if compared_values else 0.0,
        "violations": violations,
        "details_truncated": violation_count > len(violations),
    }


def audit_warmup_sensitivity(
    rows: Sequence[Row],
    builder: FeatureBuilder,
    *,
    windows: Sequence[int] = (5, 10, 20, 50, 100),
    target_index: int = -1,
    timestamp_key: str = "timestamp",
    fields: Sequence[str] | None = None,
    ignore_fields: Sequence[str] = (),
    max_drift_details: int = 100,
    abs_tol: float = 1e-12,
    rel_tol: float = 1e-9,
) -> dict[str, Any]:
    """Measure how much a cutoff snapshot depends on prior history length.

    The reference is built from all rows available *up to the target cutoff*.
    Each requested warm-up window is then replayed using only the trailing
    history available at that same cutoff. Future rows are never used.
    """
    history = tuple(dict(row) for row in rows)
    if not history:
        return {
            "schema_version": "temporal-warmup-audit/v1",
            "status": "INSUFFICIENT",
            "row_count": 0,
            "target_index": None,
            "target_timestamp": None,
            "reference_history_rows": 0,
            "windows": [],
            "sensitive": False,
            "drift_count": 0,
            "minimum_stable_window": None,
            "drifts": [],
            "details_truncated": False,
        }
    if max_drift_details < 0:
        raise ValueError("max_drift_details must be >= 0")

    normalized_index = target_index if target_index >= 0 else len(history) + target_index
    if normalized_index < 0 or normalized_index >= len(history):
        raise IndexError("target_index is outside the available history")

    available = history[: normalized_index + 1]
    reference_output = _validate_builder_output(available, builder(available))
    reference = reference_output[-1]

    requested_windows = sorted({int(window) for window in windows})
    if any(window < 1 for window in requested_windows):
        raise ValueError("warm-up windows must be positive integers")

    reports: list[dict[str, Any]] = []
    drifts: list[dict[str, Any]] = []
    drift_count = 0
    minimum_stable_window: int | None = None

    for window in requested_windows:
        used = min(window, len(available))
        subset = available[-used:]
        output = _validate_builder_output(subset, builder(subset))
        candidate = output[-1]
        names = _field_names(reference, candidate, fields=fields, ignore_fields=ignore_fields)
        differences = _diff_snapshots(
            reference,
            candidate,
            fields=fields,
            ignore_fields=ignore_fields,
            abs_tol=abs_tol,
            rel_tol=rel_tol,
        )
        stable = not differences
        reports.append(
            {
                "requested_window": window,
                "history_rows_used": used,
                "compared_values": len(names),
                "drift_count": len(differences),
                "stable": stable,
            }
        )
        if stable and minimum_stable_window is None:
            minimum_stable_window = window
        drift_count += len(differences)
        for difference in differences:
            if len(drifts) >= max_drift_details:
                break
            drifts.append(
                {
                    "requested_window": window,
                    "history_rows_used": used,
                    **difference,
                }
            )

    return {
        "schema_version": "temporal-warmup-audit/v1",
        "status": "PASS" if drift_count == 0 else "WARN",
        "row_count": len(history),
        "target_index": normalized_index,
        "target_timestamp": history[normalized_index].get(timestamp_key),
        "reference_history_rows": len(available),
        "windows": reports,
        "sensitive": drift_count > 0,
        "drift_count": drift_count,
        "minimum_stable_window": minimum_stable_window,
        "drifts": drifts,
        "details_truncated": drift_count > len(drifts),
    }


def run_temporal_integrity_audit(
    rows: Sequence[Row],
    builder: FeatureBuilder,
    *,
    warmup_windows: Sequence[int] = (5, 10, 20, 50, 100),
    timestamp_key: str = "timestamp",
    fields: Sequence[str] | None = None,
    ignore_fields: Sequence[str] = (),
    min_prefix_rows: int = 2,
    max_cutoffs: int | None = None,
    abs_tol: float = 1e-12,
    rel_tol: float = 1e-9,
) -> dict[str, Any]:
    """Run look-ahead and warm-up audits under one stable report contract."""
    lookahead = audit_lookahead(
        rows,
        builder,
        timestamp_key=timestamp_key,
        fields=fields,
        ignore_fields=ignore_fields,
        min_prefix_rows=min_prefix_rows,
        max_cutoffs=max_cutoffs,
        abs_tol=abs_tol,
        rel_tol=rel_tol,
    )
    warmup = audit_warmup_sensitivity(
        rows,
        builder,
        windows=warmup_windows,
        timestamp_key=timestamp_key,
        fields=fields,
        ignore_fields=ignore_fields,
        abs_tol=abs_tol,
        rel_tol=rel_tol,
    )
    if lookahead["status"] == "FAIL":
        status = "FAIL"
    elif lookahead["status"] == "INSUFFICIENT":
        status = "INSUFFICIENT"
    elif warmup["status"] == "WARN":
        status = "WARN"
    else:
        status = "PASS"
    return {
        "schema_version": "temporal-integrity-audit/v1",
        "status": status,
        "lookahead": lookahead,
        "warmup": warmup,
    }


__all__ = [
    "audit_lookahead",
    "audit_warmup_sensitivity",
    "run_temporal_integrity_audit",
]
