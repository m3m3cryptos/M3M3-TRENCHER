"""Deterministic joins, quality reporting, and leakage audit for V6.8.3."""
from __future__ import annotations

from collections import Counter
from datetime import timedelta
from decimal import Decimal
from typing import Any, Iterable, Mapping

from .calibration_dataset_contract_v1 import (
    CALIBRATION_DATASET_AUDIT_SCHEMA_V1,
    CALIBRATION_DATASET_ROW_SCHEMA_V1,
    CalibrationDatasetAuditStatusV1,
    CalibrationDatasetBuildPolicyV1,
    CalibrationDatasetContradictionCodeV1,
    CalibrationDatasetContradictionV1,
    CalibrationDatasetRowV1,
    source_coverage_from_ledger_v1,
)
from .outcome_observation_contract_v1 import (
    OutcomeObservationStatusV1, OutcomeObservationV1, decimal_text,
)
from .shadow_decision_ledger_contract_v1 import ShadowDecisionLedgerEntryV1
from .signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from .signal_policy_v1 import COMPONENT_NAMES


OUTCOME_FEATURE_KEYS_V1 = frozenset({
    "outcome_status", "outcome_reason_codes", "reference_price", "observed_price",
    "price_return_ratio", "price_return_pct", "reference_market_cap",
    "observed_market_cap", "market_cap_return_ratio", "reference_liquidity",
    "observed_liquidity", "liquidity_change_ratio", "max_upside",
    "max_drawdown", "target_at_utc", "target_observed_at_utc",
    "outcome_observation_id", "outcome_observation_hash",
})


def _raise(code: CalibrationDatasetContradictionCodeV1, identity: str) -> None:
    raise CalibrationDatasetContradictionV1(code, identity)


def _policy_section(
    entry: ShadowDecisionLedgerEntryV1, outcome: OutcomeObservationV1,
    frozen_policy_metadata: Mapping[str, Any],
) -> dict[str, Any]:
    content = entry.content
    versions = dict(frozen_policy_metadata.get("policy_versions", {}))
    digests = dict(frozen_policy_metadata.get("policy_digests", {}))
    expected_versions = {
        "materialization": content.materialization_policy_version,
        "fusion": content.fusion_policy_version,
        "decision": content.decision_policy_version,
        "risk": content.risk_policy_version,
    }
    for name, expected in expected_versions.items():
        if versions.get(name) != expected:
            _raise(
                CalibrationDatasetContradictionCodeV1.POLICY_METADATA_MISMATCH,
                f"{entry.ledger_entry_id}:{name}:version",
            )
    for name in ("fusion", "decision", "risk"):
        digest = digests.get(name)
        if (
            not isinstance(digest, str) or len(digest) != 64
            or any(value not in "0123456789abcdef" for value in digest)
        ):
            _raise(
                CalibrationDatasetContradictionCodeV1.POLICY_METADATA_MISMATCH,
                f"{entry.ledger_entry_id}:{name}:digest",
            )
    if digests["risk"] != content.risk_policy_digest:
        _raise(
            CalibrationDatasetContradictionCodeV1.POLICY_METADATA_MISMATCH,
            f"{entry.ledger_entry_id}:risk:digest",
        )
    return {
        "materialization": {
            "policy_version": content.materialization_policy_version,
            # V6.7.4 did not persist a separate materialization-policy digest.
            "policy_digest": None,
        },
        "fusion": {
            "policy_version": content.fusion_policy_version,
            "policy_digest": digests["fusion"],
        },
        "decision": {
            "policy_version": content.decision_policy_version,
            "policy_digest": digests["decision"],
        },
        "risk": {
            "policy_version": content.risk_policy_version,
            "policy_digest": content.risk_policy_digest,
        },
        "outcome": {
            "policy_version": outcome.policy_version,
            "policy_digest": outcome.policy_digest,
        },
    }


def validate_decision_outcome_join_v1(
    entry: ShadowDecisionLedgerEntryV1, outcome: OutcomeObservationV1,
) -> None:
    content = entry.content
    identity_matches = (
        outcome.ledger_entry_id == entry.ledger_entry_id
        and outcome.evaluation_id == content.evaluation_id
        and outcome.chain == content.chain
        and outcome.network == content.network
        and outcome.token_address == content.token_address
        and outcome.decision_evaluated_at_utc == content.evaluated_at_utc
        and outcome.decision == content.analytical_decision
        and outcome.risk_decision == content.risk_decision
    )
    if not identity_matches:
        _raise(
            CalibrationDatasetContradictionCodeV1.JOIN_IDENTITY_MISMATCH,
            outcome.observation_id,
        )
    if (
        outcome.decision_digest != content.decision_digest
        or outcome.risk_digest != content.risk_decision_digest
        or outcome.ledger_entry_hash != entry.entry_hash
    ):
        _raise(
            CalibrationDatasetContradictionCodeV1.JOIN_DIGEST_MISMATCH,
            outcome.observation_id,
        )
    evaluated = parse_utc(content.evaluated_at_utc)
    target_at = parse_utc(outcome.target_at_utc)
    expected_target = evaluated + timedelta(seconds=outcome.horizon_seconds)
    if target_at != expected_target or target_at <= evaluated:
        _raise(
            CalibrationDatasetContradictionCodeV1.TEMPORAL_SEMANTICS_INVALID,
            outcome.observation_id,
        )
    boundary = parse_utc(outcome.evaluation_boundary_utc)
    if boundary < target_at:
        _raise(
            CalibrationDatasetContradictionCodeV1.TEMPORAL_SEMANTICS_INVALID,
            outcome.observation_id,
        )
    if outcome.reference is not None:
        reference_at = parse_utc(outcome.reference.observed_at_utc)
        if reference_at < evaluated or reference_at > target_at or reference_at > boundary:
            _raise(
                CalibrationDatasetContradictionCodeV1.TEMPORAL_SEMANTICS_INVALID,
                outcome.observation_id,
            )
    if outcome.target is not None:
        observed_at = parse_utc(outcome.target.observed_at_utc)
        if observed_at < target_at or observed_at > boundary:
            _raise(
                CalibrationDatasetContradictionCodeV1.TEMPORAL_SEMANTICS_INVALID,
                outcome.observation_id,
            )


def resolve_non_superseded_outcome_v1(
    observations: Iterable[OutcomeObservationV1],
) -> OutcomeObservationV1:
    values = tuple(observations)
    if not values:
        raise ValueError("at least one outcome observation is required")
    logical = {(value.ledger_entry_id, value.horizon_seconds) for value in values}
    if len(logical) != 1:
        _raise(
            CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_INVALID,
            "mixed-logical-outcomes",
        )
    by_id = {value.observation_id: value for value in values}
    if len(by_id) != len(values):
        _raise(
            CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_INVALID,
            next(iter(logical))[0],
        )
    children: dict[str, list[str]] = {}
    for value in values:
        parent = value.supersedes_observation_id
        if parent is None:
            continue
        if parent not in by_id or parent == value.observation_id:
            _raise(
                CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_INVALID,
                value.observation_id,
            )
        children.setdefault(parent, []).append(value.observation_id)
    if any(len(items) != 1 for items in children.values()):
        _raise(
            CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_AMBIGUOUS,
            next(iter(logical))[0],
        )
    tips = [value for value in values if value.observation_id not in children]
    if len(tips) != 1:
        _raise(
            CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_AMBIGUOUS,
            next(iter(logical))[0],
        )
    seen: set[str] = set()
    cursor: OutcomeObservationV1 | None = tips[0]
    while cursor is not None:
        if cursor.observation_id in seen:
            _raise(
                CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_INVALID,
                cursor.observation_id,
            )
        seen.add(cursor.observation_id)
        parent = cursor.supersedes_observation_id
        cursor = None if parent is None else by_id[parent]
    if seen != set(by_id):
        _raise(
            CalibrationDatasetContradictionCodeV1.SUPERSEDES_CHAIN_AMBIGUOUS,
            next(iter(logical))[0],
        )
    return tips[0]


def build_calibration_dataset_row_v1(
    entry: ShadowDecisionLedgerEntryV1, outcome: OutcomeObservationV1, *,
    build_policy: CalibrationDatasetBuildPolicyV1,
    frozen_policy_metadata: Mapping[str, Any],
) -> CalibrationDatasetRowV1:
    validate_decision_outcome_join_v1(entry, outcome)
    if outcome.horizon_seconds not in build_policy.included_horizons:
        raise ValueError("outcome horizon is excluded by dataset policy")
    if outcome.status.value not in build_policy.accepted_outcome_statuses:
        raise ValueError("outcome status is excluded by dataset policy")
    content = entry.content
    policies = _policy_section(entry, outcome, frozen_policy_metadata)
    coverage = source_coverage_from_ledger_v1(
        missing_required=content.missing_required,
        optional_missing=content.optional_missing,
        source_versions=content.source_versions,
    )
    decision = {
        "analytical_decision": content.analytical_decision,
        "risk_decision": content.risk_decision,
        "aggregate_score": content.aggregate_score,
        "decision_probability": content.decision_probability,
        "probability_kind": content.probability_kind,
        "decision_confidence": content.decision_confidence,
        "coverage_ratio": content.coverage_ratio,
        # Not present in the V6.7.4 ledger; null is evidence-honest.
        "stale_ratio": None,
        "decision_reason_codes": list(content.decision_reason_codes),
        "risk_reflex_codes": list(content.risk_reflex_codes),
        "risk_blocking_codes": list(content.risk_blocking_codes),
        "risk_defer_codes": list(content.risk_defer_codes),
        "missing_required": list(content.missing_required),
        "optional_missing": list(content.optional_missing),
    }
    features = {
        "feature_boundary_utc": content.evaluated_at_utc,
        "feature_timestamps": {
            "decision_evaluated_at_utc": content.evaluated_at_utc,
        },
        "decision": decision,
        "policies": policies,
        "source_coverage": coverage,
        "signal_fusion_metadata": {
            "materialization_digest": content.materialization_digest,
            "fusion_input_digest": content.fusion_input_digest,
            "fusion_result_digest": content.fusion_result_digest,
            "source_versions": dict(content.source_versions),
            "adapter_versions": dict(content.adapter_versions),
            "fusion_policy_digest": content.fusion_policy_digest,
            "effective_weight_sum": content.effective_weight_sum,
        },
        "component_scores": dict(content.component_scores),
        "component_contributions": dict(content.component_contributions),
        "component_details": dict(content.component_details),
    }
    reference = outcome.reference
    target = outcome.target
    outcome_fields = {
        "outcome_status": outcome.status.value,
        "outcome_reason_codes": list(outcome.reason_codes),
        "target_at_utc": outcome.target_at_utc,
        "evaluation_boundary_utc": outcome.evaluation_boundary_utc,
        "reference_observed_at_utc": None if reference is None else reference.observed_at_utc,
        "target_observed_at_utc": None if target is None else target.observed_at_utc,
        "reference_price": None if reference is None else decimal_text(reference.price_usd),
        "observed_price": None if target is None else decimal_text(target.price_usd),
        "price_return_ratio": decimal_text(outcome.price_return_ratio),
        "price_return_pct": decimal_text(outcome.price_return_pct),
        "reference_market_cap": None if reference is None else decimal_text(
            reference.market_cap_usd
        ),
        "observed_market_cap": None if target is None else decimal_text(
            target.market_cap_usd
        ),
        "market_cap_return_ratio": decimal_text(outcome.market_cap_return_ratio),
        "reference_liquidity": None if reference is None else decimal_text(
            reference.liquidity_usd
        ),
        "observed_liquidity": None if target is None else decimal_text(
            target.liquidity_usd
        ),
        "liquidity_change_ratio": decimal_text(outcome.liquidity_change_ratio),
        "max_upside": decimal_text(outcome.max_upside_if_available),
        "max_drawdown": decimal_text(outcome.max_drawdown_if_available),
        "series_point_count": outcome.series_point_count,
    }
    source_digests = {
        "materialization_digest": content.materialization_digest,
        "fusion_input_digest": content.fusion_input_digest,
        "fusion_result_digest": content.fusion_result_digest,
        "decision_digest": content.decision_digest,
        "risk_input_digest": content.risk_input_digest,
        "risk_policy_digest": content.risk_policy_digest,
        "risk_decision_digest": content.risk_decision_digest,
    }
    provenance = {
        "decision_ledger_hash": entry.entry_hash,
        "outcome_observation_hash": outcome.observation_hash,
        "source_digests": source_digests,
        "dataset_build_policy_digest": build_policy.policy_digest,
    }
    row_id = canonical_digest({
        "ledger_entry_id": entry.ledger_entry_id,
        "outcome_observation_id": outcome.observation_id,
        "dataset_build_policy_digest": build_policy.policy_digest,
    })
    return CalibrationDatasetRowV1(
        row_id, entry.ledger_entry_id, outcome.observation_id,
        content.evaluation_id, content.chain, content.network,
        content.token_address, content.evaluated_at_utc,
        outcome.horizon_seconds, features, outcome_fields, provenance,
    )


def _walk_keys(value: Any) -> set[str]:
    keys: set[str] = set()
    if isinstance(value, Mapping):
        for key, nested in value.items():
            keys.add(str(key))
            keys.update(_walk_keys(nested))
    elif isinstance(value, (list, tuple)):
        for nested in value:
            keys.update(_walk_keys(nested))
    return keys


def dataset_logical_digest_v1(
    rows: Iterable[CalibrationDatasetRowV1], *, build_policy_digest: str,
) -> str:
    values = sorted(
        rows,
        key=lambda row: (
            row.evaluated_at_utc, row.chain, row.network, row.token_address,
            row.ledger_entry_id, row.horizon_seconds,
        ),
    )
    return canonical_digest({
        "row_schema_version": CALIBRATION_DATASET_ROW_SCHEMA_V1,
        "build_policy_digest": build_policy_digest,
        "rows": [
            {"dataset_row_id": row.dataset_row_id, "row_hash": row.row_hash}
            for row in values
        ],
    })


def audit_calibration_dataset_v1(
    rows: Iterable[CalibrationDatasetRowV1], *,
    ledger_entries: Iterable[ShadowDecisionLedgerEntryV1],
    build_policy: CalibrationDatasetBuildPolicyV1,
    ledger_verification_status: str = "VALID",
) -> dict[str, Any]:
    values = tuple(rows)
    ledger = {entry.ledger_entry_id: entry for entry in ledger_entries}
    errors: list[dict[str, str]] = []
    if ledger_verification_status != "VALID":
        errors.append({"code": "LEDGER_INVALID", "identity": "ledger"})
    seen: set[str] = set()
    for row in values:
        identity = row.dataset_row_id
        if identity in seen:
            errors.append({"code": "DUPLICATE_DATASET_ROW_ID", "identity": identity})
        seen.add(identity)
        try:
            if row.row_hash != canonical_digest(row.semantic_dict()):
                raise ValueError("row hash")
            if row.dataset_row_id != row.calculated_dataset_row_id:
                raise ValueError("row identity")
        except ValueError:
            errors.append({"code": "ROW_INTEGRITY_INVALID", "identity": identity})
        if row.horizon_seconds not in build_policy.included_horizons:
            errors.append({"code": "HORIZON_INVALID", "identity": identity})
        if row.provenance.get("dataset_build_policy_digest") != build_policy.policy_digest:
            errors.append({"code": "BUILD_POLICY_DIGEST_MISMATCH", "identity": identity})
        if _walk_keys(row.features_at_t) & OUTCOME_FEATURE_KEYS_V1:
            errors.append({"code": "OUTCOME_FIELD_IN_FEATURES", "identity": identity})
        evaluated = parse_utc(row.evaluated_at_utc)
        timestamps = row.features_at_t.get("feature_timestamps", {})
        if any(parse_utc(value) > evaluated for value in timestamps.values()):
            errors.append({"code": "FEATURE_FUTURE_LEAKAGE", "identity": identity})
        outcome = row.outcome_after_t
        try:
            target_at = parse_utc(outcome["target_at_utc"])
            if target_at != evaluated + timedelta(seconds=row.horizon_seconds):
                raise ValueError("horizon")
            reference_at = outcome.get("reference_observed_at_utc")
            observed_at = outcome.get("target_observed_at_utc")
            if reference_at is not None and parse_utc(reference_at) < evaluated:
                raise ValueError("reference")
            if observed_at is not None and parse_utc(observed_at) < target_at:
                raise ValueError("target")
        except (KeyError, TypeError, ValueError):
            errors.append({"code": "OUTCOME_TEMPORAL_INVALID", "identity": identity})
        entry = ledger.get(row.ledger_entry_id)
        source_digests = row.provenance.get("source_digests", {})
        if entry is None:
            errors.append({"code": "LEDGER_ENTRY_MISSING", "identity": identity})
        else:
            content = entry.content
            if (
                row.evaluation_id != content.evaluation_id
                or (row.chain, row.network, row.token_address) != (
                    content.chain, content.network, content.token_address
                )
                or row.provenance.get("decision_ledger_hash") != entry.entry_hash
                or source_digests.get("decision_digest") != content.decision_digest
                or source_digests.get("risk_decision_digest")
                != content.risk_decision_digest
            ):
                errors.append({"code": "LEDGER_JOIN_INVALID", "identity": identity})
        policies = row.features_at_t.get("policies", {})
        for name in ("materialization", "fusion", "decision", "risk", "outcome"):
            item = policies.get(name, {})
            if not item.get("policy_version"):
                errors.append({"code": "POLICY_VERSION_MISSING", "identity": f"{identity}:{name}"})
            if name != "materialization" and not item.get("policy_digest"):
                errors.append({"code": "POLICY_DIGEST_MISSING", "identity": f"{identity}:{name}"})
        if set(row.features_at_t.get("source_coverage", {})) != set(COMPONENT_NAMES):
            errors.append({"code": "SOURCE_COVERAGE_INCOMPLETE", "identity": identity})
    errors.sort(key=lambda item: (item["code"], item["identity"]))
    return {
        "schema_version": CALIBRATION_DATASET_AUDIT_SCHEMA_V1,
        "status": (
            CalibrationDatasetAuditStatusV1.VALID.value
            if not errors else CalibrationDatasetAuditStatusV1.INVALID.value
        ),
        "rows_audited": len(values),
        "error_count": len(errors),
        "errors": errors,
        "dataset_digest": dataset_logical_digest_v1(
            values, build_policy_digest=build_policy.policy_digest,
        ),
        "checks": [
            "FEATURE_TIMESTAMPS_AT_OR_BEFORE_DECISION",
            "OUTCOME_TIMESTAMPS_AT_OR_AFTER_TARGET",
            "NO_OUTCOME_FIELDS_IN_FEATURES",
            "LEDGER_HASH_AND_JOIN_IDENTITY",
            "UNIQUE_DATASET_ROW_ID",
            "HORIZON_POLICY",
            "POLICY_DIGESTS",
        ],
    }


def _distribution(values: Iterable[float | Decimal], *, decimal: bool = False) -> dict[str, Any]:
    ordered = sorted(Decimal(str(value)) for value in values)
    if not ordered:
        return {key: None for key in ("min", "p05", "p25", "p50", "p75", "p95", "max")}

    def percentile(fraction: Decimal) -> Decimal:
        if len(ordered) == 1:
            return ordered[0]
        position = fraction * Decimal(len(ordered) - 1)
        lower = int(position)
        upper = min(lower + 1, len(ordered) - 1)
        weight = position - Decimal(lower)
        return ordered[lower] + (ordered[upper] - ordered[lower]) * weight

    result = {
        "min": ordered[0], "p05": percentile(Decimal("0.05")),
        "p25": percentile(Decimal("0.25")), "p50": percentile(Decimal("0.50")),
        "p75": percentile(Decimal("0.75")), "p95": percentile(Decimal("0.95")),
        "max": ordered[-1],
    }
    if decimal:
        return {key: decimal_text(value) for key, value in result.items()}
    return {key: round(float(value), 12) for key, value in result.items()}


def calibration_dataset_quality_report_v1(
    rows: Iterable[CalibrationDatasetRowV1],
) -> dict[str, Any]:
    values = tuple(rows)
    by_horizon = Counter(str(row.horizon_seconds) for row in values)
    by_decision = Counter(row.analytical_decision for row in values)
    by_risk = Counter(row.risk_decision for row in values)
    by_status = Counter(row.outcome_status for row in values)
    missing_components: Counter[str] = Counter()
    returns: list[Decimal] = []
    for row in values:
        for component, status in row.features_at_t["source_coverage"].items():
            if status in {"MISSING", "INVALID", "UNKNOWN"}:
                missing_components[component] += 1
        value = row.outcome_after_t.get("price_return_ratio")
        if value is not None:
            returns.append(Decimal(value))
    timestamps = sorted(row.evaluated_at_utc for row in values)
    available = sum(
        count for status, count in by_status.items()
        if status in {"COMPLETE", "PARTIAL"}
    )
    return {
        "schema_version": "m3m3-calibration-dataset-quality-report/v1",
        "rows_total": len(values),
        "unique_evaluations": len({row.evaluation_id for row in values}),
        "unique_tokens": len({(row.chain, row.network, row.token_address) for row in values}),
        "counts_by_horizon": dict(sorted(by_horizon.items(), key=lambda item: int(item[0]))),
        "counts_by_decision": dict(sorted(by_decision.items())),
        "counts_by_risk_decision": dict(sorted(by_risk.items())),
        "counts_by_outcome_status": dict(sorted(by_status.items())),
        "coverage_distribution": _distribution(row.coverage_ratio for row in values),
        "confidence_distribution": _distribution(row.decision_confidence for row in values),
        "missing_component_frequencies": dict(sorted(missing_components.items())),
        "outcome_availability_ratio": 0.0 if not values else round(available / len(values), 12),
        "continuous_price_return_distribution": _distribution(returns, decimal=True),
        "temporal_range": {
            "evaluated_at_min": None if not timestamps else timestamps[0],
            "evaluated_at_max": None if not timestamps else timestamps[-1],
        },
    }


__all__ = [
    "OUTCOME_FEATURE_KEYS_V1", "audit_calibration_dataset_v1",
    "build_calibration_dataset_row_v1", "calibration_dataset_quality_report_v1",
    "dataset_logical_digest_v1", "resolve_non_superseded_outcome_v1",
    "validate_decision_outcome_join_v1",
]
