"""V6.8.12 deterministic calibration-readiness reassessment.

The historical calibration corpus and prospective feature-evidence corpus are
kept as explicit strata.  Prospective evidence is never retroactively joined
to historical decisions or outcomes.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
from statistics import mean
from typing import Any, Iterable, Mapping

from m3m3.events.feature_evidence_v1 import COMPONENTS, FeatureEvidenceSnapshotV1

from .calibration_dataset_contract_v1 import CalibrationDatasetRowV1
from .calibration_readiness_contract_v1 import (
    PAPER_CAPABILITY_NAMES_V1,
    CalibrationReadinessBlockerV1,
    CalibrationReadinessPolicyV1,
)
from .calibration_readiness_contract_v2 import (
    CALIBRATION_READINESS_REPORT_SCHEMA_V2,
    CalibrationReadinessReportV2,
)
from .calibration_readiness_v1 import build_calibration_readiness_report_v1
from .signal_contract_v1 import parse_utc
from .signal_policy_v1 import COMPONENT_NAMES


USABLE_OUTCOME_STATUSES = frozenset({"COMPLETE", "PARTIAL"})
FINAL_AVAILABILITY = ("AVAILABLE", "PARTIAL", "MISSING", "DEGRADED")


BLOCKER_DESCRIPTIONS = {
    "AGGREGATE_SCORE_MISSING": "Aggregate score is absent from calibration evaluations.",
    "ANALYTIC_CLASS_COLLAPSE": "Analytical decisions contain fewer than two usable classes.",
    "COMPONENT_SCORE_MISSING": "Component scores are absent from calibration evaluations.",
    "CONFIDENCE_DEGENERATE": "Decision confidence has no useful variance.",
    "INSUFFICIENT_TEMPORAL_FOLDS": "The corpus cannot form the required weekly folds.",
    "INSUFFICIENT_TEMPORAL_SPAN": "The corpus does not cover the required time span.",
    "INSUFFICIENT_UNIQUE_TOKENS": "Class/horizon token diversity is below policy.",
    "INSUFFICIENT_USABLE_OUTCOMES": "Usable outcome coverage is below policy.",
    "MARKET_CAP_COVERAGE_LOW": "Market-cap reference coverage is below policy.",
    "OUTCOME_COVERAGE_LOW": "Due horizon outcomes are mostly unusable.",
    "PAPER_TRADING_INFRASTRUCTURE_MISSING": "Paper-trading capabilities are incomplete.",
    "PRICE_OUTLIER_UNRESOLVED": "Unresolved price-return outliers remain.",
    "PROBABILITY_DEGENERATE": "Decision probability/proxy has no useful variance.",
    "PROVIDER_COVERAGE_INSUFFICIENT": "Eligible calibration rows have too few providers.",
    "REQUIRED_COMPONENT_COVERAGE_LOW": "Required activity/security coverage is below policy.",
    "TOKEN_CONCENTRATION_TOO_HIGH": "Usable evaluations are concentrated in too few tokens.",
    "INTEGRITY_FATAL": "A fatal dataset integrity error is present.",
    "LEAKAGE_DETECTED": "Future information is present in the eligible corpus.",
    "DUPLICATE_IDENTITIES": "Duplicate durable identities are present.",
}


def _ratio(numerator: int | float, denominator: int | float) -> float:
    return 0.0 if not denominator else round(float(numerator) / float(denominator), 12)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _normalise_snapshot(value: FeatureEvidenceSnapshotV1 | Mapping[str, Any]) -> FeatureEvidenceSnapshotV1:
    return value if isinstance(value, FeatureEvidenceSnapshotV1) else FeatureEvidenceSnapshotV1.from_dict(value)


def _empty_v1(policy: CalibrationReadinessPolicyV1) -> dict[str, Any]:
    blockers = sorted({
        "AGGREGATE_SCORE_MISSING", "ANALYTIC_CLASS_COLLAPSE", "COMPONENT_SCORE_MISSING",
        "CONFIDENCE_MISSING", "INSUFFICIENT_TEMPORAL_FOLDS",
        "INSUFFICIENT_TEMPORAL_SPAN", "INSUFFICIENT_USABLE_OUTCOMES",
        "INSUFFICIENT_UNIQUE_TOKENS", "MARKET_CAP_COVERAGE_LOW",
        "OUTCOME_COVERAGE_LOW", "PAPER_TRADING_INFRASTRUCTURE_MISSING",
        "PROBABILITY_MISSING", "PROVIDER_COVERAGE_INSUFFICIENT",
        "REQUIRED_COMPONENT_COVERAGE_LOW",
    })
    coverage = {
        name: {
            **{status: 0 for status in FINAL_AVAILABILITY}, "coverage_ratio": 0.0,
            "provider_sources": [], "source_versions": [],
        } for name in COMPONENT_NAMES
    }
    distribution = lambda names: {
        "counts": {name: 0 for name in names}, "percentages": {name: 0.0 for name in names},
        "nonzero_classes": 0, "collapse_flag": True, "entropy_bits": 0.0,
        "normalized_entropy": 0.0,
    }
    return {
        "acceptance_policy": {**policy.to_dict(), "policy_digest": policy.policy_digest},
        "readiness": {"verdict": "NOT_READY", "blockers": blockers},
        "dataset": {"health": {
            "total_rows": 0, "unique_evaluations": 0, "unique_tokens": 0,
            "usable_rows": 0, "usable_evaluations": 0, "usable_tokens": 0,
            "usable_ratio": 0.0, "usable_evaluation_cluster_ratio": 0.0,
            "temporal_span": {"start_utc": None, "end_utc": None, "seconds": 0.0,
                              "days": 0.0, "possible_weekly_folds": 0},
            "top_n_concentration": {"n": policy.top_n_concentration_n,
                                    "cluster_count": 0, "ratio": 0.0},
            "chains_networks": [], "duplicate_identities": 0, "leakage_count": 0,
            "audit_status": "EMPTY", "error_count": 0,
        }},
        "feature": {"coverage": coverage, "actual_useful_coverage": {}},
        "score_confidence_health": {
            name: {"present": 0, "presence_ratio": 0.0, "min": None, "max": None,
                   "mean": None, "std": None, "unique_value_count": 0,
                   "degenerate": False, "all_zero": False}
            for name in ("aggregate_score", "confidence", "probability")
        } | {"component_scores": {}},
        "decision": {"distribution": distribution(("ENTER", "REJECT", "WATCH"))},
        "risk": {"distribution": distribution(("ALLOW", "BLOCK", "DEFER"))},
        "outcome": {"coverage": {}}, "outliers": [],
        "temporal_integrity": {"features_after_T": 0, "leakage_count": 0,
                               "duplicate_identities": 0},
        "provider": {"health": {"provider_count": 0, "providers": [], "reported": {}}},
        "paper_trading": {"all_operational": False, "capabilities": {
            name: "MISSING" for name in PAPER_CAPABILITY_NAMES_V1
        }},
        "signal_outcome_analysis": {"status": "ANALYSIS_UNAVAILABLE", "reason": "EMPTY_CORPUS"},
    }


def _historical_outcome_quality(rows: tuple[CalibrationDatasetRowV1, ...], policy: CalibrationReadinessPolicyV1) -> dict[str, Any]:
    original_rows = rows
    selected: dict[str, CalibrationDatasetRowV1] = {}
    for row in sorted(rows, key=lambda item: (item.outcome_observation_id, item.dataset_row_id)):
        selected.setdefault(row.outcome_observation_id, row)
    rows = tuple(selected[key] for key in sorted(selected))
    usable = tuple(row for row in rows if row.outcome_status in USABLE_OUTCOME_STATUSES)
    token_clusters: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    for row in usable:
        token_clusters[(row.chain, row.network, row.token_address)].add(row.evaluation_id)
    cluster_counts = sorted((len(values) for values in token_clusters.values()), reverse=True)
    cluster_total = len({row.evaluation_id for row in usable})
    horizons: dict[str, Any] = {}
    for horizon in sorted({row.horizon_seconds for row in rows}):
        selected = [row for row in rows if row.horizon_seconds == horizon]
        statuses = Counter(row.outcome_status for row in selected)
        directions = Counter()
        for row in selected:
            raw = row.outcome_after_t.get("price_return_ratio")
            try:
                number = None if raw is None else float(raw)
            except (TypeError, ValueError):
                number = None
            directions["UNAVAILABLE" if number is None else "POSITIVE" if number > 0 else "NON_POSITIVE"] += 1
        horizons[str(horizon)] = {
            "rows": len(selected), "statuses": dict(sorted(statuses.items())),
            "price_return_direction": dict(sorted(directions.items())),
            "unique_usable_tokens": len({
                (row.chain, row.network, row.token_address) for row in selected
                if row.outcome_status in USABLE_OUTCOME_STATUSES
            }),
        }
    times = sorted(parse_utc(row.evaluated_at_utc) for row in rows)
    duplicate_row_ids = sum(value - 1 for value in Counter(row.dataset_row_id for row in original_rows).values() if value > 1)
    duplicate_outcome_ids = sum(value - 1 for value in Counter(row.outcome_observation_id for row in original_rows).values() if value > 1)
    return {
        "total_outcomes": len(original_rows), "matched_outcomes": len(rows),
        "excluded_duplicate_outcomes": len(original_rows) - len(rows),
        "usable_outcomes": len(usable), "usable_ratio": _ratio(len(usable), len(rows)),
        "unique_usable_tokens": len(token_clusters),
        "horizons": horizons,
        "analytical_class_balance": dict(sorted(Counter(row.analytical_decision for row in rows).items())),
        "risk_class_balance": dict(sorted(Counter(row.risk_decision for row in rows).items())),
        "token_concentration": {
            "top1_share": _ratio(sum(cluster_counts[:1]), cluster_total),
            "top5_share": _ratio(sum(cluster_counts[:5]), cluster_total),
            "top10_share": _ratio(sum(cluster_counts[:10]), cluster_total),
        },
        "temporal_span": {
            "start_utc": None if not times else times[0].isoformat().replace("+00:00", "Z"),
            "end_utc": None if not times else times[-1].isoformat().replace("+00:00", "Z"),
            "days": 0.0 if not times else round((times[-1] - times[0]).total_seconds() / 86400, 12),
        },
        "chain_distribution": dict(sorted(Counter(f"{row.chain}:{row.network}" for row in rows).items())),
        "duplicate_dataset_row_ids": duplicate_row_ids,
        "duplicate_outcome_ids": duplicate_outcome_ids,
        "primary_horizons": list(policy.primary_horizons),
        "label_semantics": "DESCRIPTIVE_PRICE_RETURN_SIGN_NOT_A_CALIBRATION_LABEL",
    }


def _prospective_coverage(snapshots: tuple[FeatureEvidenceSnapshotV1, ...]) -> tuple[dict[str, Any], dict[str, Any]]:
    finals = tuple(row for row in snapshots if row.availability != "PENDING")
    acquisition_ids = sorted({row.acquisition_id for row in finals})
    total = len(acquisition_ids)
    result: dict[str, Any] = {}
    for component in COMPONENT_NAMES:
        selected = [row for row in finals if row.component_name == component]
        counts = Counter(row.availability for row in selected)
        if len(selected) < total:
            counts["MISSING"] += total - len(selected)
        safe = [row for row in selected if row.observed_at_utc <= row.evaluated_at_utc
                and row.source_cutoff_utc <= row.evaluated_at_utc]
        unsafe = [row for row in selected if {"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"}
                  & set(row.reason_codes)]
        providers = sorted({part for row in selected for part in row.provider.split("+")})
        result[component] = {
            **{status: int(counts.get(status, 0)) for status in FINAL_AVAILABILITY},
            "coverage_ratio": _ratio(counts["AVAILABLE"] + counts["PARTIAL"] + counts["DEGRADED"], total),
            "usable_count": counts["AVAILABLE"] + counts["PARTIAL"],
            "temporal_safe_count": len(safe), "post_t_unsafe_evidence_count": len(unsafe),
            "provider_provenance": providers,
            "mean_quality": None if not selected else round(mean(row.quality for row in selected), 12),
            "evaluations": total,
            "assessment_scope": "FEATURE_EVIDENCE_STORE",
            "missing_basis": "NO_FINAL_SNAPSHOT_IN_SELECTED_RUN" if not selected else None,
        }
    temporal = {
        "snapshot_count": len(finals),
        "safe_rows": sum(
            row.observed_at_utc <= row.evaluated_at_utc and row.source_cutoff_utc <= row.evaluated_at_utc
            for row in finals
        ),
        "unsafe_rows": sum(
            row.observed_at_utc > row.evaluated_at_utc or row.source_cutoff_utc > row.evaluated_at_utc
            for row in finals
        ),
        "post_t_unsafe_evidence": sum(
            bool({"POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"} & set(row.reason_codes))
            for row in finals
        ),
        "source_cutoff_violations": sum(row.source_cutoff_utc > row.evaluated_at_utc for row in finals),
        "feature_timestamp_violations": sum(row.observed_at_utc > row.evaluated_at_utc for row in finals),
        "digest_mismatches": 0,
    }
    return result, temporal


def _combined_coverage(historical: Mapping[str, Any], latest: Mapping[str, Any], historical_total: int, latest_total: int) -> dict[str, Any]:
    total = historical_total + latest_total
    result: dict[str, Any] = {}
    for component in COMPONENT_NAMES:
        old = historical.get(component, {})
        new = latest.get(component, {})
        counts = {
            status: int(old.get(status, 0)) + int(new.get(status, 0))
            for status in FINAL_AVAILABILITY
        }
        represented_latest = sum(int(new.get(status, 0)) for status in FINAL_AVAILABILITY)
        if represented_latest < latest_total:
            counts["MISSING"] += latest_total - represented_latest
        covered = counts["AVAILABLE"] + counts["PARTIAL"] + counts["DEGRADED"]
        result[component] = {
            **counts, "coverage_ratio": _ratio(covered, total),
            "usable_count": counts["AVAILABLE"] + counts["PARTIAL"],
            "temporal_safe_count": int(new.get("temporal_safe_count", 0)),
            "provider_provenance": sorted(set(old.get("provider_sources", ()))
                                          | set(new.get("provider_provenance", ()))),
            "evaluations": total,
        }
    return result


def _provider_quality(
    acquisition_report: Mapping[str, Any], snapshots: tuple[FeatureEvidenceSnapshotV1, ...],
) -> dict[str, Any]:
    useful_by_provider: dict[str, set[str]] = defaultdict(set)
    for row in snapshots:
        if row.availability not in {"AVAILABLE", "PARTIAL", "DEGRADED"}:
            continue
        for provider in row.provider.split("+"):
            useful_by_provider[provider.lower()].add(row.component_name)
    result: dict[str, Any] = {}
    for item in acquisition_report.get("providers", ()):
        provider = str(item.get("provider", "unknown")).lower()
        health = item.get("health", {})
        result[provider.upper()] = {
            "requests": int(health.get("requests_started", 0)),
            "successes": int(health.get("successes", 0)),
            "failures": int(health.get("failures", 0)),
            "rate_limited": int(health.get("rate_limited", 0)),
            "auth_failures": int(health.get("auth_failures", 0)),
            "latency_p50_seconds": health.get("latency_p50_seconds"),
            "latency_p95_seconds": health.get("latency_p95_seconds"),
            "cache_hits": int(health.get("cache_hits", 0)),
            "status": item.get("status", "DEGRADED" if health.get("consecutive_failures") else "AVAILABLE"),
            "coverage_contribution": sorted(useful_by_provider.get(provider, set())),
        }
    for provider in ("LOCAL", "GECKO", "RPC", "GMGN"):
        result.setdefault(provider, {
            "requests": 0, "successes": 0, "failures": 0, "rate_limited": 0,
            "auth_failures": 0, "latency_p50_seconds": None, "latency_p95_seconds": None,
            "cache_hits": 0, "status": "NOT_REPORTED", "coverage_contribution": [],
        })
    local_components = sorted(useful_by_provider.get("local", set()))
    result["LOCAL"]["coverage_contribution"] = local_components
    result["LOCAL"]["status"] = "EVIDENCE_ONLY" if local_components else "NOT_REPORTED"
    if "SOLANA_RPC" in result:
        result["RPC"] = result.pop("SOLANA_RPC")
    return dict(sorted(result.items()))


def _gmgn_impact(previous: Mapping[str, Any], latest: Mapping[str, Any], snapshots: tuple[FeatureEvidenceSnapshotV1, ...]) -> dict[str, Any]:
    old_counts = previous.get("counts", {})
    new_counts = latest.get("counts", {})
    contribution = Counter()
    disagreements = 0
    for row in snapshots:
        if row.availability == "PENDING":
            continue
        if "gmgn" in row.provider.lower():
            contribution[row.component_name] += 1
        if "PROVIDER_DISAGREEMENT" in row.reason_codes:
            disagreements += 1
    components: dict[str, Any] = {}
    for component in ("holder", "wallet", "developer", "lineage", "security"):
        before = old_counts.get(component, {})
        after = new_counts.get(component, {})
        before_total = sum(int(value) for key, value in before.items() if key != "PENDING")
        after_total = sum(int(value) for key, value in after.items() if key != "PENDING")
        before_usable = int(before.get("AVAILABLE", 0)) + int(before.get("PARTIAL", 0))
        after_usable = int(after.get("AVAILABLE", 0)) + int(after.get("PARTIAL", 0))
        components[component] = {
            "before_usable_coverage": _ratio(before_usable, before_total),
            "after_usable_coverage": _ratio(after_usable, after_total),
            "coverage_delta": round(_ratio(after_usable, after_total) - _ratio(before_usable, before_total), 12),
            "gmgn_contributed_snapshots": int(contribution[component]),
        }
    return {
        "comparison_basis": "SUCCESSIVE_PROSPECTIVE_RUN_RATES_NOT_A_PAIRED_COHORT",
        "components": components, "provider_disagreement_count": disagreements,
        "readiness_blocker_delta": 0,
        "confidence_delta": None,
        "confidence_delta_reason": "NO_DECISION_CONFIDENCE_IN_EVIDENCE_ONLY_RUN",
    }


def _data_sufficiency(v1: Mapping[str, Any], rows: tuple[CalibrationDatasetRowV1, ...], policy: CalibrationReadinessPolicyV1) -> list[dict[str, Any]]:
    health = v1["dataset"]["health"]
    feature = v1["feature"]["coverage"]
    score = v1["score_confidence_health"]
    providers = v1["provider"]["health"]
    real_classes = v1["decision"]["distribution"]["nonzero_classes"]
    by_class_horizon: dict[tuple[str, int], set[tuple[str, str, str]]] = defaultdict(set)
    for row in rows:
        if row.outcome_status in USABLE_OUTCOME_STATUSES:
            by_class_horizon[(row.analytical_decision, row.horizon_seconds)].add(
                (row.chain, row.network, row.token_address)
            )
    observed_min = min((len(value) for value in by_class_horizon.values()), default=0)
    missing_class_floor = 0 if real_classes < policy.minimum_analytic_classes else observed_min
    market_cap = v1["feature"]["actual_useful_coverage"].get("market_cap_reference_proxy", {}).get("coverage_ratio", 0.0)
    criteria = [
        ("usable_evaluation_clusters", health["usable_evaluations"], policy.minimum_usable_evaluation_clusters, "minimum"),
        ("usable_outcome_ratio", health["usable_ratio"], policy.usable_outcome_coverage_minimum, "minimum"),
        ("independent_tokens_per_class_horizon", missing_class_floor, policy.minimum_independent_tokens_per_class_horizon, "minimum"),
        ("analytic_classes", real_classes, policy.minimum_analytic_classes, "minimum"),
        ("temporal_span_days", health["temporal_span"]["days"], policy.minimum_temporal_span_days, "minimum"),
        ("weekly_folds", health["temporal_span"]["possible_weekly_folds"], policy.minimum_weekly_folds, "minimum"),
        ("top10_token_concentration", health["top_n_concentration"]["ratio"], policy.top_n_concentration_maximum, "maximum"),
        ("activity_coverage", feature["activity"]["coverage_ratio"], policy.required_component_coverage_minimum, "minimum"),
        ("security_coverage", feature["security"]["coverage_ratio"], policy.required_component_coverage_minimum, "minimum"),
        ("market_cap_coverage", market_cap, policy.market_cap_coverage_minimum, "minimum"),
        ("distinct_providers", providers["provider_count"], policy.minimum_distinct_providers, "minimum"),
        ("aggregate_score_presence", score["aggregate_score"]["presence_ratio"], policy.score_presence_minimum, "minimum"),
        ("confidence_presence", score["confidence"]["presence_ratio"], policy.confidence_presence_minimum, "minimum"),
        ("probability_presence", score["probability"]["presence_ratio"], policy.probability_presence_minimum, "minimum"),
    ]
    return [{
        "criterion": name, "current": current, "target": target, "direction": direction,
        "gap": round(max(0.0, float(target) - float(current)), 12) if direction == "minimum"
               else round(max(0.0, float(current) - float(target)), 12),
        "met": current >= target if direction == "minimum" else current <= target,
    } for name, current, target, direction in criteria]


def _blocker_diff(baseline: Mapping[str, Any], current: Mapping[str, Any], latest_coverage: Mapping[str, Any]) -> list[dict[str, Any]]:
    old = set(baseline.get("readiness", {}).get("blockers", ()))
    new = set(current.get("readiness", {}).get("blockers", ()))
    result = []
    for blocker in sorted(old | new):
        if blocker not in new:
            status = "RESOLVED"
        elif blocker not in old:
            status = "NEW"
        elif blocker == "REQUIRED_COMPONENT_COVERAGE_LOW" and all(
            latest_coverage.get(name, {}).get("coverage_ratio", 0) >= 0.95
            for name in ("activity", "security")
        ):
            status = "IMPROVED"
        elif blocker == "PROVIDER_COVERAGE_INSUFFICIENT" and len({
            provider for value in latest_coverage.values()
            for provider in value.get("provider_provenance", ())
        }) >= 2:
            status = "IMPROVED"
        else:
            status = "UNCHANGED"
        result.append({
            "blocker_id": blocker, "original_description": BLOCKER_DESCRIPTIONS.get(blocker, blocker),
            "status": status, "current_evidence": (
                "Prospective evidence improved, but it is not linked to eligible calibration outcomes."
                if status == "IMPROVED" else
                "Absent from the current policy-derived blocker set." if status == "RESOLVED" else
                "Still present in the policy-derived eligible calibration corpus."
            ),
            "required_target": "UNCHANGED_V1_POLICY", "gap_remaining": blocker in new,
        })
    return result


def _capture_recommendation(snapshots: tuple[FeatureEvidenceSnapshotV1, ...], v1: Mapping[str, Any], policy: CalibrationReadinessPolicyV1) -> dict[str, Any]:
    finals = [row for row in snapshots if row.availability != "PENDING"]
    by_acquisition = {}
    for row in finals:
        by_acquisition.setdefault(row.acquisition_id, row)
    times = sorted(parse_utc(row.evaluated_at_utc) for row in by_acquisition.values())
    hours = 0.0 if len(times) < 2 else (times[-1] - times[0]).total_seconds() / 3600
    observations_per_hour = _ratio(len(by_acquisition), hours) if hours else 0.0
    unique_tokens = len({(row.chain, row.network, row.token_address) for row in by_acquisition.values()})
    unique_tokens_per_hour = _ratio(unique_tokens, hours) if hours else 0.0
    span_gap = max(0.0, policy.minimum_temporal_span_days - v1["dataset"]["health"]["temporal_span"]["days"])
    return {
        "observed_window_hours": round(hours, 12),
        "observations_per_hour": observations_per_hour,
        "usable_outcomes_per_hour": 0.0,
        "unique_tokens_per_hour": unique_tokens_per_hour,
        "minimum_additional_span_days": round(span_gap, 12),
        "estimated_hours_to_outcome_targets": None,
        "estimate_status": "UNBOUNDED_FROM_OBSERVED_RATE",
        "reason": "LATEST_RUN_HAS_NO_LINKED_DECISIONS_OR_OUTCOMES",
        "recommendation": "CAPTURE_POLICY_COMPATIBLE_DECISIONS_AND_ALL_PRIMARY_HORIZON_OUTCOMES_FOR_AT_LEAST_THE_REMAINING_SPAN",
    }


def build_calibration_readiness_report_v2(
    rows: Iterable[CalibrationDatasetRowV1], *, manifest: Mapping[str, Any],
    audit: Mapping[str, Any], baseline_report: Mapping[str, Any] | None = None,
    evidence_snapshots: Iterable[FeatureEvidenceSnapshotV1 | Mapping[str, Any]] = (),
    acquisition_report: Mapping[str, Any] | None = None,
    pre_gmgn_report: Mapping[str, Any] | None = None,
    source_roots: Mapping[str, str] | None = None,
    source_integrity: Mapping[str, Any] | None = None,
    generated_at_utc: str | None = None,
    policy: CalibrationReadinessPolicyV1 | None = None,
) -> CalibrationReadinessReportV2:
    """Build V2 without mutating policy, sources or historical decisions."""
    policy = policy or CalibrationReadinessPolicyV1()
    values = tuple(rows)
    v1 = (_empty_v1(policy) if not values else build_calibration_readiness_report_v1(
        values, manifest=manifest, audit=audit, policy=policy,
    ).to_dict())
    baseline = dict(baseline_report or v1)
    baseline_policy = baseline.get("acceptance_policy", {})
    if baseline_policy and baseline_policy.get("policy_digest") != policy.policy_digest:
        raise ValueError("acceptance policy mutation detected")
    snapshots = tuple(sorted(
        (_normalise_snapshot(value) for value in evidence_snapshots),
        key=lambda row: (row.evaluated_at_utc, row.acquisition_id, row.component_name,
                         row.availability, row.snapshot_id),
    ))
    latest_coverage, prospective_temporal = _prospective_coverage(snapshots)
    historical_coverage = v1["feature"]["coverage"]
    historical_total = int(v1["dataset"]["health"].get("unique_evaluations", 0))
    latest_total = len({row.acquisition_id for row in snapshots if row.availability != "PENDING"})
    combined = _combined_coverage(historical_coverage, latest_coverage, historical_total, latest_total)
    acquisition = dict(acquisition_report or {})
    provider_quality = _provider_quality(acquisition, snapshots)
    blockers = list(v1["readiness"]["blockers"])
    blocker_diff = _blocker_diff(baseline, v1, latest_coverage)
    outcome_quality = _historical_outcome_quality(values, policy)
    capture = _capture_recommendation(snapshots, v1, policy)
    data_sufficiency = _data_sufficiency(v1, values, policy)
    previous = dict(pre_gmgn_report or {})
    gmgn = _gmgn_impact(previous, acquisition, snapshots)
    paper_blocker = "PAPER_TRADING_INFRASTRUCTURE_MISSING" in blockers
    current_calibration_blockers = [value for value in blockers if value != "PAPER_TRADING_INFRASTRUCTURE_MISSING"]
    payload: dict[str, Any] = {
        "schema_version": CALIBRATION_READINESS_REPORT_SCHEMA_V2,
        "generated_at_utc": generated_at_utc or _utc_now(),
        "source_roots": dict(sorted((source_roots or {}).items())),
        "source_integrity": dict(source_integrity or {}),
        "corpus_selection": {
            "historical_outcomes": "ELIGIBLE",
            "latest_prospective_evidence": "ELIGIBLE_FOR_COVERAGE_ONLY",
            "cross_run_join": "PROHIBITED",
            "post_t_unsafe": "EXCLUDED_FROM_DECISION_FEATURES",
            "combined_strategy": "STRATIFIED_NO_RETROACTIVE_JOIN",
        },
        "acceptance_policy": v1["acceptance_policy"],
        "readiness": {
            "verdict": v1["readiness"]["verdict"], "blockers": blockers,
            "calibration_blocker_count": len(current_calibration_blockers),
            "paper_trading_blocker_separate": paper_blocker,
        },
        "blocker_diff": blocker_diff,
        "corpus_views": {
            "COMBINED_ELIGIBLE_CORPUS": {
                "mode": "STRATIFIED", "feature_coverage": combined,
                "outcome_rows": len(values), "prospective_evaluations": latest_total,
                "retroactive_joins": 0,
            },
            "HISTORICAL_BASELINE": {
                "feature_coverage": historical_coverage,
                "signal_health": v1["score_confidence_health"],
                "decision": v1["decision"], "risk": v1["risk"],
                "outcome_quality": outcome_quality,
            },
            "LATEST_PROSPECTIVE_RUN": {
                "feature_coverage": latest_coverage,
                "acquisition": acquisition.get("acquisition", {}),
                "decision_data": "NOT_CAPTURED", "outcome_data": "NOT_CAPTURED",
            },
        },
        "feature_coverage": combined,
        "signal_health": {
            **v1["score_confidence_health"],
            "decision_distribution": v1["decision"]["distribution"],
            "risk_distribution": v1["risk"]["distribution"],
            "provider_induced_skew": "NOT_MEASURABLE_WITHOUT_LINKED_PROSPECTIVE_DECISIONS",
        },
        "outcome_quality": outcome_quality,
        "temporal_audit": {
            "historical": v1["temporal_integrity"],
            "prospective": prospective_temporal,
            "eligible_unsafe_rows": int(v1["temporal_integrity"].get("leakage_count", 0))
                                    + prospective_temporal["unsafe_rows"],
            "post_t_unsafe_excluded": prospective_temporal["post_t_unsafe_evidence"],
        },
        "provider_contribution": provider_quality,
        "gmgn_impact": gmgn,
        "data_sufficiency": data_sufficiency,
        "bottleneck_ranking": [
            {"priority": "P0", "bottleneck": "SIGNAL_OUTPUTS_ABSENT_OR_COLLAPSED",
             "dependency": "ENGINEERING", "blocks_calibration": True},
            {"priority": "P0", "bottleneck": "PROSPECTIVE_EVIDENCE_NOT_LINKED_TO_OUTCOMES",
             "dependency": "TIME_AND_DATA", "blocks_calibration": True},
            {"priority": "P0", "bottleneck": "TEMPORAL_SPAN_AND_CLASS_DIVERSITY",
             "dependency": "TIME_AND_DATA", "blocks_calibration": True},
            {"priority": "P1", "bottleneck": "MARKET_CAP_AND_OUTCOME_COVERAGE",
             "dependency": "DATA_ACQUISITION", "blocks_calibration": True},
            {"priority": "P2", "bottleneck": "MIGRATION_MISSING",
             "dependency": "OPTIONAL_ENGINEERING", "blocks_calibration": False,
             "reason": "NOT_REQUIRED_BY_V1_POLICY"},
        ],
        "capture_recommendation": capture,
        "next_best_action": (
            "RUN_A_POLICY_COMPATIBLE_PROSPECTIVE_DECISION_AND_OUTCOME_CAPTURE_WITH_CURRENT_"
            "EVIDENCE_MATERIALIZATION;_DO_NOT_CALIBRATE_UNTIL_SIGNAL_OUTPUTS_AND_LINKED_"
            "CORPUS_PASS_THE_UNCHANGED_POLICY"
        ),
        "paper_trading": {
            "readiness": "NOT_READY" if paper_blocker else "READY",
            "calibration_verdict_dependency": False,
            "capabilities": v1["paper_trading"].get("capabilities", {}),
        },
        # Stable V1-shaped read-model fields preserve dashboard compatibility.
        "dataset": v1["dataset"],
        "feature": {"coverage": combined,
                    "historical_policy_coverage": historical_coverage},
        "score_confidence_health": v1["score_confidence_health"],
        "decision": v1["decision"], "risk": v1["risk"],
        "outcome": v1["outcome"], "outliers": v1["outliers"],
        "provider": {"health": provider_quality},
        "dashboard": {
            "current_readiness": v1["readiness"],
            "resolved_blockers": [item["blocker_id"] for item in blocker_diff if item["status"] == "RESOLVED"],
            "remaining_blockers": blockers,
            "gap_to_target": data_sufficiency,
            "last_reassessment": generated_at_utc or _utc_now(),
            "corpus_stats": outcome_quality,
        },
        "source_v1_recalculation": {
            "dataset": v1["dataset"], "feature": v1["feature"],
            "decision": v1["decision"], "risk": v1["risk"],
            "outcome": v1["outcome"], "provider": v1["provider"],
            "outliers": v1["outliers"],
        },
    }
    # Keep one timestamp value while excluding it from the semantic digest.
    payload["dashboard"]["last_reassessment"] = payload["generated_at_utc"]
    return CalibrationReadinessReportV2(payload)


__all__ = ["build_calibration_readiness_report_v2"]
