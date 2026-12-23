"""Read-only V1 calibration-readiness metrics and verdict derivation."""
from __future__ import annotations

from collections import Counter, defaultdict
from decimal import InvalidOperation
import math
from statistics import mean, median, pstdev
from typing import Any, Iterable, Mapping

from .calibration_dataset_contract_v1 import CalibrationDatasetRowV1
from .calibration_readiness_contract_v1 import (
    CALIBRATION_READINESS_REPORT_SCHEMA_V1,
    PAPER_CAPABILITY_NAMES_V1,
    CalibrationReadinessBlockerV1 as Blocker,
    CalibrationReadinessPolicyV1,
    CalibrationReadinessReportV1,
    CalibrationReadinessVerdictV1 as Verdict,
    PaperCapabilityStatusV1,
)
from .signal_contract_v1 import canonical_digest, parse_utc
from .signal_policy_v1 import COMPONENT_NAMES


USABLE_OUTCOME_STATUSES = frozenset({"COMPLETE", "PARTIAL"})
ANALYTIC_CLASSES = ("ENTER", "REJECT", "WATCH")
RISK_CLASSES = ("ALLOW", "BLOCK", "DEFER")


def _ratio(numerator: int, denominator: int) -> float:
    return 0.0 if denominator == 0 else round(numerator / denominator, 12)


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, InvalidOperation):
        return None
    return result if math.isfinite(result) else None


def _stats(values: Iterable[Any], total: int) -> dict[str, Any]:
    present = [_number(value) for value in values]
    numeric = [value for value in present if value is not None]
    unique = sorted(set(numeric))
    return {
        "present": len(numeric),
        "presence_ratio": _ratio(len(numeric), total),
        "min": None if not numeric else min(numeric),
        "max": None if not numeric else max(numeric),
        "mean": None if not numeric else round(mean(numeric), 12),
        "std": None if not numeric else round(pstdev(numeric), 12),
        "unique_value_count": len(unique),
        "degenerate": bool(numeric) and len(unique) <= 1,
        "all_zero": bool(numeric) and all(value == 0 for value in numeric),
    }


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * percentile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return round(ordered[lower], 12)
    result = ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)
    return round(result, 12)


def _distribution(counts: Counter[str], classes: tuple[str, ...]) -> dict[str, Any]:
    total = sum(counts.values())
    values = {name: int(counts.get(name, 0)) for name in classes}
    percentages = {name: _ratio(count, total) for name, count in values.items()}
    shares = [count / total for count in values.values() if count and total]
    entropy = -sum(share * math.log2(share) for share in shares)
    maximum = math.log2(len(classes)) if len(classes) > 1 else 1.0
    nonzero = sum(count > 0 for count in values.values())
    return {
        "counts": values,
        "percentages": percentages,
        "entropy_bits": round(entropy, 12),
        "normalized_entropy": round(entropy / maximum, 12),
        "nonzero_classes": nonzero,
        "collapse_flag": nonzero < 2 or (bool(percentages) and max(percentages.values()) >= 0.99),
    }


def _unique_evaluations(rows: tuple[CalibrationDatasetRowV1, ...]) -> tuple[CalibrationDatasetRowV1, ...]:
    selected: dict[str, CalibrationDatasetRowV1] = {}
    semantic: dict[str, str] = {}
    for row in rows:
        digest = canonical_digest(dict(row.features_at_t))
        if row.evaluation_id in semantic and semantic[row.evaluation_id] != digest:
            raise ValueError(f"evaluation feature contradiction:{row.evaluation_id}")
        semantic[row.evaluation_id] = digest
        selected.setdefault(row.evaluation_id, row)
    return tuple(selected[key] for key in sorted(selected))


def _feature_coverage(evaluations: tuple[CalibrationDatasetRowV1, ...]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    total = len(evaluations)
    for component in COMPONENT_NAMES:
        statuses: Counter[str] = Counter()
        sources: set[str] = set()
        versions: set[str] = set()
        for row in evaluations:
            status = str(row.features_at_t.get("source_coverage", {}).get(component, "MISSING"))
            statuses[status] += 1
            source_versions = row.features_at_t.get("signal_fusion_metadata", {}).get(
                "source_versions", {}
            )
            for source, version in source_versions.items():
                if source == f"source:{component}" or source.startswith(f"source:{component}:"):
                    sources.add(str(source))
                    versions.add(str(version))
        covered = statuses["AVAILABLE"] + statuses["PARTIAL"] + statuses["DEGRADED"]
        result[component] = {
            "AVAILABLE": statuses["AVAILABLE"],
            "PARTIAL": statuses["PARTIAL"],
            "MISSING": statuses["MISSING"] + statuses["UNKNOWN"],
            "DEGRADED": statuses["DEGRADED"] + statuses["STALE"] + statuses["INVALID"],
            "coverage_ratio": _ratio(covered, total),
            "usable_rows": None,
            "useful_feature_evidence": "NOT_EMBEDDED_IN_CALIBRATION_ROWS",
            "freshness": {"status": "UNAVAILABLE", "reason": "COMPONENT_TIMESTAMPS_NOT_EMBEDDED"},
            "provider_sources": sorted(sources),
            "source_versions": sorted(versions),
            "missing_reasons": {
                key: statuses[key] for key in sorted(statuses)
                if key not in {"AVAILABLE", "PARTIAL", "DEGRADED"} and statuses[key]
            },
        }
    return result


def _score_health(evaluations: tuple[CalibrationDatasetRowV1, ...]) -> dict[str, Any]:
    decisions = [row.features_at_t.get("decision", {}) for row in evaluations]
    component_values: dict[str, list[Any]] = {name: [] for name in COMPONENT_NAMES}
    for row in evaluations:
        features = row.features_at_t
        scores = features.get("component_scores", {})
        if not scores:
            scores = features.get("signal_fusion_result", {}).get("component_scores", {})
        for component in COMPONENT_NAMES:
            component_values[component].append(scores.get(component))
    total = len(evaluations)
    return {
        "aggregate_score": _stats((value.get("aggregate_score") for value in decisions), total),
        "component_scores": {
            component: _stats(values, total)
            for component, values in sorted(component_values.items())
        },
        "confidence": _stats((value.get("decision_confidence") for value in decisions), total),
        "probability": _stats((value.get("decision_probability") for value in decisions), total),
    }


def _dataset_health(
    rows: tuple[CalibrationDatasetRowV1, ...], manifest: Mapping[str, Any],
    audit: Mapping[str, Any], policy: CalibrationReadinessPolicyV1,
) -> dict[str, Any]:
    usable = tuple(row for row in rows if row.outcome_status in USABLE_OUTCOME_STATUSES)
    evaluations = {row.evaluation_id for row in rows}
    tokens = {(row.chain, row.network, row.token_address) for row in rows}
    usable_evaluations = {row.evaluation_id for row in usable}
    usable_tokens = {(row.chain, row.network, row.token_address) for row in usable}
    cluster_by_token: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    for row in usable:
        cluster_by_token[(row.chain, row.network, row.token_address)].add(row.evaluation_id)
    cluster_counts = sorted((len(value) for value in cluster_by_token.values()), reverse=True)
    clusters = len(usable_evaluations)
    top_count = sum(cluster_counts[:policy.top_n_concentration_n])
    times = sorted(parse_utc(row.evaluated_at_utc) for row in rows)
    span_seconds = 0.0 if not times else (times[-1] - times[0]).total_seconds()
    ids = Counter(row.dataset_row_id for row in rows)
    logical = Counter((row.ledger_entry_id, row.horizon_seconds) for row in rows)
    duplicates = sum(count - 1 for count in ids.values() if count > 1)
    logical_duplicates = sum(count - 1 for count in logical.values() if count > 1)
    status = Counter(row.outcome_status for row in rows)
    return {
        "total_rows": len(rows),
        "unique_evaluations": len(evaluations),
        "unique_tokens": len(tokens),
        "statistical_unit": "token/evaluation",
        "correlated_horizons_counted_independently": False,
        "temporal_span": {
            "start_utc": None if not times else times[0].isoformat().replace("+00:00", "Z"),
            "end_utc": None if not times else times[-1].isoformat().replace("+00:00", "Z"),
            "seconds": round(span_seconds, 6),
            "days": round(span_seconds / 86400, 12),
            "possible_weekly_folds": math.floor(span_seconds / (7 * 86400)),
        },
        "chains_networks": sorted({f"{row.chain}:{row.network}" for row in rows}),
        "COMPLETE": status["COMPLETE"],
        "PARTIAL": status["PARTIAL"],
        "MISSING_INPUT": status["MISSING_INPUT"],
        "usable_rows": len(usable),
        "usable_evaluations": len(usable_evaluations),
        "usable_tokens": len(usable_tokens),
        "usable_ratio": _ratio(len(usable), len(rows)),
        "usable_evaluation_cluster_ratio": _ratio(len(usable_evaluations), len(evaluations)),
        "top_n_concentration": {
            "n": policy.top_n_concentration_n,
            "cluster_count": top_count,
            "ratio": _ratio(top_count, clusters),
        },
        "audit_status": audit.get("status"),
        "error_count": int(audit.get("error_count", 0)),
        "leakage_count": _leakage_count(audit),
        "duplicate_identities": duplicates + logical_duplicates,
        "dataset_digest": manifest.get("dataset_digest"),
    }


def _leakage_count(audit: Mapping[str, Any]) -> int:
    errors = audit.get("errors", ())
    return sum(
        1 for error in errors
        if any(word in str(error).upper() for word in ("TEMPORAL", "LEAK", "FEATURE_TIMESTAMP"))
    )


def _outcome_quality(rows: tuple[CalibrationDatasetRowV1, ...]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for horizon in sorted({row.horizon_seconds for row in rows}):
        selected = tuple(row for row in rows if row.horizon_seconds == horizon)
        statuses = Counter(row.outcome_status for row in selected)
        usable = tuple(row for row in selected if row.outcome_status in USABLE_OUTCOME_STATUSES)
        lags: list[float] = []
        reasons: Counter[str] = Counter()
        for row in selected:
            outcome = row.outcome_after_t
            reasons.update(str(reason) for reason in outcome.get("outcome_reason_codes", ()))
            observed = outcome.get("target_observed_at_utc")
            target = outcome.get("target_at_utc")
            if observed is not None and target is not None:
                lags.append((parse_utc(observed) - parse_utc(target)).total_seconds())
        result[str(horizon)] = {
            "total": len(selected),
            "COMPLETE": statuses["COMPLETE"],
            "PARTIAL": statuses["PARTIAL"],
            "MISSING_INPUT": statuses["MISSING_INPUT"],
            "usable": len(usable),
            "usable_evaluations": len({row.evaluation_id for row in usable}),
            "usable_tokens": len({(row.chain, row.network, row.token_address) for row in usable}),
            "coverage_ratio": _ratio(len(usable), len(selected)),
            "target_lag_seconds": {
                "median": None if not lags else round(median(lags), 12),
                "p95": _percentile(lags, 0.95),
                "max": None if not lags else round(max(lags), 12),
            },
            "missing_reasons": dict(sorted(reasons.items())),
        }
    return result


def _abbreviate(token: str) -> str:
    return token if len(token) <= 12 else f"{token[:6]}...{token[-4:]}"


def _outliers(
    rows: tuple[CalibrationDatasetRowV1, ...], policy: CalibrationReadinessPolicyV1,
) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    ratio_fields = (
        "price_return_ratio", "market_cap_return_ratio", "liquidity_change_ratio",
        "max_upside", "max_drawdown",
    )
    for row in rows:
        outcome = row.outcome_after_t
        for metric in ratio_fields:
            value = _number(outcome.get(metric))
            if value is None or abs(value) <= policy.absolute_price_return_outlier:
                continue
            candidates.append({
                "token": _abbreviate(row.token_address),
                "evaluation_id": row.evaluation_id,
                "horizon_seconds": row.horizon_seconds,
                "metric": metric,
                "value": value,
                "reference_value": outcome.get("reference_price") if metric == "price_return_ratio" else None,
                "target_value": outcome.get("observed_price") if metric == "price_return_ratio" else None,
                "reason": "ABSOLUTE_RATIO_EXCEEDS_PREDECLARED_LIMIT",
            })
        for metric in ("reference_price", "observed_price", "reference_market_cap",
                       "observed_market_cap", "reference_liquidity", "observed_liquidity"):
            value = _number(outcome.get(metric))
            if value is not None and value < 0:
                candidates.append({
                    "token": _abbreviate(row.token_address), "evaluation_id": row.evaluation_id,
                    "horizon_seconds": row.horizon_seconds, "metric": metric, "value": value,
                    "reference_value": outcome.get("reference_price"),
                    "target_value": outcome.get("observed_price"),
                    "reason": "NEGATIVE_VALUE",
                })
    return sorted(candidates, key=lambda item: (
        item["token"], item["evaluation_id"], item["horizon_seconds"], item["metric"], item["value"],
    ))


def _temporal_integrity(
    rows: tuple[CalibrationDatasetRowV1, ...], audit: Mapping[str, Any],
) -> dict[str, Any]:
    feature_after_t = target_not_after_t = reference_after_t = late_target = 0
    for row in rows:
        evaluated = parse_utc(row.evaluated_at_utc)
        for timestamp in row.features_at_t.get("feature_timestamps", {}).values():
            if timestamp is not None and parse_utc(timestamp) > evaluated:
                feature_after_t += 1
        outcome = row.outcome_after_t
        target_at = outcome.get("target_at_utc")
        if target_at is not None and parse_utc(target_at) <= evaluated:
            target_not_after_t += 1
        reference = outcome.get("reference_observed_at_utc")
        if reference is not None and parse_utc(reference) > evaluated:
            reference_after_t += 1
        observed = outcome.get("target_observed_at_utc")
        if observed is not None and target_at is not None and parse_utc(observed) > parse_utc(target_at):
            late_target += 1
    token_evaluations = Counter(
        (row.chain, row.network, row.token_address) for row in _unique_evaluations(rows)
    )
    repeated = sum(1 for count in token_evaluations.values() if count > 1)
    return {
        "features_at_T_integrity": "VALID" if feature_after_t == 0 else "INVALID",
        "features_after_T": feature_after_t,
        "target_after_T_integrity": "VALID" if target_not_after_t == 0 else "INVALID",
        "target_not_after_T": target_not_after_t,
        "nearest_at_or_after_reference_count": reference_after_t,
        "late_target_count": late_target,
        "leakage_count": _leakage_count(audit) + feature_after_t + target_not_after_t,
        "duplicate_identities": 0,
        "temporal_overlap_warnings": [],
        "repeated_token_correlation_warning": repeated > 0,
        "tokens_with_repeated_evaluations": repeated,
    }


def _provider_health(
    evaluations: tuple[CalibrationDatasetRowV1, ...],
    metadata: Mapping[str, Any] | None,
) -> dict[str, Any]:
    sources: set[str] = set()
    versions: set[str] = set()
    providers: set[str] = set()
    for row in evaluations:
        for source, version in row.features_at_t.get("signal_fusion_metadata", {}).get(
            "source_versions", {}
        ).items():
            source = str(source)
            sources.add(source)
            versions.add(str(version))
            parts = source.split(":")
            if len(parts) >= 3:
                providers.add(parts[2])
    reported = {} if metadata is None else dict(metadata.get("provider_health", {}))
    for name in reported:
        providers.add(str(name))
    return {
        "status": "REPORTED_AND_EVIDENCED" if reported else "EVIDENCE_ONLY",
        "provider_count": len(providers),
        "providers": sorted(providers),
        "sources": sorted(sources),
        "source_versions": sorted(versions),
        "reported": {str(name): reported[name] for name in sorted(reported)},
        "note": (
            None if reported else
            "Operational provider counters require optional provider metadata not embedded in rows"
        ),
    }


def _paper_matrix(metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    defaults = {
        name: PaperCapabilityStatusV1.MISSING.value for name in PAPER_CAPABILITY_NAMES_V1
    }
    defaults["circuit_breakers"] = PaperCapabilityStatusV1.PARTIAL.value
    supplied = {} if metadata is None else dict(metadata)
    capabilities = dict(supplied.get("paper_capabilities", supplied))
    for name, value in capabilities.items():
        if name not in defaults:
            continue
        defaults[name] = PaperCapabilityStatusV1(value).value
    return {
        "capabilities": {name: defaults[name] for name in PAPER_CAPABILITY_NAMES_V1},
        "all_operational": all(value == "EXISTS" for value in defaults.values()),
    }


def _signal_analysis(
    evaluations: tuple[CalibrationDatasetRowV1, ...], rows: tuple[CalibrationDatasetRowV1, ...],
    score_health: Mapping[str, Any],
) -> dict[str, Any]:
    if score_health["aggregate_score"]["degenerate"] or score_health["confidence"]["degenerate"]:
        return {"status": "ANALYSIS_UNAVAILABLE", "reason": "SCORE_OR_CONFIDENCE_DEGENERATE"}
    if score_health["aggregate_score"]["presence_ratio"] < 0.95:
        return {"status": "ANALYSIS_UNAVAILABLE", "reason": "AGGREGATE_SCORE_COVERAGE_LOW"}
    usable_by_evaluation: dict[str, list[float]] = defaultdict(list)
    for row in rows:
        value = _number(row.outcome_after_t.get("price_return_ratio"))
        if row.outcome_status in USABLE_OUTCOME_STATUSES and value is not None:
            usable_by_evaluation[row.evaluation_id].append(value)
    values: list[tuple[float, float, float, str]] = []
    for row in evaluations:
        outcomes = usable_by_evaluation.get(row.evaluation_id)
        score = _number(row.features_at_t.get("decision", {}).get("aggregate_score"))
        confidence = _number(row.features_at_t.get("decision", {}).get("decision_confidence"))
        if outcomes and score is not None and confidence is not None:
            values.append((score, confidence, median(outcomes), row.token_address))
    if not values:
        return {"status": "ANALYSIS_UNAVAILABLE", "reason": "NO_USABLE_SCORE_OUTCOME_PAIRS"}
    def quantiles(value_index: int, label: str) -> list[dict[str, Any]]:
        ordered = sorted(values, key=lambda item: (item[value_index], item[3]))
        bins: list[dict[str, Any]] = []
        for index in range(5):
            start = len(ordered) * index // 5
            end = len(ordered) * (index + 1) // 5
            group = ordered[start:end]
            if not group:
                continue
            outcomes = [item[2] for item in group]
            bins.append({
                "quantile": index + 1,
                f"{label}_min": group[0][value_index],
                f"{label}_max": group[-1][value_index],
                "sample_count": len(group),
                "unique_tokens": len({item[3] for item in group}),
                "positive_outcome_rate": _ratio(
                    sum(value > 0 for value in outcomes), len(outcomes)
                ),
                "median_outcome": round(median(outcomes), 12),
            })
        return bins

    score_bins = quantiles(0, "score")
    confidence_bins = quantiles(1, "confidence")
    medians = [item["median_outcome"] for item in score_bins]
    return {
        "status": "AVAILABLE", "cluster_unit": "token/evaluation",
        "score_quantiles": score_bins,
        "confidence_quantiles": confidence_bins,
        "monotonic_non_decreasing": all(a <= b for a, b in zip(medians, medians[1:])),
        "calibration_curve": "NOT_COMPUTED_DESCRIPTIVE_ONLY",
        "brier_score": None,
    }


def _derive_blockers(
    *, health: Mapping[str, Any], feature: Mapping[str, Any], score: Mapping[str, Any],
    decisions: Mapping[str, Any], outcomes: Mapping[str, Any], outliers: list[dict[str, Any]],
    temporal: Mapping[str, Any], provider: Mapping[str, Any], paper: Mapping[str, Any],
    rows: tuple[CalibrationDatasetRowV1, ...], policy: CalibrationReadinessPolicyV1,
) -> list[str]:
    blockers: set[Blocker] = set()
    if health["audit_status"] != "VALID" or health["error_count"]:
        blockers.add(Blocker.INTEGRITY_FATAL)
    if temporal["leakage_count"]:
        blockers.add(Blocker.LEAKAGE_DETECTED)
    if health["duplicate_identities"]:
        blockers.add(Blocker.DUPLICATE_IDENTITIES)
    if (
        health["usable_evaluations"] < policy.minimum_usable_evaluation_clusters
        or health["usable_ratio"] < policy.usable_outcome_coverage_minimum
    ):
        blockers.add(Blocker.INSUFFICIENT_USABLE_OUTCOMES)
    usable = tuple(row for row in rows if row.outcome_status in USABLE_OUTCOME_STATUSES)
    by_class_horizon: dict[tuple[str, int], set[tuple[str, str, str]]] = defaultdict(set)
    for row in usable:
        by_class_horizon[(row.analytical_decision, row.horizon_seconds)].add(
            (row.chain, row.network, row.token_address)
        )
    real_classes = [name for name, count in decisions["counts"].items() if count]
    if len(real_classes) < policy.minimum_analytic_classes or decisions["collapse_flag"]:
        blockers.add(Blocker.ANALYTIC_CLASS_COLLAPSE)
    for decision in real_classes:
        for horizon in policy.primary_horizons:
            if len(by_class_horizon[(decision, horizon)]) < policy.minimum_independent_tokens_per_class_horizon:
                blockers.add(Blocker.INSUFFICIENT_UNIQUE_TOKENS)
    if health["top_n_concentration"]["ratio"] > policy.top_n_concentration_maximum:
        blockers.add(Blocker.TOKEN_CONCENTRATION_TOO_HIGH)
    if health["temporal_span"]["days"] < policy.minimum_temporal_span_days:
        blockers.add(Blocker.INSUFFICIENT_TEMPORAL_SPAN)
    if health["temporal_span"]["possible_weekly_folds"] < policy.minimum_weekly_folds:
        blockers.add(Blocker.INSUFFICIENT_TEMPORAL_FOLDS)
    aggregate = score["aggregate_score"]
    if aggregate["presence_ratio"] < policy.score_presence_minimum:
        blockers.add(Blocker.AGGREGATE_SCORE_MISSING)
    elif aggregate["degenerate"]:
        blockers.add(Blocker.AGGREGATE_SCORE_DEGENERATE)
    if all(item["presence_ratio"] == 0 for item in score["component_scores"].values()):
        blockers.add(Blocker.COMPONENT_SCORE_MISSING)
    confidence = score["confidence"]
    if confidence["presence_ratio"] < policy.confidence_presence_minimum:
        blockers.add(Blocker.CONFIDENCE_MISSING)
    elif confidence["degenerate"]:
        blockers.add(Blocker.CONFIDENCE_DEGENERATE)
    probability = score["probability"]
    if probability["presence_ratio"] < policy.probability_presence_minimum:
        blockers.add(Blocker.PROBABILITY_MISSING)
    elif probability["degenerate"]:
        blockers.add(Blocker.PROBABILITY_DEGENERATE)
    if any(feature[name]["coverage_ratio"] < policy.required_component_coverage_minimum
           for name in policy.required_components):
        blockers.add(Blocker.REQUIRED_COMPONENT_COVERAGE_LOW)
    due_rows = sum(item["total"] for item in outcomes.values())
    usable_rows = sum(item["usable"] for item in outcomes.values())
    if _ratio(usable_rows, due_rows) < policy.usable_outcome_coverage_minimum:
        blockers.add(Blocker.OUTCOME_COVERAGE_LOW)
    eval_market_caps = {
        row.evaluation_id for row in rows
        if row.outcome_after_t.get("reference_market_cap") is not None
    }
    if _ratio(len(eval_market_caps), health["unique_evaluations"]) < policy.market_cap_coverage_minimum:
        blockers.add(Blocker.MARKET_CAP_COVERAGE_LOW)
    if outliers:
        blockers.add(Blocker.PRICE_OUTLIER_UNRESOLVED)
    if provider["provider_count"] < policy.minimum_distinct_providers:
        blockers.add(Blocker.PROVIDER_COVERAGE_INSUFFICIENT)
    if not paper["all_operational"]:
        blockers.add(Blocker.PAPER_TRADING_INFRASTRUCTURE_MISSING)
    return sorted(blocker.value for blocker in blockers)


def build_calibration_readiness_report_v1(
    rows: Iterable[CalibrationDatasetRowV1], *, manifest: Mapping[str, Any],
    audit: Mapping[str, Any], policy: CalibrationReadinessPolicyV1 | None = None,
    capability_metadata: Mapping[str, Any] | None = None,
) -> CalibrationReadinessReportV1:
    policy = policy or CalibrationReadinessPolicyV1()
    values = tuple(rows)
    if not values:
        raise ValueError("calibration dataset is empty")
    if int(manifest.get("row_count", -1)) != len(values):
        raise ValueError("manifest row count mismatch")
    if manifest.get("dataset_digest") != audit.get("dataset_digest"):
        raise ValueError("manifest/audit dataset digest mismatch")
    evaluations = _unique_evaluations(values)
    health = _dataset_health(values, manifest, audit, policy)
    feature = _feature_coverage(evaluations)
    score = _score_health(evaluations)
    decisions = _distribution(Counter(row.analytical_decision for row in evaluations), ANALYTIC_CLASSES)
    risk = _distribution(Counter(row.risk_decision for row in evaluations), RISK_CLASSES)
    outcomes = _outcome_quality(values)
    outliers = _outliers(values, policy)
    temporal = _temporal_integrity(values, audit)
    temporal["duplicate_identities"] = health["duplicate_identities"]
    provider = _provider_health(evaluations, capability_metadata)
    paper = _paper_matrix(capability_metadata)
    analysis = _signal_analysis(evaluations, values, score)
    blockers = _derive_blockers(
        health=health, feature=feature, score=score, decisions=decisions,
        outcomes=outcomes, outliers=outliers, temporal=temporal, provider=provider,
        paper=paper, rows=values, policy=policy,
    )
    calibration_blockers = [
        value for value in blockers
        if value != Blocker.PAPER_TRADING_INFRASTRUCTURE_MISSING.value
    ]
    if calibration_blockers:
        verdict = Verdict.NOT_READY
    elif paper["all_operational"]:
        verdict = Verdict.READY_FOR_PAPER_TRADING
    else:
        verdict = Verdict.READY_FOR_CALIBRATION
    market_cap_evaluations = len({
        row.evaluation_id for row in values
        if row.outcome_after_t.get("reference_market_cap") is not None
    })
    actual_useful = {
        "market_cap_reference_proxy": {
            "evidence_scope": "outcome_reference_not_features_at_T",
            "evaluations": market_cap_evaluations,
            "coverage_ratio": _ratio(market_cap_evaluations, len(evaluations)),
        }
    }
    payload: dict[str, Any] = {
        "schema_version": CALIBRATION_READINESS_REPORT_SCHEMA_V1,
        "source": {
            "dataset_digest": manifest.get("dataset_digest"),
            "dataset_manifest_schema": manifest.get("schema_version"),
            "dataset_audit_schema": audit.get("schema_version"),
            "git_head": manifest.get("git_head"),
            "build_policy_digest": manifest.get("build_policy_digest"),
            "policy_digests": dict(sorted(
                values[0].features_at_t.get("policies", {}).items()
            )),
        },
        "acceptance_policy": {**policy.to_dict(), "policy_digest": policy.policy_digest},
        "readiness": {"verdict": verdict.value, "blockers": blockers},
        "dataset": {"health": health},
        "feature": {"coverage": feature, "actual_useful_coverage": actual_useful},
        "score_confidence_health": score,
        "decision": {"distribution": decisions},
        "risk": {"distribution": risk},
        "outcome": {"coverage": outcomes},
        "outliers": outliers,
        "signal_outcome_analysis": analysis,
        "temporal_integrity": temporal,
        "provider": {"health": provider},
        "paper_trading": paper,
        "dashboard": {
            "readiness": {"verdict": verdict.value, "blockers": blockers},
            "dataset": {"health": health},
            "feature": {"coverage": feature},
            "decision": {"distribution": decisions},
            "risk": {"distribution": risk},
            "outcome": {"coverage": outcomes},
            "provider": {"health": provider},
            "outliers": outliers,
            "temporal_integrity": temporal,
            "simulation": {"status": "NOT_IMPLEMENTED", "namespace_reserved": True},
        },
    }
    return CalibrationReadinessReportV1(payload)


__all__ = ["build_calibration_readiness_report_v1"]
