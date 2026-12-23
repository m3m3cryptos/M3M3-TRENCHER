from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json

import pytest

from m3m3.campaign.calibration_readiness_reassessment_v2 import _load_optional_json
from m3m3.dashboard.read_model_v1 import DashboardPathsV1, DashboardReadModelV1
from m3m3.decision.calibration_dataset_contract_v1 import CalibrationDatasetRowV1
from m3m3.decision.calibration_readiness_contract_v1 import CalibrationReadinessPolicyV1
from m3m3.decision.calibration_readiness_contract_v2 import CalibrationReadinessReportV2
from m3m3.decision.calibration_readiness_v2 import build_calibration_readiness_report_v2
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES
from m3m3.events.feature_evidence_v1 import FeatureEvidenceSnapshotV1


T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
DATASET_DIGEST = canonical_digest({"dataset": "v2-fixture"})
BUILD_DIGEST = canonical_digest({"build": "v2-fixture"})


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _row(index: int = 0, *, outlier: bool = False) -> CalibrationDatasetRowV1:
    evaluated = T0 + timedelta(seconds=index)
    features = {
        "feature_boundary_utc": _utc(evaluated),
        "feature_timestamps": {"decision": _utc(evaluated)},
        "decision": {
            "aggregate_score": None, "analytical_decision": "WATCH",
            "coverage_ratio": 0.3, "decision_confidence": 0.0,
            "decision_probability": 0.0, "risk_decision": "DEFER",
        },
        "source_coverage": {
            name: "AVAILABLE" if name in {"market", "liquidity"} else "MISSING"
            for name in COMPONENT_NAMES
        },
        "signal_fusion_metadata": {"source_versions": {
            "source:market:gecko": "gecko/v1",
        }},
        "policies": {},
    }
    target = evaluated + timedelta(seconds=300)
    outcome = {
        "outcome_status": "COMPLETE", "outcome_reason_codes": [],
        "target_at_utc": _utc(target), "target_observed_at_utc": _utc(target + timedelta(seconds=1)),
        "reference_observed_at_utc": _utc(evaluated), "reference_price": "1",
        "observed_price": "2", "price_return_ratio": "101" if outlier else "0.1",
        "reference_market_cap": None, "observed_market_cap": None,
        "market_cap_return_ratio": None, "reference_liquidity": "1",
        "observed_liquidity": "1.1", "liquidity_change_ratio": "0.1",
        "max_upside": "0.2", "max_drawdown": "-0.1",
    }
    return CalibrationDatasetRowV1(
        "", canonical_digest({"ledger": index}), canonical_digest({"outcome": index}),
        f"evaluation-{index}", "solana", "mainnet", f"token-{index}",
        _utc(evaluated), 300, features, outcome,
        {"dataset_build_policy_digest": BUILD_DIGEST},
    )


def _sources(rows):
    rows = tuple(rows)
    return ({
        "schema_version": "m3m3-calibration-dataset-manifest/v1",
        "row_count": len(rows), "dataset_digest": DATASET_DIGEST,
        "git_head": "a" * 40, "build_policy_digest": BUILD_DIGEST,
    }, {
        "schema_version": "m3m3-calibration-dataset-audit/v1", "status": "VALID",
        "error_count": 0, "errors": [], "dataset_digest": DATASET_DIGEST,
    })


def _snapshot(component: str, availability: str, *, index: int = 0,
              provider: str = "gmgn", reasons=()) -> FeatureEvidenceSnapshotV1:
    evaluated = T0 + timedelta(days=1, seconds=index)
    observed = evaluated - timedelta(seconds=1)
    values = {"fact": index + 1}
    if component == "developer" and "POST_T_UNSAFE" in reasons:
        values = {"creator_identity": "creator", "provider_reported_history": {"token_count": 9}}
    return FeatureEvidenceSnapshotV1(
        component, "solana", "mainnet", f"token-{index}", _utc(evaluated),
        _utc(observed), _utc(evaluated), _utc(observed), "fixture", provider,
        f"source-{component}-{index}", availability, 0.7, values, (), tuple(reasons),
        f"acquisition-{index}",
    )


def _reports(count: int = 1):
    counts = {
        component: {"PENDING": count, ("AVAILABLE" if component == "security" else
                                      "MISSING" if component == "migration" else "PARTIAL"): count}
        for component in ("activity", "developer", "holder", "lineage", "migration", "security", "wallet")
    }
    current = {
        "counts": counts, "acquisition": {"status": "MATCH", "final_snapshot_count": 7 * count},
        "providers": [{"provider": "gmgn", "status": "AVAILABLE", "health": {
            "requests_started": 2, "successes": 2, "failures": 0, "rate_limited": 0,
            "auth_failures": 0, "cache_hits": 0, "latency_p50_seconds": 0.1,
            "latency_p95_seconds": 0.2,
        }}],
    }
    previous = {"counts": {
        "holder": {"DEGRADED": count}, "wallet": {"MISSING": count},
        "developer": {"MISSING": count}, "lineage": {"MISSING": count},
        "security": {"AVAILABLE": count},
    }}
    return current, previous


def _build(rows=None, snapshots=None, baseline=None, generated="2026-01-02T00:00:00Z"):
    rows = tuple(rows or (_row(),))
    manifest, audit = _sources(rows)
    acquisition, previous = _reports()
    if snapshots is None:
        snapshots = tuple(
            _snapshot(component, "AVAILABLE" if component == "security" else
                      "MISSING" if component == "migration" else "PARTIAL")
            for component in ("activity", "developer", "holder", "lineage", "migration", "security", "wallet")
        )
    return build_calibration_readiness_report_v2(
        rows, manifest=manifest, audit=audit, baseline_report=baseline,
        evidence_snapshots=snapshots, acquisition_report=acquisition,
        pre_gmgn_report=previous, generated_at_utc=generated,
    )


def test_three_views_policy_unchanged_and_not_ready():
    payload = _build().to_dict()
    assert sorted(payload["corpus_views"]) == [
        "COMBINED_ELIGIBLE_CORPUS", "HISTORICAL_BASELINE", "LATEST_PROSPECTIVE_RUN",
    ]
    assert payload["acceptance_policy"]["policy_digest"] == CalibrationReadinessPolicyV1().policy_digest
    assert payload["readiness"]["verdict"] == "NOT_READY"
    assert payload["corpus_selection"]["cross_run_join"] == "PROHIBITED"


def test_deterministic_digest_excludes_generated_at_and_input_order():
    snapshots = [_snapshot("security", "AVAILABLE"), _snapshot("activity", "PARTIAL")]
    first = _build(snapshots=snapshots, generated="2026-01-02T00:00:00Z")
    second = _build(snapshots=reversed(snapshots), generated="2026-01-03T00:00:00Z")
    assert first.report_digest == second.report_digest
    assert first.to_dict()["generated_at_utc"] != second.to_dict()["generated_at_utc"]
    assert CalibrationReadinessReportV2(json.loads(first.to_json())).report_digest == first.report_digest


def test_old_blockers_resolved_unchanged_improved_and_new():
    current = _build().to_dict()
    baseline = json.loads(json.dumps(current))
    baseline["readiness"]["blockers"] = ["PRICE_OUTLIER_UNRESOLVED"]
    payload = _build(baseline=baseline).to_dict()
    statuses = {item["blocker_id"]: item["status"] for item in payload["blocker_diff"]}
    assert statuses["PRICE_OUTLIER_UNRESOLVED"] == "RESOLVED"
    assert statuses["AGGREGATE_SCORE_MISSING"] == "NEW"
    baseline["readiness"]["blockers"] = payload["readiness"]["blockers"]
    payload = _build(baseline=baseline).to_dict()
    statuses = {item["blocker_id"]: item["status"] for item in payload["blocker_diff"]}
    assert statuses["REQUIRED_COMPONENT_COVERAGE_LOW"] == "IMPROVED"
    assert statuses["AGGREGATE_SCORE_MISSING"] == "UNCHANGED"


def test_policy_mutation_fails_closed():
    baseline = _build().to_dict()
    baseline["acceptance_policy"]["policy_digest"] = "0" * 64
    with pytest.raises(ValueError, match="policy mutation"):
        _build(baseline=baseline)


def test_post_t_unsafe_is_reported_but_not_joined():
    snapshots = (
        _snapshot("developer", "PARTIAL", reasons=("POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T")),
        _snapshot("activity", "PARTIAL"), _snapshot("security", "AVAILABLE"),
    )
    payload = _build(snapshots=snapshots).to_dict()
    assert payload["temporal_audit"]["post_t_unsafe_excluded"] == 1
    assert payload["temporal_audit"]["eligible_unsafe_rows"] == 0
    assert payload["corpus_views"]["COMBINED_ELIGIBLE_CORPUS"]["retroactive_joins"] == 0


def test_future_evidence_is_rejected_by_contract():
    evaluated = _utc(T0)
    with pytest.raises(ValueError, match="future evidence"):
        FeatureEvidenceSnapshotV1(
            "security", "solana", "mainnet", "token", evaluated,
            _utc(T0 + timedelta(seconds=1)), evaluated,
            _utc(T0 + timedelta(seconds=1)), "fixture", "rpc", "source",
            "AVAILABLE", 1.0, {}, (), (), "acquisition",
        )


def test_duplicate_outcome_and_row_id_are_detected():
    row = _row()
    payload = _build(rows=(row, row)).to_dict()
    assert payload["outcome_quality"]["duplicate_dataset_row_ids"] == 1
    assert payload["outcome_quality"]["duplicate_outcome_ids"] == 1
    assert payload["outcome_quality"]["matched_outcomes"] == 1
    assert payload["outcome_quality"]["excluded_duplicate_outcomes"] == 1
    assert "DUPLICATE_IDENTITIES" in payload["readiness"]["blockers"]


def test_feature_coverage_gmgn_contribution_and_disagreement():
    snapshots = (
        _snapshot("holder", "PARTIAL"), _snapshot("wallet", "PARTIAL"),
        _snapshot("developer", "PARTIAL", reasons=("PROVIDER_DISAGREEMENT",)),
        _snapshot("security", "AVAILABLE", provider="gmgn+solana_rpc"),
        _snapshot("activity", "PARTIAL", provider="local"),
    )
    payload = _build(snapshots=snapshots).to_dict()
    assert payload["gmgn_impact"]["components"]["holder"]["coverage_delta"] == 1.0
    assert payload["gmgn_impact"]["provider_disagreement_count"] == 1
    assert payload["provider_contribution"]["GMGN"]["successes"] == 2
    assert payload["corpus_views"]["LATEST_PROSPECTIVE_RUN"]["feature_coverage"]["security"]["AVAILABLE"] == 1


def test_signal_outcome_class_balance_and_concentration_are_descriptive():
    payload = _build(rows=(_row(0), _row(1, outlier=True))).to_dict()
    assert payload["signal_health"]["decision_distribution"]["collapse_flag"]
    assert payload["outcome_quality"]["horizons"]["300"]["price_return_direction"]["POSITIVE"] == 2
    assert payload["outcome_quality"]["label_semantics"].startswith("DESCRIPTIVE")
    assert payload["outcome_quality"]["token_concentration"]["top1_share"] == 0.5


def test_data_sufficiency_capture_rate_and_migration_optional():
    payload = _build().to_dict()
    gaps = {item["criterion"]: item for item in payload["data_sufficiency"]}
    assert gaps["temporal_span_days"]["gap"] > 29
    assert payload["capture_recommendation"]["usable_outcomes_per_hour"] == 0.0
    assert payload["capture_recommendation"]["estimated_hours_to_outcome_targets"] is None
    migration = next(item for item in payload["bottleneck_ranking"] if item["bottleneck"] == "MIGRATION_MISSING")
    assert not migration["blocks_calibration"]


def test_empty_corpus_is_fail_soft():
    manifest, audit = _sources(())
    report = build_calibration_readiness_report_v2((), manifest=manifest, audit=audit,
                                                    generated_at_utc="2026-01-02T00:00:00Z")
    assert report.verdict.value == "NOT_READY"
    assert report.to_dict()["outcome_quality"]["total_outcomes"] == 0


def test_corrupt_optional_input_is_fail_soft(tmp_path):
    path = tmp_path / "optional.json"
    path.write_text("not-json", encoding="utf-8")
    assert _load_optional_json(path)["optional_input_status"] == "CORRUPT_IGNORED"


def test_dashboard_prefers_v2_and_exposes_reassessment_fields(tmp_path):
    run_id = "prospective-v2-fixture"
    report = _build().to_dict()
    root = tmp_path / "data/shadow/calibration_readiness/v6_8_12" / run_id
    root.mkdir(parents=True)
    (root / "readiness-report.json").write_text(json.dumps(report), encoding="utf-8")
    paths = DashboardPathsV1(tmp_path, run_id)
    assert "v6_8_12" in paths.readiness.as_posix()
    payload = DashboardReadModelV1(tmp_path, run_id).readiness()
    assert payload["source_schema_version"] == "m3m3-calibration-readiness-report/v2"
    assert payload["blocker_diff"] and payload["data_sufficiency"]
    assert payload["last_reassessment"] == "2026-01-02T00:00:00Z"
