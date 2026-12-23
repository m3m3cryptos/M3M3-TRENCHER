from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json

import pytest

from m3m3.campaign.calibration_readiness_report_v1 import (
    audit_calibration_readiness_report_v1, build_readiness_artifact_v1, main,
)
from m3m3.decision.calibration_dataset_contract_v1 import CalibrationDatasetRowV1
from m3m3.decision.calibration_readiness_contract_v1 import (
    CALIBRATION_READINESS_POLICY_SCHEMA_V1,
    CalibrationReadinessBlockerV1, CalibrationReadinessPolicyV1,
    CalibrationReadinessReportV1, CalibrationReadinessVerdictV1,
    PAPER_CAPABILITY_NAMES_V1,
)
from m3m3.decision.calibration_readiness_v1 import build_calibration_readiness_report_v1
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES


T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
POLICY_DIGEST = canonical_digest({"fixture": "dataset-policy"})
DATASET_DIGEST = canonical_digest({"fixture": "dataset"})


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sha(value: str) -> str:
    return canonical_digest({"fixture": value})


def _row(
    index: int, horizon: int, *, ready: bool, status: str = "COMPLETE",
    outlier: bool = False,
) -> CalibrationDatasetRowV1:
    evaluated = T0 + timedelta(days=(31 * index / 999 if ready else 0), seconds=index)
    decision = "ENTER" if ready and index % 2 == 0 else ("REJECT" if ready else "WATCH")
    score = round((index % 97) / 96, 12) if ready else None
    confidence = round(0.5 + (index % 47) / 100, 12) if ready else 0.0
    probability = round(0.01 + (index % 97) / 100, 12) if ready else 0.0
    source_coverage = {
        component: "AVAILABLE" if ready or component in {"market", "liquidity"} else "MISSING"
        for component in COMPONENT_NAMES
    }
    features = {
        "feature_boundary_utc": _utc(evaluated),
        "feature_timestamps": {"decision_evaluated_at_utc": _utc(evaluated)},
        "decision": {
            "aggregate_score": score,
            "analytical_decision": decision,
            "coverage_ratio": 1.0 if ready else 0.3,
            "decision_confidence": confidence,
            "decision_probability": probability,
            "risk_decision": "ALLOW" if ready else "DEFER",
        },
        "component_scores": {
            component: score for component in COMPONENT_NAMES
        } if ready else {},
        "source_coverage": source_coverage,
        "signal_fusion_metadata": {
            "source_versions": {
                "source:market:gecko": "gecko/v1",
                **({"source:liquidity:gmgn": "gmgn/v1"} if ready else {}),
            }
        },
        "policies": {
            "decision": {"policy_version": "decision/v1", "policy_digest": _sha("decision")},
            "risk": {"policy_version": "risk/v1", "policy_digest": _sha("risk")},
        },
    }
    target_at = evaluated + timedelta(seconds=horizon)
    usable = status in {"COMPLETE", "PARTIAL"}
    outcome = {
        "outcome_status": status,
        "outcome_reason_codes": [] if usable else ["TARGET_EVIDENCE_MISSING"],
        "target_at_utc": _utc(target_at),
        "target_observed_at_utc": _utc(target_at + timedelta(seconds=5)) if usable else None,
        "reference_observed_at_utc": _utc(evaluated),
        "reference_price": "1" if usable else None,
        "observed_price": "2" if usable else None,
        "price_return_ratio": "101" if outlier else ("0.1" if usable else None),
        "reference_market_cap": "1000" if usable else None,
        "observed_market_cap": "1100" if usable else None,
        "market_cap_return_ratio": "0.1" if usable else None,
        "reference_liquidity": "100" if usable else None,
        "observed_liquidity": "101" if usable else None,
        "liquidity_change_ratio": "0.01" if usable else None,
        "max_upside": "0.2" if usable else None,
        "max_drawdown": "-0.1" if usable else None,
    }
    ledger = _sha(f"ledger-{index}")
    observation = _sha(f"outcome-{index}-{horizon}-{status}-{outlier}")
    return CalibrationDatasetRowV1(
        "", ledger, observation, f"evaluation-{index}", "solana", "mainnet",
        f"token-{index:04d}", _utc(evaluated), horizon, features, outcome,
        {"dataset_build_policy_digest": POLICY_DIGEST},
    )


def _sources(rows, *, audit_errors=()):
    rows = tuple(rows)
    manifest = {
        "schema_version": "m3m3-calibration-dataset-manifest/v1",
        "row_count": len(rows), "dataset_digest": DATASET_DIGEST,
        "git_head": "7" * 40, "build_policy_digest": POLICY_DIGEST,
    }
    audit = {
        "schema_version": "m3m3-calibration-dataset-audit/v1",
        "status": "VALID" if not audit_errors else "INVALID",
        "error_count": len(audit_errors), "errors": list(audit_errors),
        "dataset_digest": DATASET_DIGEST,
    }
    return manifest, audit


@pytest.fixture(scope="module")
def ready_rows():
    return tuple(
        _row(index, horizon, ready=True)
        for index in range(1000)
        for horizon in (300, 600, 1800, 3600)
    )


@pytest.fixture(scope="module")
def ready_report(ready_rows):
    manifest, audit = _sources(ready_rows)
    return build_calibration_readiness_report_v1(
        ready_rows, manifest=manifest, audit=audit,
    )


def test_policy_version_and_digest_are_stable():
    policy = CalibrationReadinessPolicyV1()
    assert policy.policy_version == CALIBRATION_READINESS_POLICY_SCHEMA_V1
    assert policy.policy_digest == CalibrationReadinessPolicyV1().policy_digest
    assert len(policy.policy_digest) == 64


def test_report_is_deterministic_and_same_input_has_same_digest():
    rows = tuple(_row(0, horizon, ready=False) for horizon in (300, 600))
    manifest, audit = _sources(rows)
    first = build_calibration_readiness_report_v1(rows, manifest=manifest, audit=audit)
    second = build_calibration_readiness_report_v1(reversed(rows), manifest=manifest, audit=audit)
    assert first.to_json() == second.to_json()
    assert first.report_digest == second.report_digest
    assert CalibrationReadinessReportV1(json.loads(first.to_json())).report_digest == first.report_digest


def test_baseline_shape_is_not_ready_and_blockers_are_derived():
    rows = tuple(_row(index, 300, ready=False, status="MISSING_INPUT") for index in range(12))
    manifest, audit = _sources(rows)
    report = build_calibration_readiness_report_v1(rows, manifest=manifest, audit=audit).to_dict()
    blockers = set(report["readiness"]["blockers"])
    assert report["readiness"]["verdict"] == "NOT_READY"
    assert {
        "INSUFFICIENT_USABLE_OUTCOMES", "ANALYTIC_CLASS_COLLAPSE",
        "AGGREGATE_SCORE_MISSING", "CONFIDENCE_DEGENERATE",
        "PROBABILITY_DEGENERATE", "REQUIRED_COMPONENT_COVERAGE_LOW",
        "OUTCOME_COVERAGE_LOW", "PAPER_TRADING_INFRASTRUCTURE_MISSING",
    } <= blockers


def test_synthetic_fixture_is_ready_for_calibration_not_paper(ready_report):
    payload = ready_report.to_dict()
    assert payload["readiness"]["verdict"] == "READY_FOR_CALIBRATION"
    assert payload["readiness"]["blockers"] == ["PAPER_TRADING_INFRASTRUCTURE_MISSING"]
    assert payload["dataset"]["health"]["usable_evaluations"] == 1000
    assert payload["dataset"]["health"]["correlated_horizons_counted_independently"] is False
    assert len(payload["signal_outcome_analysis"]["score_quantiles"]) == 5
    assert len(payload["signal_outcome_analysis"]["confidence_quantiles"]) == 5
    assert payload["paper_trading"]["capabilities"]["quote_source"] == "MISSING"
    assert payload["paper_trading"]["capabilities"]["circuit_breakers"] == "PARTIAL"


def test_all_paper_capabilities_promote_only_a_ready_dataset(ready_rows):
    manifest, audit = _sources(ready_rows)
    capabilities = {name: "EXISTS" for name in PAPER_CAPABILITY_NAMES_V1}
    report = build_calibration_readiness_report_v1(
        ready_rows, manifest=manifest, audit=audit,
        capability_metadata={"paper_capabilities": capabilities},
    )
    assert report.verdict is CalibrationReadinessVerdictV1.READY_FOR_PAPER_TRADING
    assert report.to_dict()["paper_trading"]["all_operational"]


def test_leakage_is_fatal_not_ready():
    rows = (_row(0, 300, ready=True),)
    manifest, audit = _sources(rows, audit_errors=("TEMPORAL_LEAKAGE",))
    report = build_calibration_readiness_report_v1(rows, manifest=manifest, audit=audit)
    assert "LEAKAGE_DETECTED" in report.to_dict()["readiness"]["blockers"]
    assert report.verdict is CalibrationReadinessVerdictV1.NOT_READY


@pytest.mark.parametrize("mutation,blocker", [
    ("collapse", "ANALYTIC_CLASS_COLLAPSE"),
    ("score", "AGGREGATE_SCORE_MISSING"),
    ("confidence", "CONFIDENCE_DEGENERATE"),
    ("coverage", "REQUIRED_COMPONENT_COVERAGE_LOW"),
])
def test_core_failure_modes_are_typed(mutation, blocker):
    row = _row(0, 300, ready=False)
    manifest, audit = _sources((row,))
    report = build_calibration_readiness_report_v1((row,), manifest=manifest, audit=audit)
    assert blocker in report.to_dict()["readiness"]["blockers"]


def test_high_concentration_short_span_and_low_outcomes_are_detected():
    rows = tuple(_row(index, 300, ready=False, status="COMPLETE" if index == 0 else "MISSING_INPUT")
                 for index in range(20))
    manifest, audit = _sources(rows)
    blockers = build_calibration_readiness_report_v1(
        rows, manifest=manifest, audit=audit,
    ).to_dict()["readiness"]["blockers"]
    assert "INSUFFICIENT_TEMPORAL_SPAN" in blockers
    assert "OUTCOME_COVERAGE_LOW" in blockers
    assert "TOKEN_CONCENTRATION_TOO_HIGH" in blockers


def test_outlier_is_persisted_and_not_excluded():
    rows = (_row(0, 300, ready=True, outlier=True),)
    manifest, audit = _sources(rows)
    payload = build_calibration_readiness_report_v1(rows, manifest=manifest, audit=audit).to_dict()
    assert payload["outliers"][0]["metric"] == "price_return_ratio"
    assert payload["outliers"][0]["value"] == 101.0
    assert "PRICE_OUTLIER_UNRESOLVED" in payload["readiness"]["blockers"]
    assert payload["dataset"]["health"]["usable_rows"] == 1


def test_dashboard_read_model_has_exact_namespaces(ready_report):
    assert set(ready_report.to_dict()["dashboard"]) == {
        "readiness", "dataset", "feature", "decision", "risk", "outcome",
        "provider", "outliers", "temporal_integrity", "simulation",
    }


def test_report_audit_detects_valid_schema(tmp_path, ready_report):
    path = tmp_path / "report.json"
    path.write_text(ready_report.to_json(), encoding="utf-8")
    result = audit_calibration_readiness_report_v1(path)
    assert result["status"] == "VALID"
    assert result["report_digest"] == ready_report.report_digest


def test_malformed_source_fails_closed(tmp_path):
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "manifest.json").write_text("{}", encoding="utf-8")
    (root / "audit-report.json").write_text("{}", encoding="utf-8")
    (root / "dataset.jsonl").write_text("not-json\n", encoding="utf-8")
    with pytest.raises(ValueError, match="invalid dataset row"):
        build_readiness_artifact_v1(root, tmp_path / "report.json")


def test_cli_does_not_mutate_source_files_and_not_ready_is_zero_exit(tmp_path):
    rows = (_row(0, 300, ready=False, status="MISSING_INPUT"),)
    manifest, audit = _sources(rows)
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (root / "audit-report.json").write_text(json.dumps(audit), encoding="utf-8")
    (root / "dataset.jsonl").write_text(rows[0].to_json() + "\n", encoding="utf-8")
    before = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.iterdir()
    }
    output = tmp_path / "output" / "readiness.json"
    assert main(["build", "--dataset-root", str(root), "--output", str(output)]) == 0
    after = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.iterdir()
    }
    assert before == after
    assert json.loads(output.read_text())["readiness"]["verdict"] == "NOT_READY"


def test_fatal_integrity_causes_nonzero_cli_exit(tmp_path):
    rows = (_row(0, 300, ready=True),)
    manifest, audit = _sources(rows, audit_errors=("TEMPORAL_LEAKAGE",))
    root = tmp_path / "dataset"
    root.mkdir()
    (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (root / "audit-report.json").write_text(json.dumps(audit), encoding="utf-8")
    (root / "dataset.jsonl").write_text(rows[0].to_json() + "\n", encoding="utf-8")
    assert main(["report", "--dataset-root", str(root),
                 "--output", str(tmp_path / "report.json")]) == 2


def test_report_digest_rejects_tampering(ready_report):
    value = ready_report.to_dict()
    value["readiness"]["verdict"] = "NOT_READY"
    with pytest.raises(ValueError, match="digest mismatch"):
        CalibrationReadinessReportV1(value)


def test_blocker_enum_contains_required_contract_values():
    required = {
        "INSUFFICIENT_USABLE_OUTCOMES", "INSUFFICIENT_UNIQUE_TOKENS",
        "TOKEN_CONCENTRATION_TOO_HIGH", "INSUFFICIENT_TEMPORAL_SPAN",
        "ANALYTIC_CLASS_COLLAPSE", "AGGREGATE_SCORE_MISSING",
        "CONFIDENCE_DEGENERATE", "PROBABILITY_DEGENERATE",
        "REQUIRED_COMPONENT_COVERAGE_LOW", "OUTCOME_COVERAGE_LOW",
        "MARKET_CAP_COVERAGE_LOW", "PRICE_OUTLIER_UNRESOLVED",
        "PROVIDER_COVERAGE_INSUFFICIENT", "PAPER_TRADING_INFRASTRUCTURE_MISSING",
    }
    assert required <= {value.value for value in CalibrationReadinessBlockerV1}
