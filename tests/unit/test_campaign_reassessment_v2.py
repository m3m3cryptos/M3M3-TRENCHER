from __future__ import annotations

import json
from pathlib import Path

import pytest

from m3m3.campaign.campaign_reassessment_v2 import (
    SUMMARY_SCHEMA_V2,
    combine_chain_verdicts_v2,
    reassess_campaign_v2,
    reassessment_root_v2,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, CampaignPolicyV1, campaign_contract_v1,
)
from m3m3.dashboard.read_model_v1 import DashboardPathsV1, DashboardReadModelV1


CODE_HEAD = "a" * 40
T0 = "2026-10-31T19:00:00Z"


def make_campaign(tmp_path: Path, state: str = "CLOSED") -> CampaignPathsV1:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.root.mkdir(parents=True)
    paths.contract.write_text(json.dumps({"code_head": CODE_HEAD}), encoding="utf-8")
    paths.lifecycle.write_text(json.dumps({"state": state}), encoding="utf-8")
    return paths


class FakeReport:
    def __init__(self, verdict: str, blockers: list[str]):
        self.payload = {"readiness": {"verdict": verdict, "blockers": blockers}}
        self.report_digest = f"digest-{verdict}"

    def to_dict(self):
        return self.payload


def fakes(verdicts: dict[str, tuple[str, list[str]]], calls: list):
    def build_dataset(config, *, allow_test_root):
        calls.append(("dataset", config.decision_root.name, allow_test_root))
        return {"stored_rows": 3, "audit_status": "VALID"}

    def reassess(dataset_root, evidence_root, output, *, generated_at_utc):
        chain = "robinhood" if "robinhood" in Path(dataset_root).name else "solana"
        calls.append(("reassess", chain, Path(evidence_root).name, Path(output).parent.name))
        return FakeReport(*verdicts[chain])

    return build_dataset, reassess


def test_combination_takes_least_ready_chain_and_labels_blockers():
    combined = combine_chain_verdicts_v2({
        "solana": {"verdict": "READY_FOR_CALIBRATION", "blockers": []},
        "robinhood": {"verdict": "NOT_READY", "blockers": ["OUTCOME_COVERAGE_LOW"]},
    })
    assert combined["verdict"] == "NOT_READY"
    assert combined["blockers"] == ["robinhood:OUTCOME_COVERAGE_LOW"]
    assert combine_chain_verdicts_v2({
        "a": {"verdict": "READY_FOR_PAPER_TRADING", "blockers": []},
        "b": {"verdict": "READY_FOR_CALIBRATION", "blockers": []},
    })["verdict"] == "READY_FOR_CALIBRATION"
    with pytest.raises(ValueError, match="unknown readiness verdict"):
        combine_chain_verdicts_v2({"a": {"verdict": "READY_FOR_REASSESSMENT", "blockers": []}})
    with pytest.raises(ValueError):
        combine_chain_verdicts_v2({})


@pytest.mark.parametrize("state", ["RUNNING", "STOPPING", "FAILED", "DEGRADED"])
def test_only_closed_campaigns_are_reassessed(tmp_path, state):
    paths = make_campaign(tmp_path, state)
    build_dataset, reassess = fakes({}, [])
    with pytest.raises(ValueError, match="must be CLOSED"):
        reassess_campaign_v2(paths, build_dataset=build_dataset, reassess=reassess)
    assert not reassessment_root_v2(paths).exists()


def test_runs_every_chain_against_the_campaign_evidence_and_writes_summary(tmp_path):
    paths = make_campaign(tmp_path)
    calls: list = []
    build_dataset, reassess = fakes({
        "solana": ("NOT_READY", ["INSUFFICIENT_TEMPORAL_SPAN"]),
        "robinhood": ("NOT_READY", ["OUTCOME_COVERAGE_LOW"]),
    }, calls)
    summary = reassess_campaign_v2(paths, generated_at_utc=T0, build_dataset=build_dataset, reassess=reassess)
    assert [call[:2] for call in calls if call[0] == "dataset"] == [
        ("dataset", "campaign-1"), ("dataset", "campaign-1-robinhood")]
    assert all(call[2] is True for call in calls if call[0] == "dataset")  # lab copy outside the repo
    assert {call[2] for call in calls if call[0] == "reassess"} == {paths.feature_root.name}
    assert summary["schema_version"] == SUMMARY_SCHEMA_V2
    assert summary["readiness"] == {"verdict": "NOT_READY", "blockers": [
        "robinhood:OUTCOME_COVERAGE_LOW", "solana:INSUFFICIENT_TEMPORAL_SPAN"]}
    written = json.loads((reassessment_root_v2(paths) / "readiness-report.json").read_text(encoding="utf-8"))
    assert written["report_digest"] == summary["report_digest"]
    assert written["code_head"] == CODE_HEAD


def test_existing_output_is_never_overwritten(tmp_path):
    paths = make_campaign(tmp_path)
    reassessment_root_v2(paths).mkdir(parents=True)
    build_dataset, reassess = fakes({}, [])
    with pytest.raises(ValueError, match="already exists"):
        reassess_campaign_v2(paths, build_dataset=build_dataset, reassess=reassess)


def test_solana_scope_reassesses_only_solana(tmp_path):
    paths = make_campaign(tmp_path)
    contract = campaign_contract_v1(paths, CampaignPolicyV1(chains=("solana",)),
                                    created_at_utc=T0, code_head=CODE_HEAD)
    paths.contract.write_text(json.dumps(contract), encoding="utf-8")
    calls = []
    build_dataset, reassess = fakes({"solana": ("NOT_READY", ["INSUFFICIENT_TEMPORAL_SPAN"])}, calls)
    report = reassess_campaign_v2(paths, generated_at_utc=T0, build_dataset=build_dataset, reassess=reassess)
    assert [call[:2] for call in calls] == [("dataset", "campaign-1"), ("reassess", "solana")]
    assert set(report["chains"]) == {"solana"}
    assert report["readiness"]["blockers"] == ["solana:INSUFFICIENT_TEMPORAL_SPAN"]


def test_dashboard_prefers_reassessment_over_campaign_progress(tmp_path):
    run = "campaign-1"
    campaign = tmp_path / "data/shadow/calibration_readiness/v6_8_13" / run
    campaign.mkdir(parents=True)
    (campaign / "campaign-readiness.json").write_text(json.dumps({
        "schema_version": "m3m3-prospective-calibration-readiness/v1",
        "verdict": "READY_FOR_REASSESSMENT", "blockers": [],
    }), encoding="utf-8")
    paths = DashboardPathsV1(tmp_path, run)
    assert paths.readiness == campaign
    reassessment = tmp_path / "data/shadow/calibration_readiness/v6_8_12" / run
    reassessment.mkdir(parents=True)
    (reassessment / "readiness-report.json").write_text(json.dumps({
        "schema_version": SUMMARY_SCHEMA_V2,
        "readiness": {"verdict": "NOT_READY", "blockers": ["solana:INSUFFICIENT_TEMPORAL_SPAN"]},
    }), encoding="utf-8")
    assert paths.readiness == reassessment
    payload = DashboardReadModelV1(tmp_path, run).readiness()
    assert payload["verdict"] == "NOT_READY"
    assert payload["source_schema_version"] == SUMMARY_SCHEMA_V2
