"""Differential checks against the round-1 implementation and sealed fixture."""
from contextlib import closing
from dataclasses import replace
from datetime import timedelta
import json
import shutil
import sqlite3
import subprocess
import sys
from types import ModuleType

import pytest

from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, _SignalHealthTail, _signal_health, build_checkpoint_v1,
)
from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveCaptureConfigV1, ProspectiveEvidenceCaptureV1
from m3m3.decision.prospective_evidence_contract_v1 import ProspectiveCapturePolicyV1
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureCrashInjectionV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from scripts.analysis import c1_cost_profile as profile
from tests.unit.test_c1_cost_profile import CAMPAIGN_ID, FIXTURE, requires_sealed_fixture
from tests.unit.test_prospective_evidence_capture_v1 import TOKENS, _at, _config, _snapshot, _sources


@pytest.fixture
def baseline(monkeypatch):
    def load(name):
        result = subprocess.run(["git", "show", f"45c4226:src/m3m3/campaign/{name}.py"],
                                cwd=profile.REPO, capture_output=True)
        if result.returncode:
            pytest.skip("round-1 source unavailable")
        module = ModuleType(f"m3m3.campaign.c1_round1_{name}")
        module.__file__ = str(profile.REPO / "src/m3m3/campaign" / f"{name}.py")
        monkeypatch.setitem(sys.modules, module.__name__, module)
        exec(compile(result.stdout, module.__file__, "exec"), module.__dict__)
        return module
    return load


def _telemetry(payload):
    return {key: value for key, value in payload.items() if key not in {
        "cycle_latency_ms", "phase_latency_ms", "capture_limits",
    }}


def _rows(path, queries, *, sealed=False):
    connection = (profile.readonly(path) if sealed
                  else sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True))
    with closing(connection) as db:
        return [db.execute(query).fetchall() for query in queries]


def _assert_capture_equal(old, new):
    for field, queries in (
        ("capture_state_db", (
            "SELECT * FROM prospective_capture_task_v1 ORDER BY task_id",
            "SELECT * FROM prospective_capture_transition_v1 ORDER BY transition_sequence",
            "SELECT * FROM prospective_capture_warning_v1 ORDER BY warning_sequence",
        )),
        ("outcome_db", (
            "SELECT * FROM outcome_observation_v1 ORDER BY sequence",
            "SELECT * FROM outcome_observation_task_v1 ORDER BY task_id",
        )),
    ):
        assert _rows(getattr(old.paths, field), queries) == _rows(getattr(new.paths, field), queries)


def _assert_signal_equal(old, new):
    for name in ("decisions", "risk_decisions", "unique_tokens"):
        assert old[name] == new[name]
    for name in ("aggregate_score", "confidence", "probability"):
        for metric in ("count", "min", "max"):
            assert old[name][metric] == new[name][metric]
        for metric in ("mean", "variance"):
            expected = old[name][metric]
            assert new[name][metric] == (None if expected is None else pytest.approx(expected, rel=1e-12, abs=1e-15))


def test_signal_health_tail_matches_full_scan_after_appends_and_store_replacement(tmp_path):
    from scripts.benchmark_prospective_evidence_capture_v1 import _entry

    roots = (tmp_path / "a", tmp_path / "b")
    tail = _SignalHealthTail()
    assert tail.refresh(roots) == _signal_health(roots)
    for root, index in zip(roots, range(2)):
        with ShadowDecisionLedgerStoreV1(root / "ledger/shadow-decisions.sqlite3") as ledger:
            for i, score in enumerate((None, 0.5, 0.95, 0.21)):
                entry = _entry(index * 10 + i, TOKENS[i % 2])
                content = replace(entry.content, aggregate_score=score, decision_confidence=(i + 1) / 10)
                ledger.append(content, created_at_utc=_at(i))
                _assert_signal_equal(_signal_health(roots), tail.refresh(roots))
    assert len(tail.anchors) == 2
    shutil.rmtree(roots[0])
    _assert_signal_equal(_signal_health(roots), tail.refresh(roots))
    assert len(tail.anchors) == 1


def test_generated_capture_matches_round1_with_late_evidence_and_crash(tmp_path, baseline):
    old_class = baseline("prospective_evidence_capture_v1").ProspectiveEvidenceCaptureV1
    decision, ledger, fused, _ = _sources(tmp_path, tokens=TOKENS[:2])
    ledger_query = ("SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence",)
    source_rows = _rows(ledger, ledger_query)
    config = replace(_config(decision, fused, immutable=False, horizons=(300, 600)), dataset_builds_enabled=False)
    captures = [cls(root=tmp_path / lane / "capture", config=config, allow_test_root=True)
                for cls, lane in ((old_class, "old"), (ProspectiveEvidenceCaptureV1, "new"))]
    for capture in captures:
        capture.start()
    try:
        def run(at):
            assert _telemetry(captures[0].cycle(boundary_utc=_at(at))) == _telemetry(captures[1].cycle(boundary_utc=_at(at)))

        run(0)
        _snapshot(fused, token=TOKENS[0], seconds=120, price=10)
        _snapshot(fused, token=TOKENS[0], seconds=420, price=20)
        run(120)
        for capture in captures:
            with pytest.raises(ProspectiveCaptureCrashInjectionV1):
                capture.cycle(boundary_utc=_at(420), _failpoint="BEFORE_CAPTURE_STATE_COMMIT")
        run(420)
        run(720)
        _snapshot(fused, token=TOKENS[1], seconds=120, price=11)
        run(721)
        _snapshot(fused, token=TOKENS[1], seconds=420, price=21)
        _snapshot(fused, token=TOKENS[1], seconds=720, price=31)
        run(722)
        run(723)
    finally:
        for capture in captures:
            capture.close(clean_shutdown=False, verify_sources=False)
    _assert_capture_equal(*captures)
    assert _rows(ledger, ledger_query) == source_rows


@requires_sealed_fixture
def test_sealed_fixture_matches_round1_capture_and_checkpoint(tmp_path_factory, baseline):
    tmp_path = tmp_path_factory.mktemp("c1")
    old_class = baseline("prospective_evidence_capture_v1").ProspectiveEvidenceCaptureV1
    old_checkpoint = baseline("prospective_calibration_campaign_v1").build_checkpoint_v1
    campaign, stores = profile.locate(FIXTURE, CAMPAIGN_ID)
    contract = profile.read_json(campaign / "contract.json")
    _, end, _ = profile.timeline(campaign, contract)
    roots = [CampaignPathsV1.create(CAMPAIGN_ID, tmp_path / lane) for lane in ("old", "new")]
    for paths in roots:
        paths.contract.parent.mkdir(parents=True)
        paths.contract.write_text(json.dumps(contract), encoding="utf-8")
        for (role, chain), source in stores.items():
            target = {
                "market": paths.market_db,
                "developer": paths.developer_memory_db,
                "feature": paths.feature_root / "feature-evidence.sqlite3",
                "acquired_history": paths.feature_root / "source-history.sqlite3",
            }.get(role)
            if chain:
                target = {
                    "bridge": paths.intake_root(chain) / "bridge-state.sqlite3",
                    "intake_history": paths.intake_root(chain) / "source-history.sqlite3",
                    "runtime": paths.runtime_root(chain) / "state/runtime.sqlite3",
                    "ledger": paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3",
                    "capture": paths.prospective_root(chain) / "capture-state.sqlite3",
                    "outcomes": paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3",
                }.get(role)
            if target is not None:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)

    for chain in profile.CHAINS:
        policy = ProspectiveCapturePolicyV1(**profile.read_json(
            stores["capture", chain].parent / "process/start.json")["capture_policy"])
        captures = [cls(root=paths.prospective_root(chain), allow_test_root=True,
                        config=ProspectiveCaptureConfigV1(paths.runtime_root(chain), paths.market_db,
                                                         contract["code_head"], policy,
                                                         require_source_immutability=False,
                                                         dataset_builds_enabled=False))
                    for cls, paths in zip((old_class, ProspectiveEvidenceCaptureV1), roots)]
        try:
            for capture in captures:
                capture.start()
            for offset in (1, 180, 1800):
                boundary = profile.stamp(end + timedelta(seconds=offset))
                assert _telemetry(captures[0].cycle(boundary_utc=boundary)) == _telemetry(captures[1].cycle(boundary_utc=boundary))
                assert json.loads(captures[0].paths.sufficiency_report.read_text()) == json.loads(captures[1].paths.sufficiency_report.read_text())
        finally:
            for capture in captures:
                capture.close(clean_shutdown=False, verify_sources=False)
        _assert_capture_equal(*captures)
        ledger_query = ("SELECT * FROM shadow_decision_ledger_v1 ORDER BY sequence",)
        source_rows = _rows(stores["ledger", chain], ledger_query, sealed=True)
        for capture in captures:
            assert _rows(capture.config.ledger_db, ledger_query) == source_rows

    with FeatureEvidenceStoreV1(roots[1].feature_root / "feature-evidence.sqlite3"):
        pass
    old = old_checkpoint(roots[0], started_at_utc=contract["created_at_utc"])
    tail = _SignalHealthTail()
    new = build_checkpoint_v1(roots[1], started_at_utc=contract["created_at_utc"], signal_health_tail=tail)
    blocking = new["durable_counts"]["runtime_blocking"]
    assert blocking == {chain: {"failed_by_code": {}, "ledger_pending": 0} for chain in profile.CHAINS}
    assert old["durable_counts"] == {
        key: value for key, value in new["durable_counts"].items() if key != "runtime_blocking"
    }
    for field in ("identity_audit", "temporal_audit", "component_coverage"):
        assert old[field] == new[field], field
    _assert_signal_equal(old["signal_health"], new["signal_health"])
    _assert_signal_equal(old["signal_health"], tail.refresh(roots[1].runtime_root(chain) for chain in profile.CHAINS))
    assert old["readiness"]["verdict"] == new["readiness"]["verdict"]
