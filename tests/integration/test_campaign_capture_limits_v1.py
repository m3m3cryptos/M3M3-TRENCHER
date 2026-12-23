"""Exercise campaign CLI policy handoffs and real capture workers without acquisition."""

from contextlib import closing
import json
import subprocess
import sys
from types import SimpleNamespace

import pytest

from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import prospective_evidence_capture_v1 as capture_module
from m3m3.campaign.capture_worker_v1 import CaptureWorkerV1
from m3m3.campaign.local_settings_v1 import LocalSettingsStoreV1
from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveCapturePathsV1
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.outcome_observation_v1 import OutcomeObservationReaderV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1
from tests.integration.test_finalization_parallel_drain_lab_v1 import _lab_campaign
from tests.unit.test_capture_worker_v1 import _wait_for
from tests.unit.test_prospective_evidence_capture_v1 import HEAD, TOKENS, _at, _content, _snapshot


@pytest.mark.parametrize(("stop", "due_per_decision"), [(600, 2), (4000, 4)])
def test_final_drain_measures_capture_at_fixed_cutoff(tmp_path, monkeypatch, stop, due_per_decision):
    """Use real capture stores and owner threads with an already drained runtime."""
    manager, paths, *_ = _lab_campaign(tmp_path, monkeypatch, backlog_per_chain=0)
    manager.policy = campaign.CampaignPolicyV1(max_observations_per_cycle=1, max_scheduled_pending=4)
    monkeypatch.setattr(capture_module, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "utc_now", lambda: _at(stop))
    _seed(paths, (2, 2))

    def open_workers():
        for chain in campaign.CHAINS:
            def factory(chain=chain):
                return capture_module.ProspectiveEvidenceCaptureV1(
                    root=paths.prospective_root(chain),
                    config=capture_module.ProspectiveCaptureConfigV1(
                        paths.runtime_root(chain), paths.market_db, HEAD, manager.policy.capture_policy,
                        require_source_immutability=False, dataset_builds_enabled=False,
                    ),
                )
            worker = CaptureWorkerV1(chain, factory, interval_seconds=None)
            worker.start(timeout_seconds=10)
            manager.capture_workers[chain] = worker

    def stop_workers():
        for worker in manager.capture_workers.values():
            worker.stop(clean=False, timeout_seconds=10)

    def observations():
        for chain in campaign.CHAINS:
            capture_paths = ProspectiveCapturePathsV1.from_root(paths.prospective_root(chain))
            with closing(OutcomeObservationReaderV1(capture_paths.outcome_db)) as outcomes:
                yield outcomes.observations()

    open_workers()
    try:
        with pytest.raises(RuntimeError, match="FINAL_DRAIN_CYCLE_LIMIT"):
            manager._drain_pipeline(max_cycles=1, timeout_seconds=20)
        limited = campaign._read_json(paths.root / "reports/final-drain-timeout.json")["last_progress"]
        assert limited["blocking_total"] == 2 * due_per_decision
        assert limited["blocking_by_component"]["capture_undiscovered"] == 2
        assert limited["blocking_by_component"]["capture_due"] == 2 * (due_per_decision - 1)
        before = tuple(observations())
        assert all(len(items) == 1 for items in before)
    finally:
        stop_workers()

    open_workers()
    try:
        final = manager._drain_pipeline(timeout_seconds=20)
        assert final["boundary_utc"] == _at(stop)
        assert final["blocking_total"] == final["admitted_delta"] == 0
        for chain, prior, after in zip(campaign.CHAINS, before, observations(), strict=True):
            assert after[:1] == prior
            assert len({(row.ledger_entry_id, row.horizon_seconds) for row in after}) == 2 * due_per_decision
            assert all(row.evaluation_boundary_utc == _at(stop) for row in after)
            assert all(row.status.value == "COMPLETE" for row in after)
            assert final["capture"][chain]["terminal"] == 2 * due_per_decision
            assert final["capture"][chain]["future_horizons"] == 2 * (4 - due_per_decision)
            assert manager.capture_workers[chain].last_payload["capture_limits"]["attempts_this_cycle"] == 1
    finally:
        stop_workers()


@pytest.fixture
def isolated_cli(tmp_path, monkeypatch):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(capture_module, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    monkeypatch.setattr(campaign, "utc_now", lambda: _at(4000))
    monkeypatch.setattr(campaign, "ShadowDecisionRuntimeV1", lambda **kwargs: object())

    def launch(paths):
        # The real spawn command invokes this same run entry point.
        assert campaign.main(["run", "--campaign-id", paths.campaign_id]) == 0
        return 1

    monkeypatch.setattr(campaign, "_spawn_manager", launch)
    monkeypatch.setattr(campaign, "_wait_for_state", lambda *args: {"state": "RUNNING"})
    return LocalSettingsStoreV1(tmp_path)


def _seed(paths, counts):
    paths.market_db.parent.mkdir(parents=True, exist_ok=True)
    for chain, count in zip(campaign.CHAINS, counts, strict=True):
        token = TOKENS[0] if chain == "solana" else "0x" + "a" * 40
        ledger_db = paths.runtime_root(chain) / "ledger" / "shadow-decisions.sqlite3"
        with ShadowDecisionLedgerStoreV1(ledger_db) as ledger:
            for index in range(1, count + 1):
                ledger.append(_content(index, token=token, chain=chain), created_at_utc=_at(index))
        for index, seconds in enumerate((0, 150, *campaign.HORIZONS)):
            _snapshot(paths.market_db, token=token, seconds=seconds, price=10 + index, chain=chain)


def _worker_cycle_reports(manager):
    paths = manager.paths
    history = paths.feature_root / "source-history.sqlite3"
    with SignalSourceHistoryStoreV1(history):
        pass
    try:
        for chain in campaign.CHAINS:
            manager.bridges[chain] = SimpleNamespace(paths=SimpleNamespace(
                history_db=history,
                risk_context_json=paths.intake_root(chain) / "risk-context.json",
                trigger_jsonl=paths.intake_root(chain) / "triggers.jsonl",
            ))
            manager._open_chain_runtime(chain)
        for worker in manager.capture_workers.values():
            assert _wait_for(lambda: worker.cycles_completed == 1 or worker.state == "FAILED", timeout=30)
            worker.hold(timeout_seconds=5)
        return {chain: worker.last_payload for chain, worker in manager.capture_workers.items()}
    finally:
        for worker in manager.capture_workers.values():
            worker.stop(clean=False, timeout_seconds=5)
        for reader in manager.history_readers.values():
            reader.close()


def _assert_worker_reports(manager, reports, attempts, threshold):
    policy = manager.policy.capture_policy
    assert policy.max_decisions_discovered_per_cycle == 100
    for chain, used in zip(campaign.CHAINS, attempts, strict=True):
        paths = ProspectiveCapturePathsV1.from_root(manager.paths.prospective_root(chain))
        metadata = campaign._read_json(paths.start_metadata)
        assert metadata["capture_policy"] == policy.to_dict()
        assert metadata["capture_policy_digest"] == policy.policy_digest
        report = reports[chain]
        assert json.loads(paths.telemetry_jsonl.read_text(encoding="utf-8").splitlines()[-1]) == report
        limit = report["capture_limits"]
        assert limit["max_observations_per_cycle"] == policy.max_observations_per_cycle
        assert limit["max_scheduled_pending"] == threshold
        assert limit["attempts_this_cycle"] == used
        assert limit["attempt_limit_reached"] == (used == policy.max_observations_per_cycle)
        with closing(OutcomeObservationReaderV1(paths.outcome_db)) as outcomes:
            assert {item.chain for item in outcomes.observations()} == {chain}


@pytest.mark.parametrize("foreground", [True, False], ids=["foreground", "spawn_handoff"])
def test_start_resolves_cli_settings_and_defaults_in_each_worker(isolated_cli, monkeypatch, foreground):
    isolated_cli.update_campaign({
        "cycle_interval_seconds": 3600,
        "max_observations_per_cycle": 3,
        "max_scheduled_pending": 5,
    })

    def run(manager):
        assert (manager.policy.max_observations_per_cycle, manager.policy.max_scheduled_pending) == (2, 5)
        assert manager.contract["policy_digest"] == manager.policy.policy_digest
        _seed(manager.paths, (2, 1))
        reports = _worker_cycle_reports(manager)
        _assert_worker_reports(manager, reports, (2, 2), 5)
        assert reports["solana"]["capture_limits"]["discovery_blocked_by_pending_limit"] is True
        assert reports["robinhood"]["capture_limits"]["discovery_blocked_by_pending_limit"] is False
        assert all(report["cursor_sequence"] == 1 for report in reports.values())
        assert all(report["capture_limits"]["scheduler_pending_at_cycle_end"] == 2 for report in reports.values())
        checkpoint = manager._checkpoint()
        for chain, report in reports.items():
            observed = checkpoint["chain_reports"][chain]["last_capture_cycle"]
            assert observed == {key: report[key] for key in (
                "cycle", "recorded_at_utc", "cursor_sequence", "capture_limits", "late_outcomes_requeued_this_cycle",
            )}
        return 0

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", run)
    args = ["start", "--campaign-id", "c2-small", "--max-observations-per-cycle", "2"]
    assert campaign.main([*args, "--foreground"] if foreground else args) == 0


def test_300_requires_opt_in_and_binds_with_independent_workers(isolated_cli, monkeypatch):
    isolated_cli.update_campaign({"cycle_interval_seconds": 3600, "max_scheduled_pending": 5})

    def run(manager):
        assert manager.contract["policy"]["max_observations_per_cycle"] == 300
        assert manager.contract["policy"]["max_scheduled_pending"] == 10_000
        _seed(manager.paths, (76, 1))
        reports = _worker_cycle_reports(manager)
        _assert_worker_reports(manager, reports, (300, 4), 10_000)
        assert reports["solana"]["capture_limits"]["scheduler_pending_at_cycle_end"] == 4
        assert reports["robinhood"]["capture_limits"]["scheduler_pending_at_cycle_end"] == 0
        return 0

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", run)
    assert campaign.main([
        "start", "--campaign-id", "c2-experimental", "--max-observations-per-cycle", "300",
        "--max-scheduled-pending", "10000",
    ]) == 0


@pytest.mark.parametrize("explicit", [False, True], ids=["legacy_default", "explicit_defaults"])
def test_default_contract_round_trip_preserves_base_digests(isolated_cli, monkeypatch, explicit):
    parent_campaign_digest = "a6725ad7f730246e31d5c48c34e096de2ead95ae125c31102a2cd4d369b44c4a"
    parent_capture_digest = "b4051328f37c76b75efc40ef8c24f027a7fc721aed1c3679c373114accd7b4b8"

    def run(manager):
        serialized = manager.contract["policy"]
        if explicit:
            assert serialized["max_observations_per_cycle"] == 100
            assert serialized["max_scheduled_pending"] == 10_000
            assert manager.contract["policy_digest"] != parent_campaign_digest
        else:
            assert "max_observations_per_cycle" not in serialized
            assert "max_scheduled_pending" not in serialized
            assert manager.contract["policy_digest"] == parent_campaign_digest
        assert manager.contract["policy_digest"] == manager.policy.policy_digest == canonical_digest(serialized)
        assert manager.policy.capture_policy.policy_digest == parent_capture_digest
        return 0

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", run)
    flags = ["--max-observations-per-cycle", "100"] if explicit else []
    assert campaign.main(["start", "--campaign-id", "c2-default", *flags]) == 0


def test_resume_reconciles_hard_exit_and_keeps_nondefault_policy(isolated_cli, monkeypatch):
    root = isolated_cli.root
    policy = campaign.CampaignPolicyV1(
        cycle_interval_seconds=3600, max_observations_per_cycle=2, max_scheduled_pending=5,
    )
    paths = campaign.create_campaign_v1("c2-resume", policy, repository_root=root, code_head=HEAD, created_at_utc=_at(0))
    _seed(paths, (2, 1))
    contract_bytes = paths.contract.read_bytes()
    script = """
import os
from pathlib import Path
import sys
from m3m3.campaign import prospective_evidence_capture_v1 as capture_module
from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPathsV1, ProspectiveCalibrationCampaignV1
from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveCaptureConfigV1, ProspectiveEvidenceCaptureV1
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureCrashInjectionV1

root = Path(sys.argv[1])
capture_module._repo_root = lambda: root
paths = CampaignPathsV1.create('c2-resume', root)
manager = ProspectiveCalibrationCampaignV1(paths)
capture = ProspectiveEvidenceCaptureV1(
    root=paths.prospective_root('solana'),
    config=ProspectiveCaptureConfigV1(
        paths.runtime_root('solana'), paths.market_db, manager.contract['code_head'],
        manager.policy.capture_policy, require_source_immutability=False, dataset_builds_enabled=False,
    ),
)
capture.start()
try:
    capture.cycle(boundary_utc=sys.argv[2], _failpoint='BEFORE_CAPTURE_STATE_COMMIT')
except ProspectiveCaptureCrashInjectionV1:
    os._exit(77)
"""
    exited = subprocess.run([sys.executable, "-c", script, str(root), _at(4000)], capture_output=True, text=True, timeout=20)
    assert exited.returncode == 77, exited.stderr
    sol = ProspectiveCapturePathsV1.from_root(paths.prospective_root("solana"))
    with closing(OutcomeObservationReaderV1(sol.outcome_db)) as outcomes:
        (committed,) = outcomes.observations()
    campaign._transition(paths, "RUNNING")
    campaign._atomic_json(paths.stop_request, {})
    isolated_cli.update_campaign({"max_observations_per_cycle": 300, "max_scheduled_pending": 10_000})

    def run(manager):
        assert not paths.stop_request.exists()
        assert manager.policy.policy_digest == policy.policy_digest
        reports = _worker_cycle_reports(manager)
        _assert_worker_reports(manager, reports, (2, 2), 5)
        assert reports["solana"]["cycle"] == 2
        assert reports["solana"]["reconciled_this_cycle"] == 1
        assert reports["solana"]["cursor_sequence"] == 1
        with closing(OutcomeObservationReaderV1(sol.outcome_db)) as outcomes:
            observations = outcomes.observations()
            assert observations[0] == committed
            assert len({item.horizon_seconds for item in observations}) == len(observations) == 3
            for item in observations:
                assert item.status.value == "COMPLETE"
        return 0

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", run)
    assert campaign.main(["resume", "--campaign-id", paths.campaign_id]) == 0
    assert paths.contract.read_bytes() == contract_bytes


def test_manager_and_resume_reject_policy_mismatch_before_work(isolated_cli, monkeypatch):
    policy = campaign.CampaignPolicyV1(max_observations_per_cycle=2)
    paths = campaign.create_campaign_v1("c2-policy-mismatch", policy, repository_root=isolated_cli.root)
    with pytest.raises(ValueError, match="CAMPAIGN_EFFECTIVE_POLICY_MISMATCH"):
        campaign.ProspectiveCalibrationCampaignV1(paths, campaign.CampaignPolicyV1())
    contract = campaign._read_json(paths.contract)
    contract["policy"]["max_observations_per_cycle"] = 300
    campaign._atomic_json(paths.contract, contract)
    with pytest.raises(ValueError, match="CAMPAIGN_CONTRACT_DIGEST_MISMATCH"):
        campaign.main(["run", "--campaign-id", paths.campaign_id])
    del contract["contract_digest"]
    contract["contract_digest"] = canonical_digest(contract)
    campaign._atomic_json(paths.contract, contract)
    campaign._atomic_json(paths.stop_request, {})
    with pytest.raises(ValueError, match="CAMPAIGN_POLICY_DIGEST_MISMATCH"):
        campaign.main(["run", "--campaign-id", paths.campaign_id])
    monkeypatch.setattr(campaign, "_spawn_manager", lambda *_: pytest.fail("invalid policy reached spawn"))
    with pytest.raises(ValueError, match="CAMPAIGN_POLICY_DIGEST_MISMATCH"):
        campaign.main(["resume", "--campaign-id", paths.campaign_id])
    assert paths.stop_request.exists()


@pytest.mark.parametrize(("field", "value"), [
    ("max_observations_per_cycle", 0), ("max_observations_per_cycle", 301),
    ("max_observations_per_cycle", True), ("max_observations_per_cycle", 1.0),
    ("max_scheduled_pending", 3), ("max_scheduled_pending", 10_001),
    ("max_scheduled_pending", False), ("max_scheduled_pending", "4"),
])
def test_typed_campaign_policy_rejects_invalid_capture_limits(field, value):
    with pytest.raises(ValueError, match=field):
        campaign.CampaignPolicyV1(**{field: value})


@pytest.mark.parametrize(("flag", "value", "parser_error"), [
    ("--max-observations-per-cycle", "301", False),
    ("--max-scheduled-pending", "3", False),
    ("--max-observations-per-cycle", "1.5", True),
    ("--max-scheduled-pending", "true", True),
])
def test_cli_rejects_invalid_capture_limits_before_writing(isolated_cli, flag, value, parser_error):
    with pytest.raises(SystemExit if parser_error else ValueError) as rejected:
        campaign.main(["start", "--campaign-id", "c2-invalid", flag, value])
    if parser_error:
        assert rejected.value.code == 2
    assert not campaign.CampaignPathsV1.create("c2-invalid", isolated_cli.root).root.exists()


@pytest.mark.parametrize("hourly", [None, "120", "240", "300"])
def test_reference_v2_cli_freezes_hourly_budget(isolated_cli, monkeypatch, hourly):
    def run(manager):
        assert manager.contract["policy"]["reference_scheduler"] == "v2"
        assert manager.contract["policy"]["reference_requests_per_hour"] == int(hourly or "60")
        assert "reference_requests_per_minute" not in manager.contract["policy"]
        assert manager._reference_collector().requests_per_hour == int(hourly or "60")
        return 0

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", run)
    args = ["start", "--campaign-id", "v2-reference", "--foreground", "--reference-scheduler", "v2"]
    assert campaign.main(args + (["--reference-requests-per-hour", hourly] if hourly else [])) == 0


@pytest.mark.parametrize("flags", [
    ["--reference-requests-per-hour", "120"],
    ["--reference-scheduler", "v2", "--reference-requests-per-hour", "0"],
    ["--reference-scheduler", "v2", "--reference-requests-per-hour", "301"],
    ["--reference-scheduler", "v2", "--reference-requests-per-minute", "1"],
])
def test_cli_rejects_incompatible_reference_budgets(isolated_cli, flags):
    with pytest.raises(SystemExit) as rejected:
        campaign.main(["start", "--campaign-id", "v2-invalid", *flags])
    assert rejected.value.code == 2
    assert not campaign.CampaignPathsV1.create("v2-invalid", isolated_cli.root).root.exists()
