"""Close-only CLI recovery exercised with synthetic stores and hard process exits."""
from contextlib import closing
from dataclasses import replace
import json
import os
from pathlib import Path
from queue import Queue
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import psutil
import pytest

from scripts.benchmark_prospective_evidence_capture_v1 import _entry
from m3m3.campaign import candidate_register_v1 as candidate_register
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import offline_replay_v1
from m3m3.campaign import prospective_evidence_capture_v1 as capture
from m3m3.campaign import shadow_decision_runtime_v1 as runtime
from m3m3.campaign.durable_decision_intake_bridge_v1 import DurableDecisionIntakeBridgeV1
from m3m3.dashboard.admission_profiles_v1 import AdmissionProfileStoreV1
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1, ShadowRiskSeedV1,
)
from m3m3.decision.outcome_observation_contract_v1 import WATCH_SOURCE_V1
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.market_watch.admitted_v1 import AdmittedTokenWatchPolicyV1
from m3m3.storage.outcome_observation_v1 import OutcomeObservationReaderV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1, ShadowDecisionLedgerStoreV1
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureCrashInjectionV1
from tests.unit.test_prospective_evidence_capture_v1 import _at, _snapshot
from tests.unit.test_admission_bridge_v1 import TOKENS, journal, market_snapshot, starter
from tests.unit.test_signal_expiry_v1 import TOKEN_A, _campaign_trigger, _record
from tests.integration.test_admitted_token_watch_campaign_v1 import FixturePrices


CAMPAIGN_ID = "c5-close-restart"
CUTOFF = _at(4000)


@pytest.mark.skipif(os.name != "nt", reason="Windows virtualenv process redirector")
@pytest.mark.parametrize("exit_during_lookup", [False, True], ids=["verified", "lookup-race"])
def test_close_checks_the_supervisor_child_of_a_windows_launcher(tmp_path, monkeypatch, exit_during_lookup):
    paths = campaign.create_campaign_v1(
        CAMPAIGN_ID, campaign.CampaignPolicyV1(gmgn_mode="disabled"), repository_root=tmp_path,
    )
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    config = manager._market_config()
    config.paths.shadow_directory.mkdir(parents=True)
    worker_pids = []
    for _ in range(2):
        with subprocess.Popen([sys._base_executable, "-c", "pass"]) as process:
            assert process.wait(timeout=10) == 0
            worker_pids.append(process.pid)
    simulated_supervisor = """
import json
import os
from pathlib import Path
import sys
import time

import psutil
from m3m3.campaign.shadow_v1 import CampaignLock

state_file, lock_file, stop_file = map(Path, sys.argv[1:4])
state = {
    "state": "RUNNING", "supervisor_pid": os.getpid(),
    "process_create_time": psutil.Process().create_time(),
    "config": json.loads(sys.argv[4]), "workers": json.loads(sys.argv[5]),
}
with CampaignLock(lock_file):
    state_file.write_text(json.dumps(state), encoding="utf-8")
    deadline = time.monotonic() + 15
    while not stop_file.exists():
        if time.monotonic() >= deadline:
            raise SystemExit(1)
        time.sleep(0.05)
    state["state"] = "STOPPED"
    state_file.write_text(json.dumps(state), encoding="utf-8")
"""
    workers = {
        name: {"state": "STOPPED", "last_exit_code": 0, "pid": pid}
        for name, pid in zip(("native", "fusion"), worker_pids, strict=True)
    }
    # The launcher uses the real interpreter to give the supervisor exactly one parent.
    base = sys._base_executable
    package_paths = os.pathsep.join(entry for entry in sys.path if entry)
    monkeypatch.setenv("PYTHONPATH", package_paths)
    command = [base, "-c", simulated_supervisor, str(config.paths.state_file),
               str(config.paths.lock_file), str(config.paths.stop_file),
               json.dumps(config.public_payload()), json.dumps(workers)]
    monkeypatch.setattr(manager, "_market_command", lambda: command)
    launcher = [base, "-c", "import subprocess, sys; sys.exit(subprocess.call(sys.argv[1:]))", *command]
    with subprocess.Popen(launcher) as process:
        manager.market_process = process
        manager._market_launch_time = psutil.Process(process.pid).create_time()
        deadline = time.monotonic() + 10
        while not (state := campaign._optional_json(config.paths.state_file)):
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        assert state["supervisor_pid"] != process.pid

        if exit_during_lookup:
            process_init = psutil.Process.__init__

            def exit_before_lookup(self, pid=None):
                if pid == state["supervisor_pid"] and process.poll() is None:
                    config.paths.stop_file.touch()
                    assert process.wait(timeout=10) == 0
                    raise psutil.NoSuchProcess(pid)
                process_init(self, pid)

            monkeypatch.setattr(psutil.Process, "__init__", exit_before_lookup)
            with pytest.raises(TimeoutError, match="CLOSE_MARKET_SUPERVISOR_EXIT_PENDING"):
                manager._request_close([])
            assert not paths.finalization.exists()
            assert campaign._read_json(config.paths.state_file)["state"] == "STOPPED"
            assert not config.paths.lock_file.exists()
            return

        manager._stop_market()

        assert manager._verified_market_stop() == {
            "pid": state["supervisor_pid"],
            "process_create_time": state["process_create_time"],
        }


def _stop_supervisor_during_native_request(
    manager, root, *, crash_at_stop=False, hold_exit=False, stop_before_crash=False, before_stop=None,
):
    # Keep the real supervisor, native worker, Windows venv and stop protocol.
    # Replace the HTTP transport and optionally pause the supervisor at lock release.
    fixture = root / "offline-transport"
    fixture.mkdir()
    marker = fixture / "fetch-entered"
    (fixture / "sitecustomize.py").write_text(
        "from io import BytesIO\n"
        "from pathlib import Path\n"
        "import time\n"
        "from m3m3.ingestion.gecko.client import GeckoClient\n"
        "def blocked_read(request, *, timeout):\n"
        f"    Path({str(marker)!r}).touch()\n"
        "    time.sleep(30)\n"
        "    return BytesIO(b'{\"data\": []}')\n"
        "original_init = GeckoClient.__init__\n"
        "def init(self, **kwargs):\n"
        "    original_init(self, **(kwargs | {'opener': blocked_read}))\n"
        "GeckoClient.__init__ = init\n"
        + (
            "unlink = Path.unlink\n"
            "def hold_supervisor_exit(self, *args, **kwargs):\n"
            f"    if self == Path({str(manager._market_config().paths.lock_file)!r}):\n"
            f"        Path({str(root / 'exit-held')!r}).touch()\n"
            "        deadline = time.monotonic() + 40\n"
            f"        while not Path({str(root / 'release-exit')!r}).exists() and time.monotonic() < deadline:\n"
            "            time.sleep(0.05)\n"
            "    return unlink(self, *args, **kwargs)\n"
            "Path.unlink = hold_supervisor_exit\n"
        ) * hold_exit,
        encoding="utf-8",
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PYTHONPATH", os.pathsep.join([str(fixture), *filter(None, sys.path)]))
        manager._start_market()
        try:
            deadline = time.monotonic() + 15
            while not marker.exists():
                assert manager.market_process.poll() is None and time.monotonic() < deadline
                time.sleep(0.05)
            if before_stop is not None:
                before_stop()
            if crash_at_stop:
                manager._request_close([])
                if stop_before_crash:
                    config = manager._market_config()
                    campaign.request_stop(config)
                    _wait_until(lambda: (root / "exit-held").exists(), timeout=35)
                    assert campaign._read_json(config.paths.state_file)["state"] == "STOPPED"
                    assert config.paths.lock_file.exists()
                os._exit(77)
        finally:
            manager._stop_market()
    manager._verified_market_stop()


def _record_simulated_market_stop(manager):
    config = manager._market_config()
    with subprocess.Popen([sys.executable, "-c", "import time; time.sleep(0.3)"]) as child:
        manager.market_process = child
        manager._market_launch_time = psutil.Process(child.pid).create_time()
        child.wait(timeout=10)
    other_pids = []
    for _ in range(2):
        with subprocess.Popen([sys.executable, "-c", "pass"]) as child:
            other_pids.append(child.pid)
            child.wait(timeout=10)
    campaign._atomic_json(config.paths.state_file, {
        "state": "STOPPED", "supervisor_pid": manager.market_process.pid,
        "process_create_time": manager._market_launch_time, "config": config.public_payload(),
        "workers": {name: {"state": "STOPPED", "pid": pid, "last_exit_code": 0}
                    for name, pid in zip(("native", "fusion"), other_pids, strict=True)},
    })


def _prepare_interrupted_close(root: Path, seam: str) -> None:
    """Run the offline finalizer to the selected crash point."""
    native_stop = seam in {"NATIVE_STOP", "NATIVE_STOP_SAMPLE", "NATIVE_STOP_CURVE"}
    with_sample = seam == "NATIVE_STOP_SAMPLE"
    with_curve = seam == "NATIVE_STOP_CURVE"
    with_watch = seam in {"WATCH_SEAL", "WATCH_DRAIN"}
    with_terminals = seam == "ADMISSION_TERMINALS_SEAL"
    with_admission = seam in {"ADMISSION_SEAL", "LIVE_RESTART"} or with_terminals or native_stop
    clock = [CUTOFF]
    provider = FixturePrices(lambda: clock[0]) if with_watch else None
    if with_watch or with_admission:
        def no_network(*args, **kwargs):
            raise AssertionError("live network access in fixture close test")

        socket.socket.connect = no_network
    admission_digests = dict.fromkeys(campaign.CHAINS, starter(root)["digest"]) if with_admission else None
    if with_curve:
        profile_path = Path(__file__).parents[1] / "fixtures/solana_broad_pilot_profile_v1.json"
        profile = json.loads(profile_path.read_text(encoding="utf-8"))
        saved = AdmissionProfileStoreV1(root).update({
            "operation": "new", "name": profile["name"], "chains": profile["chains"], "sample": profile["sample"],
        })
        admission_digests["solana"] = saved["saved"]["digest"]
    paths = campaign.create_campaign_v1(
        CAMPAIGN_ID, campaign.CampaignPolicyV1(
            gmgn_mode="disabled", max_observations_per_cycle=1, max_scheduled_pending=8 if with_watch else 4,
            in_campaign_dataset_builds=False,
            signal_validity_seconds=5 if with_terminals else None,
            max_runtime_queued_triggers=2 if with_terminals else None,
            admitted_token_watch=AdmittedTokenWatchPolicyV1(60, 5, 10, 2, 5, 60) if with_watch else None,
            candidate_register=native_stop, reference_requests_per_minute=1 if native_stop else None,
            discard_sample_requests_per_hour=0 if with_sample else None,
            curve_supply_valuation=with_curve,
        ), repository_root=root, created_at_utc=_at(0),
        admission_digests=admission_digests,
        admission_material_change_bps=2000 if seam == "ADMISSION_SEAL" else None,
    )
    manager = campaign.ProspectiveCalibrationCampaignV1(paths, watch_provider=provider)
    capture._repo_root = runtime._repo_root = lambda: root
    campaign.utc_now = lambda: clock[0]
    guard = campaign.ProspectiveCampaignWriterGuardV1(paths.writer_lock)
    guard.acquire()
    campaign._atomic_json(paths.manager_pid, {
        "schema_version": campaign.SCHEMA_VERSION, "campaign_id": CAMPAIGN_ID, "pid": os.getpid(),
        "process_create_time": psutil.Process().create_time(), "started_at_utc": _at(1),
    })
    feature = paths.feature_root / "feature-evidence.sqlite3"
    source = paths.feature_root / "source-history.sqlite3"
    paths.market_root.mkdir(parents=True)
    manager.evidence_store = campaign.FeatureEvidenceStoreV1(feature)
    campaign._atomic_json(paths.feature_root / "report.json", manager.evidence_store.summary())
    if with_watch:
        manager._open_admitted_watch()
    else:
        manager.evidence_store.close()
        manager.evidence_store = None
    with closing(campaign.SignalSourceHistoryStoreV1(source)):
        pass
    with closing(campaign.DeveloperMemoryStoreV1(paths.developer_memory_db, created_at_utc=_at(0))):
        pass
    register = paths.root / candidate_register.REGISTER_FILENAME
    if with_curve:
        observation = SimpleNamespace(identity="curve-mint-supply", observed_at_utc=_at(-1))
        candidate_register.record_mint_supplies(register, [(TOKENS["solana"], observation, "18000000000", 6, 42)], _at(0))
    for chain in campaign.CHAINS:
        token = TOKEN_A if chain == "solana" else "0x" + "a" * 40
        curve = with_curve and chain == "solana"
        for seconds in ((0, 1800, 3600) if with_watch else (0, *campaign.HORIZONS)):
            if with_admission:
                market_snapshot(paths.market_db, chain, seconds, liquidity=20_000 if seconds == 0 else 1,
                                **({"venue": "pump-fun", "market_fields": True, "fdv": None} if curve else {}))
            else:
                _snapshot(paths.market_db, token=token, seconds=seconds, price=10, chain=chain)
        admission = manager.admission_profiles.get(chain)
        threshold = None if admission is None else admission.material_change_bps
        bridge = DurableDecisionIntakeBridgeV1(
            root=paths.intake_root(chain), allow_test_root=True, code_head=manager.contract["code_head"],
            sources=DurableDecisionIntakeSourcePathsV1(fused_snapshots=paths.market_db, source_history=source),
            chain=chain, network="mainnet", policy=DurableDecisionIntakePolicyV1(
                trigger_every_snapshot=threshold is None, market_material_change_bps=threshold or 100.0,
            ),
            risk_seed=ShadowRiskSeedV1(),
            admission=admission,
            supply_register=register if curve else None,
        )
        manager.bridges[chain] = bridge
        if with_admission:
            bridge.process_cycle(evaluated_at_utc=_at(0))
            continue
        for index in (1, 2):
            trigger = _campaign_trigger(chain, index, _at(0))
            if seam == "FAILED_RISK" and chain == "solana":
                if index == 1:
                    bridge.state.record_source(
                        source_name="synthetic", source_row_id=trigger.trigger_id, source_digest=trigger.source_digest,
                        source_event_at_utc=trigger.evaluated_at_utc, available_at_utc=trigger.evaluated_at_utc,
                        metadata={}, triggers=(trigger,), risk_records=(),
                    )
            else:
                _record(bridge.state, trigger)
    manager._reopen_main_thread_runtimes_after_parallel_drain()
    for chain in campaign.CHAINS:
        manager._open_capture_worker(chain, periodic=False, timeout_seconds=15)
    if with_admission:
        for decision_runtime in manager.runtimes.values():
            decision_runtime.process_cycle(now_utc=_at(0))
        rolling = manager._rolling_replay()
        assert all(record["admission"]["sequence"] == 1 and record["verified_sequence"] == 2
                   for record in rolling["chains"].values())
        if with_terminals:
            for chain in campaign.CHAINS:
                for seconds in (10, 11):
                    market_snapshot(paths.market_db, chain, seconds)
        for bridge in manager.bridges.values():
            bridge.process_cycle(evaluated_at_utc=CUTOFF)
    if with_watch:
        clock[0] = _at(0)
        for chain in campaign.CHAINS:
            manager.bridges[chain].freeze_existing_publication_frontier(evaluated_at_utc=clock[0])
            manager.runtimes[chain].process_cycle(now_utc=clock[0])
            worker = manager.capture_workers[chain]
            worker.hold(timeout_seconds=10)
            worker.sync(boundary_utc=clock[0], timeout_seconds=10)
        for seconds in (300, 308):
            clock[0] = _at(seconds)
            manager._write_admitted_watch_report()
        assert len(provider.calls) == 2
        clock[0] = CUTOFF

    if seam == "CLOSE_BUDGET":
        _exercise_close_budget(manager, root, clock)
        return
    if native_stop:
        if with_sample:
            candidate_register.enable_discard_sample(paths.root / candidate_register.REGISTER_FILENAME, CAMPAIGN_ID)
        reference = manager._reference_collector()
        reference.clock = lambda: clock[0]
        reference.fetch = lambda pools: ({}, "TIMEOUT", None)
        manager.reference_outcomes = reference
        reference.start()
        try:
            _stop_supervisor_during_native_request(manager, root)
            assert reference.worker.is_alive()
        except BaseException:
            reference.stop(CUTOFF, 5, finalize=False)
            raise
    elif seam not in {"LIVE_SUPERVISOR", "LIVE_HELD_SUPERVISOR", "SUPERVISOR_EXIT"}:
        _record_simulated_market_stop(manager)
    if seam == "FAILED_RISK":
        bridge = manager.bridges["solana"]
        bridge.freeze_existing_publication_frontier(evaluated_at_utc=CUTOFF)
        decision_runtime = manager.runtimes["solana"]
        for seconds in (1, 7, 18, 34):
            decision_runtime.process_cycle(now_utc=_at(seconds))
        (item,) = decision_runtime.state.all_items()
        assert item.state.value == "FAILED"
        assert item.attempt_count == manager._runtime_config(
            "solana", manager.history_readers["solana"],
        ).runtime_policy.max_retries + 1
        assert item.last_error_code.value == "MISSING_SOURCE"
        assert decision_runtime.ledger.entries_total == 0
    if seam == "LIVE_RESTART":
        clock[0] = _at(0)
    manager._checkpoint()
    if seam == "LIVE_RESTART":
        os._exit(77)
    if seam in {"LIVE_SUPERVISOR", "LIVE_HELD_SUPERVISOR", "SUPERVISOR_EXIT"}:
        _stop_supervisor_during_native_request(
            manager, root, crash_at_stop=True, hold_exit=seam != "LIVE_SUPERVISOR",
            stop_before_crash=seam == "SUPERVISOR_EXIT",
        )
    if seam == "ROLLING_REPLAY":
        for bridge in manager.bridges.values():
            bridge.freeze_existing_publication_frontier(evaluated_at_utc=CUTOFF)
        for decision_runtime in manager.runtimes.values():
            decision_runtime.process_cycle(now_utc=CUTOFF)
        assert all(record["verified_sequence"] == 2
                   for record in manager._rolling_replay()["chains"].values())
    manager._request_close([])
    if seam == "STOP_REQUESTED":
        os._exit(77)
    campaign._transition(paths, "STOPPING", manager_pid=os.getpid())
    manager._seal_on_drain = True
    if native_stop:
        manager._publish_close(manager._run_finalization([]), [])
        manager._record_manager_exit(exit_code=0)
        guard.release()
        return

    write = campaign._atomic_json
    phase = campaign._finalization_transition

    def write_and_exit(path, payload):
        if seam == "BEFORE_SEAL" and path == paths.stop_seal:
            os._exit(77)
        write(path, payload)
        if (((seam in ("SEAL", "WATCH_SEAL") or with_admission) and path == paths.stop_seal)
                or (seam == "CHECKPOINT_ARCHIVE" and path.parent == paths.checkpoint_dir)):
            os._exit(77)

    def phase_and_exit(paths, name, **kwargs):
        result = phase(paths, name, **kwargs)
        if (name == seam or (seam == "ROLLING_REPLAY" and name == "REPLAY_COMPLETE")
                or (seam in {"DRAIN_CUTOFF", "FAILED_RISK", "WATCH_DRAIN"}
                    and name == "DRAIN_STARTED" and kwargs.get("stop_anchor", {}).get("cutoff_utc"))):
            os._exit(77)
        return result

    cycle = runtime.ShadowDecisionRuntimeV1.process_cycle
    capture_cycle = capture.ProspectiveEvidenceCaptureV1.cycle

    def runtime_cycle(self, **kwargs):
        if seam in ("AFTER_LEDGER_PREPARE", "AFTER_LEDGER_APPEND") and self.run_id == CAMPAIGN_ID:
            kwargs["crash_point"] = seam
        try:
            return cycle(self, **kwargs)
        except runtime.ShadowDecisionRuntimeCrashV1:
            os._exit(77)

    def cycle_capture(self, **kwargs):
        if seam == "BEFORE_CAPTURE_STATE_COMMIT" and self.run_id == CAMPAIGN_ID:
            kwargs["_failpoint"] = seam
        try:
            return capture_cycle(self, **kwargs)
        except ProspectiveCaptureCrashInjectionV1:
            os._exit(77)

    campaign._atomic_json = write_and_exit
    campaign._finalization_transition = phase_and_exit
    runtime.ShadowDecisionRuntimeV1.process_cycle = runtime_cycle
    capture.ProspectiveEvidenceCaptureV1.cycle = cycle_capture
    if seam == "CYCLE_LIMIT":
        drain = manager._drain_pipeline
        manager._drain_pipeline = lambda **kwargs: drain(max_cycles=1, **kwargs)
        try:
            manager._run_finalization([])
        except RuntimeError as error:
            assert str(error) == "FINAL_DRAIN_CYCLE_LIMIT"
            manager._record_finalization_failure(error)
            manager._record_manager_exit(exit_code=1)
            guard.release()
            sys.exit(77)
    manager._publish_close(manager._run_finalization([]), [])
    raise AssertionError("expected a hard exit at " + seam)


@pytest.mark.parametrize("seam", ["NATIVE_STOP", "NATIVE_STOP_SAMPLE", "NATIVE_STOP_CURVE"],
                         ids=["reference-only", "discard-sample", "curve-supply"])
def test_native_worker_stops_in_flight_and_campaign_seals_and_replays(tmp_path, seam):
    result = subprocess.run(
        [sys.executable, "-m", "tests.integration.test_close_resume_v1", str(tmp_path), seam],
        capture_output=True, text=True, timeout=90,
    )
    assert result.returncode == 0, result.stderr
    paths = campaign.CampaignPathsV1.create(CAMPAIGN_ID, tmp_path)
    supervisor = campaign._read_json(paths.market_root / "shadow_supervisor.json")
    assert supervisor["state"] == "STOPPED"
    assert supervisor["workers"]["native"]["last_exit_code"] == 0
    assert paths.stop_seal.is_file()
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    finalization = campaign._read_json(paths.finalization)
    assert finalization["close_attempt"] == 1 and finalization["finalization_status"] == "COMPLETE"
    reports = paths.root / "reports"
    reference = campaign._read_json(reports / "outcome-reference.json")
    assert reference["worker_running"] is False and reference["worker_error"] is None
    final = campaign._read_json(reports / "final-report.json")
    assert final["candidate_register"]["status"] == "COMPLETE"
    cleanup = campaign._read_json(reports / "final-cleanup.json")
    assert cleanup["residual_sidecars"] == []
    assert not any(row.get("error") for row in cleanup["databases"].values())
    for name in (candidate_register.REGISTER_FILENAME, "outcome-reference.sqlite3", "process/gecko-budget.sqlite3"):
        db = paths.root / name
        assert db.is_file()
        assert not any(db.with_name(db.name + suffix).exists() for suffix in ("-wal", "-shm"))
        row = cleanup["databases"].get(str(db.resolve()))
        if seam != "NATIVE_STOP":
            assert row["quick_check"] == row["integrity_check"] == "ok"
        else:
            assert row is None
    if seam == "NATIVE_STOP_SAMPLE":
        assert final["discard_sample"]["status"] == "COMPLETE"
    else:
        assert "discard_sample" not in final
    if seam == "NATIVE_STOP_CURVE":
        rows = journal(paths.intake_root("solana") / "bridge-state.sqlite3")
        fdv = rows[0]["verdict"]["market_facts"]["fdv_usd"]
        assert (fdv["basis"], fdv["value"], fdv["supply"]["slot"]) == ("curve_price_x_outstanding_supply", 18_000, 42)
    offline = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "offline")
    assert offline["status"] == "MATCH" and offline["sources_unchanged"] is True, offline["chains"]


def _short_close_budget(manager, seconds):
    # Shorten the operational wait while keeping the validated contract intact.
    manager.policy = replace(manager.policy)
    object.__setattr__(manager.policy, "finalization_timeout_seconds", seconds)


def _exercise_close_budget(manager, root, clock):
    _short_close_budget(manager, 20.0)
    campaign.CLOCK_WAIT_POLL_SECONDS = 0.05
    manager._last_pipeline_boundary = campaign.parse_utc(CUTOFF)
    timings = {}

    def request():
        timings["start"] = time.monotonic()
        manager._request_close([])
        campaign._transition(manager.paths, "STOPPING", manager_pid=os.getpid())

    def release_supervisor():
        _wait_until(lambda: (root / "exit-held").exists(), timeout=25)
        time.sleep(1.4)
        (root / "release-exit").touch()

    threading.Thread(target=release_supervisor, daemon=True).start()
    _stop_supervisor_during_native_request(manager, root, hold_exit=True, before_stop=request)
    timings["supervisor"] = time.monotonic() - timings["start"]
    clock[0] = _at(3990)
    timer = threading.Timer(0.65, lambda: clock.__setitem__(0, CUTOFF))
    timer.start()
    drain = manager._drain_pipeline
    cycle = runtime.ShadowDecisionRuntimeV1.process_cycle

    def stall(self, **kwargs):
        if self.run_id == CAMPAIGN_ID:
            time.sleep(25)
        return cycle(self, **kwargs)

    def timed_drain(**kwargs):
        timings["clock"] = time.monotonic() - timings["start"] - timings["supervisor"]
        return drain(**kwargs)

    runtime.ShadowDecisionRuntimeV1.process_cycle = stall
    manager._drain_pipeline = timed_drain
    try:
        manager._run_finalization([])
    except TimeoutError as error:
        timings["reason"] = str(error)
        timings["elapsed"] = time.monotonic() - timings["start"]
        print(json.dumps(timings), flush=True)
    else:
        raise AssertionError("drain should reach the shared close deadline")


def test_supervisor_clock_and_drain_share_the_close_budget(tmp_path):
    result = _exercise_retry(tmp_path, "CLOSE_BUDGET")
    assert result.returncode == 0, result.stderr
    timings = json.loads(result.stdout.splitlines()[-1])
    assert timings["reason"] == "FINAL_DRAIN_TIMEOUT"
    assert timings["supervisor"] >= 1.4 and timings["clock"] >= 0.6
    assert timings["elapsed"] <= 20.5, timings


def _crash(root, seam):
    expired = subprocess.run(
        [sys.executable, "-m", "tests.integration.test_close_resume_v1", str(root), seam],
        text=True, capture_output=True, timeout=60,
    )
    assert expired.returncode == 77, expired.stderr
    return campaign.CampaignPathsV1.create(CAMPAIGN_ID, root)


def _retry(root):
    return subprocess.run(
        [sys.executable, "-m", campaign.__name__, "resume-close", "--campaign-id", CAMPAIGN_ID,
         "--repository-root", str(root)],
        text=True, capture_output=True, timeout=90,
    )


def _exercise_retry(root, seam, argument=None):
    command = [sys.executable, "-m", "tests.integration.test_close_resume_v1", str(root), seam]
    if argument is not None:
        command.append(str(argument))
    return subprocess.run(command, text=True, capture_output=True, timeout=90)


def _start_probe(root, seam, *args):
    return subprocess.Popen(
        [sys.executable, "-m", "tests.integration.test_close_resume_v1", str(root), seam, *map(str, args)],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )


def _wait_until(predicate, *, timeout=12):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out waiting for the process handoff"
        time.sleep(0.05)


def _assert_offline_match(paths, tmp_path):
    lifecycle = campaign._read_json(paths.lifecycle)
    assert (lifecycle["state"], lifecycle["replay_status"]) == ("CLOSED", "MATCH")
    offline = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "offline")
    assert offline["status"] == "MATCH" and offline["sources_unchanged"] is True, offline["chains"]


def _receipt(paths, number):
    return campaign._read_json(paths.root / f"reports/close-attempts/{number:04d}/retry.json")


@pytest.mark.parametrize("hold_past_bound", [False, True], ids=["release", "timeout"])
def test_resume_close_waits_for_stopped_supervisor_exit(tmp_path, hold_past_bound):
    try:
        paths = _crash(tmp_path, "SUPERVISOR_EXIT")
        config = campaign.ProspectiveCalibrationCampaignV1(paths)._market_config()
        before = paths.lifecycle.read_bytes()
        retries = paths.root / "reports/close-attempts"
        with _start_probe(tmp_path, "SUPERVISOR_EXIT_TIMEOUT" if hold_past_bound else "RETRY") as recovering:
            try:
                if hold_past_bound:
                    _, error = recovering.communicate(timeout=12)
                    assert recovering.returncode == 1 and "CLOSE_MARKET_SUPERVISOR_EXIT_PENDING" in error, error
                    attempt = _receipt(paths, 1)
                    assert attempt["charged"] is False and attempt["status"] == "STARTUP_FAILED"
                    assert paths.lifecycle.read_bytes() == before and config.paths.lock_file.exists()
                else:
                    _wait_until(lambda: (retries / "0001/retry.json").exists())
                    time.sleep(0.75)
                    assert recovering.poll() is None and config.paths.lock_file.exists()
                    attempt = _receipt(paths, 1)
                    assert attempt["charged"] is False and attempt["status"] == "STARTING"
                    assert paths.lifecycle.read_bytes() == before
                    (tmp_path / "release-exit").touch()
                    _, error = recovering.communicate(timeout=40)
                    assert recovering.returncode == 0, error
            finally:
                if recovering.poll() is None:
                    recovering.kill()
        if hold_past_bound:
            (tmp_path / "release-exit").touch()
            _wait_until(lambda: not config.paths.lock_file.exists())
            result = _retry(tmp_path)
            assert result.returncode == 0, result.stderr
            assert _receipt(paths, 2)["reason"] == "CLOSED_MATCH"
        _assert_offline_match(paths, tmp_path)
    finally:
        (tmp_path / "release-exit").touch()


@pytest.mark.parametrize("race", ["lookup", "access-denied", "children", "stale-state", "held-lock", "wrong-identity"])
def test_supervisor_exit_during_recovery_rechecks_durable_stop(tmp_path, race):
    paths = _crash(tmp_path, "LIVE_SUPERVISOR")
    config = campaign.ProspectiveCalibrationCampaignV1(paths)._market_config()
    running = campaign._read_json(config.paths.state_file)
    assert running["state"] == "RUNNING"
    pid = running["supervisor_pid"]
    before = paths.lifecycle.read_bytes(), paths.finalization.read_bytes()
    with _start_probe(tmp_path, "SUPERVISOR_LOOKUP_RACE", race) as recovering:
        try:
            _wait_until(lambda: (tmp_path / "lookup-paused").exists())
            assert campaign.request_stop(config)["requested"]
            _wait_until(lambda: not config.paths.lock_file.exists(), timeout=35)
            try:
                supervisor = psutil.Process(pid)
            except psutil.NoSuchProcess:
                pass
            else:
                _wait_until(lambda: not campaign._same_process_running(supervisor))
                del supervisor
            stopped = campaign._read_json(config.paths.state_file)
            assert (stopped["state"], stopped["supervisor_pid"], stopped["process_create_time"]) == (
                "STOPPED", pid, running["process_create_time"],
            )
            if race == "stale-state":
                campaign._atomic_json(config.paths.state_file, {**stopped, "state": "RUNNING"})
            elif race == "held-lock":
                campaign._atomic_json(config.paths.lock_file, {"pid": pid})
            elif race == "wrong-identity":
                campaign._atomic_json(config.paths.state_file, {**stopped, "process_create_time": 1.0})
            (tmp_path / "resume-lookup").touch()
            _, error = recovering.communicate(timeout=40)
        finally:
            if recovering.poll() is None:
                recovering.kill()

    if race in {"stale-state", "held-lock", "wrong-identity"}:
        assert recovering.returncode == 1 and "CLOSE_MARKET_SUPERVISOR_EXIT_PENDING" in error, error
        attempt = _receipt(paths, 1)
        assert (attempt["status"], attempt["charged"]) == ("STARTUP_FAILED", False)
        assert (paths.lifecycle.read_bytes(), paths.finalization.read_bytes()) == before
        campaign._atomic_json(config.paths.state_file, stopped)
        config.paths.lock_file.unlink(missing_ok=True)
        result = _retry(tmp_path)
        assert result.returncode == 0, result.stderr
    else:
        assert recovering.returncode == 0, error
    _assert_offline_match(paths, tmp_path)


def test_live_supervisor_wait_expires_uncharged(tmp_path):
    try:
        paths = _crash(tmp_path, "LIVE_HELD_SUPERVISOR")
        config = campaign.ProspectiveCalibrationCampaignV1(paths)._market_config()
        before = paths.lifecycle.read_bytes(), paths.finalization.read_bytes()
        with _start_probe(tmp_path, "LIVE_SUPERVISOR_BUDGET") as recovering:
            try:
                _, error = recovering.communicate(timeout=8)
                assert recovering.returncode == 1 and "MARKET_SUPERVISOR_STOP_TIMEOUT" in error, error
            finally:
                if recovering.poll() is None:
                    recovering.kill()
        assert config.paths.lock_file.exists()
        attempt = _receipt(paths, 1)
        assert (attempt["status"], attempt["charged"]) == ("STARTUP_FAILED", False)
        assert (paths.lifecycle.read_bytes(), paths.finalization.read_bytes()) == before
    finally:
        (tmp_path / "release-exit").touch()
    _wait_until(lambda: not config.paths.lock_file.exists(), timeout=35)
    result = _retry(tmp_path)
    assert result.returncode == 0, result.stderr
    _assert_offline_match(paths, tmp_path)


@pytest.mark.parametrize("legacy_orphan", [False, True], ids=["first-copy", "legacy-orphan"])
def test_archive_copy_interruption_is_recorded_uncharged(tmp_path, legacy_orphan):
    paths = _crash(tmp_path, "STOP_REQUESTED")
    result = _exercise_retry(tmp_path, "AFTER_FIRST_ARCHIVE_COPY", int(legacy_orphan))
    assert result.returncode == 77, result.stderr
    history = paths.root / "reports/close-attempts"
    staged, = history.glob(".original-*")
    assert (staged / paths.lifecycle.name).is_file()
    if not legacy_orphan:
        receipt = campaign._read_json(staged / "retry.json")
        assert (receipt["status"], receipt["charged"]) == ("STARTING", False)

    result = _retry(tmp_path)
    assert result.returncode == 0, result.stderr
    assert not list(history.glob(".original-*"))
    first = _receipt(paths, 1)
    assert (first["status"], first["charged"]) == ("INTERRUPTED", False)
    assert first["reason"] == (
        "CLOSE_STAGED_RECEIPT_MISSING" if legacy_orphan else "CLOSE_MANAGER_EXITED_BEFORE_ARCHIVE"
    )
    assert _receipt(paths, 2)["reason"] == "CLOSED_MATCH"
    _assert_offline_match(paths, tmp_path)


def test_resume_close_finalizes_staged_starting_receipt(tmp_path):
    paths = _crash(tmp_path, "STOP_REQUESTED")
    interrupted = _exercise_retry(tmp_path, "BEFORE_RETRY_ARCHIVE")
    assert interrupted.returncode == 77, interrupted.stderr
    history = paths.root / "reports/close-attempts"
    staged, = history.glob(".original-*/retry.json")
    assert campaign._read_json(staged)["status"] == "STARTING"

    result = _retry(tmp_path)

    assert result.returncode == 0, result.stderr
    assert not staged.exists()
    first = _receipt(paths, 1)
    assert (first["status"], first["reason"], first["charged"]) == (
        "INTERRUPTED", "CLOSE_MANAGER_EXITED_BEFORE_ARCHIVE", False,
    )
    assert _receipt(paths, 2)["reason"] == "CLOSED_MATCH"


def test_sealed_sqlite_busy_preflight_leaves_uncharged_receipt(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    lifecycle = paths.lifecycle.read_bytes()
    with closing(sqlite3.connect(paths.market_db)) as db:
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("BEGIN EXCLUSIVE")
        refused = _retry(tmp_path)
        assert refused.returncode == 1 and "database is locked" in refused.stderr, refused.stderr
    attempt = _receipt(paths, 1)
    assert (attempt["status"], attempt["charged"]) == ("PREFLIGHT_FAILED", False)
    assert "database is locked" in attempt["reason"] and paths.lifecycle.read_bytes() == lifecycle
    result = _retry(tmp_path)
    assert result.returncode == 0, result.stderr
    assert _receipt(paths, 2)["reason"] == "CLOSED_MATCH"


def test_resume_close_names_missing_v1_completion_proof(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    seal = campaign._read_json(paths.stop_seal)
    finalization = campaign._read_json(paths.finalization)
    seal["schema_version"] = campaign.CLOSE_INTENT_PROTOCOL
    del seal["drain_proof"], seal["seal_digest"]
    seal["seal_digest"] = canonical_digest(seal)
    finalization["stop_seal_digest"] = seal["seal_digest"]
    finalization.pop("stop_anchor")
    campaign._atomic_json(paths.stop_seal, seal)
    campaign._atomic_json(paths.finalization, finalization)

    refused = _retry(tmp_path)

    assert refused.returncode == 1 and "CLOSE_STOP_SEAL_V1_NO_COMPLETION_PROOF" in refused.stderr, refused.stderr
    assert campaign._read_json(paths.stop_seal) == seal
    assert campaign._read_json(paths.lifecycle)["state"] == "STOPPING"
    assert not (paths.root / "reports/close-attempts").exists()


@pytest.mark.parametrize("legacy", [False, True], ids=["marker", "legacy-marker"])
def test_resume_close_ignores_stale_marker_for_reused_live_pid(tmp_path, legacy):
    paths = _crash(tmp_path, "STOP_REQUESTED")
    guard = campaign.ProspectiveCampaignWriterGuardV1(paths.writer_lock)
    with subprocess.Popen([sys._base_executable, "-c", "import time; time.sleep(60)"]) as live:
        try:
            created = psutil.Process(live.pid).create_time()
            manager = campaign._read_json(paths.manager_pid)
            marker = campaign._read_json(guard.lock_path)
            marker.update(pid=live.pid, created_at_epoch=created + 1)
            marker.pop("process_create_time", None)
            if not legacy:
                marker["process_create_time"] = created
            campaign._atomic_json(guard.lock_path, marker)
            campaign._atomic_json(paths.manager_pid, {
                **manager, "pid": live.pid, "process_create_time": created,
            })
            campaign._transition(paths, "DEGRADED", manager_pid=live.pid)

            refused = _retry(tmp_path)
            assert refused.returncode == 1 and "CAMPAIGN_ALREADY_RUNNING" in refused.stderr, refused.stderr
            reused = created - 60
            marker["created_at_epoch"] = reused + 1
            if not legacy:
                marker["process_create_time"] = reused
            campaign._atomic_json(guard.lock_path, marker)
            campaign._atomic_json(paths.manager_pid, {
                **manager, "pid": live.pid, "process_create_time": reused,
            })

            result = _retry(tmp_path)

            assert result.returncode == 0, result.stderr
            assert live.poll() is None
            _assert_offline_match(paths, tmp_path)
        finally:
            live.terminate()


@pytest.mark.parametrize("seam", [
    "STOP_REQUESTED", "LIVE_SUPERVISOR", "DRAIN_STARTED", "DRAIN_CUTOFF", "BEFORE_SEAL",
])
def test_resume_close_recovers_an_unsealed_stop(tmp_path, seam):
    paths = _crash(tmp_path, seam)
    assert not paths.stop_seal.exists()
    original = campaign._read_json(paths.finalization).get("stop_anchor", {}).get("cutoff_utc")
    result = _retry(tmp_path)
    assert result.returncode == 0, result.stderr
    seal = campaign._read_json(paths.stop_seal)
    if seam in {"DRAIN_CUTOFF", "BEFORE_SEAL"}:
        assert original == CUTOFF == seal["cutoff_utc"]
    else:
        assert original is None and CUTOFF < seal["cutoff_utc"]
    assert all(value == 0 for value in seal["drain_proof"]["blocking_by_component"].values())
    status = campaign._read_json(paths.lifecycle)
    assert (status["state"], status["replay_status"]) == ("CLOSED", "MATCH")


@pytest.mark.parametrize("seam", ["AFTER_RETRY_ARCHIVE", "DURING_RETRY_HANDOFF"])
def test_resume_close_recovers_interrupted_retry(tmp_path, seam):
    paths = _crash(tmp_path, "SEAL")
    assert _exercise_retry(tmp_path, seam).returncode == 77
    first = _receipt(paths, 1)
    result = _retry(tmp_path)
    assert result.returncode == 0, result.stderr
    assert first["charged"] is (seam == "DURING_RETRY_HANDOFF")
    assert _receipt(paths, 1)["reason"] == "CLOSE_MANAGER_EXITED"
    assert _receipt(paths, 2)["reason"] == "CLOSED_MATCH"
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"


def test_capture_startup_sqlite_busy_does_not_charge_retry(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    with closing(sqlite3.connect(paths.prospective_root("solana") / "capture-state.sqlite3")) as lock:
        lock.execute("BEGIN IMMEDIATE")
        result = _exercise_retry(tmp_path, "LOCKED_CAPTURE_START")
        assert result.returncode == 1 and "database is locked" in result.stderr, result.stderr
    result = _retry(tmp_path)
    assert result.returncode == 0, result.stderr
    attempt = _receipt(paths, 1)
    assert attempt["status"] == "STARTUP_FAILED" and not attempt["charged"]
    assert "database is locked" in attempt["reason"]
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"


def test_capture_startup_timeout_is_uncharged_and_recorded(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    result = _exercise_retry(tmp_path, "CAPTURE_START_TIMEOUT")
    assert result.returncode == 1 and "CAPTURE_WORKER_TIMEOUT" in result.stderr, result.stderr
    attempt = _receipt(paths, 1)
    assert attempt["status"] == "STARTUP_FAILED" and not attempt["charged"]
    assert "CAPTURE_WORKER_TIMEOUT" in attempt["reason"]
    assert _retry(tmp_path).returncode == 0


def test_close_retry_budget_exhausted_after_three_committed_attempts(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    for number in range(1, 4):
        assert _exercise_retry(tmp_path, "DURING_RETRY_HANDOFF").returncode == 77
        assert _receipt(paths, number)["charged"] is True
    for _ in range(2):
        refused = _retry(tmp_path)
        assert refused.returncode == 1 and "CLOSE_RETRY_ATTEMPTS_EXHAUSTED" in refused.stderr
    status = campaign._read_json(paths.lifecycle)
    assert (status["state"], status["error"]) == ("FAILED", "CLOSE_RETRY_ATTEMPTS_EXHAUSTED")
    assert all(_receipt(paths, number)["status"] == "INTERRUPTED" for number in range(1, 4))


def test_unsealed_close_requires_dead_manager_identity(tmp_path):
    paths = _crash(tmp_path, "STOP_REQUESTED")
    with subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"]) as live:
        try:
            command = campaign._read_json(paths.manager_pid)
            campaign._atomic_json(paths.manager_pid, {
                **command, "pid": live.pid, "process_create_time": psutil.Process(live.pid).create_time(),
            })
            campaign._transition(paths, "DEGRADED", manager_pid=live.pid)
            result = _retry(tmp_path)
            assert result.returncode == 1 and "CLOSE_PROCESS_STILL_RUNNING" in result.stderr
            assert not paths.stop_seal.exists()
        finally:
            live.terminate()


def test_unsealed_close_with_damaged_sqlite_records_terminal_failure(tmp_path):
    paths = _crash(tmp_path, "STOP_REQUESTED")
    (paths.prospective_root("solana") / "capture-state.sqlite3").write_bytes(b"damaged SQLite")
    result = _retry(tmp_path)
    assert result.returncode == 1 and "CLOSE_SQLITE_HEADER_INVALID" in result.stderr
    status = campaign._read_json(paths.lifecycle)
    assert (status["state"], status["error"]) == ("FAILED", "CLOSE_SQLITE_HEADER_INVALID:capture-state.sqlite3")
    assert not paths.stop_seal.exists()


@pytest.mark.parametrize("seconds", [1, 60])
def test_regular_restart_waits_for_durable_frontier(tmp_path, seconds):
    paths = _crash(tmp_path, "LIVE_RESTART")
    result = _exercise_retry(tmp_path, "RESTART_LIVE", seconds)
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "clock-waited").read_text(encoding="utf-8") == _at(4000 - seconds)
    status = campaign._read_json(paths.lifecycle)
    assert (status["state"], status["replay_status"]) == ("CLOSED", "MATCH")


def test_startup_clock_wait_reports_heartbeat_and_gap(tmp_path):
    paths = _crash(tmp_path, "LIVE_RESTART")
    heartbeat = paths.root / "reports" / campaign.HEARTBEAT_FILENAME
    with _start_probe(tmp_path, "RESTART_LIVE", 60, "real-time") as manager:
        try:
            _wait_until(heartbeat.exists, timeout=8)
            first = heartbeat.stat().st_mtime_ns
            _wait_until(lambda: heartbeat.stat().st_mtime_ns > first)
            observed = campaign._read_json(heartbeat)
            assert observed["cycle_count"] == 0 and observed["last_cycle_completed_utc"] is None
            assert observed["clock_wait_utc"] >= _at(3940)
            waiting = campaign._read_json(paths.lifecycle)
            assert waiting["state"] == "STARTING"
            assert "CLOCK_BEHIND_DURABLE_FLOOR" in waiting["reason_codes"]
            assert 45 <= waiting["clock_gap_seconds"] <= 60
            assert manager.poll() is None
            _, error = manager.communicate(timeout=75)
            assert manager.returncode == 0, error
        finally:
            if manager.poll() is None:
                manager.kill()
    _assert_offline_match(paths, tmp_path)


@pytest.mark.parametrize("interrupt", ["stop", "deadline"])
def test_startup_clock_wait_yields_to_normal_stop(tmp_path, interrupt):
    paths = _crash(tmp_path, "LIVE_RESTART")
    with _start_probe(tmp_path, "RESTART_LIVE", 60, interrupt) as manager:
        try:
            _wait_until(lambda: (tmp_path / "clock-waited").exists())
            if interrupt == "stop":
                campaign._atomic_json(paths.stop_request, {"requested_at_utc": _at(3940)})
            else:
                (tmp_path / "reach-deadline").touch()
            _wait_until(lambda: campaign._read_json(paths.lifecycle)["state"] == "STOPPING", timeout=5)
            _wait_until(lambda: "CLOCK_BEHIND_DURABLE_FLOOR" in
                        campaign._read_json(paths.lifecycle)["reason_codes"])
            assert campaign._read_json(paths.finalization)["admission_closed"] is True
            assert manager.poll() is None
            heartbeat = paths.root / "reports" / campaign.HEARTBEAT_FILENAME
            _wait_until(heartbeat.exists)
            first = heartbeat.stat().st_mtime_ns
            _wait_until(lambda: heartbeat.stat().st_mtime_ns > first)
            (tmp_path / "release-clock").touch()
            _, error = manager.communicate(timeout=40)
            assert manager.returncode == 0, error
        finally:
            if manager.poll() is None:
                manager.kill()
    _assert_offline_match(paths, tmp_path)


@pytest.mark.parametrize("stage", ["startup", "cycle", "finalization"])
def test_clock_rollback_wait_has_terminal_monotonic_bound(tmp_path, stage):
    paths = _crash(tmp_path, "LIVE_RESTART")
    with _start_probe(tmp_path, "RESTART_LIVE", 3600, f"bound-{stage}") as manager:
        try:
            _, error = manager.communicate(timeout=12)
            assert manager.returncode == 1 and "CLOCK_ROLLBACK_EXCEEDED_BOUND" in error, error
        finally:
            if manager.poll() is None:
                manager.kill()
    failed = campaign._read_json(paths.lifecycle)
    assert (failed["state"], failed["error"]) == ("FAILED", "CLOCK_ROLLBACK_EXCEEDED_BOUND")
    assert failed["reason_codes"] == ["CLOCK_ROLLBACK_EXCEEDED_BOUND"]
    finalization = campaign._read_json(paths.finalization)
    assert finalization["admission_closed"] is (stage == "finalization")
    assert not finalization["finalization_error"].get("close_retry_eligible")


def test_startup_clock_oscillation_cannot_restart_the_bound(tmp_path):
    paths = _crash(tmp_path, "LIVE_RESTART")
    with _start_probe(tmp_path, "RESTART_LIVE", 3600, "oscillating") as manager:
        try:
            _, error = manager.communicate(timeout=7)
            assert manager.returncode == 1 and "CLOCK_ROLLBACK_EXCEEDED_BOUND" in error, error
        finally:
            if manager.poll() is None:
                manager.kill()
    assert len((tmp_path / "clock-reentries").read_text().splitlines()) >= 2
    failed = campaign._read_json(paths.lifecycle)
    assert (failed["state"], failed["error"]) == ("FAILED", "CLOCK_ROLLBACK_EXCEEDED_BOUND")


@pytest.mark.parametrize("latest", ["solana", "robinhood", "capture", "outcome", "checkpoint", "partial_capture"])
def test_restored_clock_floor_uses_each_durable_source(tmp_path, monkeypatch, latest):
    paths = campaign.create_campaign_v1(
        CAMPAIGN_ID, campaign.CampaignPolicyV1(), repository_root=tmp_path, created_at_utc=_at(0),
    )
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    maximum = "checkpoint" if latest == "partial_capture" else latest
    boundaries = {source: _at(4000 if source == maximum else 3900)
                  for source in ("solana", "robinhood", "capture", "outcome", "checkpoint")}
    for chain in campaign.CHAINS:
        manager.bridges[chain] = SimpleNamespace(state=SimpleNamespace(
            publication_frontier_meta=lambda chain=chain: {"closed_through_utc": boundaries[chain]},
        ))
    store = capture.ProspectiveCapturePathsV1.from_root(paths.prospective_root("solana"))
    for path, table, field, source in (
        (store.capture_state_db, "prospective_capture_telemetry_v1", "recorded_at_utc", "capture"),
        (store.outcome_db, "outcome_observation_v1", "evaluation_boundary_utc", "outcome"),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path)) as db, db:
            if latest == "partial_capture" and source == "capture":
                continue
            db.execute(f"CREATE TABLE {table} ({field} TEXT)")
            db.execute(f"INSERT INTO {table} VALUES (?)", (boundaries[source],))
    monkeypatch.setattr(campaign, "_CheckpointHistory", lambda paths: SimpleNamespace(
        recorded_at=campaign.parse_utc(boundaries["checkpoint"]),
    ))
    manager._restore_pipeline_boundary()
    assert manager._clock_behind(_at(3999))
    assert not manager._clock_behind(CUTOFF)


def test_final_drain_abandons_stalled_worker_at_deadline(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    result = _exercise_retry(tmp_path, "STALL_DRAIN")
    assert result.returncode == 1 and "FINAL_DRAIN_TIMEOUT" in result.stderr, result.stderr
    assert float(result.stdout.strip()) < 1.5
    report = campaign._read_json(paths.root / "reports/final-drain-timeout.json")
    assert "solana" in report["runtime_workers_abandoned"]
    assert _retry(tmp_path).returncode == 0


def test_stop_seal_publication_refuses_nonzero_blocking_work(tmp_path, monkeypatch):
    paths = _crash(tmp_path, "SEAL")
    proof = campaign._read_json(paths.stop_seal)["drain_proof"]
    paths.stop_seal.unlink()
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    manager._close_anchor = campaign._read_json(paths.finalization)["stop_anchor"]
    monkeypatch.setattr(manager, "_verified_market_stop", lambda *_: pytest.fail("seal guard bypassed"))
    with pytest.raises(ValueError, match="CLOSE_STOP_SEAL_BLOCKING_WORK"):
        manager._write_stop_seal(CUTOFF, {}, lambda: 10, drain={
            "blocking_total_complete": True, "blocking_total": 1,
            "boundary_utc": CUTOFF, "frozen_frontiers": {},
            **proof,
        })
    assert not manager.paths.stop_seal.exists()


def test_stop_seal_reader_refuses_nonzero_completion_proof(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    seal = campaign._read_json(paths.stop_seal)
    seal["drain_proof"]["blocking_by_component"]["capture_due"] = 1
    seal["seal_digest"] = canonical_digest({key: value for key, value in seal.items() if key != "seal_digest"})
    campaign._atomic_json(paths.stop_seal, seal)
    result = _retry(tmp_path)
    assert result.returncode == 1 and "CLOSE_STOP_SEAL_BLOCKING_WORK" in result.stderr
    assert _receipt(paths, 1)["status"] == "PREFLIGHT_FAILED"
    assert _receipt(paths, 1)["charged"] is False


def test_runtime_session_drops_commands_when_abandoned():
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager._drain_abandoned = threading.Event()
    manager._drain_abandoned.set()
    commands, results = Queue(), Queue()
    commands.put((1, True))
    commands.put(None)
    calls = []
    worker = SimpleNamespace(process_cycle=lambda **kwargs: calls.append(kwargs) or {})
    manager._serve_runtime_drain_session("solana", worker, boundary=CUTOFF, commands=commands, results=results)
    assert not calls and results.empty()


def test_guard_retained_until_abandoned_writer_exits():
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager.capture_workers = {}
    manager._drain_threads = {"solana": SimpleNamespace(is_alive=lambda: True)}
    released = []
    guard = SimpleNamespace(release=lambda: released.append(True))
    manager._release_quiesced_writer_guard(guard)
    assert not released and manager._retained_writer_guard is guard


def test_cutoff_bound_to_anchor(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    record = campaign._read_json(paths.finalization)
    record["stop_anchor"]["cutoff_utc"] = _at(3999)
    campaign._atomic_json(paths.finalization, record)
    refused = _retry(tmp_path)
    assert refused.returncode == 1 and "CLOSE_STOP_SEAL_MISMATCH" in refused.stderr, refused.stderr


def test_sealed_ledger_requires_exact_head(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    ledger_path = paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3"
    entry = _entry(939, TOKEN_A)
    with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
        ledger.append(entry.content, created_at_utc=entry.created_at_utc)
    refused = _retry(tmp_path)
    assert refused.returncode == 1 and "CLOSE_LEDGER_HEAD_MISMATCH:solana" in refused.stderr, refused.stderr
    assert _receipt(paths, 1)["charged"] is False


def test_unsealed_checks_executed_head(tmp_path, monkeypatch, capsys):
    paths = _crash(tmp_path, "STOP_REQUESTED")
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    monkeypatch.setattr(campaign, "_git_head", lambda: "0" * 40)
    assert manager.resume_close() == 1
    assert "CLOSE_CODE_IDENTITY_MISMATCH" in capsys.readouterr().err
    assert not (paths.root / "reports/close-attempts").exists()
    assert campaign._read_json(paths.lifecycle)["state"] == "DEGRADED"


def test_remeasures_capture_proof_after_seal(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    seal = campaign._read_json(paths.stop_seal)
    seal["drain_proof"]["capture"]["solana"]["future_horizons"] += 1
    del seal["seal_digest"]
    seal["seal_digest"] = canonical_digest(seal)
    campaign._atomic_json(paths.stop_seal, seal)
    refused = _retry(tmp_path)
    assert refused.returncode == 1 and "CLOSE_CAPTURE_PROOF_CHANGED" in refused.stderr, refused.stderr


def test_k01_existing_seal(tmp_path, monkeypatch):
    manager = campaign.ProspectiveCalibrationCampaignV1(_crash(tmp_path, "SEAL"))
    monkeypatch.setattr(manager, "_verified_market_stop", lambda *_: pytest.fail("seal guard bypassed"))
    with pytest.raises(ValueError, match="CLOSE_STOP_SEAL_ALREADY_EXISTS"):
        manager._write_stop_seal(CUTOFF, {}, lambda: 10)


def test_k02_foreign_path(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    seal = campaign._read_json(paths.stop_seal)
    seal["campaign_path"] += "-foreign"
    seal["seal_digest"] = canonical_digest({key: value for key, value in seal.items() if key != "seal_digest"})
    campaign._atomic_json(paths.stop_seal, seal)
    result = _retry(tmp_path)
    assert result.returncode == 1 and "CLOSE_STOP_SEAL_MISMATCH" in result.stderr


def test_k03_sealed_input_content(tmp_path):
    paths = _crash(tmp_path, "SEAL")
    export = paths.intake_root("solana") / "triggers.jsonl"
    original = export.read_bytes()
    altered = original.replace(b"\n", b" \n", 1)
    assert altered != original
    assert list(map(json.loads, altered.splitlines())) == list(map(json.loads, original.splitlines()))
    export.write_bytes(altered)
    result = _retry(tmp_path)
    assert result.returncode == 1 and "CLOSE_SEALED_INPUT_CHANGED" in result.stderr


@pytest.mark.parametrize("seam", [
    "SEAL", "AFTER_LEDGER_PREPARE", "AFTER_LEDGER_APPEND", "BEFORE_CAPTURE_STATE_COMMIT",
    "CHECKPOINT_ARCHIVE", "REPLAY_STARTED", "REPLAY_COMPLETE", "SQLITE_CLEANUP_COMPLETE", "CLOSED",
    "CYCLE_LIMIT", "ROLLING_REPLAY", "ADMISSION_SEAL", "ADMISSION_TERMINALS_SEAL",
])
def test_cli_recovers_close_after_a_hard_exit(tmp_path, seam):
    paths = _crash(tmp_path, seam)
    seal = paths.stop_seal.read_bytes() if paths.stop_seal.exists() else None
    assert (seal is not None) == (seam not in {
        "AFTER_LEDGER_PREPARE", "AFTER_LEDGER_APPEND", "BEFORE_CAPTURE_STATE_COMMIT",
        "CHECKPOINT_ARCHIVE", "CYCLE_LIMIT",
    })
    original_manager = campaign._read_json(paths.manager_pid)
    assert campaign._read_json(paths.lifecycle)["state"] == ("FAILED" if seam == "CYCLE_LIMIT" else "STOPPING")
    if seam in ("AFTER_LEDGER_PREPARE", "AFTER_LEDGER_APPEND"):
        blocking = campaign._runtime_blocking_work(paths.runtime_root("solana") / "state/runtime.sqlite3")
        assert blocking == {"failed_by_code": {}, "ledger_pending": 1}
        assert campaign._runtime_blocking_readiness({"runtime_blocking": {"solana": blocking}}) == [
            "RUNTIME_PREPARED_LEDGER_EFFECTS_PRESENT",
        ]
    renewed = _retry(tmp_path)
    assert renewed.returncode == 0, renewed.stderr
    if seal is not None:
        assert paths.stop_seal.read_bytes() == seal
    reports = paths.root / "reports"
    assert campaign._read_json(paths.finalization)["finalization_status"] == "COMPLETE"
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    assert campaign.measure_manager_termination_v1(campaign._read_json(paths.manager_pid))["status"] == "TERMINATED"
    final = campaign._read_json(reports / "final-report.json")
    assert final["cutoff_utc"] == CUTOFF
    assert final["replay_status"] == "MATCH"
    assert campaign._read_json(reports / "final-cleanup.json")["residual_sidecars"] == []
    assert campaign._read_json(reports / "close-attempts/0001" / paths.manager_pid.name) == original_manager
    for chain in campaign.CHAINS:
        with closing(ShadowDecisionLedgerReaderV1(
            paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3",
        )) as ledger:
            assert ledger.entries_total == 2
            assert ledger.verify().status.value == "VALID"
        outcome_path = capture.ProspectiveCapturePathsV1.from_root(paths.prospective_root(chain)).outcome_db
        with closing(OutcomeObservationReaderV1(outcome_path)) as outcomes:
            rows = outcomes.observations()
            assert len({(row.ledger_entry_id, row.horizon_seconds) for row in rows}) == len(rows) == 8
            assert all(row.evaluation_boundary_utc == CUTOFF for row in rows)
    if seam.startswith("ADMISSION_"):
        offline = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "offline")
        assert offline["status"] == "MATCH" and offline["sources_unchanged"] is True, offline["chains"]
        extra = 2 if seam == "ADMISSION_TERMINALS_SEAL" else 0
        assert all(row["admission"]["sequence"] == 1 + len(campaign.HORIZONS) + extra
                   and row["admission"]["trigger_count"] == 2 + 2 * extra for row in offline["chains"].values())
        if extra:
            close_replay = campaign._read_json(reports / "replay.json")
            for row in close_replay["chains"].values():
                assert row["source_expired_count"] > 0
                assert row["source_not_admitted_load"] > 0
        with closing(sqlite3.connect(paths.intake_root("solana") / "bridge-state.sqlite3")) as db, db:
            db.execute("""UPDATE decision_intake_admission_v1
                          SET payload_json=json_set(payload_json,'$.verdict.reason','tampered') WHERE sequence=2""")
        damaged = offline_replay_v1.offline_replay_campaign_v1(paths, work_dir=tmp_path / "offline-damaged")
        assert damaged["status"] == "ERROR" and damaged["sources_unchanged"]
        assert "ADMISSION_REPLAY_VERDICT_MISMATCH" in damaged["chains"]["solana"]["error"]


@pytest.mark.parametrize("damage", ["missing_seal", "seal", "contract", "supervisor", "checkpoint", "frontier",
                                   "sqlite", "INVALID", "ABORTED", "writer", "legacy_recovery"])
def test_cli_refuses_unverifiable_close_before_charging(tmp_path, damage):
    paths = _crash(tmp_path, "REPLAY_STARTED" if damage == "missing_seal" else "SEAL")
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    if damage in ("INVALID", "ABORTED"):
        campaign._atomic_json(paths.classification, {"classification": damage})
    elif damage == "writer":
        with campaign.ProspectiveCampaignWriterGuardV1(paths.writer_lock):
            assert _retry(tmp_path).returncode != 0
    elif damage == "legacy_recovery":
        assert campaign.recover_stopping_campaign_v1(paths)["state"] == "FAILED"
    elif damage == "frontier":
        with closing(sqlite3.connect(paths.intake_root("solana") / "bridge-state.sqlite3")) as db:
            with db:
                db.execute("UPDATE decision_intake_publication_frontier_v1 SET generation=generation+1")
    elif damage == "missing_seal":
        paths.stop_seal.unlink()
    else:
        targets = {
            "seal": paths.stop_seal, "contract": paths.contract,
            "supervisor": manager._market_config().paths.state_file, "checkpoint": paths.checkpoint_latest,
            "sqlite": paths.runtime_root("solana") / "state/runtime.sqlite3",
        }
        targets[damage].write_bytes(b"damaged synthetic artifact")
    if damage != "writer":
        refused = _retry(tmp_path)
        assert refused.returncode != 0, refused.stderr
    if damage in {"supervisor", "checkpoint", "frontier", "sqlite"}:
        receipt = _receipt(paths, 1)
        assert receipt["status"] == "PREFLIGHT_FAILED" and receipt["charged"] is False
    else:
        assert not (paths.root / "reports/close-attempts/0001").exists()
    expected = {"legacy_recovery": "FAILED"}
    assert campaign._read_json(paths.lifecycle)["state"] == expected.get(damage, "STOPPING")


def test_retry_exhausted_missing_risk_stays_blocking(tmp_path):
    paths = _crash(tmp_path, "FAILED_RISK")
    checkpoint = campaign._read_json(paths.checkpoint_latest)
    assert checkpoint["durable_counts"]["runtime_blocking"]["solana"] == {
        "failed_by_code": {"MISSING_SOURCE": 1}, "ledger_pending": 0,
    }
    assert "RUNTIME_BLOCKING_FAILURES_PRESENT" in checkpoint["readiness"]["blockers"]
    refused = _retry(tmp_path)
    assert refused.returncode == 1, refused.stderr
    assert "FINAL_DRAIN_NO_PROGRESS" in refused.stderr
    reports = paths.root / "reports"
    last = campaign._read_json(reports / "final-drain-timeout.json")["last_progress"]
    assert last["blocking_by_component"]["runtime_failed"] == 1
    assert last["per_chain"]["solana"]["blocking_failures_by_code"] == {"MISSING_SOURCE": 1}
    assert campaign._read_json(paths.lifecycle)["state"] == "FAILED"
    assert not paths.stop_seal.exists()
    assert not (reports / "final-report.json").exists()


@pytest.mark.parametrize("seam", ["WATCH_SEAL", "WATCH_DRAIN"])
def test_close_reuses_watch_prices_without_reopening_acquisition(tmp_path, seam):
    paths = _crash(tmp_path, seam)
    sealed = seam == "WATCH_SEAL"
    seal = paths.stop_seal.read_bytes() if sealed else None
    watch_report = paths.admitted_watch_report.read_bytes()
    if sealed:
        assert campaign._read_json(paths.admitted_watch_report)["selection_blocked_by"] == "FROZEN"
    result = _retry(tmp_path)
    assert result.returncode == 0, result.stderr
    if sealed:
        assert paths.stop_seal.read_bytes() == seal
        assert paths.admitted_watch_report.read_bytes() == watch_report
    assert campaign._read_json(paths.admitted_watch_report)["selection_blocked_by"] == "FROZEN"
    assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
    with closing(sqlite3.connect(paths.feature_root / "feature-evidence.sqlite3")) as db:
        assert db.execute("SELECT COUNT(*) FROM admitted_watch_request_v1").fetchone() == (2,)
        assert db.execute("SELECT COUNT(*) FROM admitted_watch_price_v1").fetchone() == (2,)
    for chain in campaign.CHAINS:
        outcome_db = capture.ProspectiveCapturePathsV1.from_root(paths.prospective_root(chain)).outcome_db
        with closing(OutcomeObservationReaderV1(outcome_db)) as outcomes:
            rows = outcomes.observations()
        assert len(rows) == 8 and all(row.evaluation_boundary_utc == CUTOFF for row in rows)
        assert all(row.target.source_name == WATCH_SOURCE_V1 for row in rows if row.horizon_seconds == 300)
        assert all(row.status.value == "MISSING_INPUT" and row.target is None
                   for row in rows if row.horizon_seconds == 600)


def _restart_live(root, seconds, mode="automatic"):
    paths = campaign.CampaignPathsV1.create(CAMPAIGN_ID, root)
    manager_type = campaign.ProspectiveCalibrationCampaignV1
    waited = root / "clock-waited"
    roll_back_to = 4000 - seconds
    started_wait = None
    rolled_back = mode != "bound-cycle"
    next_tick = None

    def clock():
        if not rolled_back or (root / "release-clock").exists():
            return CUTOFF
        if next_tick is not None and time.monotonic() >= next_tick:
            return CUTOFF
        if mode == "deadline" and (root / "reach-deadline").exists():
            return _at(3950)
        elapsed = 0 if started_wait is None else time.monotonic() - started_wait
        if mode == "automatic" and elapsed >= 0.15:
            return CUTOFF
        return _at(roll_back_to + min(seconds, int(elapsed) if mode == "real-time" else 0))

    campaign.utc_now = clock
    capture._repo_root = runtime._repo_root = lambda: root
    campaign.IncrementalFusedCandidateLoaderV1.load = lambda self: ()
    manager_type._start_market = lambda self: _record_simulated_market_stop(self)
    manager_type._wait_market_store = lambda self: None
    manager_type._stop_market = lambda self: None
    campaign.DurableDecisionIntakeBridgeV1 = lambda **kwargs: DurableDecisionIntakeBridgeV1(
        **{**kwargs, "allow_test_root": True},
    )

    cycle = manager_type._pipeline_cycle

    def cycle_and_stop(self, **kwargs):
        nonlocal started_wait
        result = cycle(self, **kwargs)
        if result.get("clock_behind") and started_wait is None:
            started_wait = time.monotonic()
            waited.write_text(clock(), encoding="utf-8")
            if mode == "bound-finalization":
                campaign._atomic_json(paths.stop_request, {"requested_at_utc": clock()})
        elif not result.get("clock_behind") and mode in {"automatic", "real-time"}:
            campaign._atomic_json(paths.stop_request, {"requested_at_utc": CUTOFF})
        return result

    if mode.startswith("bound-"):
        campaign.PIPELINE_CLOCK_CATCHUP_MAX_SECONDS = 1.5
        campaign.FINAL_CLOCK_CATCHUP_MAX_SECONDS = 1.5
    if mode == "oscillating":
        campaign.PIPELINE_CLOCK_CATCHUP_MAX_SECONDS = 1.5
        campaign.CLOCK_WAIT_POLL_SECONDS = 0.05
        wait_for_clock = manager_type._wait_for_clock

        def wait_and_step_clock(self, *args, **kwargs):
            nonlocal next_tick
            with (root / "clock-reentries").open("a", encoding="utf-8") as log:
                log.write("wait\n")
            next_tick = time.monotonic() + 0.3
            try:
                return wait_for_clock(self, *args, **kwargs)
            finally:
                next_tick = None

        manager_type._wait_for_clock = wait_and_step_clock
    if mode == "bound-cycle":
        checkpoint = manager_type._checkpoint

        def checkpoint_and_rollback(self, **kwargs):
            nonlocal rolled_back
            result = checkpoint(self, **kwargs)
            rolled_back = True
            return result

        manager_type._checkpoint = checkpoint_and_rollback

    def start_manager(_):
        manager = manager_type(paths)
        if mode == "deadline":
            manager.contract = {**manager.contract, "deadline_utc": _at(3950)}
        return os.getpid() if manager.run() == 0 else -1

    manager_type._pipeline_cycle = cycle_and_stop
    campaign.CampaignPathsV1.create = lambda *args: paths
    campaign._spawn_manager = start_manager
    campaign._wait_for_state = lambda paths, *_: campaign.campaign_status_v1(paths)
    campaign.main(["resume", "--campaign-id", CAMPAIGN_ID])
    return 0 if campaign._read_json(paths.lifecycle)["state"] == "CLOSED" else 1


def _retry_with_failpoint(root, seam, argument=None):
    paths = campaign.CampaignPathsV1.create(CAMPAIGN_ID, root)
    if seam == "SUPERVISOR_LOOKUP_RACE":
        config = campaign.ProspectiveCalibrationCampaignV1(paths)._market_config()
        read = campaign._read_json
        pid = read(config.paths.state_file)["supervisor_pid"]
        paused = False

        def pause():
            nonlocal paused
            paused = True
            (root / "lookup-paused").touch()
            _wait_until(lambda: (root / "resume-lookup").exists(), timeout=40)

        def read_and_pause(path):
            row = read(path)
            if not paused and path == config.paths.state_file and row["state"] == "RUNNING":
                pause()
            return row

        if argument == "children":
            children = psutil.Process.children

            def children_and_pause(self, *args, **kwargs):
                if not paused and self.pid == pid:
                    pause()
                    raise psutil.NoSuchProcess(pid)
                return children(self, *args, **kwargs)

            psutil.Process.children = children_and_pause
        else:
            campaign._read_json = read_and_pause
        if argument == "access-denied":
            process_init = psutil.Process.__init__

            def deny_vanished_pid(self, process_pid=None):
                if paused and process_pid == pid and not psutil.pid_exists(pid):
                    raise psutil.AccessDenied(pid)
                process_init(self, process_pid)

            psutil.Process.__init__ = deny_vanished_pid
    elif seam == "AFTER_FIRST_ARCHIVE_COPY":
        copyfile = campaign.shutil.copyfile

        def copy_and_exit(source, target):
            copyfile(source, target)
            if target.parent.name.startswith(".original-"):
                if argument == "1":
                    (target.parent / "retry.json").unlink(missing_ok=True)
                os._exit(77)

        campaign.shutil.copyfile = copy_and_exit
    elif seam in {"BEFORE_RETRY_ARCHIVE", "AFTER_RETRY_ARCHIVE"}:
        rename = Path.rename

        def rename_and_exit(self, target):
            if self.name.startswith(".original-") and seam == "BEFORE_RETRY_ARCHIVE":
                os._exit(77)
            result = rename(self, target)
            if self.name.startswith(".original-"):
                os._exit(77)
            return result

        Path.rename = rename_and_exit
    elif seam == "DURING_RETRY_HANDOFF":
        write = campaign._atomic_json

        def write_then_exit(path, payload):
            write(path, payload)
            if path == paths.manager_pid:
                os._exit(77)

        campaign._atomic_json = write_then_exit
    elif seam == "CAPTURE_START_TIMEOUT":
        campaign.CAPTURE_WORKER_START_TIMEOUT_SECONDS = 0.1
        capture.ProspectiveEvidenceCaptureV1.start = lambda self: time.sleep(5)
    elif seam == "SUPERVISOR_EXIT_TIMEOUT":
        campaign.CLOSE_SUPERVISOR_EXIT_MAX_SECONDS = 1.5
    elif seam == "LIVE_SUPERVISOR_BUDGET":
        manager = campaign.ProspectiveCalibrationCampaignV1(paths)
        _short_close_budget(manager, 1.5)
        return manager.resume_close()
    elif seam == "STALL_DRAIN":
        cycle = runtime.ShadowDecisionRuntimeV1.process_cycle
        drain = campaign.ProspectiveCalibrationCampaignV1._drain_pipeline

        def stall(self, **kwargs):
            if self.run_id == CAMPAIGN_ID:
                time.sleep(4)
            return cycle(self, **kwargs)

        def timed_drain(self, **kwargs):
            start = time.monotonic()
            try:
                return drain(self, timeout_seconds=0.75)
            finally:
                print(time.monotonic() - start, flush=True)

        runtime.ShadowDecisionRuntimeV1.process_cycle = stall
        campaign.ProspectiveCalibrationCampaignV1._drain_pipeline = timed_drain
    return campaign.main(["resume-close", "--campaign-id", CAMPAIGN_ID, "--repository-root", str(root)])


if __name__ == "__main__":
    root, seam = Path(sys.argv[1]), sys.argv[2]
    if seam == "RESTART_LIVE":
        sys.exit(_restart_live(root, int(sys.argv[3]), *sys.argv[4:]))
    if seam in {"RETRY", "BEFORE_RETRY_ARCHIVE", "AFTER_RETRY_ARCHIVE", "DURING_RETRY_HANDOFF",
                "LOCKED_CAPTURE_START", "CAPTURE_START_TIMEOUT", "STALL_DRAIN", "SUPERVISOR_EXIT_TIMEOUT",
                "SUPERVISOR_LOOKUP_RACE", "AFTER_FIRST_ARCHIVE_COPY", "LIVE_SUPERVISOR_BUDGET"}:
        sys.exit(_retry_with_failpoint(root, seam, *sys.argv[3:]))
    _prepare_interrupted_close(root, seam)
