"""Process-scoped recovery tests using disposable shadow stores."""
from contextlib import ExitStack, closing, contextmanager
import errno
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import psutil
import pytest

from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import shadow_v1 as shadow
from m3m3.storage.fused_v1 import open_fused_v1
from m3m3.storage.prospective_campaign_v1 import (
    CampaignAlreadyRunningError, ProspectiveCampaignWriterGuardV1,
)
from tests.unit.test_c1_audit import (
    _faulty_campaign, _new_manager, _prepare_run_through_stop, _save_history,
)
from tests.unit.test_mobile_api_v1 import Api, DashboardReadModelV1


def _wait_for_file(path):
    deadline = time.monotonic() + 30
    while not path.is_file():
        assert time.monotonic() < deadline, f"timed out waiting for {path}"
        time.sleep(0.02)


def _command(mode, root, *args):
    # Bypass the Windows venv launcher so killing the returned process kills
    # exactly the manager under test. Imports still use the clone's venv.
    return [sys._base_executable, "-m", "tests.integration.test_c1_recovery", mode, str(root), *map(str, args)]


@contextmanager
def _child(mode, root, *args):
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    with subprocess.Popen(_command(mode, root, *args), env=env) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=30)


def _lane(root):
    return campaign.CampaignPathsV1.create("campaign-1", root)


def _owner(root):
    with ProspectiveCampaignWriterGuardV1(_lane(root).checkpoint_index):
        (root / "owner-ready").touch()
        _wait_for_file(root / "owner-release")


def _publisher(root, name, second):
    paths = _lane(root)
    guard = ProspectiveCampaignWriterGuardV1(paths.checkpoint_index)
    check_pid = guard.pid_checker

    def check_stale(pid):
        (root / f"{name}-saw-stale").touch()
        _wait_for_file(root / f"{name}-go")
        return check_pid(pid)

    guard.pid_checker = check_stale
    campaign.ProspectiveCampaignWriterGuardV1 = lambda _: guard
    if name == "b":
        # Fixed code may reject B before consulting the JSON marker.
        (root / "b-started").touch()
    campaign.utc_now = lambda: (second if name == "b" else "2026-11-02T00:00:00Z")
    publish = campaign._CheckpointHistory.publish

    def synchronized_publish(history, checkpoint):
        (root / f"{name}-built").touch()
        _wait_for_file(root / f"{name}-publish")
        publish(history, checkpoint)
        (root / f"{name}-published").touch()
        _wait_for_file(root / f"{name}-release")

    campaign._CheckpointHistory.publish = synchronized_publish
    try:
        _new_manager(paths)._checkpoint(full_audit=name == "a")
    except CampaignAlreadyRunningError:
        (root / f"{name}-rejected").touch()


@pytest.mark.parametrize("second", ["2026-11-02T00:00:00Z", "2026-11-02T00:00:01Z"],
                         ids=["equal_ids", "distinct_ids"])
def test_contested_stale_writer_preserves_verified_failure_after_restart(tmp_path, second):
    paths, database = _faulty_campaign(tmp_path, "corrupt_page")
    _new_manager(paths)
    with _child("owner", tmp_path) as owner:
        _wait_for_file(tmp_path / "owner-ready")
        owner.kill()

    with _child("publisher", tmp_path, "a", second) as first:
        _wait_for_file(tmp_path / "a-saw-stale")
        with _child("publisher", tmp_path, "b", second) as second_process:
            _wait_for_file(tmp_path / "b-started")
            deadline = time.monotonic() + 30
            while not any((tmp_path / name).exists() for name in ("b-saw-stale", "b-rejected")):
                assert time.monotonic() < deadline
                time.sleep(0.02)
            (tmp_path / "a-go").touch()
            _wait_for_file(tmp_path / "a-built")
            database.unlink()
            (tmp_path / "b-go").touch()
            if (tmp_path / "b-saw-stale").exists():
                _wait_for_file(tmp_path / "b-built")
            (tmp_path / "a-publish").touch()
            _wait_for_file(tmp_path / "a-published")
            failed = campaign._load_checkpoint(paths, paths.checkpoint_latest)
            assert {row["check"] for row in failed["sqlite_integrity_failures"]} == {"quick", "integrity"}
            (tmp_path / "b-publish").touch()
            (tmp_path / "b-release").touch()
            assert second_process.wait(timeout=30) == 0
            owner_pid = None
            if (tmp_path / "b-rejected").exists():
                owner_pid = campaign._read_json(ProspectiveCampaignWriterGuardV1(paths.checkpoint_index).lock_path)["pid"]
            (tmp_path / "a-release").touch()
            assert first.wait(timeout=30) == 0

    # Use the actual recovery and checkpoint builder in a new process, after
    # neither contender retains any state or SQLite handle.
    with _child("recover", tmp_path) as recovery:
        assert recovery.wait(timeout=30) == 0
    recovered = campaign._load_checkpoint(paths, paths.checkpoint_latest)
    assert recovered["sqlite_integrity_failures"] == failed["sqlite_integrity_failures"]
    assert recovered["publication_seq"] == 2
    assert owner_pid == first.pid and not (tmp_path / "b-published").exists()


@pytest.mark.parametrize("same_id", [True, False], ids=["equal_ids", "distinct_ids"])
def test_checkpoint_publication_preserves_conflicting_archives(tmp_path, same_id):
    paths, database = _faulty_campaign(tmp_path, "corrupt_page")
    stale = campaign._CheckpointHistory(paths)
    first = _new_manager(paths)._checkpoint(full_audit=True)
    second_id = first["checkpoint_id"] if same_id else "00000000000000000001-other"
    second = {**first, "checkpoint_id": second_id, "sqlite_integrity_failures": []}
    second.pop("checkpoint_digest")
    second["checkpoint_digest"] = campaign.canonical_digest(second)

    with pytest.raises(RuntimeError, match="CHECKPOINT_INTEGRITY_HISTORY_AMBIGUOUS"):
        stale.publish(second)
    assert campaign._load_checkpoint(paths, paths.checkpoint_latest) == first
    assert {campaign._load_checkpoint(paths, item)["checkpoint_digest"]
            for item in paths.checkpoint_dir.glob("*.json")} == {
        first["checkpoint_digest"], second["checkpoint_digest"],
    }
    database.unlink()
    with _child("recover", tmp_path) as recovery:
        assert recovery.wait(timeout=30) == 0
    recovered = campaign._load_checkpoint(paths, paths.checkpoint_latest)
    assert all(row in recovered["sqlite_integrity_failures"] for row in first["sqlite_integrity_failures"])
    assert any(row.get("last_error") == "CHECKPOINT_INTEGRITY_HISTORY_AMBIGUOUS"
               for row in recovered["sqlite_integrity_failures"])


def test_writer_normal_cross_process_handoff(tmp_path):
    guard = ProspectiveCampaignWriterGuardV1(_lane(tmp_path).checkpoint_index)
    with _child("owner", tmp_path) as owner:
        _wait_for_file(tmp_path / "owner-ready")
        with pytest.raises(CampaignAlreadyRunningError):
            guard.acquire()
        (tmp_path / "owner-release").touch()
        assert owner.wait(timeout=30) == 0
    with guard:
        assert guard.acquired
    assert not guard.lock_path.exists()


def _readiness_publisher(root):
    paths = _lane(root)
    original = campaign._atomic_json

    def write(path, payload):
        original(path, payload)
        if path == paths.readiness_root / "campaign-readiness.json":
            assert not payload["blockers"]
            (root / "healthy-sidecar").touch()
            _wait_for_file(root / "never-publish")

    campaign._atomic_json = write
    summarize = campaign._campaign_readiness_summary

    def healthy_summary(paths, checkpoint):
        # Positive measurements for the later audit, with no provider data.
        checkpoint = {
            **checkpoint,
            "durable_counts": {"feature_snapshots_pending": 0},
            "identity_audit": {"duplicate_final_snapshots": 0},
            "corpora": {"prospective-v1": {"ledger_entries": 1}},
            "outcomes": {"observations": 1},
            "component_coverage": {key: {"AVAILABLE": 1} for key in ("activity", "security")},
        }
        return summarize(paths, checkpoint)

    campaign._campaign_readiness_summary = healthy_summary
    _new_manager(paths)._checkpoint(full_audit=True)


def _ready_reassessment(paths):
    campaign._atomic_json(
        paths.readiness_root.parent.parent / "v6_8_12" /
        paths.campaign_id / "readiness-report.json",
        {"readiness": {"verdict": "READY", "blockers": []}},
    )


def _assert_client_readiness(paths, expected, reason=None):
    model = DashboardReadModelV1(paths.repository_root, paths.campaign_id)
    with TemporaryDirectory(dir=paths.repository_root, prefix="mobile-") as state:
        api = Api(Path(state), model=model)
        try:
            token = api.tokens()["access_token"]
            for routes in ((model.runs, model.readiness), (
                lambda: _get(api, token, "/api/v1/runs"),
                lambda: _get(api, token, "/api/v1/readiness"),
            )):
                runs, detail = (route() for route in routes)
                assert next(row["readiness_verdict"] for row in runs["runs"]
                            if row["run_id"] == paths.campaign_id) == expected
                assert detail["verdict"] == expected
                if reason:
                    assert reason in detail["blockers"]
        finally:
            api.close()


def _get(api, token, endpoint):
    status, data, _ = api.request("GET", endpoint, token=token)
    assert status == 200
    return data


@pytest.mark.parametrize("latest", [True, False], ids=["latest", "lifecycle_archive"])
def test_killed_publication_cannot_hide_blocked_checkpoint(tmp_path, monkeypatch, capsys, latest):
    paths = _lane(tmp_path)
    _new_manager(paths)
    _ready_reassessment(paths)
    _assert_client_readiness(paths, "READY")
    reason = "SQLITE_INTEGRITY_FAILED"
    failed = _save_history(paths, readiness={"blockers": [reason]}, archive=not latest)
    campaign._transition(paths, "RUNNING", last_checkpoint_id=failed["checkpoint_id"])
    with _child("readiness", tmp_path) as publisher:
        _wait_for_file(tmp_path / "healthy-sidecar")
        publisher.kill()
    sidecar = paths.readiness_root / "campaign-readiness.json"
    assert campaign._read_json(sidecar)["blockers"] == []
    assert campaign._load_checkpoint(paths, paths.checkpoint_latest) == (failed if latest else None)
    _assert_client_readiness(paths, "NOT_READY", reason)
    assert reason in _status(paths, monkeypatch, capsys, 2)["readiness_blockers"]


def _status(paths, monkeypatch, capsys, expected):
    monkeypatch.setattr(campaign, "_repo_root", lambda: paths.repository_root)
    code = campaign.main(["status", "--campaign-id", paths.campaign_id])
    status = json.loads(capsys.readouterr().out)
    assert code == expected, status
    return status


def test_terminal_sqlite_cleanup_failure_is_visible_to_clients_and_status(tmp_path, monkeypatch, capsys):
    paths = _lane(tmp_path)
    manager = _prepare_run_through_stop(paths, monkeypatch)
    _ready_reassessment(paths)
    monkeypatch.setattr(campaign, "_campaign_readiness_summary", lambda *_: {"blockers": []})
    healthy = paths.readiness_root / "campaign-readiness.json"
    campaign._atomic_json(healthy, {"verdict": "READY_FOR_REASSESSMENT", "blockers": []})
    _assert_client_readiness(paths, "READY")
    cleanup = manager._final_sqlite_cleanup
    connect = sqlite3.connect

    def fail_cleanup(**kwargs):
        def fail_rw(path, *args, **options):
            if "mode=rw" in str(path):
                raise sqlite3.OperationalError("synthetic cleanup failure")
            return connect(path, *args, **options)

        with monkeypatch.context() as patch:
            patch.setattr(sqlite3, "connect", fail_rw)
            return cleanup(**kwargs)

    monkeypatch.setattr(manager, "_final_sqlite_cleanup", fail_cleanup)
    assert manager.run() == 1
    reason = "FINAL_SQLITE_INTEGRITY_FAILED"
    report = campaign._read_json(paths.root / "reports/final-cleanup.json")
    assert report["reason"] == reason
    _assert_client_readiness(paths, "NOT_READY", reason)
    status = _status(paths, monkeypatch, capsys, 2)
    assert status["state"] == "FAILED" and reason in status["readiness_blockers"]


def _disk_full(root):
    paths = _lane(root)
    manager = _new_manager(paths)
    campaign._transition(paths, "RUNNING")
    campaign._atomic_json(paths.manager_pid, {"pid": os.getpid()})
    campaign._atomic_json = _no_space
    manager.run()


def _no_space(*args):
    raise OSError(errno.ENOSPC, "synthetic disk full")


def test_status_fails_for_dead_manager_when_disk_full_prevented_failure_publication(tmp_path, monkeypatch, capsys):
    paths = _lane(tmp_path)
    _save_history(paths, readiness={"blockers": []})
    with _child("disk_full", tmp_path) as manager:
        assert manager.wait(timeout=30) != 0
    status = _status(paths, monkeypatch, capsys, 2)
    assert not status["live"] and "MANAGER_NOT_RUNNING" in status["reason_codes"]
    assert status["state"] in {"STARTING", "RUNNING"}


@pytest.mark.parametrize("state", ["STARTING", "RUNNING", "STOPPING", "CLOSED", "UNKNOWN"])
def test_status_accepts_healthy_live_and_expected_idle_or_terminal_states(tmp_path, monkeypatch, capsys, state):
    paths = _lane(tmp_path)
    if state != "UNKNOWN":
        campaign._transition(paths, state, last_durable_evidence_at_utc=campaign.utc_now())
    if state in {"STARTING", "RUNNING", "STOPPING"}:
        campaign._atomic_json(paths.manager_pid, {"pid": os.getpid()})
    assert _status(paths, monkeypatch, capsys, 0)["state"] == state


def _synthetic_supervisor(root, scenario, *_):
    config = shadow.CampaignConfig(db_path=_lane(root).market_db, gmgn_mode="disabled",
                                   heartbeat_interval_seconds=0.05)
    open_fused_v1(config.db_path).close()
    shadow.build_worker_commands = lambda _: {}
    class Supervisor(shadow.ShadowV1Supervisor):
        def _start_workers(self):
            if scenario == "orphan":
                self.orphan = subprocess.Popen(_command("idle", root))
                (root / "orphan-pid").write_text(str(self.orphan.pid), encoding="ascii")
            super()._start_workers()

        def _write_state(self, state):
            if scenario != "unproven" or state != "STOPPED":
                super()._write_state(state)

    return Supervisor(config).run()


def _restartable_manager(root, mode, scenario):
    paths = _lane(root)
    with pytest.MonkeyPatch.context() as patch:
        manager = _prepare_run_through_stop(paths, patch)
        for name in ("_start_market", "_stop_market", "_measure_open_writers", "_measure_orphan_processes"):
            patch.setattr(manager, name, getattr(type(manager), name).__get__(manager))
        cmd = _command("supervisor", root, scenario, "--db", paths.market_db)
        # Keep real startup/attachment/shutdown. Change only the child argv
        # so the real supervisor runs without provider workers.
        patch.setattr(manager, "_market_command", lambda: cmd, raising=False)
        original = subprocess.Popen

        def synthetic_popen(argv, *args, **kwargs):
            if argv[1:3] == ["-m", "m3m3.campaign.shadow_v1"]:
                argv = cmd
            return original(argv, *args, **kwargs)

        patch.setattr(subprocess, "Popen", synthetic_popen)
        if mode == "first":
            def wait_for_crash():
                config = manager._market_config()
                deadline = time.monotonic() + 30
                while shadow.campaign_status(config)["supervisor"]["state"] != "RUNNING":
                    assert time.monotonic() < deadline
                    time.sleep(0.02)
                (root / "manager-ready").touch()
                _wait_for_file(root / "never-finish")

            patch.setattr(manager, "_wait_market_store", wait_for_crash)
        if mode == "replacement" and scenario == "writer":
            # A connection in the manager process stays open through the real
            # cleanup audit and must veto the otherwise verified shutdown.
            with closing(sqlite3.connect(paths.feature_root / "writer-probe.sqlite3")) as held:
                held.execute("CREATE TABLE probe(value)")
                held.commit()
                return manager.run()
        return manager.run()


@pytest.mark.parametrize("scenario", ["clean", "orphan", "writer", "unproven"])
def test_replacement_manager_stops_original_supervisor_and_closes(tmp_path, scenario):
    paths = _lane(tmp_path)
    config = shadow.CampaignConfig(db_path=paths.market_db)
    with ExitStack() as cleanup:
        with _child("manager", tmp_path, "first", scenario) as original:
            _wait_for_file(tmp_path / "manager-ready")
            pid = shadow.campaign_status(config)["supervisor"]["pid"]
            supervisor = psutil.Process(pid)
            cleanup.callback(lambda: supervisor.kill() if supervisor.is_running() else None)
            if scenario == "orphan":
                orphan = psutil.Process(int((tmp_path / "orphan-pid").read_text(encoding="ascii")))
                cleanup.callback(lambda: orphan.kill() if orphan.is_running() else None)
            original.kill()
        del original
        assert supervisor.is_running()
        with _child("manager", tmp_path, "replacement", scenario) as replacement:
            code = replacement.wait(timeout=30)
        assert code == (0 if scenario == "clean" else 1), campaign._read_json(paths.finalization)
        supervisor.wait(timeout=10)
        report = campaign._read_json(paths.root / "reports/final-cleanup.json")
        if scenario == "clean":
            assert campaign._read_json(paths.lifecycle)["state"] == "CLOSED"
            assert report["open_writers"] == 0 and report["orphan_processes"] == []
        else:
            assert campaign._read_json(paths.lifecycle)["state"] == "FAILED"
            if scenario == "unproven":
                assert report["reason"] == "FINAL_PROCESS_DIAGNOSTICS_UNAVAILABLE"
                assert report["open_writers"] == "UNKNOWN" and report["orphan_processes"] == "UNKNOWN"
            elif scenario == "orphan":
                assert report["reason"] == "FINAL_PROCESSES_STILL_ACTIVE"
                assert any(row["pid"] == orphan.pid for row in report["orphan_processes"])
                assert orphan.is_running()
            else:
                assert report["reason"] == "FINAL_PROCESSES_STILL_ACTIVE"
                assert report["open_writers"] > 0


def test_unrelated_process_with_matching_pid_and_creation_time_cannot_authorize_shutdown(tmp_path):
    paths = _lane(tmp_path)
    config = shadow.CampaignConfig(db_path=paths.market_db)
    with _child("idle", tmp_path) as unrelated:
        created = psutil.Process(unrelated.pid).create_time()
        campaign._atomic_json(config.paths.state_file, {
            "supervisor_pid": unrelated.pid, "process_create_time": created, "state": "RUNNING",
        })
        campaign._atomic_json(config.paths.lock_file, {"pid": unrelated.pid})
        with _child("manager", tmp_path, "replacement", "clean") as replacement:
            assert replacement.wait(timeout=15) == 1
        assert unrelated.poll() is None
        assert not config.paths.stop_file.exists() and not config.paths.supervisor_stop_request.exists()
    report = campaign._read_json(paths.root / "reports/final-cleanup.json")
    assert report["reason"] == "FINAL_PROCESS_DIAGNOSTICS_UNAVAILABLE"


def test_unsampled_replay_store_retains_its_first_seen_sequence(tmp_path):
    paths = _lane(tmp_path)
    database = paths.replay_root / "solana" / "scratch.sqlite3"
    database.parent.mkdir(parents=True)
    with closing(sqlite3.connect(database)) as connection:
        connection.execute("CREATE TABLE sample(value)")
    first = _new_manager(paths)._checkpoint()
    assert database.as_posix() not in first["sqlite_integrity"]
    database.unlink()
    recovered = _new_manager(paths)._checkpoint()
    assert recovered["stores_seen"][campaign._store_identity(database.as_posix())] == first["publication_seq"]


def test_missing_ledger_table_leaves_prospective_decisions_unknown(tmp_path):
    paths = _lane(tmp_path)
    database = paths.runtime_root("solana") / "ledger" / "shadow-decisions.sqlite3"
    database.parent.mkdir(parents=True)
    with closing(sqlite3.connect(database)) as connection:
        connection.execute("CREATE TABLE unrelated(value)")
    report = _new_manager(paths)._checkpoint()
    assert report["corpora"]["prospective-v1"]["ledger_entries"] == "UNKNOWN"
    assert "PROSPECTIVE_DECISIONS_UNMEASURABLE" in report["readiness"]["blockers"]


if __name__ == "__main__":
    mode, root, *args = sys.argv[1:]
    handlers = {
        "owner": _owner, "publisher": _publisher, "readiness": _readiness_publisher,
        "recover": lambda root: _new_manager(_lane(root))._checkpoint() and 0,
        "disk_full": _disk_full, "supervisor": _synthetic_supervisor, "manager": _restartable_manager,
        "idle": lambda _: time.sleep(45),
    }
    sys.exit(handlers[mode](Path(root), *args))
