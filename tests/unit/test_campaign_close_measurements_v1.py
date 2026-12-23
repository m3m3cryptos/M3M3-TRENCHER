"""Close-time process/writer measurements and manager exit record.

``open_writers`` and ``orphan_processes`` used to be hardcoded ``0`` / ``[]``.
They are now measured, and reported as ``"UNKNOWN"`` when they cannot be.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import psutil
import pytest

from m3m3.campaign import prospective_calibration_campaign_v1 as module
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1,
    ProspectiveCalibrationCampaignV1,
    campaign_status_v1,
    create_campaign_v1,
    measure_manager_termination_v1,
)

HEAD = "a" * 40
T0 = "2026-01-01T00:00:00.000000Z"


class _FakeSupervisor:
    def __init__(self, pid: int = 999_999_001, running: bool = False) -> None:
        self.pid = pid
        self._running = running

    def poll(self):
        return None if self._running else 0


def _campaign(tmp_path: Path, name: str = "campaign-measure"):
    policy = CampaignPolicyV1(duration_seconds=60)
    paths = create_campaign_v1(
        name, policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=T0,
    )
    return paths, ProspectiveCalibrationCampaignV1(paths, policy)


def _market_database(paths) -> Path:
    paths.market_root.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(paths.market_db)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE durable(value INTEGER)")
        connection.commit()
    finally:
        connection.close()
    return paths.market_db


def test_unmeasurable_supervisor_reports_unknown_not_zero(tmp_path):
    paths, campaign = _campaign(tmp_path)
    _market_database(paths)
    assert campaign.market_process is None
    report = campaign._final_sqlite_cleanup()
    assert report["schema_version"].endswith("/v2")
    assert report["open_writers"] == "UNKNOWN"
    assert report["orphan_processes"] == "UNKNOWN"
    audit = report["process_audit"]
    assert audit["open_writers"]["status"] == "UNKNOWN"
    assert audit["orphan_processes"]["status"] == "UNKNOWN"
    assert audit["open_writers"]["reason"] == "MARKET_SUPERVISOR_NOT_OWNED_BY_THIS_MANAGER"


def test_quiet_close_measures_zero_writers_and_no_orphans(tmp_path, monkeypatch):
    paths, campaign = _campaign(tmp_path)
    # The pytest process may own unrelated children (console hosts, leaked
    # helpers); this test is about the report, not the host process tree.
    monkeypatch.setattr(module.psutil.Process, "children", lambda self, recursive=False: [])
    _market_database(paths)
    campaign.market_process = _FakeSupervisor(running=False)
    report = campaign._final_sqlite_cleanup()
    assert report["open_writers"] == 0
    assert report["orphan_processes"] == []
    assert report["process_audit"]["open_writers"]["status"] == "MEASURED"
    assert report["process_audit"]["open_writers"]["held_database_files"] == []
    assert report["process_audit"]["orphan_processes"]["status"] == "MEASURED"
    assert report["process_audit"]["orphan_processes"]["completeness"] == "LOWER_BOUND"
    assert report["process_audit"]["open_writers"]["completeness"] in {
        "LOWER_BOUND", "COMPLETE_FOR_SCOPE"}
    assert report["residual_sidecars"] == []


def test_running_supervisor_counts_as_writer_and_orphan(tmp_path):
    paths, campaign = _campaign(tmp_path)
    _market_database(paths)
    campaign.market_process = _FakeSupervisor(pid=4242, running=True)
    report = campaign._final_sqlite_cleanup()
    assert report["open_writers"] == 1
    assert [item["pid"] for item in report["orphan_processes"]] == [4242]


def test_open_database_handle_held_by_manager_is_counted(tmp_path):
    """Detection must really see a live SQLite handle, not just assume none."""
    paths, campaign = _campaign(tmp_path)
    database = _market_database(paths)
    campaign.market_process = _FakeSupervisor(running=False)
    held = sqlite3.connect(database)
    try:
        held.execute("SELECT count(*) FROM durable").fetchone()
        audit = campaign._measure_open_writers([paths.market_root])
    finally:
        held.close()
    assert audit["status"] == "MEASURED"
    assert audit["count"] >= 1
    assert any(item.endswith("market.sqlite3") or item.endswith(database.name)
               for item in audit["held_database_files"])


def test_live_child_process_is_reported_as_orphan(tmp_path):
    paths, campaign = _campaign(tmp_path)
    campaign.market_process = _FakeSupervisor(running=False)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not psutil.pid_exists(child.pid):
            time.sleep(0.05)
        audit = campaign._measure_orphan_processes()
        assert audit["status"] == "MEASURED"
        assert child.pid in [item["pid"] for item in audit["processes"]]
    finally:
        child.kill()
        child.wait(timeout=10)
    assert child.pid not in [
        item["pid"] for item in campaign._measure_orphan_processes()["processes"]
    ]


@pytest.mark.skipif(sys.platform != "win32", reason="Windows handle semantics")
def test_windows_exited_child_with_open_handle_is_exited():
    for _ in range(20):
        child = subprocess.Popen([sys.executable, "-c", "pass"])
        proc = psutil.Process(child.pid)
        child.wait(timeout=10)  # Popen keeps its process handle open
        assert module._child_has_exited_v1(proc) is True


@pytest.mark.skipif(sys.platform != "win32", reason="Windows handle semantics")
def test_windows_live_child_is_not_exited():
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        assert module._child_has_exited_v1(psutil.Process(child.pid)) is False
    finally:
        child.kill()
        child.wait(timeout=10)


def test_non_windows_helper_uses_wait_semantics(monkeypatch):
    if sys.platform == "win32":
        pytest.skip("POSIX branch")
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        assert module._child_has_exited_v1(psutil.Process(child.pid)) is False
    finally:
        child.kill()
        child.wait(timeout=10)


def _orphan_audit_with_helper(tmp_path, monkeypatch, helper):
    paths, campaign = _campaign(tmp_path)
    campaign.market_process = _FakeSupervisor(running=False)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    monkeypatch.setattr(module, "_child_has_exited_v1", helper)
    try:
        return child.pid, campaign._measure_orphan_processes()
    finally:
        child.kill()
        child.wait(timeout=10)


def test_exited_child_per_helper_is_not_reported(tmp_path, monkeypatch):
    pid, audit = _orphan_audit_with_helper(tmp_path, monkeypatch, lambda child: True)
    assert audit["status"] == "MEASURED"
    assert pid not in [item["pid"] for item in audit["processes"]]


def test_live_child_per_helper_is_reported(tmp_path, monkeypatch):
    pid, audit = _orphan_audit_with_helper(tmp_path, monkeypatch, lambda child: False)
    assert audit["status"] == "MEASURED"
    assert pid in [item["pid"] for item in audit["processes"]]


def test_helper_oserror_yields_unknown(tmp_path, monkeypatch):
    def failing(child):
        raise OSError(5, "access denied")

    _, audit = _orphan_audit_with_helper(tmp_path, monkeypatch, failing)
    assert audit["status"] == "UNKNOWN"
    assert audit["processes"] == "UNKNOWN"


def test_psutil_failure_yields_unknown_never_zero(tmp_path, monkeypatch):
    paths, campaign = _campaign(tmp_path)
    campaign.market_process = _FakeSupervisor(running=False)

    def broken(*args, **kwargs):
        raise psutil.AccessDenied(pid=1)

    monkeypatch.setattr(module.psutil.Process, "open_files", broken)
    monkeypatch.setattr(module.psutil.Process, "children", broken)
    writers = campaign._measure_open_writers([paths.market_root])
    orphans = campaign._measure_orphan_processes()
    assert writers["status"] == "UNKNOWN" and writers["count"] == "UNKNOWN"
    assert orphans["status"] == "UNKNOWN" and orphans["processes"] == "UNKNOWN"


def _feature_database(path: Path, rows: list[tuple[str, str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute(
            """CREATE TABLE feature_evidence_snapshot_v1(
                   snapshot_id TEXT, acquisition_id TEXT, component_name TEXT,
                   availability TEXT, evaluated_at_utc TEXT, observed_at_utc TEXT,
                   source_cutoff_utc TEXT, payload_json TEXT)"""
        )
        for index, (acquisition, component, availability) in enumerate(rows):
            connection.execute(
                "INSERT INTO feature_evidence_snapshot_v1 VALUES(?,?,?,?,?,?,?,?)",
                (f"s{index}", acquisition, component, availability, T0, T0, T0, "{}"),
            )
        connection.commit()
    finally:
        connection.close()


def test_pending_durable_work_counts_placeholders_unresolved_counts_open_work(tmp_path):
    """Append-only: a PENDING placeholder stays after its final row arrives."""
    paths, campaign = _campaign(tmp_path)
    _feature_database(paths.feature_root / "feature-evidence.sqlite3", [
        ("acq-1", "holder", "PENDING"), ("acq-1", "holder", "AVAILABLE"),
        ("acq-1", "wallet", "PENDING"), ("acq-1", "wallet", "MISSING"),
        ("acq-2", "holder", "PENDING"),
    ])
    campaign.market_process = _FakeSupervisor(running=False)
    report = campaign._final_sqlite_cleanup()
    assert report["pending_durable_work"] == 3      # every placeholder row
    assert report["unresolved_pending_work"] == 1   # only acq-2/holder has no final


def test_manager_exit_record_makes_termination_verifiable(tmp_path):
    paths, campaign = _campaign(tmp_path)
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        create_time = module._process_create_time(process.pid)
        paths.manager_pid.parent.mkdir(parents=True, exist_ok=True)
        paths.manager_pid.write_text(json.dumps({
            "pid": process.pid, "process_create_time": create_time,
        }), encoding="utf-8")
        assert measure_manager_termination_v1(
            json.loads(paths.manager_pid.read_text(encoding="utf-8")))["status"] == "RUNNING"
    finally:
        process.kill()
        process.wait(timeout=10)
    # The record belongs to a manager pid; stamp it as that manager would.
    record = json.loads(paths.manager_pid.read_text(encoding="utf-8"))
    record["pid"] = module.os.getpid()
    paths.manager_pid.write_text(json.dumps(record), encoding="utf-8")
    campaign._record_manager_exit(exit_code=0)
    stamped = json.loads(paths.manager_pid.read_text(encoding="utf-8"))
    assert stamped["exit"]["exit_code"] == 0
    # Same record, but for the (now dead) child process: TERMINATED.
    stamped["pid"] = process.pid
    stamped["process_create_time"] = create_time
    result = measure_manager_termination_v1(stamped)
    assert result["status"] == "TERMINATED"
    assert result["exit"]["exit_code"] == 0


def test_access_denied_or_corrupt_records_are_unknown_not_terminated(monkeypatch):
    record = {"pid": 1234, "process_create_time": 1.0, "exit": {"exit_code": 0}}

    def denied(pid):
        raise psutil.AccessDenied(pid=pid)

    monkeypatch.setattr(module.psutil, "Process", denied)
    assert measure_manager_termination_v1(record)["status"] == "UNKNOWN"
    monkeypatch.undo()
    corrupt = {"pid": psutil.Process().pid, "process_create_time": "garbage",
               "exit": {"exit_code": 0}}
    assert measure_manager_termination_v1(corrupt)["status"] == "UNKNOWN"
    assert measure_manager_termination_v1({"pid": "x", "exit": {}})["status"] == "UNKNOWN"


def test_exit_record_is_not_stamped_on_another_managers_record(tmp_path):
    paths, campaign = _campaign(tmp_path)
    paths.manager_pid.parent.mkdir(parents=True, exist_ok=True)
    paths.manager_pid.write_text(json.dumps({"pid": 999_999_001}), encoding="utf-8")
    campaign._record_manager_exit(exit_code=1)
    assert "exit" not in json.loads(paths.manager_pid.read_text(encoding="utf-8"))


def test_dead_manager_without_exit_record_is_unknown_not_terminated():
    result = measure_manager_termination_v1({"pid": 999_999_001})
    assert result == {"status": "UNKNOWN", "pid": 999_999_001, "reason": "NO_EXIT_RECORD"}


def test_reused_pid_is_not_mistaken_for_the_manager():
    me = psutil.Process()
    record = {
        "pid": me.pid, "process_create_time": me.create_time() - 3600,
        "exit": {"exit_code": 0},
    }
    assert measure_manager_termination_v1(record)["status"] == "TERMINATED"


def test_status_reports_manager_termination(tmp_path):
    paths, campaign = _campaign(tmp_path)
    paths.manager_pid.parent.mkdir(parents=True, exist_ok=True)
    paths.manager_pid.write_text(json.dumps({"pid": 999_999_001}), encoding="utf-8")
    status = campaign_status_v1(paths)
    assert status["manager_termination"]["status"] == "UNKNOWN"


def test_run_records_exit_even_when_the_run_fails(tmp_path, monkeypatch):
    paths, campaign = _campaign(tmp_path)

    def boom():
        raise RuntimeError("market start failed")

    monkeypatch.setattr(campaign, "_start_market", boom)
    monkeypatch.setattr(campaign, "_stop_market", lambda: None)
    assert campaign.run() == 1
    record = json.loads(paths.manager_pid.read_text(encoding="utf-8"))
    assert record["exit"]["exit_code"] == 1
    assert record["exit"]["lifecycle_state"] == "FAILED"
    assert record["process_create_time"] is not None
    assert measure_manager_termination_v1(record)["status"] in {"RUNNING"}  # this very process


def test_exited_child_still_enumerated_is_not_an_orphan(tmp_path, monkeypatch):
    """Windows keeps an exited child enumerable while a handle is open."""
    paths, campaign = _campaign(tmp_path)
    campaign.market_process = _FakeSupervisor(running=False)

    class _Child:
        def __init__(self, pid, exited):
            self.pid, self._exited = pid, exited

        def status(self):
            return psutil.STATUS_RUNNING

        def wait(self, timeout=None):
            if self._exited:
                return 0
            raise psutil.TimeoutExpired(timeout)

        def name(self):
            return "python"

        def create_time(self):
            return 0.0

    class _Me:
        def children(self, recursive=False):
            return [_Child(111, exited=True), _Child(222, exited=False)]

    monkeypatch.setattr(psutil, "Process", lambda *args: _Me())
    # The fakes are not real processes, so the exit check is driven through the
    # helper's POSIX contract (wait(timeout=0)) on every OS; the Windows handle
    # path is exercised against real processes in the tests below.
    def _wait_contract(child):
        try:
            child.wait(timeout=0)
            return True
        except psutil.TimeoutExpired:
            return False

    monkeypatch.setattr(module, "_child_has_exited_v1", _wait_contract)
    audit = campaign._measure_orphan_processes()
    assert audit["status"] == "MEASURED"
    assert [item["pid"] for item in audit["processes"]] == [222]


class _OsNameProxy:
    """Stands in for the module's ``os`` with a chosen ``os.name``, nothing else."""

    def __init__(self, name):
        self.name = name

    def __getattr__(self, attr):
        return getattr(os, attr)


class _ConsoleChild:
    def __init__(self, pid, name, ppid):
        self.pid, self._name, self._ppid = pid, name, ppid

    def status(self):
        return psutil.STATUS_RUNNING

    def name(self):
        return self._name

    def ppid(self):
        return self._ppid

    def create_time(self):
        return 0.0


def _orphan_audit_with_children(tmp_path, monkeypatch, *, os_name, children):
    paths, campaign = _campaign(tmp_path)
    campaign.market_process = _FakeSupervisor(running=False)

    class _Me:
        def children(self, recursive=False):
            return children

    monkeypatch.setattr(psutil, "Process", lambda *args: _Me())
    monkeypatch.setattr(module, "_child_has_exited_v1", lambda child: False)
    monkeypatch.setattr(module, "os", _OsNameProxy(os_name))
    return campaign._measure_orphan_processes()


def test_own_windows_console_host_is_ignored_and_recorded(tmp_path, monkeypatch):
    own = os.getpid()
    audit = _orphan_audit_with_children(tmp_path, monkeypatch, os_name="nt", children=[
        _ConsoleChild(18908, "conhost.exe", own),
        _ConsoleChild(19001, "CONHOST.EXE", own),
        _ConsoleChild(20001, "python.exe", own),
    ])
    assert audit["status"] == "MEASURED"
    assert [item["pid"] for item in audit["processes"]] == [20001]
    assert audit["ignored_console_hosts"] == [
        {"pid": 18908, "name": "conhost.exe"},
        {"pid": 19001, "name": "CONHOST.EXE"},
    ]


def test_windows_conhost_with_other_parent_is_still_counted(tmp_path, monkeypatch):
    audit = _orphan_audit_with_children(tmp_path, monkeypatch, os_name="nt", children=[
        _ConsoleChild(30001, "conhost.exe", os.getpid() + 999999),
    ])
    assert audit["status"] == "MEASURED"
    assert [item["pid"] for item in audit["processes"]] == [30001]
    assert audit["ignored_console_hosts"] == []


def test_non_windows_conhost_named_child_is_not_exempted(tmp_path, monkeypatch):
    audit = _orphan_audit_with_children(tmp_path, monkeypatch, os_name="posix", children=[
        _ConsoleChild(40001, "conhost.exe", os.getpid()),
    ])
    assert audit["status"] == "MEASURED"
    assert [item["pid"] for item in audit["processes"]] == [40001]
    assert audit["ignored_console_hosts"] == []


def test_windows_python_child_is_still_counted(tmp_path, monkeypatch):
    audit = _orphan_audit_with_children(tmp_path, monkeypatch, os_name="nt", children=[
        _ConsoleChild(50001, "python.exe", os.getpid()),
    ])
    assert [item["pid"] for item in audit["processes"]] == [50001]
    assert audit["ignored_console_hosts"] == []
