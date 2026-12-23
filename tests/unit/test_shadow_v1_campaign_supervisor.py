from __future__ import annotations

from contextlib import closing
import os
from pathlib import Path
import sys

import pytest

from m3m3.campaign.shadow_v1 import (
    CampaignConfig,
    CampaignLock,
    ShadowV1Supervisor,
    SupervisorAlreadyRunning,
    WorkerDiedError,
    _read_db_summary,
    build_worker_commands,
    campaign_status,
    request_stop,
    write_json_atomic,
)
from m3m3.storage.shadow_v1 import open_shadow_v1


class StopAwareProcess:
    def __init__(self, pid: int, stop_file: Path):
        self.pid = pid
        self.stop_file = stop_file

    def poll(self):
        return 0 if self.stop_file.is_file() else None


class ImmediateExitProcess:
    def __init__(self, pid: int):
        self.pid = pid

    def poll(self):
        return 7


def _config(tmp_path, **overrides):
    return CampaignConfig(
        db_path=overrides.pop("db_path", tmp_path / "campaign.sqlite"),
        heartbeat_interval_seconds=overrides.pop("heartbeat_interval_seconds", 0.001),
        shutdown_timeout_seconds=overrides.pop("shutdown_timeout_seconds", 0.1),
        **overrides,
    )


def test_config_resolves_relative_paths_and_worker_commands_use_sys_executable(tmp_path, monkeypatch):
    monkeypatch.delenv("GMGN_API_KEY", raising=False)
    monkeypatch.chdir(tmp_path)
    config = CampaignConfig(db_path=Path("relative") / "campaign.sqlite")
    resolved = config.resolved()
    assert resolved.paths.db_path == (tmp_path / "relative" / "campaign.sqlite").resolve()
    commands = build_worker_commands(config)
    assert set(commands) == {"native", "fusion"}
    for worker in commands.values():
        assert worker.command[0] == sys.executable
        assert worker.command[1:3] == ("-m", worker.command[2])
        assert "--stop-file" in worker.command


def test_gmgn_auto_mode_only_adds_optional_workers_when_key_exists(tmp_path, monkeypatch):
    monkeypatch.setenv("GMGN_API_KEY", "fixture-key-never-logged")
    commands = build_worker_commands(_config(tmp_path))

    assert set(commands) == {"native", "trenches", "enrichment", "fusion"}
    serialized = " ".join(
        part for worker in commands.values() for part in worker.command
    )
    assert "fixture-key-never-logged" not in serialized


def test_disabled_gmgn_does_not_require_key_and_all_disabled_fails_closed(tmp_path, monkeypatch):
    monkeypatch.delenv("GMGN_API_KEY", raising=False)
    commands = build_worker_commands(_config(tmp_path, gmgn_mode="disabled"))
    assert set(commands) == {"native", "fusion"}

    with pytest.raises(ValueError, match="ALL_DISCOVERY_PROVIDERS_UNAVAILABLE"):
        build_worker_commands(_config(
            tmp_path, native_enabled=False, gmgn_mode="disabled",
        ))


def test_campaign_lock_prevents_duplicate_live_supervisors(tmp_path):
    path = tmp_path / "campaign.lock"
    first = CampaignLock(path, pid=os.getpid())
    first.acquire()
    try:
        with pytest.raises(SupervisorAlreadyRunning):
            CampaignLock(path).acquire()
    finally:
        first.release()


def test_supervisor_lifecycle_is_cooperative_restart_safe_and_never_uses_shell(tmp_path, monkeypatch):
    monkeypatch.delenv("GMGN_API_KEY", raising=False)
    config = _config(tmp_path)
    commands = []

    def popen(command, **kwargs):
        commands.append((command, kwargs))
        stop_file = Path(command[command.index("--stop-file") + 1])
        return StopAwareProcess(5000 + len(commands), stop_file)

    def stop_after_first_heartbeat(_seconds):
        config.paths.stop_file.write_text("stop\n", encoding="utf-8")

    assert ShadowV1Supervisor(config, popen_factory=popen, sleep=stop_after_first_heartbeat).run() == 0
    assert len(commands) == 2
    assert all(command[0] == sys.executable for command, _ in commands)
    assert all("shell" not in kwargs for _, kwargs in commands)
    assert not config.paths.lock_file.exists()
    status = campaign_status(config)
    assert status["supervisor"]["state"] == "STOPPED"
    assert all(worker["state"] == "STOPPED" for worker in status["workers"].values())
    assert status["database"]["provider_health"]["providers"]["gmgn_discovery"]["status"] == "DISABLED"
    assert status["database"]["provider_health"]["providers"]["gmgn_enrichment"]["status"] == "DISABLED"
    assert status["database"]["source_telemetry"]["discovery_provider_status"] == {
        "gmgn_discovery": "DISABLED",
        "gmgn_enrichment": "DISABLED",
    }
    assert [
        warning["code"]
        for warning in status["database"]["provider_health"]["warnings"]
    ] == ["GMGN_PROVIDER_DISABLED"]


def test_supervisor_reports_unexpected_worker_death_without_hiding_it(tmp_path):
    config = _config(tmp_path)

    def popen(_command, **_kwargs):
        return ImmediateExitProcess(6000)

    with pytest.raises(WorkerDiedError, match="worker exited unexpectedly"):
        ShadowV1Supervisor(config, popen_factory=popen).run()
    status = campaign_status(config)
    assert status["supervisor"]["state"] == "FAILED"
    assert status["supervisor"]["recent_errors"]


def test_stop_request_and_status_are_safe_after_a_stale_restart_state(tmp_path):
    config = _config(tmp_path)
    write_json_atomic(config.paths.state_file, {
        "state": "RUNNING",
        "supervisor_pid": 99999999,
        "workers": {name: {"state": "RUNNING", "pid": 99999999} for name in ("native", "trenches", "enrichment", "fusion")},
        "recent_errors": [],
    })
    stale = campaign_status(config)
    assert stale["supervisor"]["state"] == "STOPPED"
    assert all(worker["state"] == "EXITED" for worker in stale["workers"].values())
    result = request_stop(config)
    assert not result["requested"]
    assert not config.paths.stop_file.exists()


def test_core_supervisor_has_no_windows_literal_or_shell_true():
    source = (Path(__file__).resolve().parents[2] / "src" / "m3m3" / "campaign" / "shadow_v1.py").read_text(encoding="utf-8")
    assert "C:\\" not in source
    assert "shell=True" not in source
    assert "os.kill(" not in source

@pytest.mark.skipif(os.name != "nt", reason="Windows extended path syntax")
def test_status_reads_market_database_with_windows_extended_path(tmp_path):
    database = tmp_path / "market #1.sqlite"
    with closing(open_shadow_v1(database)):
        pass
    extended = Path("\\\\?\\" + str(database))
    assert _read_db_summary(extended)["available"] is True
