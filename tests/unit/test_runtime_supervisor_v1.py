"""Regression tests for portable Runtime Supervisor V1."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys

import pytest

from m3m3.runtime.control import RuntimeProcess
from m3m3.runtime.supervisor import (
    ExistingRuntimeError,
    RuntimeLock,
    RuntimeSupervisor,
    RuntimeSupervisorAlreadyRunning,
    RuntimeSupervisorConfig,
    SOLANA_USDC_MINT,
    assert_start_safe,
    build_service_commands,
    request_stop,
    supervisor_status,
)


class StopAwareProcess:
    def __init__(self, pid: int, stop_file: Path):
        self.pid = pid
        self.stop_file = stop_file

    def poll(self):
        return 0 if self.stop_file.is_file() else None


class ImmediateExitProcess:
    def __init__(self, pid: int, code: int = 9):
        self.pid = pid
        self.code = code

    def poll(self):
        return self.code


def config(tmp_path, **overrides):
    prospective = tmp_path / "prospective"
    cohort = prospective / "cohort_gmgn_v1"
    registry = prospective / "wallet_candidates.sqlite3"
    registry.parent.mkdir(parents=True, exist_ok=True)
    registry.write_bytes(b"fixture")
    return RuntimeSupervisorConfig(
        prospective_dir=overrides.pop("prospective_dir", prospective),
        cohort_dir=overrides.pop("cohort_dir", cohort),
        wallet_registry=overrides.pop("wallet_registry", registry),
        gecko_db=overrides.pop(
            "gecko_db",
            prospective / "gecko_shadow_v1.sqlite3",
        ),
        gecko_log=overrides.pop(
            "gecko_log",
            prospective / "gecko_shadow_v1.jsonl",
        ),
        runtime_dir=overrides.pop("runtime_dir", tmp_path / "runtime"),
        heartbeat_seconds=overrides.pop("heartbeat_seconds", 0.001),
        shutdown_timeout_seconds=overrides.pop(
            "shutdown_timeout_seconds",
            0.1,
        ),
        **overrides,
    )


def test_service_commands_reproduce_current_prospective_profile(tmp_path):
    cfg = config(tmp_path)
    commands = build_service_commands(cfg)

    assert set(commands) == {
        "gmgn-shadow-supervisor",
        "wallet-intelligence",
        "gecko-shadow",
    }
    for service in commands.values():
        assert service.command[0] == sys.executable
        assert service.command[1] == "-m"
        assert service.command[2] == service.module

    wallet = commands["wallet-intelligence"].command
    assert "--wallet-registry" in wallet
    assert "--quote-spl" in wallet
    assert wallet[wallet.index("--quote-spl") + 1] == SOLANA_USDC_MINT
    assert "--quote-native" in wallet
    assert wallet[wallet.index("--discovery-limit") + 1] == "100"
    assert wallet[wallet.index("--rpc-min-interval") + 1] == "1.5"
    assert wallet[wallet.index("--market-max-active-watches") + 1] == "60"
    assert wallet[wallet.index("--prewatch-mode") + 1] == "shadow-recent"
    assert wallet[wallet.index("--prewatch-limit") + 1] == "5"
    assert "--stop-file" in wallet
    assert "--wallet-rpc-mode" not in wallet
    assert "--wallet-rpc-work-db" not in wallet

    gecko = commands["gecko-shadow"].command
    assert gecko[gecko.index("--interval") + 1] == "30"
    assert gecko[gecko.index("--request-delay") + 1] == "12.5"
    assert "--stop-file" in gecko

    gmgn = commands["gmgn-shadow-supervisor"].command
    assert gmgn[gmgn.index("--trenches-interval") + 1] == "60"
    assert gmgn[gmgn.index("--enrichment-interval") + 1] == "300"
    assert gmgn[gmgn.index("--fusion-interval") + 1] == "30"
    assert gmgn[gmgn.index("--tokens-per-chain") + 1] == "5"
    assert gmgn[gmgn.index("--max-source-age-seconds") + 1] == "120"


def test_runtime_lock_prevents_second_live_master(tmp_path):
    cfg = config(tmp_path)
    first = RuntimeLock(cfg.paths.runtime_lock, pid=os.getpid())
    first.acquire()
    try:
        identity = json.loads(cfg.paths.runtime_lock.read_text(encoding="utf-8"))
        assert identity["pid"] == os.getpid()
        assert identity["owner_id"] == first.owner_id
        assert identity["process_create_time"] == first.process_create_time
        with pytest.raises(RuntimeSupervisorAlreadyRunning):
            RuntimeLock(cfg.paths.runtime_lock).acquire()
    finally:
        first.release()


def test_preflight_rejects_existing_runtime(monkeypatch, tmp_path):
    cfg = config(tmp_path)
    blocker = RuntimeProcess(
        pid=1234,
        parent_pid=1,
        service="gecko-shadow",
        module="m3m3.ingestion.gecko.shadow_v1",
        created_at_utc="2026-09-20T17:00:00Z",
        command=(
            "python",
            "-m",
            "m3m3.ingestion.gecko.shadow_v1",
            "run",
        ),
        status="running",
        username="tester",
    )
    monkeypatch.setattr(
        "m3m3.runtime.supervisor.existing_runtime_blockers",
        lambda: (blocker,),
    )

    with pytest.raises(
        ExistingRuntimeError,
        match="refusing duplicate startup",
    ):
        assert_start_safe(cfg)


def test_master_lifecycle_uses_cooperative_stop_and_no_shell(tmp_path):
    cfg = config(tmp_path)
    service_commands = build_service_commands(cfg)
    launches = []

    def popen(command, **kwargs):
        module = command[2]
        service = next(
            item
            for item in service_commands.values()
            if item.module == module
        )
        launches.append((command, kwargs, service.stop_file))
        return StopAwareProcess(7000 + len(launches), service.stop_file)

    def stop_after_heartbeat(_seconds):
        cfg.paths.runtime_stop.parent.mkdir(parents=True, exist_ok=True)
        cfg.paths.runtime_stop.write_text("stop\n", encoding="utf-8")

    supervisor = RuntimeSupervisor(
        cfg,
        popen_factory=popen,
        sleep=stop_after_heartbeat,
        preflight=lambda _cfg: None,
    )
    assert supervisor.run() == 0

    assert len(launches) == 3
    assert all("shell" not in kwargs for _, kwargs, _ in launches)
    assert all(kwargs["cwd"] for _, kwargs, _ in launches)
    assert all(kwargs["stdout"] is not None for _, kwargs, _ in launches)
    assert all(kwargs["stderr"] is not None for _, kwargs, _ in launches)
    assert all(stop_file.is_file() for _, _, stop_file in launches)
    assert not cfg.paths.runtime_lock.exists()

    status = supervisor_status(cfg)
    assert status["state"] == "STOPPED"
    assert all(
        item["state"] == "STOPPED"
        for item in status["services"].values()
    )


def test_child_failure_requests_stop_for_remaining_services(tmp_path):
    cfg = config(tmp_path)
    service_commands = build_service_commands(cfg)
    launches = []

    def popen(command, **_kwargs):
        module = command[2]
        service = next(
            item
            for item in service_commands.values()
            if item.module == module
        )
        launches.append(service)
        if len(launches) == 1:
            return ImmediateExitProcess(8001, 9)
        return StopAwareProcess(8000 + len(launches), service.stop_file)

    supervisor = RuntimeSupervisor(
        cfg,
        popen_factory=popen,
        sleep=lambda _seconds: None,
        preflight=lambda _cfg: None,
    )
    assert supervisor.run() == 1

    assert cfg.paths.gmgn_stop.is_file()
    assert cfg.paths.wallet_stop.is_file()
    assert cfg.paths.gecko_stop.is_file()
    status = supervisor_status(cfg)
    assert status["state"] == "FAILED"
    assert status["recent_errors"]


def test_stop_request_is_cooperative_and_state_driven(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    cfg.paths.runtime_dir.mkdir(parents=True, exist_ok=True)
    cfg.paths.runtime_state.write_text(
        """{
          "state": "RUNNING",
          "supervisor_pid": 321,
          "started_at_utc": "2026-09-20T17:00:00Z",
          "last_heartbeat_utc": "2026-09-20T17:00:01Z",
          "services": {},
          "recent_errors": []
        }""",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "m3m3.runtime.supervisor._pid_alive",
        lambda pid: pid == 321,
    )
    monkeypatch.setattr(
        "m3m3.runtime.supervisor.runtime_status",
        lambda: {
            "process_count": 1,
            "healthy_topology": False,
        },
    )

    result = request_stop(cfg)

    assert result["requested"] is True
    assert cfg.paths.runtime_stop.is_file()


def test_supervisor_source_has_no_windows_shell_or_force_kill():
    source = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "m3m3"
        / "runtime"
        / "supervisor.py"
    ).read_text(encoding="utf-8")

    assert "C:\\" not in source
    assert "shell=True" not in source
    assert ".kill(" not in source
    assert ".terminate(" not in source
