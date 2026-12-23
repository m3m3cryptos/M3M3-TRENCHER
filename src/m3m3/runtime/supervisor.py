"""Portable top-level supervisor for the active M3M3 research runtime.

The supervisor owns only process lifecycle. It launches the existing GMGN
Shadow supervisor, Wallet Intelligence campaign and Gecko Shadow collector as
unchanged child entry points. Business logic remains in those modules.

Startup is fail-closed: if another known M3M3 runtime process already exists,
this supervisor refuses to launch anything. Shutdown is cooperative through
stop files; V1 never force-kills a child process.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
from uuid import uuid4

from m3m3.core.config import DATA_DIR, PROJECT_DIR, subprocess_environment
from m3m3.runtime.control import discover_processes, runtime_status
from m3m3.core.atomic_replace_v1 import replace_with_retry


SCHEMA_VERSION = "m3m3-runtime-supervisor/v1"
SOLANA_USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"

DEFAULT_PROSPECTIVE_DIR = DATA_DIR / "prospective"
DEFAULT_COHORT_DIR = DEFAULT_PROSPECTIVE_DIR / "cohort_gmgn_v1"
DEFAULT_WALLET_REGISTRY = DEFAULT_PROSPECTIVE_DIR / "wallet_candidates.sqlite3"
DEFAULT_GECKO_DB = DEFAULT_PROSPECTIVE_DIR / "gecko_shadow_v1.sqlite3"
DEFAULT_GECKO_LOG = DEFAULT_PROSPECTIVE_DIR / "gecko_shadow_v1.jsonl"
DEFAULT_RUNTIME_DIR = DATA_DIR / "runtime"

DEFAULT_HEARTBEAT_SECONDS = 2.0
DEFAULT_SHUTDOWN_TIMEOUT_SECONDS = 60.0


class ExistingRuntimeError(RuntimeError):
    """Raised when startup would duplicate an existing M3M3 runtime."""


class RuntimeSupervisorAlreadyRunning(RuntimeError):
    """Raised when another live top-level supervisor owns the lock."""


@dataclass(frozen=True)
class RuntimePaths:
    prospective_dir: Path
    cohort_dir: Path
    wallet_registry: Path
    gecko_db: Path
    gecko_log: Path
    runtime_dir: Path
    runtime_lock: Path
    runtime_state: Path
    runtime_stop: Path
    gmgn_stop: Path
    wallet_stop: Path
    gecko_stop: Path

    @classmethod
    def from_config(cls, config: "RuntimeSupervisorConfig") -> "RuntimePaths":
        prospective = config.prospective_dir.expanduser().resolve()
        cohort = config.cohort_dir.expanduser().resolve()
        runtime = config.runtime_dir.expanduser().resolve()
        gecko_db = config.gecko_db.expanduser().resolve()
        return cls(
            prospective_dir=prospective,
            cohort_dir=cohort,
            wallet_registry=config.wallet_registry.expanduser().resolve(),
            gecko_db=gecko_db,
            gecko_log=config.gecko_log.expanduser().resolve(),
            runtime_dir=runtime,
            runtime_lock=runtime / "m3m3_runtime.lock",
            runtime_state=runtime / "m3m3_runtime.json",
            runtime_stop=runtime / "m3m3_runtime.stop",
            gmgn_stop=cohort / "shadow.stop",
            wallet_stop=cohort / "wallet_intelligence.stop",
            gecko_stop=gecko_db.with_suffix(".stop"),
        )


@dataclass(frozen=True)
class RuntimeSupervisorConfig:
    prospective_dir: Path = DEFAULT_PROSPECTIVE_DIR
    cohort_dir: Path = DEFAULT_COHORT_DIR
    wallet_registry: Path = DEFAULT_WALLET_REGISTRY
    gecko_db: Path = DEFAULT_GECKO_DB
    gecko_log: Path = DEFAULT_GECKO_LOG
    runtime_dir: Path = DEFAULT_RUNTIME_DIR
    heartbeat_seconds: float = DEFAULT_HEARTBEAT_SECONDS
    shutdown_timeout_seconds: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS

    def __post_init__(self) -> None:
        if self.heartbeat_seconds <= 0:
            raise ValueError("heartbeat_seconds must be positive")
        if self.shutdown_timeout_seconds <= 0:
            raise ValueError("shutdown_timeout_seconds must be positive")

    @property
    def paths(self) -> RuntimePaths:
        return RuntimePaths.from_config(self)


@dataclass(frozen=True)
class RuntimeServiceCommand:
    name: str
    module: str
    command: tuple[str, ...]
    stop_file: Path
    log_file: Path


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(
        timespec="seconds"
    ).replace("+00:00", "Z")


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(
        f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp"
    )
    try:
        temporary.write_text(
            json.dumps(payload, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        replace_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _pid_alive(pid: int | None) -> bool:
    if pid is None or pid <= 0:
        return False
    try:
        import psutil

        process = psutil.Process(pid)
        return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except psutil.AccessDenied:
        return True


def _process_create_time(pid: int | None) -> float | None:
    if pid is None or pid <= 0:
        return None
    try:
        import psutil

        return float(psutil.Process(pid).create_time())
    except (psutil.NoSuchProcess, psutil.ZombieProcess, psutil.AccessDenied):
        return None


class RuntimeLock:
    """Portable create-file lock with stale-owner recovery."""

    def __init__(self, path: Path, *, pid: int | None = None) -> None:
        self.path = path
        self.pid = os.getpid() if pid is None else pid
        self.process_create_time = _process_create_time(self.pid)
        if self.process_create_time is None:
            raise RuntimeSupervisorAlreadyRunning(
                f"cannot establish runtime lock owner identity pid={self.pid}"
            )
        self.owner_id = uuid4().hex
        self.acquired = False

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                descriptor = os.open(
                    self.path,
                    os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                )
            except FileExistsError:
                existing = _read_json(self.path) or {}
                existing_pid = existing.get("pid")
                if isinstance(existing_pid, int) and _pid_alive(existing_pid):
                    existing_birth = existing.get("process_create_time")
                    current_birth = _process_create_time(existing_pid)
                    if not isinstance(existing_birth, (int, float)) or current_birth is None:
                        raise RuntimeSupervisorAlreadyRunning(
                            "runtime supervisor lock owner identity is ambiguous "
                            f"pid={existing_pid}"
                        )
                    if float(existing_birth) != current_birth:
                        raise RuntimeSupervisorAlreadyRunning(
                            "runtime supervisor lock PID was reused; manual "
                            f"reconciliation required pid={existing_pid}"
                        )
                    raise RuntimeSupervisorAlreadyRunning(
                        f"runtime supervisor already running pid={existing_pid}"
                    )
                self.path.unlink(missing_ok=True)
                continue
            try:
                os.write(
                    descriptor,
                    json.dumps({
                        "pid": self.pid,
                        "owner_id": self.owner_id,
                        "process_create_time": self.process_create_time,
                    }).encode("utf-8"),
                )
            finally:
                os.close(descriptor)
            self.acquired = True
            return
        raise RuntimeSupervisorAlreadyRunning(
            "unable to acquire runtime supervisor lock"
        )

    def release(self) -> None:
        if not self.acquired:
            return
        existing = _read_json(self.path) or {}
        if existing.get("owner_id") == self.owner_id:
            self.path.unlink(missing_ok=True)
        self.acquired = False

    def __enter__(self) -> "RuntimeLock":
        self.acquire()
        return self

    def __exit__(self, *_: object) -> None:
        self.release()


def build_service_commands(
    config: RuntimeSupervisorConfig,
) -> dict[str, RuntimeServiceCommand]:
    """Build the current validated prospective runtime profile."""
    paths = config.paths
    cohort = paths.cohort_dir
    runtime = paths.runtime_dir

    gmgn = RuntimeServiceCommand(
        name="gmgn-shadow-supervisor",
        module="m3m3.campaign.shadow_v1",
        stop_file=paths.gmgn_stop,
        log_file=runtime / "gmgn-shadow-supervisor.log",
        command=(
            sys.executable,
            "-m",
            "m3m3.campaign.shadow_v1",
            "run",
            "--db",
            str(cohort / "shadow.sqlite3"),
            "--trenches-interval",
            "60",
            "--enrichment-interval",
            "300",
            "--fusion-interval",
            "30",
            "--tokens-per-chain",
            "5",
            "--max-source-age-seconds",
            "120",
        ),
    )

    wallet = RuntimeServiceCommand(
        name="wallet-intelligence",
        module="m3m3.campaign.wallet_intelligence_v1",
        stop_file=paths.wallet_stop,
        log_file=runtime / "wallet-intelligence.log",
        command=(
            sys.executable,
            "-m",
            "m3m3.campaign.wallet_intelligence_v1",
            "run",
            "--wallet-registry",
            str(paths.wallet_registry),
            "--wallet-registry-chain",
            "solana:mainnet",
            "--quote-spl",
            SOLANA_USDC_MINT,
            "--quote-native",
            "--activity-db",
            str(cohort / "activity.sqlite3"),
            "--trade-db",
            str(cohort / "trades.sqlite3"),
            "--transfer-db",
            str(cohort / "transfers.sqlite3"),
            "--lineage-db",
            str(cohort / "lineages.sqlite3"),
            "--targeted-watch-db",
            str(cohort / "market_watches.sqlite3"),
            "--shadow-db",
            str(cohort / "shadow.sqlite3"),
            "--campaign-state",
            str(cohort / "campaign_state.json"),
            "--campaign-log",
            str(cohort / "campaign.jsonl"),
            "--commitment",
            "confirmed",
            "--market-provider",
            "gmgn-token-info",
            "--fusion-mode",
            "external",
            "--discovery-limit",
            "100",
            "--discovery-pages",
            "10",
            "--rpc-min-interval",
            "1.5",
            "--poll-seconds",
            "10",
            "--market-cadence-seconds",
            "60",
            "--market-duration-seconds",
            "2100",
            "--market-max-active-watches",
            "60",
            "--market-max-attempts-per-cycle",
            "10",
            "--market-provider-min-interval",
            "2.0",
            "--prewatch-mode",
            "shadow-recent",
            "--prewatch-limit",
            "5",
            "--prewatch-lookback-seconds",
            "300",
            "--prewatch-duration-seconds",
            "300",
            "--prewatch-chain",
            "solana:mainnet",
            "--stop-file",
            str(paths.wallet_stop),
        ),
    )

    gecko = RuntimeServiceCommand(
        name="gecko-shadow",
        module="m3m3.ingestion.gecko.shadow_v1",
        stop_file=paths.gecko_stop,
        log_file=runtime / "gecko-shadow.log",
        command=(
            sys.executable,
            "-m",
            "m3m3.ingestion.gecko.shadow_v1",
            "run",
            "--db",
            str(paths.gecko_db),
            "--log",
            str(paths.gecko_log),
            "--interval",
            "30",
            "--request-delay",
            "12.5",
            "--limit-per-view",
            "20",
            "--stop-file",
            str(paths.gecko_stop),
        ),
    )

    return {
        gmgn.name: gmgn,
        wallet.name: wallet,
        gecko.name: gecko,
    }


def existing_runtime_blockers() -> tuple[Any, ...]:
    """Return known M3M3 processes other than this supervisor itself."""
    own_pid = os.getpid()
    return tuple(
        process
        for process in discover_processes()
        if process.pid != own_pid
    )


def assert_start_safe(config: RuntimeSupervisorConfig) -> None:
    blockers = existing_runtime_blockers()
    if blockers:
        summary = ", ".join(
            f"{item.service}:{item.pid}" for item in blockers
        )
        raise ExistingRuntimeError(
            "existing M3M3 runtime detected; refusing duplicate startup: "
            + summary
        )
    paths = config.paths
    if not paths.wallet_registry.is_file():
        raise ValueError(
            f"wallet registry not found: {paths.wallet_registry}"
        )


@contextmanager
def _signal_handlers(on_signal: Callable[[int], None]) -> Iterator[None]:
    installed: dict[int, Any] = {}
    try:
        for name in ("SIGINT", "SIGTERM"):
            candidate = getattr(signal, name, None)
            if candidate is None:
                continue
            installed[candidate] = signal.getsignal(candidate)
            signal.signal(
                candidate,
                lambda signum, _frame: on_signal(signum),
            )
        yield
    finally:
        for candidate, previous in installed.items():
            signal.signal(candidate, previous)


class RuntimeSupervisor:
    """Own the three top-level M3M3 research services."""

    def __init__(
        self,
        config: RuntimeSupervisorConfig = RuntimeSupervisorConfig(),
        *,
        popen_factory: Callable[..., Any] = subprocess.Popen,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        preflight: Callable[[RuntimeSupervisorConfig], None] = assert_start_safe,
    ) -> None:
        self.config = config
        self.paths = config.paths
        self.popen_factory = popen_factory
        self.sleep = sleep
        self.monotonic = monotonic
        self.preflight = preflight
        self.processes: dict[str, Any] = {}
        self.log_handles: dict[str, Any] = {}
        self.service_state: dict[str, dict[str, Any]] = {}
        self.started_at_utc: str | None = None
        self.shutdown_reason: str | None = None
        self.recent_errors: list[str] = []

    def _record_error(self, message: str) -> None:
        self.recent_errors.append(message)
        del self.recent_errors[:-10]

    def _state_payload(self, state: str) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "state": state,
            "supervisor_pid": os.getpid(),
            "started_at_utc": self.started_at_utc,
            "last_heartbeat_utc": utc_now_iso(),
            "shutdown_reason": self.shutdown_reason,
            "services": self.service_state,
            "recent_errors": list(self.recent_errors),
        }

    def _write_state(self, state: str) -> None:
        _write_json_atomic(
            self.paths.runtime_state,
            self._state_payload(state),
        )

    def _clear_stop_files(self) -> None:
        for path in (
            self.paths.runtime_stop,
            self.paths.gmgn_stop,
            self.paths.wallet_stop,
            self.paths.gecko_stop,
        ):
            path.unlink(missing_ok=True)

    def _request_child_stop(self) -> None:
        for command in build_service_commands(self.config).values():
            command.stop_file.parent.mkdir(parents=True, exist_ok=True)
            command.stop_file.write_text(
                "cooperative-stop-requested\n",
                encoding="utf-8",
            )

    def _start_services(self) -> None:
        self.paths.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.paths.cohort_dir.mkdir(parents=True, exist_ok=True)
        self._clear_stop_files()
        self.started_at_utc = utc_now_iso()
        env = subprocess_environment()

        for name, service in build_service_commands(self.config).items():
            handle = service.log_file.open(
                "a",
                encoding="utf-8",
                buffering=1,
            )
            self.log_handles[name] = handle
            try:
                process = self.popen_factory(
                    list(service.command),
                    cwd=str(PROJECT_DIR),
                    env=env,
                    stdout=handle,
                    stderr=subprocess.STDOUT,
                )
            except Exception:
                handle.close()
                self.log_handles.pop(name, None)
                raise
            self.processes[name] = process
            self.service_state[name] = {
                "state": "RUNNING",
                "pid": int(process.pid),
                "module": service.module,
                "command": list(service.command),
                "log_file": str(service.log_file),
                "stop_file": str(service.stop_file),
                "started_at_utc": utc_now_iso(),
                "last_exit_code": None,
                "last_error": None,
            }
            self._write_state("STARTING")

        self._write_state("RUNNING")

    def _check_services(self) -> str | None:
        for name, process in self.processes.items():
            exit_code = process.poll()
            if exit_code is None:
                continue
            message = (
                f"top-level service exited unexpectedly "
                f"name={name} exit_code={exit_code}"
            )
            self.service_state[name].update({
                "state": "FAILED",
                "last_exit_code": exit_code,
                "last_error": message,
            })
            self._record_error(message)
            self.shutdown_reason = "child_failure"
            self._write_state("FAILED")
            return message
        return None

    def _cooperative_shutdown(self, final_state: str) -> bool:
        self.paths.runtime_stop.parent.mkdir(parents=True, exist_ok=True)
        self.paths.runtime_stop.write_text(
            "cooperative-stop-requested\n",
            encoding="utf-8",
        )
        self._request_child_stop()
        self._write_state("STOPPING")

        deadline = self.monotonic() + self.config.shutdown_timeout_seconds
        remaining = set(self.processes)
        clean = True

        while remaining and self.monotonic() < deadline:
            for name in tuple(remaining):
                exit_code = self.processes[name].poll()
                if exit_code is None:
                    continue
                clean_exit = exit_code in {0, 130}
                self.service_state[name].update({
                    "state": "STOPPED" if clean_exit else "FAILED",
                    "last_exit_code": exit_code,
                })
                if not clean_exit:
                    clean = False
                    self._record_error(
                        f"service exited during shutdown "
                        f"name={name} exit_code={exit_code}"
                    )
                remaining.remove(name)
            if remaining:
                self.sleep(
                    min(
                        1.0,
                        max(0.0, deadline - self.monotonic()),
                    )
                )

        if remaining:
            clean = False
            for name in sorted(remaining):
                self.service_state[name].update({
                    "state": "STOP_TIMEOUT",
                    "last_error": "cooperative shutdown timeout",
                })
            self._record_error(
                "cooperative shutdown timed out for: "
                + ", ".join(sorted(remaining))
            )

        self._write_state(final_state if clean else "FAILED")
        return clean

    def _close_logs(self) -> None:
        for handle in self.log_handles.values():
            try:
                handle.close()
            except OSError:
                pass
        self.log_handles.clear()

    def run(self) -> int:
        with RuntimeLock(self.paths.runtime_lock):
            self.preflight(self.config)

            def on_signal(signum: int) -> None:
                self.shutdown_reason = f"signal:{signum}"

            try:
                with _signal_handlers(on_signal):
                    self._start_services()
                    while True:
                        if (
                            self.shutdown_reason is not None
                            or self.paths.runtime_stop.is_file()
                        ):
                            if self.shutdown_reason is None:
                                self.shutdown_reason = "stop_file"
                            return (
                                0
                                if self._cooperative_shutdown("STOPPED")
                                else 1
                            )

                        failure = self._check_services()
                        if failure:
                            self._request_child_stop()
                            self._cooperative_shutdown("FAILED")
                            return 1

                        self._write_state("RUNNING")
                        self.sleep(self.config.heartbeat_seconds)
            except KeyboardInterrupt:
                self.shutdown_reason = "keyboard_interrupt"
                return (
                    0
                    if self._cooperative_shutdown("STOPPED")
                    else 1
                )
            finally:
                self._close_logs()


def supervisor_status(
    config: RuntimeSupervisorConfig = RuntimeSupervisorConfig(),
) -> dict[str, Any]:
    paths = config.paths
    state = _read_json(paths.runtime_state) or {}
    pid = state.get("supervisor_pid")
    alive = isinstance(pid, int) and _pid_alive(pid)
    saved = str(state.get("state") or "STOPPED")
    effective = (
        saved
        if alive and saved in {"STARTING", "RUNNING", "STOPPING"}
        else "STOPPED"
        if saved in {"STARTING", "RUNNING", "STOPPING"}
        else saved
    )
    return {
        "schema_version": SCHEMA_VERSION,
        "state": effective,
        "supervisor_pid": pid,
        "alive": alive,
        "started_at_utc": state.get("started_at_utc"),
        "last_heartbeat_utc": state.get("last_heartbeat_utc"),
        "shutdown_reason": state.get("shutdown_reason"),
        "services": state.get("services", {}),
        "recent_errors": state.get("recent_errors", []),
        "runtime": runtime_status(),
    }


def request_stop(
    config: RuntimeSupervisorConfig = RuntimeSupervisorConfig(),
) -> dict[str, Any]:
    status = supervisor_status(config)
    if status["state"] not in {"STARTING", "RUNNING", "STOPPING"}:
        return {
            "requested": False,
            "reason": "runtime supervisor is not running",
            "status": status,
        }
    path = config.paths.runtime_stop
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "cooperative-stop-requested\n",
        encoding="utf-8",
    )
    return {
        "requested": True,
        "stop_file": str(path),
        "status": supervisor_status(config),
    }


def _config_from_args(args: argparse.Namespace) -> RuntimeSupervisorConfig:
    return RuntimeSupervisorConfig(
        prospective_dir=args.prospective_dir,
        cohort_dir=args.cohort_dir,
        wallet_registry=args.wallet_registry,
        gecko_db=args.gecko_db,
        gecko_log=args.gecko_log,
        runtime_dir=args.runtime_dir,
        heartbeat_seconds=args.heartbeat_seconds,
        shutdown_timeout_seconds=args.shutdown_timeout_seconds,
    )


def _add_config_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--prospective-dir",
        type=Path,
        default=DEFAULT_PROSPECTIVE_DIR,
    )
    parser.add_argument(
        "--cohort-dir",
        type=Path,
        default=DEFAULT_COHORT_DIR,
    )
    parser.add_argument(
        "--wallet-registry",
        type=Path,
        default=DEFAULT_WALLET_REGISTRY,
    )
    parser.add_argument(
        "--gecko-db",
        type=Path,
        default=DEFAULT_GECKO_DB,
    )
    parser.add_argument(
        "--gecko-log",
        type=Path,
        default=DEFAULT_GECKO_LOG,
    )
    parser.add_argument(
        "--runtime-dir",
        type=Path,
        default=DEFAULT_RUNTIME_DIR,
    )
    parser.add_argument(
        "--heartbeat-seconds",
        type=float,
        default=DEFAULT_HEARTBEAT_SECONDS,
    )
    parser.add_argument(
        "--shutdown-timeout-seconds",
        type=float,
        default=DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "status", "stop", "preflight"):
        command = commands.add_parser(name)
        _add_config_args(command)
        if name == "status":
            command.add_argument("--json", action="store_true")
    return parser


def _print_status(value: Mapping[str, Any], *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(value, indent=2, sort_keys=True))
        return
    print(
        f"runtime_supervisor={value['state']} "
        f"pid={value['supervisor_pid']} "
        f"heartbeat={value['last_heartbeat_utc']}"
    )
    runtime = value["runtime"]
    print(
        f"known_processes={runtime['process_count']} "
        f"healthy_topology={str(runtime['healthy_topology']).lower()}"
    )
    if value["recent_errors"]:
        print(
            "recent_errors="
            + " | ".join(str(item) for item in value["recent_errors"])
        )


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = _config_from_args(args)
    try:
        if args.command == "run":
            return RuntimeSupervisor(config).run()
        if args.command == "stop":
            result = request_stop(config)
            _print_status(result["status"], as_json=False)
            return 0 if result["requested"] else 1
        if args.command == "preflight":
            assert_start_safe(config)
            print("preflight=OK")
            return 0
        value = supervisor_status(config)
        _print_status(value, as_json=args.json)
        return 0
    except (
        ExistingRuntimeError,
        RuntimeSupervisorAlreadyRunning,
        ValueError,
    ) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "ExistingRuntimeError",
    "RuntimeLock",
    "RuntimeServiceCommand",
    "RuntimeSupervisor",
    "RuntimeSupervisorAlreadyRunning",
    "RuntimeSupervisorConfig",
    "SCHEMA_VERSION",
    "SOLANA_USDC_MINT",
    "assert_start_safe",
    "build_service_commands",
    "existing_runtime_blockers",
    "request_stop",
    "supervisor_status",
]
