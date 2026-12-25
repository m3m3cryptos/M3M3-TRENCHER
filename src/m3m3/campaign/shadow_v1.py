"""Portable foreground supervisor for the canonical Shadow V1 campaign.

The supervisor owns process lifecycle only.  Its workers remain the existing
isolated V1 collectors and fusion materializer; this module never imports ML,
signals, risk, trading, or compatibility scanner paths.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import os
import psutil
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
from urllib.parse import quote
from uuid import uuid4

from m3m3.core.config import DATA_DIR, PROJECT_DIR
from m3m3.fusion.materializer_v1 import DEFAULT_MAX_SOURCE_AGE_SECONDS
from m3m3.ingestion.gecko.shadow_v1 import (
    DEFAULT_INTERVAL_SECONDS as DEFAULT_NATIVE_INTERVAL_SECONDS,
    DEFAULT_LIMIT_PER_VIEW as DEFAULT_NATIVE_LIMIT_PER_VIEW,
    DEFAULT_REQUEST_DELAY_SECONDS as DEFAULT_NATIVE_REQUEST_DELAY_SECONDS,
)
from m3m3.ingestion.market_provider_v1 import (
    MarketProviderStatusV1,
    MarketProviderWarningCodeV1,
)
from m3m3.ingestion.gmgn.shadow_enrichment_v1 import (
    DEFAULT_ENRICHMENT_INTERVAL_SECONDS,
    DEFAULT_TOKENS_PER_CHAIN,
)
from m3m3.ingestion.gmgn.shadow_runner_v1 import DEFAULT_SHADOW_DB
from m3m3.storage.fused_v1 import summarize_fused_campaign
from m3m3.storage.shadow_v1 import (
    emit_market_provider_warning_v1,
    open_shadow_v1,
    record_market_provider_cycle_v1,
    summarize_market_providers_v1,
)
from m3m3.core.atomic_replace_v1 import read_text_with_retry, replace_with_retry, unlink_with_retry


SUPERVISOR_SCHEMA_VERSION = "m3m3-shadow-v1-supervisor/v1"
DEFAULT_TRENCHES_INTERVAL_SECONDS = 60
DEFAULT_FUSION_INTERVAL_SECONDS = 30
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 5.0
DEFAULT_SHUTDOWN_TIMEOUT_SECONDS = 20.0
WORKER_MODULES = {
    "native": "m3m3.ingestion.gecko.shadow_v1",
    "trenches": "m3m3.ingestion.gmgn.shadow_runner_v1",
    "enrichment": "m3m3.ingestion.gmgn.shadow_enrichment_v1",
    "fusion": "m3m3.fusion.materializer_v1",
}
GMGN_MODES = frozenset({"auto", "enabled", "disabled"})


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _resolved(path: Path | str) -> Path:
    return Path(path).expanduser().resolve()


@dataclass(frozen=True)
class CampaignConfig:
    """Portable operational settings; all paths may be relative or absolute."""

    db_path: Path = DEFAULT_SHADOW_DB
    trenches_interval_seconds: int = DEFAULT_TRENCHES_INTERVAL_SECONDS
    enrichment_interval_seconds: int = DEFAULT_ENRICHMENT_INTERVAL_SECONDS
    fusion_interval_seconds: int = DEFAULT_FUSION_INTERVAL_SECONDS
    tokens_per_chain: int = DEFAULT_TOKENS_PER_CHAIN
    max_source_age_seconds: float = DEFAULT_MAX_SOURCE_AGE_SECONDS
    native_enabled: bool = True
    gmgn_mode: str = "auto"
    native_interval_seconds: int = DEFAULT_NATIVE_INTERVAL_SECONDS
    native_request_delay_seconds: float = DEFAULT_NATIVE_REQUEST_DELAY_SECONDS
    native_limit_per_view: int = DEFAULT_NATIVE_LIMIT_PER_VIEW
    native_log_file: Path | None = None
    trenches_log_file: Path | None = None
    enrichment_log_file: Path | None = None
    fusion_log_file: Path | None = None
    heartbeat_interval_seconds: float = DEFAULT_HEARTBEAT_INTERVAL_SECONDS
    shutdown_timeout_seconds: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS

    chains: tuple[str, ...] = ("solana", "robinhood")

    def __post_init__(self) -> None:
        if self.chains not in (("solana", "robinhood"), ("solana",)):
            raise ValueError("INVALID_CAMPAIGN_CHAIN_SCOPE")
        if self.trenches_interval_seconds < 30:
            raise ValueError("trenches_interval_seconds must be at least 30")
        if self.enrichment_interval_seconds < 30:
            raise ValueError("enrichment_interval_seconds must be at least 30")
        if self.fusion_interval_seconds < 15:
            raise ValueError("fusion_interval_seconds must be at least 15")
        if self.tokens_per_chain < 1:
            raise ValueError("tokens_per_chain must be at least 1")
        if self.max_source_age_seconds < 0:
            raise ValueError("max_source_age_seconds must be non-negative")
        if self.gmgn_mode not in GMGN_MODES:
            raise ValueError("gmgn_mode must be auto, enabled, or disabled")
        if self.native_interval_seconds < 30:
            raise ValueError("native_interval_seconds must be at least 30")
        if self.native_request_delay_seconds < 0:
            raise ValueError("native_request_delay_seconds must be non-negative")
        if self.native_limit_per_view < 1:
            raise ValueError("native_limit_per_view must be positive")
        if self.heartbeat_interval_seconds <= 0:
            raise ValueError("heartbeat_interval_seconds must be positive")
        if self.shutdown_timeout_seconds <= 0:
            raise ValueError("shutdown_timeout_seconds must be positive")

    @property
    def paths(self) -> "CampaignPaths":
        return CampaignPaths.from_db(self.db_path)

    def resolved(self) -> "CampaignConfig":
        paths = self.paths
        return CampaignConfig(
            db_path=paths.db_path,
            chains=self.chains,
            trenches_interval_seconds=self.trenches_interval_seconds,
            enrichment_interval_seconds=self.enrichment_interval_seconds,
            fusion_interval_seconds=self.fusion_interval_seconds,
            tokens_per_chain=self.tokens_per_chain,
            max_source_age_seconds=self.max_source_age_seconds,
            native_enabled=self.native_enabled,
            gmgn_mode=self.gmgn_mode,
            native_interval_seconds=self.native_interval_seconds,
            native_request_delay_seconds=self.native_request_delay_seconds,
            native_limit_per_view=self.native_limit_per_view,
            native_log_file=_resolved(
                self.native_log_file
                or paths.shadow_directory / "m3m3_shadow_v1_native.jsonl"
            ),
            trenches_log_file=_resolved(self.trenches_log_file or paths.shadow_directory / "m3m3_shadow_v1.log"),
            enrichment_log_file=_resolved(self.enrichment_log_file or paths.shadow_directory / "m3m3_shadow_v1_enrichment.log"),
            fusion_log_file=_resolved(self.fusion_log_file or paths.shadow_directory / "m3m3_shadow_v1_fusion.log"),
            heartbeat_interval_seconds=self.heartbeat_interval_seconds,
            shutdown_timeout_seconds=self.shutdown_timeout_seconds,
        )

    def public_payload(self) -> dict[str, Any]:
        resolved = self.resolved()
        payload = asdict(resolved)
        if resolved.chains == ("solana", "robinhood"):
            del payload["chains"]
        else:
            payload["chains"] = list(resolved.chains)
        return {name: str(value) if isinstance(value, Path) else value for name, value in payload.items()}


@dataclass(frozen=True)
class CampaignPaths:
    db_path: Path
    shadow_directory: Path
    lock_file: Path
    state_file: Path
    stop_file: Path

    @property
    def supervisor_stop_request(self) -> Path:
        return self.stop_file.with_suffix(".supervisor-stop.json")

    @classmethod
    def from_db(cls, db_path: Path | str) -> "CampaignPaths":
        resolved_db = _resolved(db_path)
        directory = resolved_db.parent
        stem = resolved_db.stem
        return cls(
            db_path=resolved_db,
            shadow_directory=directory,
            lock_file=directory / f"{stem}_supervisor.lock",
            state_file=directory / f"{stem}_supervisor.json",
            stop_file=directory / f"{stem}.stop",
        )


@dataclass(frozen=True)
class WorkerCommand:
    name: str
    command: tuple[str, ...]
    log_file: Path


class SupervisorAlreadyRunning(RuntimeError):
    """Raised when a live supervisor owns the campaign lock."""


class WorkerDiedError(RuntimeError):
    """Raised in foreground when a worker terminates unexpectedly."""


def is_process_alive(pid: int | None) -> bool:
    """Portable process-liveness check for Windows and POSIX systems."""
    if pid is None or pid <= 0:
        return False
    try:
        process = psutil.Process(pid)
        return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except psutil.AccessDenied:
        return True


def read_json(path: Path) -> dict[str, Any] | None:
    try:
        payload = json.loads(read_text_with_retry(path))
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp")
    try:
        temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        replace_with_retry(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink(missing_ok=True)


class CampaignLock:
    """Atomic create-file lock with stale-owner recovery for Windows and Linux."""

    def __init__(self, path: Path, *, pid: int | None = None) -> None:
        self.path = path
        self.pid = pid if pid is not None else os.getpid()
        self.owner_id = uuid4().hex
        self.acquired = False

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                existing = read_json(self.path) or {}
                if is_process_alive(existing.get("pid") if isinstance(existing.get("pid"), int) else None):
                    raise SupervisorAlreadyRunning(
                        f"Shadow V1 supervisor is already running with PID {existing.get('pid')}"
                    )
                try:
                    self.path.unlink()
                except FileNotFoundError:
                    continue
                continue
            try:
                os.write(descriptor, json.dumps({"pid": self.pid, "owner_id": self.owner_id}).encode("utf-8"))
            finally:
                os.close(descriptor)
            self.acquired = True
            return
        raise SupervisorAlreadyRunning("Unable to acquire the Shadow V1 supervisor lock")

    def release(self) -> None:
        if not self.acquired:
            return
        existing = read_json(self.path) or {}
        if existing.get("owner_id") == self.owner_id:
            # A dashboard may be reading it, and a resumed or recovering
            # campaign manager polls it until we exit.
            unlink_with_retry(self.path)
        self.acquired = False

    def __enter__(self) -> "CampaignLock":
        self.acquire()
        return self

    def __exit__(self, *_: object) -> None:
        self.release()


def build_worker_commands(config: CampaignConfig) -> dict[str, WorkerCommand]:
    """Build shell-free commands for all existing isolated V1 workers."""
    resolved = config.resolved()
    paths = resolved.paths
    assert (
        resolved.native_log_file and resolved.trenches_log_file
        and resolved.enrichment_log_file and resolved.fusion_log_file
    )
    common = ("--db", str(paths.db_path), "--stop-file", str(paths.stop_file))
    gmgn_enabled = resolved.gmgn_mode == "enabled" or (
        resolved.gmgn_mode == "auto" and bool(os.getenv("GMGN_API_KEY", "").strip())
    )
    if not resolved.native_enabled and not gmgn_enabled:
        raise ValueError("ALL_DISCOVERY_PROVIDERS_UNAVAILABLE")
    workers: dict[str, WorkerCommand] = {}
    provider_scope = ("--chains", "sol") if resolved.chains == ("solana",) else ()
    if resolved.native_enabled:
        workers["native"] = WorkerCommand(
            "native",
            (
                sys.executable, "-m", WORKER_MODULES["native"], "run", *common,
                "--log", str(resolved.native_log_file),
                "--interval", str(resolved.native_interval_seconds),
                "--request-delay", str(resolved.native_request_delay_seconds),
                "--limit-per-view", str(resolved.native_limit_per_view),
                "--canonical-output", *provider_scope,
            ),
            resolved.native_log_file,
        )
    if gmgn_enabled:
        workers["trenches"] = WorkerCommand(
            "trenches",
            (sys.executable, "-m", WORKER_MODULES["trenches"], *common,
             "--log-file", str(resolved.trenches_log_file), "--interval", str(resolved.trenches_interval_seconds), *provider_scope),
            resolved.trenches_log_file,
        )
        workers["enrichment"] = WorkerCommand(
            "enrichment",
            (sys.executable, "-m", WORKER_MODULES["enrichment"], *common,
             "--log-file", str(resolved.enrichment_log_file), "--interval", str(resolved.enrichment_interval_seconds),
             "--tokens-per-chain", str(resolved.tokens_per_chain), *provider_scope),
            resolved.enrichment_log_file,
        )
    workers["fusion"] = WorkerCommand(
            "fusion",
            (sys.executable, "-m", WORKER_MODULES["fusion"], *common,
             "--log-file", str(resolved.fusion_log_file), "--interval", str(resolved.fusion_interval_seconds),
             "--max-source-age-seconds", str(resolved.max_source_age_seconds)),
            resolved.fusion_log_file,
        )
    return workers


def _read_db_summary(db_path: Path) -> dict[str, Any]:
    if not db_path.is_file():
        return {"available": False, "error": f"database not found: {db_path}"}
    if os.name == "nt" and db_path.drive.startswith("\\\\?\\"):
        # SQLite requires the extended namespace in the URI path, outside the authority.
        uri = "file://" + quote(db_path.as_posix(), safe="/:")
    else:
        uri = db_path.as_uri()
    connection = sqlite3.connect(uri + "?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    try:
        source_counts = {
            str(row["source_identifier"]): int(row["count"])
            for row in connection.execute(
                "SELECT source_identifier, COUNT(*) AS count FROM shadow_v1_observations GROUP BY source_identifier"
            )
        }
        fused = summarize_fused_campaign(connection)
        provider_health = summarize_market_providers_v1(connection)
        providers = provider_health["providers"]
        native = providers.get("gecko_dex", {})
        gmgn = [
            value for name, value in providers.items()
            if name.startswith("gmgn")
        ]
        return {
            "available": True,
            "source": {
                "native_observations": source_counts.get("GECKO:pool", 0),
                "gmgn_observations": sum(
                    count for name, count in source_counts.items()
                    if name.startswith("GMGN:")
                ),
                "trenches_observations": source_counts.get("GMGN:market/trenches", 0),
                "token_info_observations": source_counts.get("GMGN:token/info", 0),
                "total_observations": sum(source_counts.values()),
            },
            "fused": fused,
            "provider_health": provider_health,
            "source_telemetry": {
                "discovery_provider_status": {
                    name: value["status"] for name, value in sorted(providers.items())
                },
                "native_tokens_discovered": provider_health[
                    "source_unique_tokens"
                ].get("GECKOTERMINAL", 0),
                "gmgn_tokens_discovered": provider_health[
                    "source_unique_tokens"
                ].get("GMGN", 0),
                "native_observations": source_counts.get("GECKO:pool", 0),
                "gmgn_observations": sum(
                    count for name, count in source_counts.items()
                    if name.startswith("GMGN:")
                ),
                "fused_snapshots": fused["total_snapshots"],
                "gmgn_auth_failures": sum(
                    int(value.get("auth_failures", 0)) for value in gmgn
                ),
                "gmgn_rate_limits": sum(
                    int(value.get("rate_limits", 0)) for value in gmgn
                ),
                "native_failures": int(native.get("failures", 0)),
                "source_overlap": provider_health["source_overlap"],
                "source_unique_tokens": provider_health["source_unique_tokens"],
            },
        }
    except sqlite3.Error as exc:
        return {"available": False, "error": str(exc)}
    finally:
        connection.close()


def campaign_status(config: CampaignConfig) -> dict[str, Any]:
    """Read portable supervisor state and campaign counts without starting workers."""
    resolved = config.resolved()
    paths = resolved.paths
    state = read_json(paths.state_file)
    supervisor_pid = state.get("supervisor_pid") if state else None
    saved_supervisor_state = (state or {}).get("state", "STOPPED")

    lock_state = read_json(paths.lock_file)
    lock_pid = lock_state.get("pid") if lock_state else None

    supervisor_running = (
        saved_supervisor_state in {"RUNNING", "STOPPING"}
        and isinstance(supervisor_pid, int)
        and lock_pid == supervisor_pid
        and is_process_alive(supervisor_pid)
    )

    if supervisor_running:
        effective_supervisor_state = saved_supervisor_state
    elif saved_supervisor_state in {"RUNNING", "STOPPING"}:
        effective_supervisor_state = "STOPPED"
    else:
        effective_supervisor_state = saved_supervisor_state

    workers: dict[str, Any] = {}
    for name in WORKER_MODULES:
        saved = (state or {}).get("workers", {}).get(name, {})
        pid = saved.get("pid") if isinstance(saved.get("pid"), int) else None
        saved_state = saved.get("state", "STOPPED")

        if saved_state == "RUNNING":
            worker_state = (
                "RUNNING"
                if supervisor_running and is_process_alive(pid)
                else "EXITED"
            )
        else:
            worker_state = saved_state

        workers[name] = {
            "state": worker_state,
            "pid": pid,
            "last_exit_code": saved.get("last_exit_code"),
            "last_error": saved.get("last_error"),
        }

    return {
        "schema_version": SUPERVISOR_SCHEMA_VERSION,
        "supervisor": {
            "state": effective_supervisor_state,
            "recorded_state": saved_supervisor_state,
            "pid": supervisor_pid,
            "process_create_time": (state or {}).get("process_create_time"),
            "started_at_utc": (state or {}).get("started_at_utc"),
            "last_heartbeat_utc": (state or {}).get("last_heartbeat_utc"),
            "recent_errors": (state or {}).get("recent_errors", []),
        },
        "workers": workers,
        "db_path": str(paths.db_path),
        "stop_requested": paths.stop_file.is_file(),
        "database": _read_db_summary(paths.db_path),
    }


def request_stop(config: CampaignConfig) -> dict[str, Any]:
    """Request portable cooperative shutdown; no taskkill, WMI, or OS shell."""
    resolved = config.resolved()
    paths = resolved.paths
    current = campaign_status(resolved)
    if current["supervisor"]["state"] != "RUNNING":
        return {"requested": False, "reason": "supervisor is not running", "status": current}
    paths.shadow_directory.mkdir(parents=True, exist_ok=True)
    paths.stop_file.write_text("cooperative-stop-requested\n", encoding="utf-8")
    return {"requested": True, "stop_file": str(paths.stop_file), "status": campaign_status(resolved)}


@contextmanager
def _signal_handlers(on_signal: Callable[[int], None]) -> Iterator[None]:
    """Install SIGINT and, where available, SIGTERM handlers in the main thread."""
    installed: dict[int, Any] = {}
    try:
        for name in ("SIGINT", "SIGTERM"):
            candidate = getattr(signal, name, None)
            if candidate is None:
                continue
            installed[candidate] = signal.getsignal(candidate)
            signal.signal(candidate, lambda signum, _frame: on_signal(signum))
        yield
    finally:
        for candidate, previous in installed.items():
            signal.signal(candidate, previous)


class ShadowV1Supervisor:
    """Foreground campaign lifecycle manager with portable state and lock files."""

    def __init__(
        self,
        config: CampaignConfig,
        *,
        popen_factory: Callable[..., Any] = subprocess.Popen,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config.resolved()
        self.paths = self.config.paths
        self.popen_factory = popen_factory
        self.sleep = sleep
        self.monotonic = monotonic
        self.processes: dict[str, Any] = {}
        self.worker_state: dict[str, dict[str, Any]] = {}
        self.recent_errors: list[str] = []
        self.shutdown_reason: str | None = None
        self._identity = {"pid": os.getpid(), "process_create_time": psutil.Process().create_time()}

    def _record_error(self, message: str) -> None:
        self.recent_errors.append(message)
        del self.recent_errors[:-10]

    def _state_payload(self, state: str) -> dict[str, Any]:
        return {
            "schema_version": SUPERVISOR_SCHEMA_VERSION,
            "state": state,
            "supervisor_pid": os.getpid(),
            "process_create_time": self._identity["process_create_time"],
            "started_at_utc": self.worker_state.get("_supervisor", {}).get("started_at_utc", utc_now_iso()),
            "last_heartbeat_utc": utc_now_iso(),
            "config": self.config.public_payload(),
            "workers": self.worker_state,
            "recent_errors": self.recent_errors,
        }

    def _write_state(self, state: str) -> None:
        write_json_atomic(self.paths.state_file, self._state_payload(state))

    def _start_workers(self) -> None:
        self.paths.shadow_directory.mkdir(parents=True, exist_ok=True)
        self.paths.stop_file.unlink(missing_ok=True)
        commands = build_worker_commands(self.config)
        gmgn_active = "trenches" in commands
        if not gmgn_active:
            connection = open_shadow_v1(self.paths.db_path)
            try:
                now = utc_now_iso()
                for provider_name in ("gmgn_discovery", "gmgn_enrichment"):
                    record_market_provider_cycle_v1(
                        connection,
                        provider_name=provider_name,
                        provider_version="gmgn-optional/v1",
                        status=MarketProviderStatusV1.DISABLED.value,
                        attempts=0, successes=0, failures=0, auth_failures=0,
                        rate_limits=0, observations=0, recorded_at_utc=now,
                    )
                emit_market_provider_warning_v1(
                    connection,
                    provider_name="gmgn_discovery",
                    code=MarketProviderWarningCodeV1.GMGN_PROVIDER_DISABLED.value,
                    cycle=0,
                    recorded_at_utc=now,
                    context={"mode": self.config.gmgn_mode},
                )
                connection.commit()
            finally:
                connection.close()
        for name, worker in commands.items():
            try:
                process = self.popen_factory(list(worker.command), cwd=str(PROJECT_DIR))
            except Exception as exc:
                self._record_error(f"worker launch failed name={name}: {exc}")
                self.worker_state[name] = {"state": "FAILED", "pid": None, "last_error": str(exc)}
                self._write_state("FAILED")
                raise
            self.processes[name] = process
            self.worker_state[name] = {
                "state": "RUNNING",
                "pid": int(process.pid),
                "command": list(worker.command),
                "log_file": str(worker.log_file),
                "started_at_utc": utc_now_iso(),
                "last_exit_code": None,
                "last_error": None,
            }
        self.worker_state["_supervisor"] = {"started_at_utc": utc_now_iso()}
        self._write_state("RUNNING")

    def _check_workers(self) -> str | None:
        for name, process in self.processes.items():
            exit_code = process.poll()
            if exit_code is not None:
                message = f"worker exited unexpectedly name={name} exit_code={exit_code}"
                self.worker_state[name].update({"state": "FAILED", "last_exit_code": exit_code, "last_error": message})
                self._record_error(message)
                self._write_state("FAILED")
                return message
        return None

    def _cooperative_shutdown(self, state: str) -> bool:
        self.paths.stop_file.write_text("cooperative-stop-requested\n", encoding="utf-8")
        self._write_state("STOPPING")
        deadline = self.monotonic() + self.config.shutdown_timeout_seconds
        remaining = set(self.processes)
        while remaining and self.monotonic() < deadline:
            for name in tuple(remaining):
                exit_code = self.processes[name].poll()
                if exit_code is not None:
                    self.worker_state[name].update({"state": "STOPPED" if exit_code == 0 else "FAILED", "last_exit_code": exit_code})
                    if exit_code != 0:
                        self._record_error(f"worker exited during shutdown name={name} exit_code={exit_code}")
                    remaining.remove(name)
            if remaining:
                self.sleep(min(1.0, max(0.0, deadline - self.monotonic())))
        if remaining:
            for name in remaining:
                self.worker_state[name].update({"state": "STOP_TIMEOUT", "last_error": "cooperative shutdown timeout"})
            self._record_error("cooperative shutdown timed out for: " + ", ".join(sorted(remaining)))
            self._write_state("FAILED")
            return False
        self._write_state(state)
        return True

    def run(self) -> int:
        """Run workers in the foreground until signal, stop request, or failure."""
        with CampaignLock(self.paths.lock_file):
            def on_signal(signum: int) -> None:
                self.shutdown_reason = f"signal:{signum}"

            try:
                with _signal_handlers(on_signal):
                    self._start_workers()
                    while True:
                        if (self.shutdown_reason or self.paths.stop_file.is_file()
                                or read_json(self.paths.supervisor_stop_request) == self._identity):
                            return 0 if self._cooperative_shutdown("STOPPED") else 1
                        failure = self._check_workers()
                        if failure:
                            self._cooperative_shutdown("FAILED")
                            raise WorkerDiedError(failure)
                        self._write_state("RUNNING")
                        self.sleep(self.config.heartbeat_interval_seconds)
            except KeyboardInterrupt:
                self.shutdown_reason = "keyboard_interrupt"
                return 0 if self._cooperative_shutdown("STOPPED") else 1
            except Exception:
                if self.processes:
                    self._cooperative_shutdown("FAILED")
                raise


def _config_from_args(args: argparse.Namespace) -> CampaignConfig:
    return CampaignConfig(
        db_path=args.db,
        chains=("solana",) if args.chains == "solana" else ("solana", "robinhood"),
        trenches_interval_seconds=args.trenches_interval,
        enrichment_interval_seconds=args.enrichment_interval,
        fusion_interval_seconds=args.fusion_interval,
        tokens_per_chain=args.tokens_per_chain,
        max_source_age_seconds=args.max_source_age_seconds,
        native_enabled=not args.disable_native,
        gmgn_mode=args.gmgn_mode,
        native_interval_seconds=args.native_interval,
        native_request_delay_seconds=args.native_request_delay,
        native_limit_per_view=args.native_limit_per_view,
        native_log_file=args.native_log_file,
        trenches_log_file=args.trenches_log_file,
        enrichment_log_file=args.enrichment_log_file,
        fusion_log_file=args.fusion_log_file,
        heartbeat_interval_seconds=args.heartbeat_interval,
        shutdown_timeout_seconds=args.shutdown_timeout,
    )


def _add_config_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--db", type=Path, default=DEFAULT_SHADOW_DB, help="Campaign SQLite database")
    parser.add_argument("--trenches-interval", type=int, default=DEFAULT_TRENCHES_INTERVAL_SECONDS)
    parser.add_argument("--enrichment-interval", type=int, default=DEFAULT_ENRICHMENT_INTERVAL_SECONDS)
    parser.add_argument("--fusion-interval", type=int, default=DEFAULT_FUSION_INTERVAL_SECONDS)
    parser.add_argument("--tokens-per-chain", type=int, default=DEFAULT_TOKENS_PER_CHAIN)
    parser.add_argument("--max-source-age-seconds", type=float, default=DEFAULT_MAX_SOURCE_AGE_SECONDS)
    parser.add_argument(
        "--gmgn-mode", choices=tuple(sorted(GMGN_MODES)), default="auto",
        help="auto enables GMGN only when GMGN_API_KEY exists",
    )
    parser.add_argument("--chains", choices=("solana",))
    parser.add_argument("--disable-native", action="store_true")
    parser.add_argument("--native-interval", type=int, default=DEFAULT_NATIVE_INTERVAL_SECONDS)
    parser.add_argument(
        "--native-request-delay", type=float,
        default=DEFAULT_NATIVE_REQUEST_DELAY_SECONDS,
    )
    parser.add_argument("--native-limit-per-view", type=int, default=DEFAULT_NATIVE_LIMIT_PER_VIEW)
    parser.add_argument("--native-log-file", type=Path)
    parser.add_argument("--trenches-log-file", type=Path)
    parser.add_argument("--enrichment-log-file", type=Path)
    parser.add_argument("--fusion-log-file", type=Path)
    parser.add_argument("--heartbeat-interval", type=float, default=DEFAULT_HEARTBEAT_INTERVAL_SECONDS)
    parser.add_argument("--shutdown-timeout", type=float, default=DEFAULT_SHUTDOWN_TIMEOUT_SECONDS)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Portable M3M3 Shadow V1 campaign supervisor")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "status", "stop"):
        command = commands.add_parser(name)
        _add_config_arguments(command)
        if name == "status":
            command.add_argument("--json", action="store_true", help="Emit complete portable status JSON")
    return parser


def _print_status(status: Mapping[str, Any], *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(status, indent=2, sort_keys=True))
        return
    supervisor = status["supervisor"]
    print(f"supervisor={supervisor['state']} pid={supervisor['pid']} heartbeat={supervisor['last_heartbeat_utc']}")
    print(f"db={status['db_path']} stop_requested={status['stop_requested']}")
    print("workers=" + ", ".join(f"{name}:{item['state']}({item['pid']})" for name, item in status["workers"].items()))
    database = status["database"]
    if database.get("available"):
        source = database["source"]
        fused = database["fused"]
        print(
            f"source trenches={source['trenches_observations']} token_info={source['token_info_observations']} "
            f"fused={fused['total_snapshots']}"
        )
    else:
        print("database_error=" + str(database.get("error")))
    if supervisor["recent_errors"]:
        print("recent_errors=" + " | ".join(str(item) for item in supervisor["recent_errors"]))


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = _config_from_args(args)
        if args.command == "run":
            return ShadowV1Supervisor(config).run()
        if args.command == "stop":
            result = request_stop(config)
            _print_status(result["status"], as_json=False)
            return 0 if result["requested"] else 1
        _print_status(campaign_status(config), as_json=args.json)
        return 0
    except (SupervisorAlreadyRunning, WorkerDiedError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
