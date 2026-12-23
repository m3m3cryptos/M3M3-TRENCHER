"""Durable process and finalization contract for prospective shadow runs.

The coordinator is intentionally provider-agnostic.  It records real worker
PIDs and exit codes, distinguishes a planned collector restart from a crash,
and refuses to run final outcome/dataset steps until every writer is stopped.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from typing import Any, Callable, Mapping, Protocol

import psutil

from m3m3.campaign.prospective_decision_drain_v1 import (
    DecisionConvergenceV1, ProspectiveDecisionDrainContractV1,
    ProspectiveDecisionDrainErrorV1, freeze_final_trigger_frontier_v1,
    inspect_decision_convergence_v1, persist_final_replay_report_v1,
)
from m3m3.core.atomic_replace_v1 import replace_with_retry


PROCESS_REGISTRY_SCHEMA_V1 = "m3m3-prospective-process-registry/v1"
FINALIZATION_REPORT_SCHEMA_V1 = "m3m3-prospective-finalization-report/v1"
SHUTDOWN_STATE_SCHEMA_V1 = "m3m3-prospective-shutdown-state/v1"
SUCCESS_STOP_REASONS_V1 = frozenset({
    "DURATION_REACHED", "MAX_CYCLES_REACHED", "GRACEFUL_STOP",
    "SCHEDULED_RESTART", "FRONTIER_DRAINED",
})
FINAL_COLLECTOR_STOP_REASONS_V1 = frozenset({
    "DURATION_REACHED", "MAX_CYCLES_REACHED", "GRACEFUL_STOP",
})
SHUTDOWN_ORDER_V1 = (
    "collector", "market_producer", "intake", "decision_runtime",
)
NORMAL_FINALIZATION_STATES_V1 = (
    "COLLECTOR_STOPPED", "STOP_MARKET", "MARKET_STOPPED",
    "DRAIN_INTAKE_TO_FINAL_MARKET_FRONTIER", "STOP_INTAKE",
    "INTAKE_STOPPED", "FREEZE_FINAL_TRIGGER_FRONTIER", "RUNTIME_DRAINING",
    "CONVERGENCE", "STOP_RUNTIME", "VERIFY_LEDGER_AND_REPLAY",
    "FINALIZATION_VERIFIED",
)
PROCESS_STATUSES_V1 = frozenset({
    "RUNNING", "STOPPING", "STOPPED", "FAILED", "STALE_RECOVERED",
})
WRITER_GUARD_BIRTH_TOLERANCE_SECONDS_V1 = 0.001


class ProspectiveFinalizationErrorV1(RuntimeError):
    """Raised when safe finalization cannot be proven."""


def _writer_guard_payload(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError) as exc:
        raise ProspectiveFinalizationErrorV1(
            f"writer guard identity is invalid: {path}: {exc}"
        ) from exc
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("pid"), int)
        or not isinstance(value.get("owner_id"), str)
        or not value.get("owner_id")
    ):
        raise ProspectiveFinalizationErrorV1(
            f"writer guard identity is invalid: {path}"
        )
    birth = value.get("process_create_time")
    if birth is not None and not isinstance(birth, (int, float)):
        raise ProspectiveFinalizationErrorV1(
            f"writer guard birth identity is invalid: {path}"
        )
    return value


def _writer_guard_owner_state(
    payload: Mapping[str, Any], control: ProcessControlV1,
) -> tuple[str, float | None]:
    pid = int(payload["pid"])
    alive = control.alive(pid)
    identity = getattr(control, "process_create_time", None)
    observed = identity(pid) if callable(identity) else None
    stored = payload.get("process_create_time")
    if not alive and observed is None:
        return "DEAD", None
    if stored is None or observed is None:
        return "AMBIGUOUS", observed
    if abs(float(stored) - observed) > WRITER_GUARD_BIRTH_TOLERANCE_SECONDS_V1:
        return "PID_REUSED", observed
    if alive:
        return "LIVE", observed
    return "AMBIGUOUS", observed


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.unlink(missing_ok=True)
    try:
        temporary.write_text(
            json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        replace_with_retry(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


@dataclass(frozen=True)
class ProcessExitV1:
    component: str
    exit_code: int
    stop_reason: str
    actual_stop_utc: str
    shutdown_mode: str

    @property
    def successful(self) -> bool:
        return self.exit_code == 0 and self.stop_reason in SUCCESS_STOP_REASONS_V1


class WaitableProcessV1(Protocol):
    pid: int

    def poll(self) -> int | None: ...
    def wait(self, timeout: float | None = None) -> int: ...


class ProcessControlV1(Protocol):
    def alive(self, pid: int) -> bool: ...
    def process_create_time(self, pid: int) -> float | None: ...
    def wait(self, pid: int, timeout: float) -> int | None: ...
    def terminate_tree(self, pid: int) -> None: ...
    def kill_tree(self, pid: int) -> None: ...


class PsutilProcessControlV1:
    """Portable process-tree control used only after a graceful request."""

    def __init__(self) -> None:
        self._watched: dict[int, psutil.Process] = {}

    @staticmethod
    def _tree(pid: int) -> list[psutil.Process]:
        try:
            root = psutil.Process(pid)
        except psutil.NoSuchProcess:
            return []
        return list(reversed(root.children(recursive=True))) + [root]

    def alive(self, pid: int) -> bool:
        try:
            process = self._watched.setdefault(pid, psutil.Process(pid))
            return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
        except psutil.AccessDenied:
            return True
        except psutil.NoSuchProcess:
            return False

    def process_create_time(self, pid: int) -> float | None:
        try:
            return float(psutil.Process(pid).create_time())
        except (psutil.NoSuchProcess, psutil.ZombieProcess, psutil.AccessDenied):
            return None

    def wait(self, pid: int, timeout: float) -> int | None:
        try:
            process = self._watched.setdefault(pid, psutil.Process(pid))
            return process.wait(timeout=timeout)
        except psutil.NoSuchProcess:
            return None
        except psutil.TimeoutExpired:
            return None

    def terminate_tree(self, pid: int) -> None:
        for process in self._tree(pid):
            try:
                process.terminate()
            except psutil.NoSuchProcess:
                pass

    def kill_tree(self, pid: int) -> None:
        for process in self._tree(pid):
            try:
                process.kill()
            except psutil.NoSuchProcess:
                pass


class ProspectiveProcessRegistryV1:
    """Restart-safe inventory of wrappers, workers and finalizer processes."""

    def __init__(
        self, root: str | Path, *, run_id: str, clock: Callable[[], str] = _utc_now,
    ) -> None:
        self.root = Path(root).resolve()
        self.path = self.root / "process" / "process-registry.json"
        self.run_id = run_id
        self.clock = clock
        if self.path.is_file():
            value = json.loads(self.path.read_text(encoding="utf-8"))
            if (
                value.get("schema_version") != PROCESS_REGISTRY_SCHEMA_V1
                or value.get("run_id") != run_id
            ):
                raise ProspectiveFinalizationErrorV1(
                    "process registry identity mismatch"
                )
            self._value = value
        else:
            self._value = {
                "schema_version": PROCESS_REGISTRY_SCHEMA_V1,
                "run_id": run_id,
                "execution_enabled": False,
                "status": "RUNNING",
                "components": {},
            }
            self._persist()

    def _persist(self) -> None:
        _atomic_json(self.path, self._value)

    @property
    def value(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._value))

    def start(
        self, component: str, *, wrapper_pid: int, worker_pid: int,
        expected_stop_utc: str | None, session_id: str,
        writer_guard: str | Path | None = None,
    ) -> None:
        if min(wrapper_pid, worker_pid) < 1:
            raise ValueError("process PIDs must be positive")
        sessions = self._value["components"].setdefault(component, [])
        if any(item["status"] in {"RUNNING", "STOPPING"} for item in sessions):
            raise ProspectiveFinalizationErrorV1(
                f"component already running: {component}"
            )
        sessions.append({
            "session_id": session_id,
            "wrapper_pid": wrapper_pid,
            "worker_pid": worker_pid,
            "start_utc": self.clock(),
            "expected_stop_utc": expected_stop_utc,
            "actual_stop_utc": None,
            "exit_code": None,
            "worker_exit_code": None,
            "wrapper_actual_stop_utc": None,
            "wrapper_exit_code": None,
            "shutdown_mode": None,
            "stop_reason": None,
            "writer_guard": None if writer_guard is None else str(
                Path(writer_guard).resolve()
            ),
            "status": "RUNNING",
        })
        self._persist()

    def mark_stopping(self, component: str, *, shutdown_mode: str) -> None:
        record = self.latest(component)
        if record["status"] == "RUNNING":
            record["status"] = "STOPPING"
            record["shutdown_mode"] = shutdown_mode
            self._persist()

    def stop(self, value: ProcessExitV1) -> None:
        record = self.latest(value.component)
        if record["status"] not in {"RUNNING", "STOPPING"}:
            raise ProspectiveFinalizationErrorV1(
                f"component is not active: {value.component}"
            )
        record.update({
            "actual_stop_utc": value.actual_stop_utc,
            "exit_code": value.exit_code,
            "worker_exit_code": value.exit_code,
            "shutdown_mode": value.shutdown_mode,
            "stop_reason": value.stop_reason,
            "status": "STOPPED" if value.successful else "FAILED",
        })
        if record["wrapper_pid"] == record["worker_pid"]:
            record["wrapper_actual_stop_utc"] = value.actual_stop_utc
            record["wrapper_exit_code"] = value.exit_code
        if not value.successful:
            self._value["status"] = "FAILED"
        self._persist()

    def record_wrapper_exit(
        self, component: str, *, exit_code: int,
        actual_stop_utc: str | None = None,
    ) -> None:
        record = self.latest(component)
        if record["wrapper_exit_code"] is not None:
            raise ProspectiveFinalizationErrorV1(
                f"wrapper exit already recorded: {component}"
            )
        record["wrapper_actual_stop_utc"] = actual_stop_utc or self.clock()
        record["wrapper_exit_code"] = int(exit_code)
        if int(exit_code) != 0:
            record["status"] = "FAILED"
            self._value["status"] = "FAILED"
        self._persist()

    def latest(self, component: str) -> dict[str, Any]:
        sessions = self._value["components"].get(component, [])
        if not sessions:
            raise ProspectiveFinalizationErrorV1(
                f"component is not registered: {component}"
            )
        return sessions[-1]

    def active_components(self) -> tuple[str, ...]:
        return tuple(sorted(
            component for component, sessions in self._value["components"].items()
            if sessions and sessions[-1]["status"] in {"RUNNING", "STOPPING"}
        ))

    def set_status(self, status: str) -> None:
        self._value["status"] = status
        self._persist()

    def mark_guard_recovered(self, component: str) -> None:
        record = self.latest(component)
        record["writer_guard_recovered"] = True
        record["writer_guard_recovered_at_utc"] = self.clock()
        if record["status"] in {"RUNNING", "STOPPING"}:
            record.update({
                "actual_stop_utc": record.get("actual_stop_utc") or self.clock(),
                "exit_code": record.get("exit_code") or 3,
                "worker_exit_code": record.get("worker_exit_code") or 3,
                "shutdown_mode": "RECONCILED_DEAD_PROCESS",
                "stop_reason": "STALE_WRITER_GUARD_RECOVERED",
                "status": "STALE_RECOVERED",
            })
            self._value["status"] = "FAILED"
        self._persist()

    def record_guard_recovery(
        self, component: str, *, attempt: int, outcome: str,
        owner_pid: int | None = None, stored_process_create_time: float | None = None,
        observed_process_create_time: float | None = None,
        error: str | None = None,
    ) -> None:
        record = self.latest(component)
        event = {
            "attempt": int(attempt), "recorded_at_utc": self.clock(),
            "outcome": outcome, "owner_pid": owner_pid,
            "stored_process_create_time": stored_process_create_time,
            "observed_process_create_time": observed_process_create_time,
            "error": error,
        }
        record.setdefault("writer_guard_recovery_events", []).append(event)
        record["writer_guard_recovery_attempts"] = int(attempt)
        if error is not None:
            record["writer_guard_recovery_error"] = error
            self._value["status"] = "FAILED"
        elif outcome in {"RECOVERED", "RELEASED_BY_OWNER"} and record.get(
            "writer_guard_recovery_error"
        ):
            record["writer_guard_recovery_error_resolved_at_utc"] = self.clock()
        self._persist()

    def reconcile(
        self, control: ProcessControlV1, *,
        components: tuple[str, ...] = SHUTDOWN_ORDER_V1,
    ) -> tuple[str, ...]:
        """Persist dead active processes and safely remove their stale guards."""
        reconciled: list[str] = []
        for component in self.active_components():
            if component not in components:
                continue
            record = self.latest(component)
            worker_pid = int(record["worker_pid"])
            if control.alive(worker_pid):
                continue
            guard = record.get("writer_guard")
            recovered = False
            if guard is not None:
                path = Path(guard)
                if path.exists():
                    try:
                        payload = _writer_guard_payload(path)
                        owner_state, observed_birth = _writer_guard_owner_state(
                            payload, control,
                        )
                        if owner_state == "DEAD":
                            owner_state, observed_birth = _writer_guard_owner_state(
                                payload, control,
                            )
                    except ProspectiveFinalizationErrorV1 as exc:
                        self.record_guard_recovery(
                            component, attempt=1, outcome="INVALID", error=str(exc),
                        )
                        record.update({
                            "actual_stop_utc": self.clock(), "exit_code": 3,
                            "worker_exit_code": 3,
                            "shutdown_mode": "RECONCILED_DEAD_PROCESS",
                            "stop_reason": "WRITER_GUARD_INVALID",
                            "status": "FAILED",
                        })
                        self._value["status"] = "FAILED"
                        reconciled.append(component)
                        continue
                    if owner_state != "DEAD":
                        reason = (
                            "WRITER_GUARD_OWNER_ALIVE" if owner_state == "LIVE"
                            else "WRITER_GUARD_IDENTITY_AMBIGUOUS"
                        )
                        error = (
                            f"writer guard is not safely recoverable: "
                            f"{component}:{payload['pid']}:{owner_state}"
                        )
                        self.record_guard_recovery(
                            component, attempt=1, outcome=owner_state,
                            owner_pid=int(payload["pid"]),
                            stored_process_create_time=payload.get(
                                "process_create_time"
                            ),
                            observed_process_create_time=observed_birth,
                            error=error,
                        )
                        record.update({
                            "actual_stop_utc": self.clock(), "exit_code": 3,
                            "worker_exit_code": 3,
                            "shutdown_mode": "RECONCILED_DEAD_PROCESS",
                            "stop_reason": reason,
                            "status": "FAILED",
                        })
                        self._value["status"] = "FAILED"
                        reconciled.append(component)
                        continue
                    path.unlink(missing_ok=True)
                    self.record_guard_recovery(
                        component, attempt=1, outcome="RECOVERED",
                        owner_pid=int(payload["pid"]),
                        stored_process_create_time=payload.get(
                            "process_create_time"
                        ),
                    )
                    recovered = True
            record.update({
                "actual_stop_utc": self.clock(), "exit_code": 3,
                "worker_exit_code": 3,
                "shutdown_mode": "RECONCILED_DEAD_PROCESS",
                "stop_reason": (
                    "STALE_WRITER_GUARD_RECOVERED" if recovered
                    else "EXIT_CODE_UNAVAILABLE"
                ),
                "status": "STALE_RECOVERED" if recovered else "FAILED",
            })
            if not control.alive(int(record["wrapper_pid"])):
                record["wrapper_actual_stop_utc"] = self.clock()
                record["wrapper_exit_code"] = (
                    record.get("wrapper_exit_code")
                    if record.get("wrapper_exit_code") is not None else 3
                )
            if recovered:
                record["writer_guard_recovered"] = True
                record["writer_guard_recovered_at_utc"] = self.clock()
            self._value["status"] = "FAILED"
            reconciled.append(component)
        if reconciled:
            self._persist()
        return tuple(reconciled)


class ProspectiveShadowFinalizerV1:
    """Coordinates crash-aware restart, shutdown and finalization barriers."""

    def __init__(
        self, *, registry: ProspectiveProcessRegistryV1,
        control: ProcessControlV1 | None = None,
        clock: Callable[[], str] = _utc_now,
        decision_drain: ProspectiveDecisionDrainContractV1 | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        guard_recovery_timeout_seconds: float = 10.0,
        guard_recovery_interval_seconds: float = 0.1,
    ) -> None:
        self.registry = registry
        self.control = control or PsutilProcessControlV1()
        self.clock = clock
        self.decision_drain = decision_drain
        self.monotonic = monotonic
        self.sleep = sleep
        if guard_recovery_timeout_seconds < 0 or guard_recovery_interval_seconds < 0:
            raise ValueError("writer guard recovery timing must be nonnegative")
        self.guard_recovery_timeout_seconds = guard_recovery_timeout_seconds
        self.guard_recovery_interval_seconds = guard_recovery_interval_seconds

    @property
    def shutdown_state_path(self) -> Path:
        return self.registry.root / "process" / "shutdown-state.json"

    def _record_shutdown_state(
        self, state: str, *, context: Mapping[str, Any] | None = None,
    ) -> None:
        if state not in NORMAL_FINALIZATION_STATES_V1 and state != "FINALIZATION_FAILED":
            raise ValueError(f"invalid shutdown state: {state}")
        if self.shutdown_state_path.is_file():
            value = json.loads(self.shutdown_state_path.read_text(encoding="utf-8"))
            if (
                value.get("schema_version") != SHUTDOWN_STATE_SCHEMA_V1
                or value.get("run_id") != self.registry.run_id
            ):
                raise ProspectiveFinalizationErrorV1("shutdown state identity mismatch")
        else:
            value = {
                "schema_version": SHUTDOWN_STATE_SCHEMA_V1,
                "run_id": self.registry.run_id,
                "execution_enabled": False,
                "history": [],
            }
        event = {
            "state": state, "recorded_at_utc": self.clock(),
            "context": dict(context or {}),
        }
        if not value["history"] or value["history"][-1] != event:
            value["history"].append(event)
        value["state"] = state
        _atomic_json(self.shutdown_state_path, value)

    def record_worker_exit(
        self, component: str, *, exit_code: int, stop_reason: str,
        shutdown_mode: str = "SELF_STOP",
    ) -> ProcessExitV1:
        value = ProcessExitV1(
            component, int(exit_code), stop_reason, self.clock(), shutdown_mode,
        )
        self.registry.stop(value)
        return value

    def _record_runtime_lifecycle(
        self, component: str, **changes: Any,
    ) -> None:
        if component != "decision_runtime":
            return
        record = self.registry.latest(component)
        guard = record.get("writer_guard")
        if guard is None:
            return
        path = Path(guard).parent / "lifecycle.json"
        if not path.is_file():
            return
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, TypeError, ValueError) as exc:
            raise ProspectiveFinalizationErrorV1(
                f"runtime lifecycle is unreadable: {path}: {exc}"
            ) from exc
        if value.get("schema_version") != (
            "m3m3-shadow-decision-runtime-lifecycle/v1"
        ):
            raise ProspectiveFinalizationErrorV1(
                f"runtime lifecycle identity is invalid: {path}"
            )
        value.update(changes)
        value["updated_at_utc"] = self.clock()
        _atomic_json(path, value)

    def _recover_stale_writer_guard(self, component: str) -> bool:
        record = self.registry.latest(component)
        value = record.get("writer_guard")
        if value is None:
            return False
        path = Path(value)
        if not path.exists():
            return False
        started = self.monotonic()
        attempt = 0
        dead_observations = 0
        while True:
            attempt += 1
            if not path.exists():
                self.registry.record_guard_recovery(
                    component, attempt=attempt, outcome="RELEASED_BY_OWNER",
                )
                return False
            try:
                payload = _writer_guard_payload(path)
                owner_state, observed_birth = _writer_guard_owner_state(
                    payload, self.control,
                )
            except ProspectiveFinalizationErrorV1 as exc:
                self.registry.record_guard_recovery(
                    component, attempt=attempt, outcome="INVALID", error=str(exc),
                )
                raise
            owner_pid = int(payload["pid"])
            stored_birth = payload.get("process_create_time")
            if owner_state == "DEAD":
                dead_observations += 1
                if dead_observations < 2:
                    self.registry.record_guard_recovery(
                        component, attempt=attempt,
                        outcome="CONFIRMING_OWNER_DEAD",
                        owner_pid=owner_pid,
                        stored_process_create_time=stored_birth,
                    )
                    if self.guard_recovery_interval_seconds:
                        self.sleep(self.guard_recovery_interval_seconds)
                    continue
                try:
                    path.unlink(missing_ok=True)
                except OSError as exc:
                    error = f"writer guard recovery failed: {component}:{path}: {exc}"
                    if self.monotonic() - started >= self.guard_recovery_timeout_seconds:
                        self.registry.record_guard_recovery(
                            component, attempt=attempt, outcome="DELETE_FAILED",
                            owner_pid=owner_pid,
                            stored_process_create_time=stored_birth,
                            error=error,
                        )
                        raise ProspectiveFinalizationErrorV1(error) from exc
                    self.registry.record_guard_recovery(
                        component, attempt=attempt, outcome="DELETE_RETRY",
                        owner_pid=owner_pid,
                        stored_process_create_time=stored_birth,
                    )
                    self.sleep(self.guard_recovery_interval_seconds)
                    continue
                self.registry.record_guard_recovery(
                    component, attempt=attempt, outcome="RECOVERED",
                    owner_pid=owner_pid,
                    stored_process_create_time=stored_birth,
                )
                self.registry.mark_guard_recovered(component)
                return True
            dead_observations = 0
            if owner_state in {"AMBIGUOUS", "PID_REUSED"}:
                error = (
                    f"writer guard owner identity is ambiguous: "
                    f"{component}:{owner_pid}:{owner_state}"
                )
                self.registry.record_guard_recovery(
                    component, attempt=attempt, outcome=owner_state,
                    owner_pid=owner_pid,
                    stored_process_create_time=stored_birth,
                    observed_process_create_time=observed_birth,
                    error=error,
                )
                raise ProspectiveFinalizationErrorV1(error)
            if self.monotonic() - started >= self.guard_recovery_timeout_seconds:
                error = (
                    f"writer guard owner remains live: {component}:{owner_pid}"
                )
                self.registry.record_guard_recovery(
                    component, attempt=attempt, outcome="LIVE_TIMEOUT",
                    owner_pid=owner_pid,
                    stored_process_create_time=stored_birth,
                    observed_process_create_time=observed_birth,
                    error=error,
                )
                raise ProspectiveFinalizationErrorV1(error)
            self.registry.record_guard_recovery(
                component, attempt=attempt, outcome="WAITING_FOR_OWNER_EXIT",
                owner_pid=owner_pid,
                stored_process_create_time=stored_birth,
                observed_process_create_time=observed_birth,
            )
            self.sleep(self.guard_recovery_interval_seconds)

    def contain_component_failure(
        self, component: str, *, exit_code: int,
        graceful_requests: Mapping[str, Callable[[], None]],
        timeout_seconds: float = 30.0,
    ) -> tuple[ProcessExitV1, ...]:
        """Mark one critical failure and stop every remaining writer in order."""
        guard_error: ProspectiveFinalizationErrorV1 | None = None
        if component in self.registry.active_components():
            self.record_worker_exit(
                component, exit_code=exit_code, stop_reason="PROCESS_FAILED",
            )
            try:
                self._recover_stale_writer_guard(component)
            except ProspectiveFinalizationErrorV1 as exc:
                guard_error = exc
        results = self.shutdown_writers(
            graceful_requests, timeout_seconds=timeout_seconds,
        )
        if guard_error is not None:
            raise guard_error
        return results

    def collector_segment_exit(
        self, *, exit_code: int, reported_stop_reason: str,
        scheduled_restart: bool,
    ) -> bool:
        if exit_code != 0:
            self.record_worker_exit(
                "collector", exit_code=exit_code,
                stop_reason="PROCESS_FAILED",
            )
            return False
        if reported_stop_reason not in FINAL_COLLECTOR_STOP_REASONS_V1:
            self.record_worker_exit(
                "collector", exit_code=2,
                stop_reason="INVALID_STOP_REASON",
            )
            return False
        durable_reason = (
            "SCHEDULED_RESTART" if scheduled_restart else reported_stop_reason
        )
        self.record_worker_exit(
            "collector", exit_code=0, stop_reason=durable_reason,
        )
        return scheduled_restart

    def settle_collector_segment(
        self, *, exit_code: int, reported_stop_reason: str,
        scheduled_restart: bool,
        graceful_requests: Mapping[str, Callable[[], None]],
        shutdown_timeout_seconds: float = 30.0,
    ) -> bool:
        """Settle a real collector exit and contain a crash before returning."""
        restart = self.collector_segment_exit(
            exit_code=exit_code,
            reported_stop_reason=reported_stop_reason,
            scheduled_restart=scheduled_restart,
        )
        if self.registry.latest("collector")["status"] == "FAILED":
            self.shutdown_writers(
                graceful_requests, timeout_seconds=shutdown_timeout_seconds,
            )
            return False
        return restart

    def stop_component(
        self, component: str, *, graceful_request: Callable[[], None],
        graceful_timeout_seconds: float = 30.0,
        escalation_timeout_seconds: float = 10.0,
        successful_stop_reason: str = "GRACEFUL_STOP",
    ) -> ProcessExitV1:
        record = self.registry.latest(component)
        pid = int(record["worker_pid"])
        if not self.control.alive(pid):
            self.registry.reconcile(self.control)
            raise ProspectiveFinalizationErrorV1(
                f"process exited without a recorded code: {component}:{pid}"
            )
        self.registry.mark_stopping(component, shutdown_mode="GRACEFUL_REQUEST")
        self._record_runtime_lifecycle(
            component, lifecycle_state="STOP_REQUESTED", stop_requested=True,
            stop_requested_at_utc=self.clock(), shutdown_state="GRACEFUL_WAIT",
        )
        graceful_request()
        code = self.control.wait(pid, graceful_timeout_seconds)
        mode = "GRACEFUL_REQUEST"
        if code is None:
            mode = "TERMINATE_TREE"
            self._record_runtime_lifecycle(
                component, lifecycle_state="FORCED_TERMINATION_REQUESTED",
                forced_termination_mode=mode,
                forced_termination_requested_at_utc=self.clock(),
            )
            self.control.terminate_tree(pid)
            code = self.control.wait(pid, escalation_timeout_seconds)
        if code is None:
            mode = "KILL_TREE"
            self._record_runtime_lifecycle(
                component, lifecycle_state="FORCED_TERMINATION_REQUESTED",
                forced_termination_mode=mode,
                forced_termination_requested_at_utc=self.clock(),
            )
            self.control.kill_tree(pid)
            code = self.control.wait(pid, escalation_timeout_seconds)
        if code is None or self.control.alive(pid):
            value = ProcessExitV1(
                component, 3, "SHUTDOWN_TIMEOUT", self.clock(), mode,
            )
            self.registry.stop(value)
            raise ProspectiveFinalizationErrorV1(
                f"process did not stop: {component}:{pid}"
            )
        result = self.record_worker_exit(
            component, exit_code=int(code),
            stop_reason=(successful_stop_reason if int(code) == 0 else "PROCESS_FAILED"),
            shutdown_mode=mode,
        )
        wrapper_pid = int(record["wrapper_pid"])
        if wrapper_pid != pid and self.control.alive(wrapper_pid):
            wrapper_code = self.control.wait(
                wrapper_pid, escalation_timeout_seconds,
            )
            if wrapper_code is None or self.control.alive(wrapper_pid):
                error = (
                    f"wrapper did not stop: {component}:{wrapper_pid}"
                )
                self.registry.record_guard_recovery(
                    component, attempt=0, outcome="WRAPPER_LIVE", error=error,
                )
                raise ProspectiveFinalizationErrorV1(error)
            self.registry.record_wrapper_exit(
                component, exit_code=int(wrapper_code),
            )
        self._recover_stale_writer_guard(component)
        self._record_runtime_lifecycle(
            component, lifecycle_state="STOPPED" if int(code) == 0 else "FAILED",
            shutdown_state="CLEAN" if int(code) == 0 else "FORCED",
            forced_termination_mode=(None if mode == "GRACEFUL_REQUEST" else mode),
            process_exit_code=int(code), stopped_at_utc=self.clock(),
        )
        return result

    def reconcile_failure_cleanup(
        self, *, components: tuple[str, ...] = SHUTDOWN_ORDER_V1,
    ) -> None:
        """Final fail-closed audit for PIDs, wrappers and writer guards."""
        failures: list[str] = []
        try:
            self.registry.reconcile(self.control, components=components)
        except (OSError, ProspectiveFinalizationErrorV1) as exc:
            failures.append(f"process registry reconciliation failed: {exc}")
        for component in components:
            sessions = self.registry.value["components"].get(component, [])
            if not sessions:
                continue
            record = self.registry.latest(component)
            if record["status"] in {"RUNNING", "STOPPING"}:
                failures.append(
                    f"{component}: process registry remains {record['status']}"
                )
            for role in ("worker_pid", "wrapper_pid"):
                pid = int(record[role])
                if self.control.alive(pid):
                    failures.append(f"{component}:{role} remains live pid={pid}")
            guard = record.get("writer_guard")
            if guard is not None and Path(guard).exists():
                try:
                    self._recover_stale_writer_guard(component)
                except ProspectiveFinalizationErrorV1 as exc:
                    failures.append(str(exc))
            if guard is not None and Path(guard).exists():
                failures.append(f"{component}: writer guard remains: {guard}")
            if record.get("writer_guard_recovery_error") and not record.get(
                "writer_guard_recovery_error_resolved_at_utc"
            ):
                failures.append(
                    f"{component}: unresolved writer guard recovery error: "
                    f"{record['writer_guard_recovery_error']}"
                )
        audit = {
            "recorded_at_utc": self.clock(),
            "status": "FAILED" if failures else "CLEAN",
            "failures": failures,
            "components": list(components),
        }
        self.registry._value["failure_cleanup_audit"] = audit
        if failures:
            self.registry._value["status"] = "FAILED"
        self.registry._persist()
        if failures:
            raise ProspectiveFinalizationErrorV1(
                "failure cleanup audit failed: " + "; ".join(failures)
            )

    def shutdown_writers(
        self, graceful_requests: Mapping[str, Callable[[], None]],
        *, timeout_seconds: float = 30.0,
    ) -> tuple[ProcessExitV1, ...]:
        results: list[ProcessExitV1] = []
        failures: list[ProspectiveFinalizationErrorV1] = []
        for component in SHUTDOWN_ORDER_V1:
            if component not in self.registry.active_components():
                continue
            action = graceful_requests.get(component)
            if action is None:
                failures.append(ProspectiveFinalizationErrorV1(
                    f"missing graceful stop action: {component}"
                ))
                continue
            try:
                results.append(self.stop_component(
                    component, graceful_request=action,
                    graceful_timeout_seconds=timeout_seconds,
                ))
            except ProspectiveFinalizationErrorV1 as exc:
                failures.append(exc)
        try:
            self.reconcile_failure_cleanup()
        except ProspectiveFinalizationErrorV1 as exc:
            failures.append(exc)
        if failures:
            raise ProspectiveFinalizationErrorV1(
                "coordinated shutdown incomplete: "
                + "; ".join(str(item) for item in failures)
            ) from failures[0]
        return tuple(results)

    def _ensure_stopped(
        self, component: str, *, graceful_request: Callable[[], None],
        timeout_seconds: float, successful_stop_reason: str = "GRACEFUL_STOP",
    ) -> ProcessExitV1 | None:
        record = self.registry.latest(component)
        if record["status"] == "STOPPED" and record["worker_exit_code"] == 0:
            return None
        if record["status"] not in {"RUNNING", "STOPPING"}:
            raise ProspectiveFinalizationErrorV1(
                f"component cannot participate in final drain: {component}:"
                f"{record['status']}"
            )
        return self.stop_component(
            component, graceful_request=graceful_request,
            graceful_timeout_seconds=timeout_seconds,
            successful_stop_reason=successful_stop_reason,
        )

    def coordinated_final_drain(
        self, *, graceful_requests: Mapping[str, Callable[[], None]],
        drain_intake_to_final_market_frontier: Callable[[], int | None],
        replay_finalizer: Callable[[], Mapping[str, Any]],
        component_stop_timeout_seconds: float = 60.0,
        convergence_timeout_seconds: float = 300.0,
        convergence_poll_seconds: float = 1.0,
    ) -> DecisionConvergenceV1:
        """Close producers upstream-to-downstream and prove exact convergence."""
        if self.decision_drain is None:
            raise ProspectiveFinalizationErrorV1(
                "decision drain contract is required for coordinated finalization"
            )
        if convergence_timeout_seconds <= 0 or convergence_poll_seconds < 0:
            raise ValueError("bounded convergence timeout and poll interval required")
        try:
            collector = self.registry.latest("collector")
            if (
                collector["status"] != "STOPPED"
                or collector["worker_exit_code"] != 0
                or collector["stop_reason"] not in FINAL_COLLECTOR_STOP_REASONS_V1
            ):
                raise ProspectiveFinalizationErrorV1(
                    "collector must be stopped successfully before final drain"
                )
            self._record_shutdown_state("COLLECTOR_STOPPED")

            market_stop = graceful_requests.get("market_producer")
            intake_stop = graceful_requests.get("intake")
            runtime_stop = graceful_requests.get("decision_runtime")
            if market_stop is None or intake_stop is None or runtime_stop is None:
                raise ProspectiveFinalizationErrorV1(
                    "market, intake and runtime graceful stop actions are required"
                )

            self._record_shutdown_state("STOP_MARKET")
            self._ensure_stopped(
                "market_producer", graceful_request=market_stop,
                timeout_seconds=component_stop_timeout_seconds,
            )
            self._record_shutdown_state("MARKET_STOPPED")

            self._record_shutdown_state("DRAIN_INTAKE_TO_FINAL_MARKET_FRONTIER")
            drain_code = drain_intake_to_final_market_frontier()
            if drain_code not in {None, 0}:
                raise ProspectiveFinalizationErrorV1(
                    f"final intake drain failed: {drain_code}"
                )

            self._record_shutdown_state("STOP_INTAKE")
            self._ensure_stopped(
                "intake", graceful_request=intake_stop,
                timeout_seconds=component_stop_timeout_seconds,
            )
            self._record_shutdown_state("INTAKE_STOPPED")

            frontier = freeze_final_trigger_frontier_v1(
                self.decision_drain, producer_closed_at_utc=self.clock(),
            )
            self._record_shutdown_state(
                "FREEZE_FINAL_TRIGGER_FRONTIER", context=frontier.to_dict(),
            )
            self._record_shutdown_state("RUNTIME_DRAINING")

            started = self.monotonic()
            convergence: DecisionConvergenceV1 | None = None
            while self.monotonic() - started <= convergence_timeout_seconds:
                convergence = inspect_decision_convergence_v1(
                    self.decision_drain, require_replay=False,
                )
                if convergence.converged:
                    break
                runtime = self.registry.latest("decision_runtime")
                if runtime["status"] not in {"RUNNING", "STOPPING"}:
                    raise ProspectiveFinalizationErrorV1(
                        "runtime stopped before final frontier convergence: "
                        + ",".join(convergence.reasons)
                    )
                if convergence_poll_seconds:
                    self.sleep(convergence_poll_seconds)
            if convergence is None or not convergence.converged:
                reasons = () if convergence is None else convergence.reasons
                raise ProspectiveFinalizationErrorV1(
                    "bounded final frontier convergence timed out: "
                    + ",".join(reasons)
                )
            self._record_shutdown_state(
                "CONVERGENCE", context=convergence.to_dict(),
            )

            self._record_shutdown_state("STOP_RUNTIME")
            self._ensure_stopped(
                "decision_runtime", graceful_request=runtime_stop,
                timeout_seconds=component_stop_timeout_seconds,
                successful_stop_reason="FRONTIER_DRAINED",
            )

            self._record_shutdown_state("VERIFY_LEDGER_AND_REPLAY")
            replay = replay_finalizer()
            persist_final_replay_report_v1(self.decision_drain, replay)
            convergence = inspect_decision_convergence_v1(
                self.decision_drain, require_replay=True, persist=True,
            )
            if not convergence.converged:
                raise ProspectiveFinalizationErrorV1(
                    "final ledger/replay verification failed: "
                    + ",".join(convergence.reasons)
                )
            self.assert_finalization_barrier()
            self._record_shutdown_state(
                "FINALIZATION_VERIFIED", context=convergence.to_dict(),
            )
            return convergence
        except BaseException as exc:
            self.registry.set_status("FINALIZATION_FAILED")
            self._record_shutdown_state(
                "FINALIZATION_FAILED", context={
                    "error_type": type(exc).__name__, "error": str(exc),
                },
            )
            raise

    def assert_finalization_barrier(self) -> DecisionConvergenceV1 | None:
        self.registry.reconcile(self.control)
        active = tuple(
            component for component in SHUTDOWN_ORDER_V1
            if component in self.registry.active_components()
        )
        if active:
            raise ProspectiveFinalizationErrorV1(
                "FINALIZATION_FAILED: live writers: " + ",".join(active)
            )
        for component in ("collector", "decision_runtime", "intake", "market_producer"):
            sessions = self.registry.value["components"].get(component, [])
            if not sessions:
                continue
            pid = int(sessions[-1]["worker_pid"])
            if self.control.alive(pid):
                raise ProspectiveFinalizationErrorV1(
                    f"FINALIZATION_FAILED: live process: {component}:{pid}"
                )
            writer_guard = sessions[-1].get("writer_guard")
            if writer_guard is not None and Path(writer_guard).exists():
                raise ProspectiveFinalizationErrorV1(
                    f"FINALIZATION_FAILED: writer guard remains: "
                    f"{component}:{writer_guard}"
                )
        decision_components = self.registry.value["components"]
        if any(name in decision_components for name in (
            "market_producer", "intake", "decision_runtime",
        )):
            if self.decision_drain is None:
                raise ProspectiveFinalizationErrorV1(
                    "FINALIZATION_FAILED: decision drain contract missing"
                )
            for component in ("market_producer", "intake", "decision_runtime"):
                record = self.registry.latest(component)
                if record["status"] != "STOPPED" or record["worker_exit_code"] != 0:
                    raise ProspectiveFinalizationErrorV1(
                        f"FINALIZATION_FAILED: producer not cleanly stopped: {component}"
                    )
            try:
                convergence = inspect_decision_convergence_v1(
                    self.decision_drain, require_replay=True, persist=True,
                )
            except ProspectiveDecisionDrainErrorV1 as exc:
                raise ProspectiveFinalizationErrorV1(
                    f"FINALIZATION_FAILED: {exc}"
                ) from exc
            if not convergence.converged:
                raise ProspectiveFinalizationErrorV1(
                    "FINALIZATION_FAILED: decision frontier not verified: "
                    + ",".join(convergence.reasons)
                )
            return convergence
        return None

    def finalize(
        self, *, outcome_finalizer: Callable[[], int],
        dataset_finalizer: Callable[[], int],
    ) -> dict[str, Any]:
        self.registry.start(
            "finalizer", wrapper_pid=os.getpid(), worker_pid=os.getpid(),
            expected_stop_utc=None, session_id="finalizer",
        )
        results: dict[str, int] = {}
        try:
            if self.registry.value["status"] == "FAILED":
                raise ProspectiveFinalizationErrorV1(
                    "run failed; collector or another critical component failed; "
                    "normal outcome/dataset finalization is forbidden"
                )
            collector = self.registry.latest("collector")
            if (
                collector["status"] != "STOPPED"
                or collector["worker_exit_code"] != 0
                or collector["stop_reason"] not in FINAL_COLLECTOR_STOP_REASONS_V1
            ):
                raise ProspectiveFinalizationErrorV1(
                    "collector did not complete successfully"
                )
            convergence = self.assert_finalization_barrier()
            for component, callback in (
                ("outcome_final", outcome_finalizer),
                ("dataset_final", dataset_finalizer),
            ):
                self.registry.start(
                    component, wrapper_pid=os.getpid(), worker_pid=os.getpid(),
                    expected_stop_utc=None, session_id=f"{component}-final",
                )
                try:
                    code = int(callback())
                except BaseException:
                    code = 1
                    self.record_worker_exit(
                        component, exit_code=code, stop_reason="PROCESS_FAILED",
                        shutdown_mode="SYNCHRONOUS_FINALIZER",
                    )
                    raise
                results[component] = code
                self.record_worker_exit(
                    component, exit_code=code,
                    stop_reason=(
                        "GRACEFUL_STOP" if code == 0 else "PROCESS_FAILED"
                    ),
                    shutdown_mode="SYNCHRONOUS_FINALIZER",
                )
                if code != 0:
                    raise ProspectiveFinalizationErrorV1(
                        f"finalizer failed: {component}:{code}"
                    )
        except BaseException as exc:
            self.record_worker_exit(
                "finalizer", exit_code=1, stop_reason="PROCESS_FAILED",
                shutdown_mode="SYNCHRONOUS_FINALIZER",
            )
            self.registry.set_status("FINALIZATION_FAILED")
            _atomic_json(self.registry.root / "reports" / "finalization.json", {
                "schema_version": FINALIZATION_REPORT_SCHEMA_V1,
                "run_id": self.registry.run_id,
                "finished_at_utc": self.clock(),
                "status": "FINALIZATION_FAILED",
                "process_registry": str(self.registry.path),
                "exit_codes": {**results, "finalizer": 1},
                "error_type": type(exc).__name__,
                "error": str(exc),
                "finalization_barrier": "NOT_VERIFIED",
                "execution_enabled": False,
            })
            raise
        self.record_worker_exit(
            "finalizer", exit_code=0, stop_reason="GRACEFUL_STOP",
            shutdown_mode="SYNCHRONOUS_FINALIZER",
        )
        self.registry.set_status("COMPLETE")
        report = {
            "schema_version": FINALIZATION_REPORT_SCHEMA_V1,
            "run_id": self.registry.run_id,
            "finished_at_utc": self.clock(),
            "status": "COMPLETE",
            "process_registry": str(self.registry.path),
            "exit_codes": {**results, "finalizer": 0},
            "finalization_barrier": "VERIFIED",
            "decision_convergence": (
                None if convergence is None else convergence.to_dict()
            ),
            "execution_enabled": False,
        }
        _atomic_json(self.registry.root / "reports" / "finalization.json", report)
        return report


__all__ = [
    "FINALIZATION_REPORT_SCHEMA_V1", "FINAL_COLLECTOR_STOP_REASONS_V1",
    "PROCESS_REGISTRY_SCHEMA_V1", "ProcessExitV1", "ProcessControlV1",
    "ProspectiveFinalizationErrorV1", "ProspectiveProcessRegistryV1",
    "ProspectiveShadowFinalizerV1", "PsutilProcessControlV1",
    "NORMAL_FINALIZATION_STATES_V1", "PROCESS_STATUSES_V1",
    "SHUTDOWN_ORDER_V1", "SHUTDOWN_STATE_SCHEMA_V1",
    "SUCCESS_STOP_REASONS_V1",
]
