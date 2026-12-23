"""Per-chain worker thread that owns one ``ProspectiveEvidenceCaptureV1``.

The capture (about 41 s of a ~55 s manager cycle) takes part in no decision.
Running it in a dedicated thread lets the manager cycle stop waiting for it.
The thread is the only place that creates, starts, cycles or closes the
capture, so every SQLite handle it opens is used and closed in that thread.
The manager reaches the capture only through commands (HOLD, SYNC, RESUME,
STOP); it never receives the capture object.

Fail-closed: any ``BaseException`` inside the thread marks the worker FAILED,
closes the capture unclean and makes every later call raise
``CaptureWorkerFailedV1``.  Every wait is bounded by an explicit timeout.
"""

from __future__ import annotations

from datetime import datetime, timezone
import copy
import queue
import threading
import time
import traceback
from typing import Any, Callable

from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveEvidenceCaptureV1
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc

__all__ = [
    "CaptureWorkerFailedV1",
    "CaptureWorkerTimeoutV1",
    "CaptureWorkerV1",
]

STATE_NEW = "NEW"
STATE_STARTING = "STARTING"
STATE_RUNNING = "RUNNING"
STATE_HELD = "HELD"
STATE_STOPPED = "STOPPED"
STATE_FAILED = "FAILED"

# Upper bound for any single queue wait inside the thread.  It only limits how
# long a blocked thread takes to notice a state change it was not woken for.
_POLL_SECONDS = 0.5


class CaptureWorkerFailedV1(RuntimeError):
    """The capture worker failed or died; the capture must not be trusted."""


class CaptureWorkerTimeoutV1(TimeoutError):
    """A bounded wait on the capture worker expired."""


class _CaptureWorkerAbandoned(RuntimeError):
    """Internal signal: abandon the active cycle and close in the owner thread."""


def _now_utc() -> str:
    return canonical_utc(datetime.now(timezone.utc).isoformat(timespec="microseconds"))


class _Command:
    __slots__ = ("kind", "reply", "boundary", "force_dataset", "clean", "deadline_monotonic", "closing")

    def __init__(
        self, kind: str, *, boundary: str | None = None,
        force_dataset: bool = False, clean: bool = False,
        deadline_monotonic: float | None = None, closing: bool = False,
    ) -> None:
        self.kind = kind
        self.reply: queue.Queue = queue.Queue(maxsize=1)
        self.boundary = boundary
        self.force_dataset = force_dataset
        self.clean = clean
        self.deadline_monotonic = deadline_monotonic
        self.closing = closing


class CaptureWorkerV1:
    """Owns one capture in one daemon thread; see the module docstring."""

    def __init__(
        self,
        chain: str,
        factory: Callable[[], ProspectiveEvidenceCaptureV1],
        *,
        interval_seconds: float | None,
        clock: Callable[[], str] = _now_utc,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if interval_seconds is not None and not (
            isinstance(interval_seconds, (int, float)) and interval_seconds > 0
        ):
            raise ValueError("interval_seconds must be None or a positive number")
        self.chain = chain
        self._factory = factory
        self._interval = None if interval_seconds is None else float(interval_seconds)
        self._clock = clock
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._commands: queue.Queue = queue.Queue()
        self._start_reply: queue.Queue = queue.Queue(maxsize=1)
        self._thread: threading.Thread | None = None
        self._state = STATE_NEW
        self._abandoned = False
        self._failure: dict[str, str] | None = None
        self._failure_error: BaseException | None = None
        self._last_payload: dict[str, Any] | None = None
        self._cycles_completed = 0
        # Thread-owned bookkeeping: read and written only inside the worker.
        self._last_boundary: datetime | None = None
        self._deferred_boundary: str | None = None
        self._last_started: float | None = None

    # ------------------------------------------------------------------
    # Public, caller-side API
    # ------------------------------------------------------------------

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    @property
    def cycles_completed(self) -> int:
        with self._lock:
            return self._cycles_completed

    @property
    def abandoned(self) -> bool:
        """Whether abandonment has been requested, read under the worker lock."""
        with self._lock:
            return self._abandoned

    @property
    def last_payload(self) -> dict[str, Any] | None:
        with self._lock:
            return copy.deepcopy(self._last_payload)

    @property
    def boundary_floor(self) -> datetime | None:
        with self._lock:
            return self._boundary_floor()

    def _boundary_floor(self) -> datetime | None:
        if self._deferred_boundary is not None:
            return parse_utc(self._deferred_boundary)
        return self._last_boundary

    def is_thread_alive(self) -> bool:
        """Return whether the owner thread is still running."""
        with self._lock:
            thread = self._thread
        return thread is not None and thread.is_alive()

    def abandon(self, *, timeout_seconds: float = 0.0) -> None:
        """Request unclean shutdown; only the worker thread closes its capture.

        The optional wait is bounded.  An in-flight cycle observes the request
        at its next cooperative phase boundary; a blocked phase cannot be
        interrupted until that phase returns.
        """
        if timeout_seconds < 0:
            raise ValueError("timeout_seconds cannot be negative")
        with self._lock:
            self._abandoned = True
            thread = self._thread
            if thread is not None and thread.is_alive() and self._state not in (
                STATE_FAILED, STATE_STOPPED,
            ):
                self._commands.put(_Command("ABANDON"))
        if thread is not None and thread is not threading.current_thread() and timeout_seconds:
            thread.join(timeout=timeout_seconds)

    def start(self, *, timeout_seconds: float) -> None:
        """Create and start the capture in the worker thread; block until RUNNING."""
        _check_timeout(timeout_seconds)
        with self._lock:
            if self._state != STATE_NEW:
                raise RuntimeError(f"CAPTURE_WORKER_ALREADY_STARTED:{self.chain}")
            self._state = STATE_STARTING
            self._thread = threading.Thread(
                target=self._run, daemon=True, name=f"m3m3-capture-{self.chain}",
            )
            self._thread.start()
        try:
            ok, value = self._start_reply.get(timeout=timeout_seconds)
        except queue.Empty:
            with self._lock:
                if self._state == STATE_RUNNING:
                    return
                # The thread takes this flag under the same lock before it
                # reports RUNNING, so it closes the capture instead of running it.
                self._abandoned = True
            raise CaptureWorkerTimeoutV1(f"CAPTURE_WORKER_TIMEOUT:{self.chain}:start") from None
        if not ok:
            raise value

    def hold(self, *, timeout_seconds: float) -> None:
        """Stop autonomous cycles; return once no cycle is in flight."""
        self._request(_Command("HOLD"), op="hold", timeout_seconds=timeout_seconds)

    def sync(
        self, boundary_utc: str, *, force_dataset: bool = False, timeout_seconds: float,
        deadline_monotonic: float | None = None, closing: bool = False,
    ) -> dict[str, Any]:
        """Run exactly one capture cycle at ``boundary_utc`` while HELD."""
        return self._request(
            _Command("SYNC", boundary=boundary_utc, force_dataset=force_dataset,
                     deadline_monotonic=deadline_monotonic, closing=closing),
            op="sync", timeout_seconds=timeout_seconds,
        )

    def resume(self, *, timeout_seconds: float, deferred_boundary_utc: str | None = None) -> None:
        """Return from HELD to RUNNING; autonomous cycles continue."""
        self._request(_Command("RESUME", boundary=deferred_boundary_utc), op="resume", timeout_seconds=timeout_seconds)

    def stop(self, *, clean: bool, timeout_seconds: float) -> None:
        """Close the capture in the worker thread and join the thread.

        Idempotent.  On a FAILED worker it joins (bounded) and returns without
        raising, because the failure was already reported to the caller.
        """
        _check_timeout(timeout_seconds)
        deadline = time.monotonic() + timeout_seconds
        command: _Command | None = None
        with self._lock:
            state = self._state
            if state == STATE_STOPPED:
                return
            if state == STATE_NEW:
                self._state = STATE_STOPPED
                return
            if state == STATE_STARTING:
                raise RuntimeError(f"CAPTURE_WORKER_STOP_WHILE_STARTING:{self.chain}")
            if state in (STATE_RUNNING, STATE_HELD):
                if self._thread is None or not self._thread.is_alive():
                    raise self._died_error()
                command = _Command("STOP", clean=clean)
                self._commands.put(command)
        if command is None:  # FAILED: report already made; join only
            self._join_bounded(deadline, op="stop", raise_on_timeout=False)
            return
        try:
            ok, value = command.reply.get(timeout=timeout_seconds)
        except queue.Empty:
            raise CaptureWorkerTimeoutV1(f"CAPTURE_WORKER_TIMEOUT:{self.chain}:stop") from None
        if not ok:
            raise value
        self._join_bounded(deadline, op="stop", raise_on_timeout=True)

    def raise_if_failed(self) -> None:
        """Raise ``CaptureWorkerFailedV1`` if the worker failed or its thread died."""
        with self._lock:
            if self._state == STATE_FAILED:
                raise self._failed_error()
            if self._abandoned:
                raise CaptureWorkerFailedV1(f"CAPTURE_WORKER_ABANDONED:{self.chain}")
            if self._state in (STATE_STARTING, STATE_RUNNING, STATE_HELD) and (
                self._thread is None or not self._thread.is_alive()
            ):
                raise self._died_error()

    # ------------------------------------------------------------------
    # Caller-side helpers
    # ------------------------------------------------------------------

    def _request(self, command: _Command, *, op: str, timeout_seconds: float) -> Any:
        _check_timeout(timeout_seconds)
        self.raise_if_failed()
        with self._lock:
            state = self._state
            if state in (STATE_NEW, STATE_STARTING):
                raise RuntimeError(f"CAPTURE_WORKER_NOT_STARTED:{self.chain}:{op}")
            if state == STATE_STOPPED:
                raise RuntimeError(f"CAPTURE_WORKER_STOPPED:{self.chain}:{op}")
            if state == STATE_FAILED:
                raise self._failed_error()
            self._commands.put(command)
        try:
            ok, value = command.reply.get(timeout=timeout_seconds)
        except queue.Empty:
            raise CaptureWorkerTimeoutV1(f"CAPTURE_WORKER_TIMEOUT:{self.chain}:{op}") from None
        if not ok:
            raise value
        return value

    def _join_bounded(self, deadline: float, *, op: str, raise_on_timeout: bool) -> None:
        thread = self._thread
        if thread is None or thread is threading.current_thread():
            return
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
        if thread.is_alive() and raise_on_timeout:
            raise CaptureWorkerTimeoutV1(f"CAPTURE_WORKER_TIMEOUT:{self.chain}:{op}")

    def _failed_error(self) -> CaptureWorkerFailedV1:
        record = self._failure or {"type": "Unknown", "message": ""}
        error = CaptureWorkerFailedV1(
            f"CAPTURE_WORKER_FAILED:{self.chain}:{record['type']}:{record['message']}",
        )
        if self._failure_error is not None:
            error.__cause__ = self._failure_error
        return error

    def _died_error(self) -> CaptureWorkerFailedV1:
        return CaptureWorkerFailedV1(f"CAPTURE_WORKER_DIED:{self.chain}")

    # ------------------------------------------------------------------
    # Worker thread
    # ------------------------------------------------------------------

    def _run(self) -> None:
        capture: ProspectiveEvidenceCaptureV1 | None = None
        current: list[_Command] = []
        try:
            capture = self._factory()
            capture.start()
            with self._lock:
                if self._abandoned:
                    raise CaptureWorkerTimeoutV1(
                        f"CAPTURE_WORKER_TIMEOUT:{self.chain}:start",
                    )
                self._state = STATE_RUNNING
            self._start_reply.put_nowait((True, None))
        except BaseException as error:  # noqa: BLE001 - fail closed on anything
            self._fail(error, capture, None)
            self._start_reply.put_nowait((False, self._failed_error()))
            return
        try:
            self._loop(capture, current)
        except BaseException as error:  # noqa: BLE001
            self._fail(error, capture, current[0] if current else None)

    def _loop(self, capture: ProspectiveEvidenceCaptureV1, current: list[_Command]) -> None:
        while True:
            with self._lock:
                state = self._state
                abandoned = self._abandoned
            if abandoned:
                raise _CaptureWorkerAbandoned(f"CAPTURE_WORKER_ABANDONED:{self.chain}")
            wait = _POLL_SECONDS
            if state == STATE_RUNNING and self._interval is not None:
                if self._last_started is None:
                    wait = 0.0  # the first cycle runs right after STARTED
                else:
                    due_in = self._last_started + self._interval - self._monotonic()
                    wait = min(_POLL_SECONDS, max(0.0, due_in))
            try:
                command = self._commands.get(timeout=wait)
            except queue.Empty:
                command = None
            if command is not None:
                current[:] = [command]
                if self._serve(command, capture) == "STOP":
                    return
                current.clear()
                continue
            with self._lock:
                state = self._state
            if state != STATE_RUNNING or self._interval is None:
                continue
            due = self._last_started is None or (
                self._monotonic() >= self._last_started + self._interval
            )
            if due:
                boundary = self._clock()
                floor = self.boundary_floor
                if floor is not None and parse_utc(boundary) < floor:
                    # Back off on the normal cadence without reading stores or
                    # feeding a synthetic future boundary to the capture.
                    self._last_started = self._monotonic()
                    continue
                self._cycle(capture, boundary, force_dataset=False)

    def _serve(self, command: _Command, capture: ProspectiveEvidenceCaptureV1) -> str | None:
        with self._lock:
            abandoned = self._abandoned
        if abandoned and command.kind != "ABANDON":
            raise _CaptureWorkerAbandoned(f"CAPTURE_WORKER_ABANDONED:{self.chain}")
        if command.kind == "HOLD":
            with self._lock:
                if self._state in (STATE_RUNNING, STATE_HELD):
                    self._state = STATE_HELD
            command.reply.put_nowait((True, None))
            return None
        if command.kind == "RESUME":
            with self._lock:
                if command.boundary is not None and self._deferred_boundary is None and (
                    self._last_boundary is None or parse_utc(command.boundary) > self._last_boundary
                ):
                    self._deferred_boundary = command.boundary
                if self._state in (STATE_RUNNING, STATE_HELD):
                    self._state = STATE_RUNNING
            command.reply.put_nowait((True, None))
            return None
        if command.kind == "SYNC":
            with self._lock:
                held = self._state == STATE_HELD
            if not held:
                command.reply.put_nowait(
                    (False, RuntimeError(f"CAPTURE_WORKER_SYNC_WITHOUT_HOLD:{self.chain}")),
                )
                return None
            payload = self._cycle(capture, command.boundary, force_dataset=command.force_dataset,
                                  deadline_monotonic=command.deadline_monotonic, sync=True,
                                  closing=command.closing)
            command.reply.put_nowait((True, copy.deepcopy(payload)))
            return None
        if command.kind == "STOP":
            try:
                capture.close(clean_shutdown=command.clean, verify_sources=True)
            except BaseException as error:  # noqa: BLE001
                # The capture has already been closed (or attempted); do not close again.
                self._fail(error, None, command)
                return "STOP"
            with self._lock:
                self._state = STATE_STOPPED
                pending = self._drain_locked()
            command.reply.put_nowait((True, None))
            for other in pending:
                other.reply.put_nowait((False, RuntimeError(
                    f"CAPTURE_WORKER_STOPPED:{self.chain}:{other.kind.lower()}",
                )))
            return "STOP"
        if command.kind == "ABANDON":
            raise _CaptureWorkerAbandoned(f"CAPTURE_WORKER_ABANDONED:{self.chain}")
        raise RuntimeError(f"CAPTURE_WORKER_UNKNOWN_COMMAND:{command.kind}")

    def _cycle(
        self, capture: ProspectiveEvidenceCaptureV1, boundary: str | None, *,
        force_dataset: bool, deadline_monotonic: float | None = None, sync: bool = False,
        closing: bool = False,
    ) -> dict[str, Any]:
        """Run one capture cycle.  Raises (and so fails the worker) on any error."""
        if boundary is None:
            raise RuntimeError(f"CAPTURE_WORKER_MISSING_BOUNDARY:{self.chain}")
        parsed = parse_utc(boundary)
        floor = self.boundary_floor
        if floor is not None and parsed < floor:
            raise RuntimeError(
                f"CAPTURE_BOUNDARY_REGRESSED:{self.chain}:"
                f"{floor.isoformat()}:{boundary}",
            )
        # The manager resumes periodic work after a deferred checkpoint.
        # Finish the retained batch before admitting a new cycle. A synchronous
        # caller also needs its requested boundary, using the same deadline.
        deferred = self._deferred_boundary
        if deferred is not None and parse_utc(deferred) != parsed:
            payload = self._run_cycle(capture, deferred, False, deadline_monotonic)
            if payload.get("deadline_reached") or not sync:
                return payload
        return self._run_cycle(capture, boundary, force_dataset, deadline_monotonic, closing=closing)

    def _run_cycle(
        self, capture: ProspectiveEvidenceCaptureV1, boundary: str,
        force_dataset: bool, deadline_monotonic: float | None,
        *, closing: bool = False,
    ) -> dict[str, Any]:
        self._last_started = self._monotonic()
        def should_abort() -> bool:
            with self._lock:
                return self._abandoned

        kwargs: dict[str, Any] = {"boundary_utc": boundary}
        if force_dataset:
            kwargs["force_dataset"] = True
        if closing:
            kwargs["closing"] = True
        kwargs["should_abort"] = should_abort
        if deadline_monotonic is not None:
            kwargs["should_yield"] = lambda: self._monotonic() >= deadline_monotonic
        payload = capture.cycle(**kwargs)
        if should_abort():
            raise _CaptureWorkerAbandoned(f"CAPTURE_WORKER_ABANDONED:{self.chain}")
        with self._lock:
            self._last_boundary = parse_utc(boundary)
            self._deferred_boundary = boundary if payload.get("deadline_reached") else None
            if not payload.get("deadline_reached"):
                self._last_payload = copy.deepcopy(payload)
                self._cycles_completed += 1
        return payload

    def _drain_locked(self) -> list[_Command]:
        pending: list[_Command] = []
        while True:
            try:
                pending.append(self._commands.get_nowait())
            except queue.Empty:
                return pending

    def _fail(
        self, error: BaseException, capture: ProspectiveEvidenceCaptureV1 | None,
        command: _Command | None,
    ) -> None:
        """Record the first failure, close the capture unclean, reply to waiters."""
        record = {
            "type": type(error).__name__,
            "message": str(error),
            "traceback": "".join(traceback.format_exception(
                type(error), error, error.__traceback__,
            )),
        }
        with self._lock:
            if self._failure is None:
                self._failure = record
                self._failure_error = error
            self._state = STATE_FAILED
            pending = self._drain_locked()
        if capture is not None:
            try:
                capture.close(clean_shutdown=False, verify_sources=False)
            except BaseException as secondary:  # noqa: BLE001 - never mask the first
                with self._lock:
                    if self._failure is not None:
                        self._failure["secondary"] = f"{type(secondary).__name__}: {secondary}"
        replies = ([command] if command is not None else []) + pending
        for item in replies:
            item.reply.put_nowait((False, self._failed_error()))


def _check_timeout(timeout_seconds: float) -> None:
    if not (isinstance(timeout_seconds, (int, float)) and timeout_seconds > 0):
        raise ValueError("timeout_seconds must be a positive number")
