"""Unit tests for ``CaptureWorkerV1`` (D2-A).

Most tests drive a controllable fake capture in the worker thread.  T1 runs a
real ``ProspectiveEvidenceCaptureV1`` and records the thread of every SQLite
connection and every capture call.
"""

from __future__ import annotations

import sqlite3
import threading
import time

import pytest

from m3m3.campaign.capture_worker_v1 import (
    CaptureWorkerFailedV1,
    CaptureWorkerTimeoutV1,
    CaptureWorkerV1,
)
from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveEvidenceCaptureV1
from tests.unit.test_prospective_evidence_capture_v1 import (
    TOKENS,
    _at,
    _complete_series,
    _config,
    _sources,
)


class FakeCapture:
    """Records every call with the thread it ran in; failures are injected."""

    def __init__(self, *, fail_on: int | None = None, error: BaseException | None = None,
                 start_error: BaseException | None = None, delay: float = 0.0,
                 block: threading.Event | None = None, close_error: BaseException | None = None):
        self.fail_on = fail_on
        self.error = error or RuntimeError("INJECTED_CYCLE_FAILURE")
        self.start_error = start_error
        self.delay = delay
        self.block = block
        self.close_error = close_error
        self.entered = threading.Event()
        self.in_flight = 0
        self.starts: list[int] = []
        self.cycles: list[tuple[int, str, bool]] = []
        self.abort_hook_seen: list[bool] = []
        self.closes: list[tuple[int, bool, bool]] = []

    def start(self) -> None:
        self.starts.append(threading.get_ident())
        if self.start_error is not None:
            raise self.start_error

    def cycle(self, *, boundary_utc: str, force_dataset: bool = False,
              should_abort=None) -> dict:
        self.abort_hook_seen.append(callable(should_abort))
        self.cycles.append((threading.get_ident(), boundary_utc, force_dataset))
        self.in_flight += 1
        self.entered.set()
        try:
            if self.block is not None:
                self.block.wait(5)
            if self.delay:
                time.sleep(self.delay)
            if self.fail_on is not None and len(self.cycles) == self.fail_on:
                raise self.error
            return {"boundary_utc": boundary_utc, "cycle": len(self.cycles)}
        finally:
            self.in_flight -= 1

    def close(self, *, clean_shutdown: bool = True, verify_sources: bool = True) -> None:
        self.closes.append((threading.get_ident(), clean_shutdown, verify_sources))
        if self.close_error is not None:
            raise self.close_error


def _clock(start: int = 500, step: int = 1):
    counter = iter(range(start, 10 ** 9, step))
    return lambda: _at(next(counter))


def _worker(capture, *, interval=None, clock=None, monotonic=time.monotonic):
    return CaptureWorkerV1(
        "solana", lambda: capture, interval_seconds=interval,
        clock=clock or _clock(), monotonic=monotonic,
    )


def _wait_for(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def _worker_threads_alive() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name == "m3m3-capture-solana" and t.is_alive()]


def test_every_capture_call_and_sqlite_connection_runs_in_the_worker_thread(
    tmp_path, monkeypatch,
) -> None:
    decision_root, _, fused, _ = _sources(tmp_path, tokens=TOKENS[:2], decisions=2)
    for token in TOKENS[:2]:
        _complete_series(fused, token)
    main = threading.get_ident()
    factory_threads: list[int] = []
    calls: list[tuple[str, int]] = []
    connects: list[int] = []
    abort_hooks: list[bool] = []
    real_connect = sqlite3.connect

    def recording_connect(*args, **kwargs):
        connects.append(threading.get_ident())
        return real_connect(*args, **kwargs)

    class Recording:
        def __init__(self, inner):
            self._inner = inner

        def start(self):
            calls.append(("start", threading.get_ident()))
            self._inner.start()

        def cycle(self, **kwargs):
            calls.append(("cycle", threading.get_ident()))
            abort_hooks.append(callable(kwargs.get("should_abort")))
            return self._inner.cycle(**kwargs)

        def close(self, **kwargs):
            calls.append(("close", threading.get_ident()))
            self._inner.close(**kwargs)

    def factory():
        factory_threads.append(threading.get_ident())
        return Recording(ProspectiveEvidenceCaptureV1(
            root=tmp_path / "capture", config=_config(decision_root, fused),
            allow_test_root=True, clock=lambda: _at(500),
        ))

    monkeypatch.setattr(sqlite3, "connect", recording_connect)
    worker = CaptureWorkerV1("solana", factory, interval_seconds=None)
    worker.start(timeout_seconds=10)
    worker.hold(timeout_seconds=10)
    worker.sync(_at(500), timeout_seconds=10)
    worker.sync(_at(600), timeout_seconds=10)
    worker.stop(clean=True, timeout_seconds=10)

    worker_ids = {ident for _, ident in calls}
    assert len(worker_ids) == 1 and main not in worker_ids
    assert factory_threads == list(worker_ids)
    assert [name for name, _ in calls] == ["start", "cycle", "cycle", "close"]
    assert abort_hooks == [True, True]
    assert connects and set(connects) == worker_ids


def test_hold_returns_only_after_the_in_flight_cycle_finished() -> None:
    capture = FakeCapture(delay=0.3)
    worker = _worker(capture, interval=0.02)
    worker.start(timeout_seconds=5)
    assert _wait_for(capture.entered.is_set)
    worker.hold(timeout_seconds=5)
    assert capture.in_flight == 0
    assert worker.state == "HELD"
    worker.stop(clean=True, timeout_seconds=5)


def test_timed_out_cycle_is_abandoned_at_phase_boundary_without_completion() -> None:
    from tests.fakes_capture_worker_v1 import PhaseBlockingCapture

    entered, release = threading.Event(), threading.Event()
    capture = PhaseBlockingCapture(entered=entered, release=release, raise_on_abort=False)
    worker = _worker(capture, interval=0.01)
    worker.start(timeout_seconds=5)
    assert entered.wait(2)
    with pytest.raises(CaptureWorkerTimeoutV1):
        worker.hold(timeout_seconds=0.02)

    assert worker.abandoned is False
    worker.abandon()
    assert worker.abandoned is True
    release.set()

    assert _wait_for(lambda: not worker.is_thread_alive())
    assert worker.cycles_completed == 0
    assert worker.last_payload is None
    assert capture.closed == [(False, False)]
    with pytest.raises(CaptureWorkerFailedV1, match="CAPTURE_WORKER_FAILED:solana"):
        worker.sync(_at(600), timeout_seconds=1)


def test_no_autonomous_cycle_while_held_and_cycles_restart_after_resume() -> None:
    capture = FakeCapture()
    interval = 0.05
    worker = _worker(capture, interval=interval)
    worker.start(timeout_seconds=5)
    assert _wait_for(lambda: len(capture.cycles) >= 2)
    worker.hold(timeout_seconds=5)
    held_at = len(capture.cycles)
    time.sleep(3 * interval + 0.1)  # at least three intervals while HELD
    assert len(capture.cycles) == held_at
    worker.resume(timeout_seconds=5)
    assert _wait_for(lambda: len(capture.cycles) > held_at)
    worker.stop(clean=True, timeout_seconds=5)


def test_a_cycle_that_raises_fails_the_worker_closed_and_is_never_swallowed() -> None:
    capture = FakeCapture(fail_on=2)
    worker = _worker(capture)
    worker.start(timeout_seconds=5)
    worker.hold(timeout_seconds=5)
    worker.sync("2026-10-15T12:00:01.000000Z", timeout_seconds=5)
    with pytest.raises(CaptureWorkerFailedV1) as failed:
        worker.sync("2026-10-15T12:00:02.000000Z", timeout_seconds=5)
    assert "CAPTURE_WORKER_FAILED:solana:RuntimeError:INJECTED_CYCLE_FAILURE" in str(failed.value)
    assert worker.state == "FAILED"
    # close ran in the worker thread, unclean, before the failure was reported.
    worker_thread = capture.starts[0]
    assert capture.closes == [(worker_thread, False, False)]
    with pytest.raises(CaptureWorkerFailedV1, match="CAPTURE_WORKER_FAILED:solana:RuntimeError"):
        worker.raise_if_failed()
    with pytest.raises(CaptureWorkerFailedV1):
        worker.hold(timeout_seconds=5)
    with pytest.raises(CaptureWorkerFailedV1):
        worker.sync("2026-10-15T12:00:03.000000Z", timeout_seconds=5)
    with pytest.raises(CaptureWorkerFailedV1):
        worker.resume(timeout_seconds=5)
    assert len(capture.cycles) == 2  # no cycle ran after the failure
    worker.stop(clean=True, timeout_seconds=5)  # joins, does not raise
    assert worker.state == "FAILED"


@pytest.mark.parametrize("where", ["factory", "start"])
def test_start_failure_raises_chained_failed_error_and_closes_unclean(where) -> None:
    original = RuntimeError(f"INJECTED_{where.upper()}_FAILURE")
    if where == "factory":
        def factory():
            raise original
        worker = CaptureWorkerV1("solana", factory, interval_seconds=None)
        capture = None
    else:
        capture = FakeCapture(start_error=original)
        worker = _worker(capture)
    with pytest.raises(CaptureWorkerFailedV1) as raised:
        worker.start(timeout_seconds=5)
    assert raised.value.__cause__ is original
    assert f"CAPTURE_WORKER_FAILED:solana:RuntimeError:INJECTED_{where.upper()}_FAILURE" in str(raised.value)
    assert worker.state == "FAILED"
    if capture is not None:
        assert capture.closes == [(capture.starts[0], False, False)]
    with pytest.raises(RuntimeError, match="ALREADY_STARTED"):
        worker.start(timeout_seconds=5)  # second start is a caller error


def test_timeouts_are_bounded_and_the_thread_still_exits_when_released() -> None:
    release = threading.Event()
    capture = FakeCapture(block=release)
    worker = _worker(capture, interval=0.01)
    worker.start(timeout_seconds=5)
    assert _wait_for(capture.entered.is_set)

    started = time.monotonic()
    with pytest.raises(CaptureWorkerTimeoutV1, match="CAPTURE_WORKER_TIMEOUT:solana:hold"):
        worker.hold(timeout_seconds=0.2)
    assert time.monotonic() - started < 2.0

    started = time.monotonic()
    with pytest.raises(CaptureWorkerTimeoutV1, match="CAPTURE_WORKER_TIMEOUT:solana:stop"):
        worker.stop(clean=True, timeout_seconds=0.2)
    assert time.monotonic() - started < 2.0

    release.set()
    assert _wait_for(lambda: worker.state == "STOPPED")
    assert _wait_for(lambda: not _worker_threads_alive())
    assert capture.closes and capture.closes[-1][1] is True


def test_boundary_regression_fails_closed_before_the_cycle_runs() -> None:
    capture = FakeCapture()
    worker = _worker(capture)
    worker.start(timeout_seconds=5)
    worker.hold(timeout_seconds=5)
    worker.sync(_at(500), timeout_seconds=5)
    with pytest.raises(CaptureWorkerFailedV1) as failed:
        worker.sync(_at(400), timeout_seconds=5)
    assert "CAPTURE_BOUNDARY_REGRESSED" in str(failed.value)
    assert len(capture.cycles) == 1  # the regressed cycle never ran
    assert capture.closes and capture.closes[-1][1] is False
    assert worker.state == "FAILED"


def test_stop_closes_clean_in_the_worker_thread_joins_and_is_idempotent() -> None:
    capture = FakeCapture()
    worker = _worker(capture)
    worker.start(timeout_seconds=5)
    worker.hold(timeout_seconds=5)
    worker.sync(_at(500), timeout_seconds=5)
    worker.stop(clean=True, timeout_seconds=5)
    assert capture.closes == [(capture.starts[0], True, True)]
    assert worker.state == "STOPPED"
    assert not _worker_threads_alive()
    worker.stop(clean=True, timeout_seconds=5)  # no-op
    assert len(capture.closes) == 1
    assert worker.cycles_completed == 1 and worker.last_payload["boundary_utc"] == _at(500)


def test_sync_without_hold_is_refused_and_changes_nothing() -> None:
    capture = FakeCapture()
    worker = _worker(capture)
    worker.start(timeout_seconds=5)
    with pytest.raises(RuntimeError, match="CAPTURE_WORKER_SYNC_WITHOUT_HOLD"):
        worker.sync(_at(500), timeout_seconds=5)
    assert worker.state == "RUNNING"
    assert capture.cycles == [] and worker.cycles_completed == 0
    worker.stop(clean=True, timeout_seconds=5)


def test_last_payload_is_a_deep_copy_taken_under_the_lock() -> None:
    capture = FakeCapture()
    worker = _worker(capture)
    worker.start(timeout_seconds=5)
    worker.hold(timeout_seconds=5)
    worker.sync(_at(500), timeout_seconds=5)
    first = worker.last_payload
    first["boundary_utc"] = "mutated"
    assert worker.last_payload["boundary_utc"] == _at(500)
    worker.stop(clean=True, timeout_seconds=5)
