"""Thread-safe phase controls for CaptureWorkerV1 integration tests."""

from __future__ import annotations

import threading
from typing import Any


class FakeCaptureWorkerV1:
    """Synchronous stand-in used by manager tests without thread concerns."""

    def __init__(self, capture: Any) -> None:
        self.capture = capture
        self.state = "RUNNING"
        self.cycles_completed = 0
        self.last_payload: dict[str, Any] | None = None

    def raise_if_failed(self) -> None:
        return None

    def hold(self, *, timeout_seconds: float) -> None:
        self.state = "HELD"

    def resume(self, *, timeout_seconds: float, deferred_boundary_utc: str | None = None) -> None:
        self.state = "RUNNING"

    def sync(self, boundary_utc: str, *, force_dataset: bool = False,
             timeout_seconds: float, deadline_monotonic=None, closing=False) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"boundary_utc": boundary_utc}
        if force_dataset:
            kwargs["force_dataset"] = True
        payload = self.capture.cycle(**kwargs)
        if closing:
            # Manager-only tests use a capture with no durable work.
            payload = {"close_work": {
                "ledger_head_sequence": 0, "ledger_head_hash": "synthetic-empty",
                **dict.fromkeys(("undiscovered", "due", "failed", "future_horizons",
                                "open_evidence_windows", "terminal"), 0),
            }, **payload}
        self.cycles_completed += 1
        self.last_payload = payload
        return payload

    def stop(self, *, clean: bool, timeout_seconds: float) -> None:
        self.state = "STOPPED"
        self.capture.close(clean_shutdown=clean, verify_sources=True)


class PhaseBlockingCapture:
    """Blocks the first cycle, then exposes a cooperative phase boundary."""

    def __init__(self, *, entered: threading.Event, release: threading.Event,
                 raise_on_abort: bool = True) -> None:
        self.entered = entered
        self.release = release
        self.closed: list[tuple[bool, bool]] = []
        self.cycles = 0
        self.in_flight = 0
        self.raise_on_abort = raise_on_abort

    def start(self) -> None:
        return None

    def cycle(self, *, boundary_utc: str, force_dataset: bool = False,
              should_abort=None, should_yield=None) -> dict:
        self.cycles += 1
        current = self.cycles
        self.in_flight += 1
        try:
            if current == 1:
                self.entered.set()
                self.release.wait(5)
            if self.raise_on_abort and should_abort is not None and should_abort():
                raise RuntimeError("CAPTURE_CYCLE_ABORTED_AT_PHASE_BOUNDARY")
            if should_yield is not None and should_yield():
                return {"deadline_reached": True}
            return {"boundary_utc": boundary_utc, "cycle": current}
        finally:
            self.in_flight -= 1

    def close(self, *, clean_shutdown: bool = True, verify_sources: bool = True) -> None:
        self.closed.append((clean_shutdown, verify_sources))
