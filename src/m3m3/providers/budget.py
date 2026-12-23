"""Deterministic local budgets for provider reads."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from threading import Lock
import time
from typing import Callable


@dataclass(frozen=True)
class BudgetDecision:
    allowed: bool
    wait_seconds: float
    reason: str
    requests_in_window: int
    remaining_estimate: int | None


class ProviderBudget:
    """Thread-safe min-interval + rolling-window request budget.

    The budget never sleeps. It returns an explicit decision so schedulers can
    choose whether to defer work, serve stale data, or fail closed.
    """

    def __init__(
        self,
        *,
        min_interval_seconds: float = 0.0,
        max_requests_per_window: int | None = None,
        window_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if min_interval_seconds < 0:
            raise ValueError("min_interval_seconds must be >= 0")
        if max_requests_per_window is not None and max_requests_per_window < 1:
            raise ValueError("max_requests_per_window must be >= 1")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be > 0")
        self.min_interval_seconds = float(min_interval_seconds)
        self.max_requests_per_window = max_requests_per_window
        self.window_seconds = float(window_seconds)
        self._clock = clock
        self._lock = Lock()
        self._timestamps: deque[float] = deque()
        self._last_request_at: float | None = None

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._timestamps and self._timestamps[0] <= cutoff:
            self._timestamps.popleft()

    def try_acquire(self) -> BudgetDecision:
        now = float(self._clock())
        with self._lock:
            self._prune(now)

            interval_wait = 0.0
            if self._last_request_at is not None:
                interval_wait = max(
                    0.0,
                    self._last_request_at + self.min_interval_seconds - now,
                )

            window_wait = 0.0
            if (
                self.max_requests_per_window is not None
                and len(self._timestamps) >= self.max_requests_per_window
            ):
                window_wait = max(
                    0.0,
                    self._timestamps[0] + self.window_seconds - now,
                )

            wait_seconds = max(interval_wait, window_wait)
            if wait_seconds > 0:
                if window_wait >= interval_wait and window_wait > 0:
                    reason = "rolling_window"
                else:
                    reason = "min_interval"
                remaining = (
                    None
                    if self.max_requests_per_window is None
                    else max(0, self.max_requests_per_window - len(self._timestamps))
                )
                return BudgetDecision(
                    allowed=False,
                    wait_seconds=wait_seconds,
                    reason=reason,
                    requests_in_window=len(self._timestamps),
                    remaining_estimate=remaining,
                )

            self._timestamps.append(now)
            self._last_request_at = now
            remaining = (
                None
                if self.max_requests_per_window is None
                else max(0, self.max_requests_per_window - len(self._timestamps))
            )
            return BudgetDecision(
                allowed=True,
                wait_seconds=0.0,
                reason="allowed",
                requests_in_window=len(self._timestamps),
                remaining_estimate=remaining,
            )

    def snapshot(self) -> dict[str, float | int | None]:
        now = float(self._clock())
        with self._lock:
            self._prune(now)
            interval_wait = (
                0.0
                if self._last_request_at is None
                else max(
                    0.0,
                    self._last_request_at + self.min_interval_seconds - now,
                )
            )
            window_wait = 0.0
            if (
                self.max_requests_per_window is not None
                and len(self._timestamps) >= self.max_requests_per_window
            ):
                window_wait = max(
                    0.0,
                    self._timestamps[0] + self.window_seconds - now,
                )
            remaining = (
                None
                if self.max_requests_per_window is None
                else max(0, self.max_requests_per_window - len(self._timestamps))
            )
            return {
                "min_interval_seconds": self.min_interval_seconds,
                "window_seconds": self.window_seconds,
                "max_requests_per_window": self.max_requests_per_window,
                "requests_in_window": len(self._timestamps),
                "remaining_estimate": remaining,
                "seconds_until_available": max(interval_wait, window_wait),
            }


__all__ = ["BudgetDecision", "ProviderBudget"]
