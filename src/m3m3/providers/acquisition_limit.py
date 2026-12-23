"""Live acquisition deadline and cooperative stop checks."""
from __future__ import annotations

from dataclasses import dataclass
from threading import Event
from typing import Callable

from .contracts import ProviderBudgetExceeded


POLL_SECONDS = 0.05


@dataclass(frozen=True)
class AcquisitionLimit:
    deadline: float | None = None
    cancelled: Callable[[], bool] | None = None

    def remaining(self, provider: str, clock: Callable[[], float]) -> float:
        if self.cancelled is not None and self.cancelled():
            raise ProviderBudgetExceeded(provider, 0, "acquisition_stopped")
        if self.deadline is None:
            return float("inf")
        remaining = self.deadline - clock()
        if remaining <= 0:
            raise ProviderBudgetExceeded(provider, 0, "acquisition_deadline")
        return remaining

    def sleep(
        self, seconds: float, provider: str, clock: Callable[[], float],
        sleep: Callable[[float], None],
    ) -> None:
        if seconds >= self.remaining(provider, clock):
            raise ProviderBudgetExceeded(provider, 0, "acquisition_deadline")
        if self.cancelled is None:
            sleep(seconds)
            return
        until = clock() + seconds
        while (delay := until - clock()) > 0:
            sleep(min(delay, POLL_SECONDS))
            self.remaining(provider, clock)

    def wait(
        self, done: Event, provider: str, clock: Callable[[], float],
        timeout: float = float("inf"),
    ) -> bool:
        until = clock() + timeout
        while True:
            remaining = self.remaining(provider, clock)
            delay = min(remaining, until - clock())
            if delay <= 0:
                return False
            if done.wait(min(delay, POLL_SECONDS)):
                self.remaining(provider, clock)
                return clock() < until
