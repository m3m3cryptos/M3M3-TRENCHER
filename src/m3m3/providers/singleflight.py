"""Synchronous request coalescing for provider reads."""
from __future__ import annotations

from dataclasses import dataclass, field
from threading import Event, Lock
from typing import Any, Callable, Hashable


@dataclass
class _Flight:
    done: Event = field(default_factory=Event)
    value: Any = None
    error: BaseException | None = None


class SingleFlight:
    """Collapse concurrent calls with the same key into one loader invocation.

    Followers wait for the leader and receive the same value or exception.
    Completed flights are removed, so a later call is a fresh upstream attempt.
    """

    def __init__(self) -> None:
        self._lock = Lock()
        self._flights: dict[Hashable, _Flight] = {}
        self._coalesced = 0

    def do(
        self, key: Hashable, loader: Callable[[], Any], *,
        wait: Callable[[Event], object] = Event.wait,
    ) -> Any:
        with self._lock:
            flight = self._flights.get(key)
            if flight is None:
                flight = _Flight()
                self._flights[key] = flight
                leader = True
            else:
                leader = False
                self._coalesced += 1

        if leader:
            try:
                flight.value = loader()
            except BaseException as exc:
                flight.error = exc
            finally:
                flight.done.set()
                with self._lock:
                    if self._flights.get(key) is flight:
                        self._flights.pop(key, None)
        else:
            wait(flight.done)

        if flight.error is not None:
            raise flight.error
        return flight.value

    @property
    def inflight(self) -> int:
        with self._lock:
            return len(self._flights)

    @property
    def coalesced(self) -> int:
        with self._lock:
            return self._coalesced


__all__ = ["SingleFlight"]
