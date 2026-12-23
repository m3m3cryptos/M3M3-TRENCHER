"""Semantic-TTL cache for provider observations."""
from __future__ import annotations

from dataclasses import dataclass
from threading import Lock
import time
from typing import Any, Callable, Hashable, Mapping


@dataclass(frozen=True)
class CachePolicy:
    ttl_seconds: float
    stale_seconds: float = 0.0

    def __post_init__(self) -> None:
        if self.ttl_seconds < 0:
            raise ValueError("ttl_seconds must be >= 0")
        if self.stale_seconds < 0:
            raise ValueError("stale_seconds must be >= 0")


@dataclass(frozen=True)
class CacheLookup:
    state: str
    value: Any = None
    age_seconds: float | None = None


@dataclass
class _Entry:
    value: Any
    stored_at: float


class SemanticTTLCache:
    """Cache whose lifetime is selected by operation semantics."""

    def __init__(
        self,
        policies: Mapping[str, CachePolicy] | None = None,
        *,
        max_entries: int = 512,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if type(max_entries) is not int or max_entries < 1:
            raise ValueError("max_entries must be a positive integer")
        self._clock = clock
        self._policies = dict(policies or {})
        self._entries: dict[tuple[str, Hashable], _Entry] = {}
        self._max_entries = max_entries
        self._evictions = 0
        self._lock = Lock()

    def set_policy(self, operation: str, policy: CachePolicy) -> None:
        with self._lock:
            self._policies[str(operation)] = policy

    def policy_for(self, operation: str) -> CachePolicy | None:
        with self._lock:
            return self._policies.get(str(operation))

    def put(self, operation: str, key: Hashable, value: Any) -> bool:
        operation = str(operation)
        with self._lock:
            if operation not in self._policies:
                return False
            cache_key = (operation, key)
            self._entries.pop(cache_key, None)
            while len(self._entries) >= self._max_entries:
                self._entries.pop(next(iter(self._entries)))
                self._evictions += 1
            self._entries[cache_key] = _Entry(
                value=value,
                stored_at=float(self._clock()),
            )
            return True

    def lookup(self, operation: str, key: Hashable) -> CacheLookup:
        operation = str(operation)
        now = float(self._clock())
        with self._lock:
            policy = self._policies.get(operation)
            if policy is None:
                return CacheLookup("UNKNOWN")
            entry = self._entries.get((operation, key))
            if entry is None:
                return CacheLookup("UNKNOWN")
            age = max(0.0, now - entry.stored_at)
            if age <= policy.ttl_seconds:
                state = "FRESH"
            elif age <= policy.ttl_seconds + policy.stale_seconds:
                state = "STALE"
            else:
                state = "EXPIRED"
            return CacheLookup(state, entry.value, age)

    def invalidate(self, operation: str, key: Hashable) -> bool:
        with self._lock:
            return self._entries.pop((str(operation), key), None) is not None

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "entries": len(self._entries),
                "max_entries": self._max_entries,
                "evictions": self._evictions,
            }


__all__ = ["CacheLookup", "CachePolicy", "SemanticTTLCache"]
