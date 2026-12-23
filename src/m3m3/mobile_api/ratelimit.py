"""Small in-memory sliding-window rate limiter."""
from __future__ import annotations

from collections import deque
import threading
from typing import Callable


class SlidingWindowLimiter:
    """Never evicts live keys; when full, new keys are treated as limited."""

    def __init__(self, limit: int, window: float, clock: Callable[[], float], max_keys: int = 20000) -> None:
        self.limit = limit
        self.window = window
        self.clock = clock
        self.max_keys = max_keys
        self._hits: dict[str, deque[float]] = {}
        self._lock = threading.Lock()
        self._last_prune = float("-inf")

    def allow(self, key: str) -> tuple[bool, int]:
        """Record a hit; return (allowed, retry_after_seconds)."""
        now = self.clock()
        with self._lock:
            hits = self._hits.get(key)
            if hits is None:
                if len(self._hits) >= self.max_keys:
                    self._prune(now)
                    if len(self._hits) >= self.max_keys:
                        return False, max(1, int(self.window))
                hits = self._hits[key] = deque()
            while hits and hits[0] <= now - self.window:
                hits.popleft()
            if len(hits) >= self.limit:
                return False, max(1, int(hits[0] + self.window - now) + 1)
            hits.append(now)
            return True, 0

    def _prune(self, now: float) -> None:
        # Drop only expired keys, and at most once per second.
        if now - self._last_prune < 1.0 and now >= self._last_prune:
            return
        self._last_prune = now
        for key in [k for k, v in self._hits.items() if not v or v[-1] <= now - self.window]:
            del self._hits[key]
