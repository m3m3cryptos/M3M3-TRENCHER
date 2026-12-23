"""Observable health counters for provider reads."""
from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timezone
from threading import Lock
import time
from typing import Callable


def _iso_utc(epoch_seconds: float | None) -> str | None:
    if epoch_seconds is None:
        return None
    return (
        datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * q
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


class ProviderHealth:
    """Thread-safe counters and latency samples for one provider."""

    def __init__(
        self,
        provider: str,
        *,
        latency_sample_limit: int = 512,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        if latency_sample_limit < 1:
            raise ValueError("latency_sample_limit must be >= 1")
        self.provider = str(provider)
        self._wall_clock = wall_clock
        self._lock = Lock()
        self._latencies: deque[float] = deque(maxlen=latency_sample_limit)
        self._failure_kinds: Counter[str] = Counter()
        self._requests_started = 0
        self._successes = 0
        self._failures = 0
        self._budget_rejected = 0
        self._stale_served = 0
        self._cache_hits: Counter[str] = Counter()
        self._suppressed: Counter[str] = Counter()
        self._retries = 0
        self._last_success: float | None = None
        self._last_failure: float | None = None
        self._consecutive_failures = 0

    def record_request_started(self) -> None:
        with self._lock:
            self._requests_started += 1

    def record_success(self, latency_seconds: float) -> None:
        now = float(self._wall_clock())
        with self._lock:
            self._successes += 1
            self._consecutive_failures = 0
            self._last_success = now
            self._latencies.append(max(0.0, float(latency_seconds)))

    def record_failure(self, kind: str, latency_seconds: float) -> None:
        now = float(self._wall_clock())
        failure_kind = str(kind or "UNKNOWN")
        with self._lock:
            self._failures += 1
            self._consecutive_failures += 1
            self._last_failure = now
            self._failure_kinds[failure_kind] += 1
            self._latencies.append(max(0.0, float(latency_seconds)))

    def record_budget_rejected(self) -> None:
        with self._lock:
            self._budget_rejected += 1

    def record_stale_served(self) -> None:
        with self._lock:
            self._stale_served += 1

    def record_cache_hit(self, freshness: str) -> None:
        state = str(freshness).upper()
        with self._lock:
            self._cache_hits[state] += 1

    def record_suppressed(self, reason: str) -> None:
        with self._lock:
            self._suppressed[str(reason or "UNKNOWN")] += 1

    def record_retry(self) -> None:
        with self._lock:
            self._retries += 1

    def snapshot(self) -> dict:
        with self._lock:
            latencies = list(self._latencies)
            failures = dict(sorted(self._failure_kinds.items()))
            cache_hits = dict(sorted(self._cache_hits.items()))
            suppressed = dict(sorted(self._suppressed.items()))
            return {
                "provider": self.provider,
                "requests_started": self._requests_started,
                "successes": self._successes,
                "failures": self._failures,
                "failure_kinds": failures,
                "rate_limited": failures.get("RATE_LIMITED", 0),
                "auth_failures": failures.get("AUTH_FAILURE", 0),
                "timeouts": failures.get("TIMEOUT", 0),
                "malformed_responses": failures.get("MALFORMED_RESPONSE", 0),
                "quota_exceeded": failures.get("QUOTA_EXCEEDED", 0),
                "budget_rejected": self._budget_rejected,
                "stale_served": self._stale_served,
                "cache_hits": sum(cache_hits.values()),
                "fresh_cache_hits": cache_hits.get("FRESH", 0),
                "stale_cache_hits": cache_hits.get("STALE", 0),
                "suppressed_requests": sum(suppressed.values()),
                "suppression_kinds": suppressed,
                "retries": self._retries,
                "consecutive_failures": self._consecutive_failures,
                "last_success": _iso_utc(self._last_success),
                "last_failure": _iso_utc(self._last_failure),
                "latency_p50_seconds": _percentile(latencies, 0.50),
                "latency_p95_seconds": _percentile(latencies, 0.95),
                "latency_samples": len(latencies),
            }


__all__ = ["ProviderHealth"]
