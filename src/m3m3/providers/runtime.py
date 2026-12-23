"""Composable runtime boundary for read-only external providers."""
from __future__ import annotations

import time
from threading import Event
from typing import Callable, Hashable, Iterable

from .budget import BudgetDecision, ProviderBudget
from .cache import CacheLookup, SemanticTTLCache
from .contracts import (
    ProviderBudgetExceeded,
    ProviderError,
    ProviderFetchResult,
    UnsupportedProviderCapability,
)
from .health import ProviderHealth
from .singleflight import SingleFlight


class ProviderRuntime:
    """Compose capability, cache, SingleFlight, budget and health semantics.

    ProviderRuntime does not perform retries automatically and does not know how
    to build HTTP/RPC/CLI requests. Adapters supply a read-only loader callable.
    """

    def __init__(
        self,
        provider: str,
        *,
        capabilities: Iterable[str],
        budget: ProviderBudget | None = None,
        cache: SemanticTTLCache | None = None,
        health: ProviderHealth | None = None,
        singleflight: SingleFlight | None = None,
        monotonic_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.provider = str(provider)
        self.capabilities = frozenset(map(str, capabilities))
        self.budget = budget or ProviderBudget()
        self.cache = cache or SemanticTTLCache()
        self.health = health or ProviderHealth(self.provider)
        self.singleflight = singleflight or SingleFlight()
        self._monotonic_clock = monotonic_clock

    def supports(self, operation: str) -> bool:
        return str(operation) in self.capabilities

    @staticmethod
    def _cached_result(
        provider: str,
        operation: str,
        lookup: CacheLookup,
        *,
        source: str,
        refresh_error: ProviderError | None = None,
    ) -> ProviderFetchResult:
        return ProviderFetchResult(
            provider=provider,
            operation=operation,
            value=lookup.value,
            source=source,
            freshness=lookup.state,
            cache_age_seconds=lookup.age_seconds,
            refresh_error=refresh_error,
        )

    def fetch(
        self,
        operation: str,
        key: Hashable,
        loader: Callable[[], object],
        *,
        allow_stale_on_pressure: bool = False,
        allow_stale_on_error: bool = False,
        preflight: Callable[[], None] | None = None,
        wait_for_budget: Callable[[BudgetDecision], bool] | None = None,
        wait_for_flight: Callable[[Event], object] = Event.wait,
    ) -> ProviderFetchResult:
        """Fetch one read operation with explicit cache/freshness provenance."""
        operation = str(operation)
        if not self.supports(operation):
            raise UnsupportedProviderCapability(self.provider, operation)

        first_lookup = self.cache.lookup(operation, key)
        if first_lookup.state == "FRESH":
            self.health.record_cache_hit("FRESH")
            return self._cached_result(
                self.provider,
                operation,
                first_lookup,
                source="CACHE_FRESH",
            )

        flight_key = (self.provider, operation, key)

        def stale_result(refresh_error: ProviderError | None = None) -> ProviderFetchResult | None:
            lookup = self.cache.lookup(operation, key)
            if lookup.state != "STALE":
                return None
            self.health.record_stale_served()
            self.health.record_cache_hit("STALE")
            return self._cached_result(
                self.provider, operation, lookup, source="CACHE_STALE", refresh_error=refresh_error,
            )

        def _leader() -> ProviderFetchResult:
            lookup = self.cache.lookup(operation, key)
            if lookup.state == "FRESH":
                self.health.record_cache_hit("FRESH")
                return self._cached_result(
                    self.provider,
                    operation,
                    lookup,
                    source="CACHE_FRESH",
                )

            try:
                while True:
                    if preflight is not None:
                        preflight()
                    budget = self.budget.try_acquire()
                    if budget.allowed or wait_for_budget is None or not wait_for_budget(budget):
                        break
            except ProviderError as exc:
                self.health.record_suppressed(exc.kind)
                if allow_stale_on_pressure and (cached := stale_result()) is not None:
                    return cached
                raise
            if not budget.allowed:
                self.health.record_budget_rejected()
                if allow_stale_on_pressure and (cached := stale_result()) is not None:
                    return cached
                raise ProviderBudgetExceeded(
                    self.provider,
                    budget.wait_seconds,
                    budget.reason,
                )

            started = float(self._monotonic_clock())
            self.health.record_request_started()
            try:
                value = loader()
            except ProviderError as exc:
                latency = max(0.0, float(self._monotonic_clock()) - started)
                self.health.record_failure(exc.kind, latency)
                if allow_stale_on_error and (cached := stale_result(exc)) is not None:
                    return cached
                raise
            except Exception:
                latency = max(0.0, float(self._monotonic_clock()) - started)
                self.health.record_failure("UNKNOWN", latency)
                raise

            latency = max(0.0, float(self._monotonic_clock()) - started)
            self.health.record_success(latency)
            self.cache.put(operation, key, value)
            return ProviderFetchResult(
                provider=self.provider,
                operation=operation,
                value=value,
                source="LIVE",
                freshness="FRESH",
                cache_age_seconds=0.0,
            )

        return self.singleflight.do(flight_key, _leader, wait=wait_for_flight)

    def status(self) -> dict:
        return {
            "provider": self.provider,
            "capabilities": tuple(sorted(self.capabilities)),
            "budget": self.budget.snapshot(),
            "health": self.health.snapshot(),
            "inflight": self.singleflight.inflight,
            "singleflight_coalesced": self.singleflight.coalesced,
            "cache": self.cache.snapshot(),
        }


__all__ = ["ProviderRuntime"]
