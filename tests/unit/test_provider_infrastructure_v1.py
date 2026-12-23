"""Provider Infrastructure V1 regression tests."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
import time

import pytest

from m3m3.providers import (
    CachePolicy,
    ProviderBudget,
    ProviderBudgetExceeded,
    ProviderCapabilityMatrix,
    ProviderRateLimited,
    ProviderRuntime,
    RetryPolicy,
    SemanticTTLCache,
    SingleFlight,
    UnsupportedProviderCapability,
)


class FakeClock:
    def __init__(self, value: float = 0.0):
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += float(seconds)


def test_singleflight_coalesces_concurrent_calls():
    singleflight = SingleFlight()
    calls = 0
    calls_lock = Lock()
    entered = Event()
    release = Event()

    def loader():
        nonlocal calls
        with calls_lock:
            calls += 1
        entered.set()
        assert release.wait(timeout=2)
        return {"price": 123.0}

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(singleflight.do, ("gmgn", "token"), loader) for _ in range(8)]
        assert entered.wait(timeout=2)
        time.sleep(0.05)
        assert singleflight.inflight == 1
        release.set()
        results = [future.result(timeout=2) for future in futures]

    assert calls == 1
    assert results == [{"price": 123.0}] * 8
    assert singleflight.inflight == 0
    assert singleflight.coalesced == 7


def test_singleflight_propagates_failure_and_allows_later_retry():
    singleflight = SingleFlight()
    calls = 0

    def broken():
        nonlocal calls
        calls += 1
        raise ProviderRateLimited("429")

    with pytest.raises(ProviderRateLimited):
        singleflight.do("same-key", broken)

    assert singleflight.do("same-key", lambda: "recovered") == "recovered"
    assert calls == 1


def test_provider_budget_enforces_min_interval():
    clock = FakeClock()
    budget = ProviderBudget(min_interval_seconds=2.0, clock=clock)

    assert budget.try_acquire().allowed is True
    denied = budget.try_acquire()
    assert denied.allowed is False
    assert denied.reason == "min_interval"
    assert denied.wait_seconds == pytest.approx(2.0)

    clock.advance(2.0)
    assert budget.try_acquire().allowed is True


def test_provider_budget_enforces_rolling_window():
    clock = FakeClock()
    budget = ProviderBudget(
        max_requests_per_window=2,
        window_seconds=10.0,
        clock=clock,
    )

    assert budget.try_acquire().allowed is True
    clock.advance(1.0)
    assert budget.try_acquire().allowed is True
    denied = budget.try_acquire()
    assert denied.allowed is False
    assert denied.reason == "rolling_window"
    assert denied.wait_seconds == pytest.approx(9.0)
    assert denied.remaining_estimate == 0

    clock.advance(9.0)
    assert budget.try_acquire().allowed is True


def test_semantic_ttl_cache_distinguishes_fresh_stale_expired_and_unknown():
    clock = FakeClock()
    cache = SemanticTTLCache(
        {"token_info": CachePolicy(ttl_seconds=5.0, stale_seconds=10.0)},
        clock=clock,
    )

    assert cache.lookup("token_info", "TOKEN").state == "UNKNOWN"
    assert cache.put("token_info", "TOKEN", None) is True
    assert cache.lookup("token_info", "TOKEN").state == "FRESH"
    assert cache.lookup("token_info", "TOKEN").value is None

    clock.advance(6.0)
    stale = cache.lookup("token_info", "TOKEN")
    assert stale.state == "STALE"
    assert stale.age_seconds == pytest.approx(6.0)

    clock.advance(10.0)
    assert cache.lookup("token_info", "TOKEN").state == "EXPIRED"
    assert cache.lookup("unsupported", "TOKEN").state == "UNKNOWN"


def test_semantic_ttl_cache_has_a_deterministic_size_bound():
    cache = SemanticTTLCache(
        {"token_info": CachePolicy(ttl_seconds=30.0)}, max_entries=2,
    )
    cache.put("token_info", "A", 1)
    cache.put("token_info", "B", 2)
    cache.put("token_info", "C", 3)
    assert cache.lookup("token_info", "A").state == "UNKNOWN"
    assert cache.snapshot() == {"entries": 2, "max_entries": 2, "evictions": 1}


def test_runtime_fresh_cache_avoids_duplicate_upstream_request():
    clock = FakeClock()
    cache = SemanticTTLCache(
        {"token_info": CachePolicy(ttl_seconds=10.0)},
        clock=clock,
    )
    budget = ProviderBudget(clock=clock)
    runtime = ProviderRuntime(
        "gmgn",
        capabilities={"token_info"},
        budget=budget,
        cache=cache,
        monotonic_clock=clock,
    )
    calls = 0

    def loader():
        nonlocal calls
        calls += 1
        return {"price": 1.25}

    first = runtime.fetch("token_info", "TOKEN", loader)
    clock.advance(1.0)
    second = runtime.fetch("token_info", "TOKEN", loader)

    assert first.source == "LIVE"
    assert second.source == "CACHE_FRESH"
    assert second.freshness == "FRESH"
    assert second.value == first.value
    assert calls == 1
    health = runtime.health.snapshot()
    assert health["requests_started"] == 1
    assert health["cache_hits"] == 1


def test_runtime_can_serve_explicit_stale_data_under_local_budget_pressure():
    clock = FakeClock()
    cache = SemanticTTLCache(
        {"token_info": CachePolicy(ttl_seconds=1.0, stale_seconds=20.0)},
        clock=clock,
    )
    budget = ProviderBudget(min_interval_seconds=10.0, clock=clock)
    runtime = ProviderRuntime(
        "gmgn",
        capabilities={"token_info"},
        budget=budget,
        cache=cache,
        monotonic_clock=clock,
    )
    calls = 0

    def loader():
        nonlocal calls
        calls += 1
        return {"price": 2.5}

    runtime.fetch("token_info", "TOKEN", loader)
    clock.advance(2.0)
    stale = runtime.fetch(
        "token_info",
        "TOKEN",
        loader,
        allow_stale_on_pressure=True,
    )

    assert stale.source == "CACHE_STALE"
    assert stale.freshness == "STALE"
    assert stale.value == {"price": 2.5}
    assert calls == 1
    health = runtime.health.snapshot()
    assert health["budget_rejected"] == 1
    assert health["stale_served"] == 1


def test_runtime_fails_closed_on_budget_pressure_when_stale_not_allowed():
    clock = FakeClock()
    cache = SemanticTTLCache(
        {"token_info": CachePolicy(ttl_seconds=1.0, stale_seconds=20.0)},
        clock=clock,
    )
    runtime = ProviderRuntime(
        "gmgn",
        capabilities={"token_info"},
        budget=ProviderBudget(min_interval_seconds=10.0, clock=clock),
        cache=cache,
        monotonic_clock=clock,
    )

    runtime.fetch("token_info", "TOKEN", lambda: {"price": 3.0})
    clock.advance(2.0)

    with pytest.raises(ProviderBudgetExceeded):
        runtime.fetch("token_info", "TOKEN", lambda: {"price": 4.0})

    assert runtime.health.snapshot()["budget_rejected"] == 1


def test_runtime_records_typed_provider_failure_without_turning_it_into_zero():
    clock = FakeClock()
    runtime = ProviderRuntime(
        "gmgn",
        capabilities={"token_info"},
        budget=ProviderBudget(clock=clock),
        monotonic_clock=clock,
    )

    with pytest.raises(ProviderRateLimited):
        runtime.fetch(
            "token_info",
            "TOKEN",
            lambda: (_ for _ in ()).throw(ProviderRateLimited("429")),
        )

    health = runtime.health.snapshot()
    assert health["requests_started"] == 1
    assert health["failures"] == 1
    assert health["rate_limited"] == 1
    assert health["successes"] == 0


def test_runtime_stale_fallback_reports_refresh_failure_and_rechecks_expiry():
    clock = FakeClock()
    runtime = ProviderRuntime(
        "gmgn", capabilities={"token_info"},
        cache=SemanticTTLCache({"token_info": CachePolicy(1, 4)}, clock=clock),
        monotonic_clock=clock,
    )

    original = runtime.fetch("token_info", "TOKEN", lambda: {"price": 1.25})
    clock.advance(2)
    error = ProviderRateLimited("429")

    def refresh():
        clock.advance(2)
        raise error

    fallback = runtime.fetch("token_info", "TOKEN", refresh, allow_stale_on_error=True)
    assert fallback.refresh_error is error
    assert fallback.source == "CACHE_STALE" and fallback.cache_age_seconds == 4
    assert fallback.value is original.value
    with pytest.raises(ProviderRateLimited):
        runtime.fetch("token_info", "TOKEN", refresh, allow_stale_on_error=True)
    assert runtime.health.snapshot()["stale_served"] == 1


def test_capability_matrix_and_runtime_reject_unsupported_operation():
    matrix = ProviderCapabilityMatrix()
    matrix.register("gmgn", {"token_info", "holders"})
    matrix.register("gecko", {"new_pools", "ohlcv"})

    assert matrix.supports("gmgn", "holders") is True
    assert matrix.supports("gmgn", "ohlcv") is False
    assert matrix.providers_for("ohlcv") == ("gecko",)

    runtime = ProviderRuntime("gecko", capabilities={"ohlcv"})
    with pytest.raises(UnsupportedProviderCapability):
        runtime.fetch("holders", "TOKEN", lambda: {})


def test_retry_policy_is_explicit_and_bounded():
    policy = RetryPolicy(
        max_attempts=3,
        base_delay_seconds=0.5,
        max_delay_seconds=2.0,
    )

    assert policy.should_retry("TIMEOUT", 1) is True
    assert policy.should_retry("BAD_RESPONSE", 1) is False
    assert policy.should_retry("TIMEOUT", 3) is False
    assert policy.delay_seconds(1) == pytest.approx(0.5)
    assert policy.delay_seconds(3) == pytest.approx(2.0)
    assert policy.delay_seconds(1, retry_after_seconds=4.0) == pytest.approx(4.0)
