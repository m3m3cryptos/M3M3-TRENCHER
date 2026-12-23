# Provider Infrastructure V1

## Purpose

Provider Infrastructure V1 supplies one reusable boundary for external,
read-only data providers without changing the semantics of the active GMGN
prospective campaign.

The first consumers are expected to be new shadow providers such as
GeckoTerminal. Existing GMGN collection should migrate only after parity tests.

## Components

```text
ProviderRuntime
├── Capability set
├── SingleFlight
├── ProviderBudget
├── SemanticTTLCache
└── ProviderHealth
```

Additional contracts:

- `ProviderCapabilityMatrix`
- typed provider errors
- `RetryPolicy`
- explicit `ProviderFetchResult`

## 1. SingleFlight

Concurrent consumers requesting the same normalized key share one upstream
request.

Canonical key shape for future adapters:

```text
(provider, operation, chain, asset-or-pool, normalized-params)
```

The runtime currently fixes `provider` and uses:

```text
(provider, operation, key)
```

internally.

A completed flight is removed. A later request may perform a fresh upstream
read according to cache/budget policy.

## 2. ProviderBudget

The budget combines:

- minimum interval between requests;
- optional rolling-window request cap.

It **never sleeps**.

Instead it returns:

```text
allowed
wait_seconds
reason
requests_in_window
remaining_estimate
```

This is deliberate. Scheduling policy belongs to the caller.

A local budget rejection means:

> no upstream request was sent.

It must not be confused with an upstream HTTP/RPC 429.

## 3. Semantic TTL

Cache lifetime belongs to the meaning of the operation, not to one universal
cache duration.

Example future policies:

```text
token_identity          hours
pool_identity           hours
new_pools               seconds
trending_pools          seconds
price                   seconds
holder_distribution     minutes
security_static         long TTL + invalidation
dev_reputation          persistent/incremental
```

Cache states are explicit:

```text
FRESH
STALE
EXPIRED
UNKNOWN
```

Important:

```text
STALE != FRESH
UNKNOWN != 0
EXPIRED != current
None can be a cached value
```

## 4. Stale-while-degraded

`ProviderRuntime.fetch()` defaults to fail closed when the local budget is
unavailable.

A caller may explicitly opt into:

```python
allow_stale_on_pressure=True
```

If and only if a cache entry is in the `STALE` window, the runtime can return
it as:

```text
source     CACHE_STALE
freshness  STALE
```

It never relabels stale data as current.

The same rule exists for typed provider failures through
`allow_stale_on_error=True`, but remains opt-in.

Expired data is not served by this mechanism.

## 5. ProviderHealth

V1 records:

- requests started;
- successes;
- failures;
- failure kinds;
- upstream rate limits;
- local budget rejections;
- stale responses served;
- consecutive failures;
- last success/failure;
- latency p50/p95;
- latency sample count.

Future source schedulers can use these metrics instead of discovering source
pressure only through failures.

## 6. Typed failures

Initial failure vocabulary:

```text
RATE_LIMITED
TIMEOUT
UNAVAILABLE
BAD_RESPONSE
UNSUPPORTED_CAPABILITY
LOCAL_BUDGET
UNKNOWN
```

Adapters should raise typed failures when they can prove the failure class.

Do not transform failures into numerical zero values.

## 7. Capability Matrix

Providers advertise operations rather than being assumed interchangeable.

Example:

```text
GMGN
  token_info
  holders
  security
  trenches

GECKO
  new_pools
  trending_pools
  top_pools
  token_pools
  pool_detail
  ohlcv

RPC
  canonical_transaction
  canonical_transfer
  receipt
  balance
```

A capability gap is not a transient failure and should not be retried.

## 8. Retry policy

V1 defines a bounded `RetryPolicy`, but `ProviderRuntime` does **not**
automatically execute retries.

This is intentional.

Automatic retry behavior should be attached only to explicitly read-only
adapters. The same infrastructure must never make future economic/execution
actions silently repeatable.

Default retryable read failures:

- RATE_LIMITED;
- TIMEOUT;
- UNAVAILABLE.

Not default retryable:

- BAD_RESPONSE;
- UNSUPPORTED_CAPABILITY;
- UNKNOWN.

## 9. Integration rule

Do not replace the running GMGN path immediately.

Adoption sequence:

```text
Provider Infrastructure V1
        ↓
Gecko Shadow V1
        ↓
provider runtime exercised in shadow
        ↓
GMGN wrapper parity tests
        ↓
optional GMGN migration
```

This keeps infrastructure development separate from the prospective dataset
currently being collected.

## 10. Tests

V1 regression coverage includes:

- concurrent request coalescing;
- exception propagation and later recovery;
- minimum request interval;
- rolling request window;
- semantic FRESH/STALE/EXPIRED/UNKNOWN states;
- cached `None` remaining distinct from missing;
- fresh cache avoiding upstream work;
- explicit stale service under budget pressure;
- fail-closed behavior without stale opt-in;
- typed rate-limit health telemetry;
- capability rejection;
- bounded retry policy.

## Next consumer

The preferred first real consumer is **Gecko Shadow V1**, because it can test
the new provider boundary without altering GMGN decisions or the live
prospective campaign.
