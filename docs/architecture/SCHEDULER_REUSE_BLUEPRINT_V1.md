# Scheduler Reuse Blueprint V1

Status: RESEARCH CONSOLIDATED / IMPLEMENTATION STAGED

## Problem

M3M3 has two classes of targeted market-watch work sharing one bounded GMGN
provider budget:

~~~text
PRETRADE
  latency-sensitive evidence needed before a wallet trade
  useful anchor window: 120 seconds

CANONICAL
  post-trade outcome monitoring
  important, but usually less deadline-sensitive
~~~

A fixed lane quota caused pretrade temporal debt while canonical work retained
reserved capacity.

## Reused architectural patterns

### NautilusTrader

Relevant pattern:

- queue pressure is a first-class runtime signal;
- pressure is measured with queue depth and dispatch latency;
- trigger and clear thresholds are separate, providing hysteresis;
- actors can observe queue-state changes.

M3M3 adaptation:

- deterministic NORMAL / PRESSURE / CRITICAL states;
- oldest-due age and deferred backlog as the first inputs;
- 120 seconds is a natural critical boundary for pretrade because it is also the
  maximum valid anchor age.

We reuse the pattern, not NautilusTrader source code.

### Hummingbot

Relevant pattern:

- one shared asynchronous throttler owns provider capacity;
- related rate limits can share the same budget;
- capacity acquisition is explicit before a request;
- the upstream throttler itself remains FIFO.

M3M3 adaptation:

- central provider-budget ownership is useful;
- FIFO is not sufficient for M3M3 because pretrade work has deadlines;
- budget control and scheduling priority must remain separate concerns.

### Stampede

Relevant pattern:

- hot-path feed and state processing are separated from slower resolving,
  refresh, and persistence work;
- queue wait, persistence lag, max lag, and pending work are observable;
- slow work is kept off the block-processing hot path.

M3M3 adaptation:

- pretrade acquisition is a hot path;
- canonical/post-trade enrichment can tolerate a different service profile;
- queue delay is a metric, not an implementation detail.

No source code is copied from Stampede by this blueprint.

### CloddsBot

Relevant pattern:

- quote age and venue latency have explicit budgets;
- stale quotes are rejected rather than treated as equally valuable forever;
- latency and staleness can degrade a plan before execution.

M3M3 adaptation:

- a market-watch tick has temporal value;
- once a pretrade tick can no longer create a valid anchor, stale work should be
  coalesced or dropped rather than consuming scarce provider capacity merely to
  preserve FIFO history.

### NERVE

Relevant pattern:

- cheap deterministic reflexes run before expensive or side-effecting work.

M3M3 adaptation:

- a freshness/deadline reflex should run before spending a GMGN call;
- obsolete work should die before provider acquisition.

## Staged implementation

### Stage A — V4 deadline-adaptive scheduler

Already implemented and test validated.

~~~text
reserve one oldest canonical
reserve one oldest pretrade
allocate remaining slots to global oldest-due work
~~~

No call-budget increase.

### Stage B — Queue Pressure Model V1

Implemented as a pure deterministic diagnostic model.

Default pretrade thresholds:

~~~text
NORMAL
  oldest due < 60s
  no deferred backlog

PRESSURE trigger
  oldest due >= 60s
  or deferred backlog exists

CRITICAL trigger
  oldest due >= 120s
~~~

Clear thresholds are lower than trigger thresholds to prevent flapping.

The current implementation is diagnostic only and does not alter scheduling.

### Stage C — freshness reflex / coalescing

Not implemented.

Candidate behavior after V4 evidence:

- calculate remaining temporal value before acquisition;
- do not execute obsolete pretrade ticks merely because they are old;
- retain append-only evidence explaining why work was coalesced/dropped;
- never hide provider failures or unknown side effects.

### Stage D — reduce pretrade provider demand

Under investigation.

GMGN Trenches discovery observations already normalize `price_usd`, and Fusion
V1 already permits `price_usd` to come from an eligible Trenches observation.
However, Fusion V1 currently materializes snapshots only when a
`GMGN:token/info` observation acts as the anchor.

A read-only semantics diagnostic now compares Trenches discovery prices with the
next token/info price before considering any change to fusion materialization or
outcome inputs.

### Stage E — central provider budget

Future step if needed.

A Hummingbot-style explicit provider budget can own rate-limit capacity, while
M3M3's deadline scheduler decides which eligible job receives that capacity.

This separation is important:

~~~text
scheduler = which work matters most now?
throttler = may we call the provider now?
~~~

## Attribution rule

Only one runtime-behavior change should be activated per live experiment.

Pressure diagnostics and source-semantics diagnostics are read-only and may be
added in parallel. Scheduler, cadence, provider budget, prewatch limit, watch
duration, and fusion-source behavior must not all change together.
