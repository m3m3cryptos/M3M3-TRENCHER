# Prewatch Coverage Experiment V2

> **HISTORICAL EXPERIMENT (2026-11-11).** Recorded on the pre-V6 shadow pipeline in September 2026 and never closed: its pending validation will not be completed. Kept as evidence; it is not a current runbook. Current state: [`../CURRENT_STATE.md`](../CURRENT_STATE.md).

## Status

LIVE CHECKPOINT COMPLETE / OVERALL IMPROVEMENT OBSERVED / PREWATCH ATTRIBUTION NOT SUPPORTED.

## Objective

Increase prospective pre-trade price coverage for Wallet Performance outcomes
without changing the outcome contract.

The first Coverage Diagnostic V1 live baseline at:

`2026-09-21T05:13:59.411594Z`

showed:

~~~text
300s:
  matured:       1052
  evaluable:      284  (26.99%)
  insufficient:   768  (73.01%)

600s:
  matured:       1052
  evaluable:      284  (26.99%)
  insufficient:   768  (73.01%)

1800s:
  matured:       1047
  evaluable:      280  (26.74%)
  insufficient:   767
~~~

For 300s and 600s every insufficient outcome carried
`NO_ANCHOR_PRICE`.

Among the 768 insufficient 300s outcomes:

~~~text
canonical watch present:           727
canonical watch absent:             41

successful watch attempt present:  321
successful watch attempt absent:   447

valid pre-trade anchor present:       0
valid pre-trade anchor absent:      768
~~~

This indicates that the dominant observed evidence bottleneck is pre-trade
anchor availability.

## Controlled change

Only this runtime parameter changes:

~~~text
before:
  --prewatch-limit 1

experiment:
  --prewatch-limit 5
~~~

The following remain unchanged:

~~~text
--prewatch-mode shadow-recent
--prewatch-lookback-seconds 300
--prewatch-duration-seconds 300

--market-cadence-seconds 60
--market-duration-seconds 2100
--market-max-active-watches 60
--market-max-attempts-per-cycle 10
--market-provider-min-interval 2.0
~~~

This is intentionally conservative. We do not increase watch duration, total
active capacity or provider attempt budget in the same experiment.

## Measurement isolation

Coverage Diagnostic V1 now supports:

~~~bash
--trade-since-utc <UTC timestamp>
~~~

After the runtime is restarted with the new profile, record the new runtime
start timestamp and evaluate only trades observed after that cutoff.

Example:

~~~bash
python -m m3m3.wallet_intelligence.coverage_diagnostic_v1 \
  --trade-since-utc 2026-09-21T06:00:00Z \
  --summary-only
~~~

Historical trades must not be mixed into the experimental cohort.

## Early evaluation

Do not judge the experiment from a handful of trades.

An early operational checkpoint should have at least roughly 100 matured
post-change trade/horizon pairs at 300s/600s when feasible.

Observe together:

- evaluable coverage bps;
- NO_ANCHOR_PRICE frequency;
- canonical-watch coverage;
- successful watch-attempt coverage;
- capacity rejections;
- due/deferred watch backlog;
- provider failures/rate limits.

An increase in anchor coverage that creates severe scheduler backlog or provider
pressure is not a clean improvement.

## Interpretation boundary

This experiment tests acquisition coverage only.

It does not change:

- Wallet Quality Score, which remains not implemented;
- wallet ranking;
- signals;
- risk;
- execution;
- outcome definitions;
- historical labels.

The previous 27% coverage is a baseline for this specific prospective campaign,
not a universal provider-performance statistic.


## Regression validation

The user confirmed the targeted regression tests and full repository suite were
green after:

- Coverage Diagnostic V1 cutoff support;
- replay cutoff hardening;
- Runtime Supervisor prewatch profile change from 1 to 5 candidates.

The experiment is therefore ready for live runtime activation. The live
validation remains pending until the supervisor is restarted with the new
profile and a post-change prospective cohort is measured separately.


## Live activation — 2026-09-21

The managed runtime was cleanly stopped and restarted with the V2 profile.

Experimental cohort cutoff:

~~~text
START_V2 = 2026-09-21T05:26:48Z
~~~

Runtime evidence confirmed:

~~~text
--prewatch-limit 5
--prewatch-lookback-seconds 300
--prewatch-duration-seconds 300
~~~

The normal Runtime Control census reported the managed seven-process topology
healthy with no warnings immediately after restart.

Outcome validation remains pending until enough post-cutoff trades have matured
to compare coverage against the V1 baseline.


## Runtime validation after activation

The V2 runtime remained healthy after the Runtime Control census hardening:

~~~text
process_count:       7
healthy_topology:    true
warnings:            none
runtime supervisors: 1
~~~

The Wallet Intelligence command continued to confirm:

~~~text
--prewatch-limit 5
--prewatch-lookback-seconds 300
--prewatch-duration-seconds 300
~~~

No restart of the live V2 cohort was required, so the experimental cutoff
remains:

~~~text
2026-09-21T05:26:48Z
~~~


## First post-activation checkpoint

At `2026-09-21T05:43:28Z`, the post-cutoff diagnostic showed zero matured
trade/horizon pairs at all horizons.

Because the original summary did not expose scoped trade count or pending
counts, no conclusion was drawn from that checkpoint. The diagnostic was
extended to make "no trades" and "not mature yet" distinguishable before the
next measurement.


## Prewatch funnel instrumentation

The first matured V2 300-second outcome still lacked an anchor despite having a
canonical watch and at least one successful watch attempt.

Because one sample is not evidence of experiment failure, the runtime profile
was left unchanged. Instead, Coverage Diagnostic V1 was extended to distinguish
the acquisition funnel:

~~~text
candidate selected before trade?
        ↓
watch attempt successful inside anchor window?
        ↓
fused valid anchor available?
~~~

This instrumentation is intended to show whether future V2 misses come from
prewatch candidate selection or from evidence acquisition/fusion after the token
was already prewatched.


## Mature live checkpoint — 2026-09-21 13:03 UTC

The post-cutoff V2 cohort reached a useful early sample:

~~~text
scoped trades: 354

300s:
  matured:      345
  evaluable:    140
  coverage:   40.57%
  insufficient: 205
  NO_ANCHOR:    202

600s:
  matured:      329
  evaluable:    130
  coverage:   39.51%

1800s:
  matured:      319
  evaluable:    125
  coverage:   39.18%
~~~

Compared with the V1 baseline:

~~~text
300s coverage:
  V1  26.99%
  V2  40.57%
  delta +13.58 percentage points
  relative increase about +50.3%

300s NO_ANCHOR share of matured outcomes:
  V1  73.00%
  V2  58.55%
  delta -14.45 percentage points
~~~

This is a substantial prospective improvement, but it is not yet valid to
attribute the entire delta to `--prewatch-limit 5`. The cohorts were collected
in different time windows and market/provider conditions may differ.

### New evidence gap

Among V2 300s insufficient outcomes, the previous diagnostic reported 34 cases
whose watch-attempt timestamp fell inside the pre-trade anchor window, while only
3 insufficient outcomes had a valid pre-trade anchor.

That comparison used the scheduler attempt timestamp, not the actual GMGN
shadow-observation capture timestamp. Since provider acquisition happens after
the cycle timestamp is assigned, those clocks can differ.

Coverage Diagnostic V1 is therefore being extended to trace:

~~~text
attempt record
  -> resulting shadow observation
  -> actual captured_at_utc
  -> price availability
  -> fused contributor
  -> selected fused price
  -> canonical anchor
~~~

It will also report outcome coverage separately for trades with a prewatch
trigger before the trade versus trades without one. This is required before
changing the runtime profile again.


## Attribution checkpoint

At `2026-09-21T13:12:40Z`, V2 had 357 mature 300-second outcomes.

~~~text
overall coverage:                     42.01%  (150/357)
with prewatch trigger before trade:   35.29%  (6/17)
without prewatch trigger before trade:42.47%  (144/339)
unknown linkage:                       0.00%  (0/1)
~~~

The overall V2 cohort remains substantially above the V1 baseline, but the
within-cohort split does not support attributing that improvement to prewatch.
The prewatch subgroup is also small.

The evidence trace identified orchestration timing as the next controlled
variable: targeted acquisition happened after wallet/lineage polling. V3 tests
moving the same bounded acquisition pass before wallet polling.
