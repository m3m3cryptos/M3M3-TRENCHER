# Prewatch Scheduler Experiment V4

> **HISTORICAL EXPERIMENT (2026-11-11).** Recorded on the pre-V6 shadow pipeline in September 2026 and never closed: its pending validation will not be completed. Kept as evidence; it is not a current runbook. Current state: [`../CURRENT_STATE.md`](../CURRENT_STATE.md).

Status: IMPLEMENTED / TEST VALIDATED / LIVE ACTIVATED / OUTCOME VALIDATION PENDING

## Problem

V3 fixed acquisition ordering, but live queue evidence showed that the fixed
lane split in Targeted Market Watch can accumulate temporal debt in the pretrade
lane.

Live queue snapshot:

~~~text
active watches:
  canonical: 10
  pretrade:  19
  total:     29

due now:
  canonical:  9
  pretrade:  14
  total:     23

selected under V3 scheduler:
  canonical:  7
  pretrade:   3

deferred:
  canonical:  2
  pretrade:  11

oldest due:
  canonical: 103s
  pretrade:  231s
~~~

The 120-second outcome anchor window makes 231 seconds of pretrade scheduler
debt operationally unacceptable for the experiment.

The nine-hour queue diagnostic also showed materially higher aggregate due lag
in the pretrade lane. Aggregate lag includes SKIPPED_EXPIRED rows, so it is not
used alone as causal proof. The point-in-time due/deferred snapshot and the V3
trade-anchored due-after-trade evidence are the stronger signals.

## V4 scheduling rule

V4 does not increase provider calls, active-watch capacity, cadence, provider
pacing, or watch duration.

When both canonical and pretrade lanes have due work and the cycle has at least
two slots:

1. reserve the oldest-due item from canonical;
2. reserve the oldest-due item from pretrade;
3. spend every remaining slot on the globally oldest due items, regardless of
   lane.

When only one lane has work, all available slots may be used by that lane.

When only one slot exists, the globally oldest due item wins as before.

## Why this shape

The old 7/3 split encoded a static traffic assumption. Live evidence showed the
actual active/due population can be dominated by pretrade watches.

The V4 rule keeps deterministic anti-starvation for both lanes while allowing
the scheduler to react to actual temporal debt. It is effectively
deadline-adaptive without adding traffic.

Expected behavior for the observed live snapshot is that pretrade receives more
than three of the ten slots until its older backlog is reduced, while canonical
still retains guaranteed progress.

## Invariants

V4 preserves:

- max attempts per cycle;
- provider pacing;
- active-watch cap;
- cadence and duration;
- deterministic ordering;
- canonical/pretrade anti-starvation;
- no transparent retry;
- append-only attempt audit;
- no change to outcome semantics;
- no change to risk/execution behavior.

## Validation plan

Before live activation:

~~~text
python -m pytest -q tests/unit/test_targeted_market_watch_v1.py
python -m pytest -q tests/unit/test_market_watch_queue_diagnostic_v1.py
python -m pytest -q
~~~

After activation, compare against the V3 queue baseline using:

~~~text
python -m m3m3.market_watch.queue_diagnostic_v1 \
  --recent-window-seconds 1800 \
  --max-attempts-per-cycle 10 \
  --sample-limit 10
~~~

Primary V4 mechanism metrics:

~~~text
current_queue.deferred_pretrade
current_queue.oldest_due_pretrade_seconds
recent_attempts.due_lag_success_pretrade.p50_seconds
recent_attempts.due_lag_success_pretrade.p95_seconds
recent_attempts.due_lag_success_pretrade.gt_120_seconds
~~~

Outcome metrics remain secondary until enough post-V4 trades mature.

## Attribution guard

V4 changes scheduler selection only.

Do not change prewatch limit, cadence, duration, max active watches,
max attempts per cycle, provider pacing, discovery source, or outcome policy in
the same live experiment.


## Offline validation — 2026-09-22

Validation completed on the active experiment branch before live activation.

~~~text
tests/unit/test_targeted_market_watch_v1.py
22 passed

tests/unit/test_market_watch_queue_diagnostic_v1.py
3 passed

full repository suite
1112 passed
~~~

The V4 scheduler change is therefore regression-validated offline.

Live activation was subsequently completed by controlled managed-runtime restart.


## Live activation checkpoint — 2026-09-22

Prewatch Scheduler Experiment V4 is live from the exact Wallet Intelligence
process creation time:

~~~text
START_V4 = 2026-09-22T16:41:09.513915Z
wallet-intelligence PID = 75208
runtime-supervisor PID = 74680
~~~

Runtime Control reported:

~~~text
known_processes = 7
healthy_topology = true
warnings = none
~~~

The Wallet Intelligence command confirms that the experiment retained the
existing acquisition parameters:

~~~text
poll_seconds = 10
market_cadence_seconds = 60
market_duration_seconds = 2100
market_max_active_watches = 60
market_max_attempts_per_cycle = 10
market_provider_min_interval = 2.0
prewatch_mode = shadow-recent
prewatch_limit = 5
prewatch_lookback_seconds = 300
prewatch_duration_seconds = 300
~~~

Therefore the live behavior change at START_V4 is the scheduler selection rule,
not a provider-budget, cadence, watch-capacity, prewatch-limit, fusion, or
outcome-policy change.

Post-V4 attribution must use trades and queue evidence at or after START_V4.
Do not mix V3 and V4 cohorts when evaluating scheduler effectiveness.


## Early live queue checkpoint — 2026-09-22 17:06 UTC

Approximately 25 minutes after START_V4, Queue Diagnostic V1 reported:

~~~text
active watches:
  canonical: 1
  pretrade:  5
  total:     6

current due:
  canonical: 0
  pretrade:  0

deferred:
  canonical: 0
  pretrade:  0

pretrade pressure state: NORMAL

successful pretrade attempts:
  count: 5
  p50 due lag: 0s
  p95 due lag: 0s
  max due lag: 0s
  >120s: 0
~~~

This is an encouraging V4 mechanism signal, but it is not yet treated as causal proof because the point-in-time active load was much lower than the earlier V3 pressure snapshot.

The same 30-minute diagnostic window included 24 SKIPPED_EXPIRED attempts with approximately 39,000 seconds of due lag. Those rows were cleanup of historical expired watches at V4 startup and are not representative of V4 provider servicing latency.

Queue Diagnostic V1 is therefore extended with `--attempt-since-utc`.

The effective attempt window begins at the later of the configured trailing window and the explicit cutoff. Current queue state remains point-in-time and is not filtered.

For V4 mechanism attribution use:

~~~text
--attempt-since-utc 2026-09-22T16:41:11Z
~~~

This excludes the one-time expired-watch cleanup batch observed at 2026-09-22T16:41:10.107766Z while preserving START_V4 itself as the canonical trade/outcome cohort cutoff.

## V4 attribution status after activation

V4 is not classified as failed.

The initial restart showed that the new selector could service pretrade watches with zero recorded successful due lag when it received a market pass. However, the Wallet Intelligence campaign then remained inside its first long RPC cycle and produced no further targeted-market attempts.

Therefore V4 cannot be isolated as a scheduler experiment under the current outer-loop coupling. Its live result is:

~~~text
scheduler mechanism: active
repeated service opportunity: absent
causal outcome conclusion: INCONCLUSIVE
~~~

Market Heartbeat Experiment V5 addresses this separate orchestration bottleneck without changing the V4 selector.
