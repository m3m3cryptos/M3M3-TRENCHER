# Prewatch Timing Experiment V3

> **HISTORICAL EXPERIMENT (2026-11-11).** Recorded on the pre-V6 shadow pipeline in September 2026 and never closed: its pending validation will not be completed. Kept as evidence; it is not a current runbook. Current state: [`../CURRENT_STATE.md`](../CURRENT_STATE.md).

## Status

IMPLEMENTED / TEST VALIDATED / LIVE ACTIVATED / OUTCOME VALIDATION PENDING.

## Why V3 exists

Prewatch Coverage Experiment V2 improved overall 300-second outcome coverage
from 26.99% to 42.01% in its mature checkpoint, but the attribution data did
not support claiming that the improvement came from prewatch itself.

At the 2026-09-21T13:12:40Z checkpoint:

~~~text
300s overall:
  matured:       357
  evaluable:     150
  coverage:    42.01%

with prewatch trigger before trade:
  matured:        17
  evaluable:       6
  coverage:    35.29%

without prewatch trigger before trade:
  matured:       339
  evaluable:     144
  coverage:    42.47%
~~~

The prewatch subgroup is too small for a strong effectiveness conclusion, but
it does not show a positive effect at this checkpoint.

The shadow-to-fusion trace found the more important timing issue:

~~~text
successful attempt timestamp in anchor window: 34
actual shadow capture in anchor window:           3
shadow price VALUE in anchor window:              3
shadow contributor to fusion:                     3
shadow selected as fused price:                   3
valid pre-trade anchor:                           3
~~~

The three observations captured in time passed the downstream pipeline. This
provides no evidence of a shadow/fusion defect in those cases.

## Root cause in orchestration

Wallet Intelligence V1 previously performed:

~~~text
expire watches
register/renew prewatch candidates
wallet RPC polling
lineage polling
canonical trade reconciliation
targeted GMGN acquisition
~~~

Therefore the scheduler cycle timestamp could be pre-trade while the actual
provider capture happened only after expensive wallet and lineage work.

## Controlled V3 change

V3 changes ordering only:

~~~text
expire watches
register/renew prewatch candidates
targeted GMGN acquisition
wallet RPC polling
lineage polling
canonical trade reconciliation
~~~

The existing bounded Targeted Market Watch scheduler remains unchanged.

V3 does not change:

- prewatch limit: 5;
- prewatch lookback: 300 seconds;
- prewatch duration: 300 seconds;
- targeted watch cadence: 60 seconds;
- maximum active watches: 60;
- maximum provider attempts per cycle: 10;
- provider minimum interval: 2 seconds;
- fusion policy;
- anchor rule;
- outcome horizons.

No second provider acquisition pass is added. Provider call budget per campaign
cycle therefore remains bounded by the same policy.

A canonical trade first detected during the wallet scan becomes eligible for
provider acquisition on the next campaign cycle instead of at the end of the
same cycle. That is intentional in V3: post-trade evidence may wait one cycle
so that pre-trade evidence is not delayed behind wallet scanning.

## Validation plan

Before live activation:

~~~bash
python -m pytest -q tests/unit/test_prospective_wallet_campaign_v1.py
python -m pytest -q tests/unit/test_wallet_coverage_diagnostic_v1.py
python -m pytest -q
~~~

New regression coverage verifies:

1. a newly registered prewatch is acquired before the wallet RPC poll;
2. a canonical trade first discovered during that poll is acquired on the next
   campaign cycle;
3. no extra provider pass is introduced.

After live activation, record a new V3 cutoff timestamp. Do not reuse the V2
cutoff for V3 attribution.

## Success criteria

Compare V3 with V2 using prospective post-cutoff cohorts.

Primary:

- actual shadow captures inside the pre-trade anchor window;
- valid pre-trade anchors;
- 300s evaluable coverage for trades with prewatch before trade.

Secondary:

- canonical/post-trade close coverage;
- provider failures and rate limits;
- watch queue/deferred counts;
- runtime health.

The first objective is not to increase call volume. It is to make the calls
already budgeted occur at the correct point in the cycle.


## Regression validation

The targeted prospective-wallet campaign tests, Coverage Diagnostic V1 tests,
and the complete repository regression suite were confirmed green after the V3
orchestration change.

V3 is therefore cleared for controlled live activation. No runtime parameter
changes are required beyond loading the new code by restarting the managed
runtime.

A fresh prospective cutoff must be recorded after restart. V2 data must not be
mixed into V3 attribution.


## Live activation — 2026-09-21

The managed runtime was restarted successfully with the V3 acquisition-ordering
code.

The runtime census reported:

~~~text
known_processes = 7
healthy_topology = true
warnings = none
~~~

The Wallet Intelligence process retained the controlled V2/V3 runtime profile:

~~~text
--market-cadence-seconds 60
--market-duration-seconds 2100
--market-max-active-watches 60
--market-max-attempts-per-cycle 10
--market-provider-min-interval 2.0
--prewatch-mode shadow-recent
--prewatch-limit 5
--prewatch-lookback-seconds 300
--prewatch-duration-seconds 300
~~~

The exact Wallet Intelligence process creation time is the V3 cohort cutoff:

~~~text
START_V3 = 2026-09-21T17:46:54.423599Z
~~~

No tuning parameter changed between the final V2 checkpoint and V3 activation.
Only acquisition ordering changed.

Outcome attribution must use trades at or after START_V3 and must not mix V2
history into the V3 cohort.


## Runtime continuity checkpoint

A later live supervisor status confirmed that V3 remained on the same managed
runtime instance:

~~~text
wallet-intelligence PID: 63864
wallet-intelligence created_at_utc: 2026-09-21T17:46:54.423599Z
known runtime processes: 7
healthy_topology: true
warnings: none
recent_errors: none
~~~

Therefore the V3 cohort cutoff remains unchanged:

~~~text
START_V3 = 2026-09-21T17:46:54.423599Z
~~~

No accidental runtime restart or parameter drift occurred before the first V3
outcome measurement.


## Early live outcome checkpoint — 2026-09-21 18:19 UTC

The first V3 post-cutoff cohort reached 55 scoped trades.

~~~text
300s:
  matured:       55
  evaluable:     18
  overall:    32.72%

  with prewatch before trade:
    matured:      9
    evaluable:    9
    coverage: 100.00%

  without prewatch before trade:
    matured:     46
    evaluable:    9
    coverage:  19.56%

600s:
  matured:       50
  evaluable:     18
  overall:    36.00%

  with prewatch before trade:
    matured:      9
    evaluable:    9
    coverage: 100.00%

  without prewatch before trade:
    matured:     41
    evaluable:    9
    coverage:  21.95%

1800s:
  matured:        5
  evaluable:      4
  overall:    80.00%

  with prewatch before trade:
    matured:      4
    evaluable:    4
    coverage: 100.00%
~~~

All currently insufficient 300s and 600s outcomes belonged to trades without a
prewatch trigger before the trade. No currently matured prewatched trade was
blocked by NO_ANCHOR_PRICE.

This is a strong early signal that acquisition ordering matters, but the
prewatch subgroup is still small and must not be treated as final validation.

The next bottleneck visible in this checkpoint is prewatch reach: only 9 of 55
matured 300s trades had prewatch provenance before the trade. Runtime parameters
remain frozen while the V3 cohort grows.


## V3 reach checkpoint — 2026-09-21 18:57 UTC

The managed runtime remained healthy with the same V3 process and no warnings.

The V3 cohort had grown to 71 scoped trades.

~~~text
300s:
  matured:       66
  evaluable:     22
  overall:    33.33%

  with prewatch before trade:
    matured:      9
    evaluable:    9
    coverage: 100.00%

  without prewatch before trade:
    matured:     57
    evaluable:   13
    coverage:  22.80%

600s:
  matured:       63
  evaluable:     20

  with prewatch before trade:
    matured:      9
    evaluable:    9
    coverage: 100.00%

  without prewatch before trade:
    matured:     54
    evaluable:   11
    coverage:  20.37%

1800s:
  with prewatch before trade:
    matured:      9
    evaluable:    9
    coverage: 100.00%
~~~

The important observation is that the prewatch subgroup remained exactly 9
trades while the mature 300-second cohort grew from 55 to 66. V3 timing
continues to look effective for the trades it reaches, but reach itself is now
the dominant investigation.

Coverage Diagnostic V1 is being extended, without changing runtime behavior, to
split no-prewatch trades into:

1. an eligible GMGN trenches discovery observation existed inside the pre-trade
   lookback but no prewatch trigger existed; and
2. no eligible discovery observation existed inside that lookback.

This distinction is diagnostic association only. It does not prove the selector
would have chosen the asset at the exact preceding runtime cycle.


## Reach instrumentation correction

The first discovery-reach report after adding the new diagnostic incorrectly
showed zero discovered assets, even for trades that had prewatch provenance.

That output is not valid evidence about GMGN discovery reach. The diagnostic
used raw addresses for Shadow keys while canonical trades use
`TOKEN:<address>` identities.

The linkage is corrected before any V3 selector-versus-discovery conclusion is
drawn.

At the same live checkpoint, V3 had grown to 11 matured prewatched trades at
300 seconds, of which 9 were evaluable (81.81%). This means the original 9/9
perfect early result did not persist. Two prewatched trades were blocked by
missing anchors and are now explicitly instrumented through
`prewatch_failure_diagnostics`.


## V3 discovery-reach checkpoint — 2026-09-21 20:26 UTC

The corrected discovery identity join produced a valid reach split for the V3
post-cutoff cohort.

At 300 seconds:

~~~text
scoped trades: 233
matured:       231

overall evaluable:
  32 / 231 = 13.85%

with historical prewatch provenance:
  12 / 28 = 42.85%

without prewatch provenance:
  20 / 203 = 9.85%
~~~

Discovery availability inside the configured 300-second pre-trade lookback:

~~~text
discovered in GMGN trenches: 46 / 231 = 19.91%
not discovered in lookback: 185 / 231 = 80.09%

of the 46 discovered:
  prewatched:                 16 = 34.78%
  discovered but not watched:30 = 65.22%
~~~

For the 203 trades without prewatch provenance:

~~~text
discovery available:     30 / 203 = 14.78%
no discovery available: 173 / 203 = 85.22%
~~~

This shows two distinct reach constraints:

1. source discovery is the larger absolute bottleneck because most eventual
   wallet trades were not present in the GMGN trenches lookback;
2. selector/rotation reach is also materially incomplete because only about one
   third of the discovered eventual trade targets received prewatch provenance.

The original perfect 9/9 early prewatch outcome did not persist. At this
checkpoint the historical-prewatch group was 12/28 evaluable.

Sixteen prewatched trades were insufficient. Fifteen had their latest prewatch
registration more than 120 seconds before the trade, and none had a successful
watch attempt inside the anchor window.

The diagnostic is now being extended to distinguish:

- recent versus historical-only prewatch provenance using the configured
  300-second prewatch duration;
- scheduled due ticks inside the anchor window;
- actual attempts inside the anchor window;
- due ticks that were only attempted after the trade;
- last attempt/success before trade and scheduler due lag.

Runtime parameters remain frozen while this attribution work continues.


## Scheduler lateness evidence — 2026-09-21 20:33 UTC

The expanded due/attempt trace materially changes the interpretation of failed
prewatches.

At 300 seconds, 28 matured trades had historical prewatch provenance and 16
were insufficient.

Among those 16 insufficient prewatch-linked trades:

~~~text
latest registration within configured 300s duration: 15
latest registration older than configured duration:   1

scheduled due tick inside 120s anchor window:          8
that due tick was serviced only after the trade:       8

actual attempt inside anchor window:                   1
successful attempt inside anchor window:               0
shadow capture inside anchor window:                   0
valid canonical anchor:                                0
~~~

Recorded due-to-attempt lags reached several minutes. The historical max-lag
field spans the complete linked watch history and therefore is not by itself a
pure pre-trade latency metric; the stronger evidence is the eight due ticks
whose due time was inside the anchor window but whose attempt time was after the
trade.

The current scheduler uses bounded lane fairness. When canonical and pretrade
work coexist and max attempts is 10, roughly one third of slots are reserved
for pretrade work and the remainder for canonical work. Selection inside each
lane is oldest-due first.

This provides direct evidence of pretrade scheduler pressure, but runtime
parameters remain frozen pending a live queue-pressure sample across consecutive
cycles.


## Overnight checkpoint — 2026-09-22 05:26 UTC

The V3 cohort reached 332 scoped trades, with 328 mature at 300 seconds.

~~~text
300s overall:
  evaluable: 58 / 328 = 17.68%

historical prewatch provenance:
  evaluable: 14 / 31 = 45.16%

without prewatch provenance:
  evaluable: 44 / 297 = 14.81%
~~~

The historical-prewatch split must not be interpreted causally. The more
specific recent-registration split was:

~~~text
latest prewatch registration within configured 300s:
  2 / 18 = 11.11%

historical-only prewatch provenance:
  12 / 13 = 92.31%
~~~

This counterintuitive split confirms that historical trigger provenance is not a
proxy for a live useful prewatch. Some evaluable anchors may come from other
market observations.

Corrected GMGN discovery reach at 300 seconds:

~~~text
discovered in prior 300s:      51 / 328 = 15.55%
not discovered in prior 300s: 277 / 328 = 84.45%

of the 51 discovered eventual targets:
  prewatch provenance:         17 / 51 = 33.33%
  discovered but not watched: 34 / 51 = 66.67%
~~~

Scheduler timing among 17 insufficient prewatch-linked trades:

~~~text
latest registration within configured 300s: 16
latest registration older than 300s:         1
due tick inside 120s anchor window:           9
due tick serviced after trade:                9
any actual attempt inside anchor window:      1
successful attempt inside anchor window:      0
shadow capture inside anchor window:          0
valid pre-trade anchor:                       0
~~~

This overnight cohort reinforces two separate bottlenecks:

1. GMGN trenches discovery reach is low for eventual wallet-trade targets.
2. Targeted-watch scheduler lateness prevents some already-selected prewatches
   from being serviced before the trade.

No runtime tuning is changed from this evidence alone. A dedicated read-only
queue diagnostic is introduced next to measure current backlog and recent
due-to-attempt lag directly.
