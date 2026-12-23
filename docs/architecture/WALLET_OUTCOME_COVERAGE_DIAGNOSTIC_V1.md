# Wallet Outcome Coverage Diagnostic V1

## Status

IMPLEMENTED. TEST VALIDATED / LIVE DIAGNOSTIC VALIDATED.

Coverage Diagnostic V1 explains why matured canonical wallet trades fail to
become evaluable market outcomes.

It is read-only and combines:

~~~text
canonical_wallet_trade
        +
fused market-price observations
        +
targeted-market-watch trigger/attempt provenance
        ↓
coverage diagnosis
~~~

## Questions answered

For each horizon, V1 reports:

- matured trades;
- evaluable trades;
- insufficient trades;
- reason-code distribution;
- primary failure reason;
- canonical-watch linkage;
- successful watch-attempt linkage;
- presence/absence of valid pre-trade anchor evidence;
- presence/absence of forward observations;
- presence/absence of horizon-close observations.

The default horizons remain:

~~~text
300
600
1800
~~~

## Why this exists

The first live Wallet Performance Profile baseline observed:

~~~text
845 mature trades at 300s
168 close-evaluable
677 insufficient
~~~

The aggregate count alone does not tell us whether the missing coverage is
caused by:

- no pre-trade anchor;
- no canonical watch registration;
- no successful provider acquisition;
- no forward observations;
- no price near the horizon;
- rejected/degraded evidence;
- another evidence gap.

V1 makes those categories observable before changing acquisition policy.

## Anchor diagnostics

The existing outcome contract requires a market-price anchor:

~~~text
trade_time - 120s <= anchor_time <= trade_time
~~~

A post-trade market observation cannot silently substitute for that pre-trade
anchor.

This is important because a canonical targeted watch may start at or after a
trade. Such a watch can collect excellent post-trade evidence while still being
unable to provide a valid pre-trade anchor.

Coverage Diagnostic V1 explicitly distinguishes:

~~~text
CANONICAL_WATCH_TRIGGER_PRESENT
SUCCESSFUL_WATCH_ATTEMPT_PRESENT
NO_VALID_PRETRADE_ANCHOR_OBSERVATION
OUTCOME_BLOCKED_AT_ANCHOR
~~~

This association is diagnostic only and is not treated as proof of scheduler
causality.

## Watch provenance

For each matured trade/horizon pair V1 can report:

~~~text
canonical_watch_trigger
watch_registration_delay_seconds

attempt_count
success_count
status_counts

success_in_pretrade_anchor_window
success_posttrade_through_close_tolerance

first_success_delta_seconds
last_success_delta_seconds
~~~

A watch is shared by chain/asset identity, so attempts may predate a later
canonical-trade trigger when the asset was already being pre-watched.

## Price-window diagnostics

For the trade asset:

~~~text
asset_price_observation_count
valid_anchor_window_count
rejected_anchor_window_count
valid_forward_count
valid_close_tolerance_count
first_observation_delta_seconds
last_observation_delta_seconds
~~~

Observations later than the diagnostic `generated_at_utc` are excluded.

## Replay integrity hardening

While building this diagnostic, Wallet Performance Profile V1 was hardened so
an explicit historical `--now-utc` also excludes market-price observations
after that time.

Without this cutoff a historical replay could correctly mark a trade as
pending/matured at the requested time while still having future price
observations available in memory.

The live present-time result was unaffected, but replay/backtest integrity
requires the cutoff.

## CLI

Compact root-cause summary:

~~~bash
python -m m3m3.wallet_intelligence.coverage_diagnostic_v1 --summary-only
~~~

Detailed report with per-wallet breakdown and bounded failure samples:

~~~bash
python -m m3m3.wallet_intelligence.coverage_diagnostic_v1
~~~

One horizon:

~~~bash
python -m m3m3.wallet_intelligence.coverage_diagnostic_v1 --horizon 300 --summary-only
~~~

Historical replay:

~~~bash
python -m m3m3.wallet_intelligence.coverage_diagnostic_v1 \
  --now-utc 2026-09-20T18:25:13Z \
  --summary-only
~~~

## Safety boundary

V1 does not:

- mutate source databases;
- create tables in source databases;
- alter watch cadence;
- extend watch duration;
- change prewatch policy;
- reinterpret missing as zero;
- change the outcome contract;
- create wallet quality scores;
- affect signals, risk or execution.

Acquisition changes must follow evidence from this diagnostic, not precede it.


## Validation update

Coverage Diagnostic V1 has now passed regression validation and has also run
successfully read-only against the live prospective campaign.

The first live diagnostic isolated pre-trade anchor availability as the dominant
observed coverage bottleneck. This finding is now being tested prospectively by
Prewatch Coverage Experiment V2.


## Cohort pending visibility

After V2 activation, a zero-matured report exposed an ambiguity: it was not
possible to distinguish "no trades in scope" from "trades exist but all are
still pending".

Coverage Diagnostic V1 now reports:

~~~text
scope.scoped_trade_count
scope.first_trade_at_utc
scope.last_trade_at_utc

per horizon:
trade_count
matured_count
pending_count
~~~

This is observability only. Outcome semantics are unchanged.


## Prewatch linkage diagnostics

V2 outcome coverage now distinguishes three separate stages before an outcome
anchor can exist:

~~~text
prewatch trigger before trade
        ↓
successful watch attempt inside anchor window
        ↓
valid fused market-price anchor
~~~

For each matured trade the diagnostic can now report:

~~~text
prewatch.linkage_known
prewatch.trigger_count_before_trade
prewatch.latest_registration_delta_seconds

SUCCESSFUL_WATCH_ATTEMPT_IN_ANCHOR_WINDOW
PREWATCH_TRIGGER_BEFORE_TRADE
NO_PREWATCH_TRIGGER_BEFORE_TRADE
PREWATCH_LINKAGE_UNKNOWN
~~~

This lets the experiment distinguish a candidate-selection miss from a provider
or fusion miss. Regression validation is pending.


## Shadow-to-fusion trace

The diagnostic now traces successful targeted-watch attempts using
`resulting_shadow_observation_id` instead of treating the scheduler's
`attempted_at_utc` as if it were the provider capture time.

For each successful attempt it can distinguish:

~~~text
attempt timestamp in anchor window
actual shadow capture in anchor window
shadow price VALUE in anchor window
shadow observation contributed to fusion
shadow observation selected as fused price source
valid canonical fused anchor
~~~

This matters because a provider request can start from a cycle timestamp before
a trade while the resulting observation is captured after the trade.

The horizon summary also includes `coverage_by_prewatch`, separating matured
and evaluable outcomes for:

- prewatch trigger before trade;
- no prewatch trigger before trade;
- unknown prewatch linkage.

Regression and live validation of this extension are pending.


## Shadow-to-fusion trace validation

The trace extension passed its targeted regression suite:

~~~text
14 passed
~~~

and the full repository suite:

~~~text
1102 passed
~~~

Live V2 evidence then showed that 34 scheduler attempt timestamps appeared to
fall inside the 300-second pre-trade anchor window, but only 3 corresponding
shadow observations were actually captured in that window.

All 3 timely shadow captures had a price VALUE, contributed to fusion, were
selected as the fused price source, and produced a valid pre-trade price
observation. This shifts the current investigation from fusion correctness to
acquisition timing/orchestration.


## Discovery reach split

Coverage Diagnostic V1 now has a read-only discovery-reach layer based on
eligible `GMGN:market/trenches` ACCEPT/DEGRADED observations.

For each trade it reports whether the target token was present in the configured
pre-trade discovery lookback, together with the latest discovery delta.

Per horizon it adds:

~~~text
discovery_reach:
  prewatched_matured_count
  prewatched_and_discovered_matured_count
  discovered_in_lookback_matured_count
  discovered_but_not_prewatched_count
  not_discovered_in_lookback_count
  prewatch_reach_of_discovered_bps

without_prewatch_discovery_split:
  discovery_available
  no_discovery_available
~~~

The purpose is to distinguish a likely selector/rotation reach problem from a
source-discovery reach problem. It intentionally does not claim that an asset
seen in the lookback would necessarily have been inside the exact top-N
candidate set at the preceding runtime cycle.

Regression and live validation are pending.


## Discovery-reach identity correction

The first live discovery-reach checkpoint produced an impossible combination:
prewatch provenance existed while the discovery loader reported zero matching
discovery observations.

Root cause: the diagnostic grouped Shadow discovery evidence by raw token
address, while canonical wallet trades use `CanonicalAssetReferenceV1.identity`
(`TOKEN:<address>`) as the asset identity key.

The diagnostic now canonicalizes discovery rows to the same asset identity before
joining. The original zero-discovery live checkpoint is invalid for reach
attribution and must not be used.

The horizon summary also adds `prewatch_failure_diagnostics` so failed
prewatched outcomes can distinguish stale registration from missing timely
provider acquisition/capture.

Regression validation is pending.


## Prewatch due/attempt timing diagnostics

The V3 cohort showed that historical prewatch provenance alone is not enough to
describe whether the watch was still temporally useful at trade time.

Coverage Diagnostic V1 therefore now preserves `due_at_utc` from targeted
watch attempts and reports:

~~~text
attempt_count_in_pretrade_anchor_window
attempt_status_counts_in_pretrade_anchor_window
due_count_in_pretrade_anchor_window
due_in_anchor_attempted_after_trade
due_status_counts_in_pretrade_anchor_window
last_attempt_before_trade_delta_seconds
last_success_before_trade_delta_seconds
max_due_lag_seconds
~~~

The prewatch record also reports whether the latest prewatch registration falls
inside the configured prewatch-duration window. The summary adds
`coverage_by_recent_prewatch_registration` so historical-only provenance is not
silently treated as equivalent to a recently registered prewatch.

The failed-prewatch summary can now distinguish a watch whose due tick existed
inside the anchor window but was serviced after the trade from one that had no
scheduled/attempt evidence in the window.

This remains diagnostic inference, not a complete reconstruction of historical
scheduler queue state. Regression and live validation are pending.


## Due timing interpretation

The first live due-timing checkpoint found eight failed prewatch-linked trades
whose scheduled due tick was inside the 120-second anchor window but whose
recorded attempt occurred only after the canonical trade.

This is stronger evidence of scheduler lateness than a watch's global
`max_due_lag_seconds`, because the latter may include later canonical/post-trade
attempt history for the same asset watch.

Use these fields preferentially for pre-trade scheduler attribution:

~~~text
due_count_in_pretrade_anchor_window
due_in_anchor_attempted_after_trade
attempt_count_in_pretrade_anchor_window
success_in_pretrade_anchor_window
captured_in_pretrade_anchor_window
~~~

Historical prewatch provenance and configured-duration recency remain descriptive
context, not proof that a live useful prewatch existed at the trade instant.
