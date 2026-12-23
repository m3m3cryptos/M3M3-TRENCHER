# Wallet Performance Profile V1

## Status

IMPLEMENTED. LIVE DATA VALIDATED / REPLAY HARDENING TEST VALIDATED.

Wallet Performance Profile V1 is the first read-only, prospective performance
layer for observed wallets.

It answers:

- how many wallet trades have matured at each evaluation horizon;
- how many have enough market evidence to evaluate;
- whether post-trade price moved in the direction implied by BUY or SELL;
- how large typical favorable/adverse excursions were;
- whether a profile is dominated by one extreme outcome;
- how much price evidence is degraded or insufficient;
- whether sample size is large enough to consider a later quality model.

It does **not** assign a Wallet Quality Score.

## Inputs

V1 reads existing canonical evidence only:

~~~text
canonical_wallet_trade
        +
fused_v1_snapshots
        ↓
trade outcome evaluator
        ↓
Wallet Performance Profile V1
~~~

Default databases:

~~~text
data/prospective/cohort_gmgn_v1/trades.sqlite3
data/prospective/cohort_gmgn_v1/shadow.sqlite3
~~~

Both databases are opened in SQLite read-only/query-only mode.

## Horizons

Default horizons:

~~~text
300s
600s
1800s
~~~

Pending trade/horizon pairs are kept separate from insufficient evidence.

A pair is not evaluated until:

~~~text
now >= trade_timestamp + horizon
~~~

This prevents a still-young trade from being mislabeled as missing evidence.

## Directional close return

V1 defines a descriptive directional post-trade return:

~~~text
BUY  -> close market return
SELL -> negative(close market return)
~~~

Therefore a positive value means price subsequently moved in the direction
implied by the observed wallet action.

This is **not realized wallet PnL**.

It does not prove:

- the wallet fully entered/exited at the observed price;
- the wallet closed a position;
- execution had no slippage;
- the wallet had no prior inventory;
- the trade itself was profitable.

## Coverage

For each wallet and horizon:

~~~text
trade_count
matured_count
pending_count

complete_count
partial_count
insufficient_count

close_evaluable_count
close_coverage_bps
~~~

`close_coverage_bps` is calculated only over matured trade/horizon pairs.

Missing is never converted to zero.

## Descriptive performance

For evaluable close observations:

~~~text
positive_directional_close_count
flat_directional_close_count
negative_directional_close_count
positive_directional_close_rate_bps

median_directional_close_return_bps
median_max_favorable_excursion_bps
median_max_adverse_excursion_bps
~~~

Medians remain exact Decimal values and serialize as decimal strings.

The positive directional close rate is not named `win_rate` because V1 does
not reconstruct realized wallet positions or PnL.

## BUY / SELL event outcomes

BUY observations additionally report:

~~~text
buy_evaluable_count
buy_plus_20_hit_count
buy_plus_50_hit_count
buy_plus_100_hit_count
~~~

SELL observations additionally report:

~~~text
sell_evaluable_count
sell_followed_by_20_drop_count
sell_followed_by_50_drop_count
~~~

These reuse the existing no-lookahead trade outcome evaluator.

## Concentration

A wallet can look exceptional because of one outlier.

For every horizon V1 therefore reports:

~~~text
largest_abs_directional_return_share_bps
~~~

Definition:

~~~text
max(abs(directional close return))
---------------------------------- × 10000
sum(abs(directional close returns))
~~~

Examples:

~~~text
10000 bps  -> all observed absolute return magnitude comes from one trade
 5000 bps  -> largest trade contributes half
 1000 bps  -> much less concentrated
~~~

The value is descriptive only. It is not itself a penalty or score.

If all evaluable directional returns are exactly zero, concentration is
undefined and remains missing.

## Price quality and failure reasons

Each horizon preserves:

~~~text
degraded_price_outcome_count
reason_counts
~~~

Examples of reason codes inherited from the trade outcome engine:

~~~text
NO_ANCHOR_PRICE
NO_FORWARD_OBSERVATIONS
HORIZON_PRICE_MISSING
VALUATION_UNIT_MISMATCH
PRICE_SOURCE_QUALITY_REJECTED
DEGRADED_PRICE_SOURCE
~~~

This prevents performance statistics from hiding weak evidence.

## Sample readiness

The report summarizes how many wallets have at least:

~~~text
1
5
10
25
50
100
200
~~~

close-evaluable outcomes at each horizon.

This is intended to answer the question:

> Do we have enough evidence to start designing Wallet Quality Score V1?

It does not decide the score.

## CLI

Full report:

~~~bash
python -m m3m3.wallet_intelligence.performance_profile_v1
~~~

Summary only:

~~~bash
python -m m3m3.wallet_intelligence.performance_profile_v1 --summary-only
~~~

One horizon:

~~~bash
python -m m3m3.wallet_intelligence.performance_profile_v1 --horizon 600
~~~

One wallet:

~~~bash
python -m m3m3.wallet_intelligence.performance_profile_v1 --wallet <address>
~~~

Explicit reproducible evaluation time:

~~~bash
python -m m3m3.wallet_intelligence.performance_profile_v1 --now-utc 2026-09-20T20:00:00Z
~~~

## Safety boundary

V1 is research-only and read-only.

It does not:

- write performance results into canonical databases;
- mutate the campaign;
- rank wallets;
- produce copy-trading instructions;
- create signals;
- affect risk;
- affect execution;
- call an LLM;
- infer realized PnL.

## Next layer

After enough prospective evidence exists:

~~~text
Wallet Performance Profile V1
        ↓
calibration / robustness analysis
        ↓
Wallet Quality Score V1
        +
Confidence / Evidence Strength
        ↓
bounded use by Signal Engine
~~~

Quality and confidence must remain separate.


## Validation — 2026-09-20

Wallet Performance Profile V1 passed targeted and full regression testing:

~~~text
targeted: 10 passed
full repository: 1084 passed
~~~

The evaluator was then executed read-only against the active prospective
campaign databases and returned `status=OK`.

First live baseline:

~~~text
wallets:              7
trades:             845
buys:               393
sells:              452
unique targets:     219

300s:
  matured:           845
  close evaluable:   168
  insufficient:      677

600s:
  matured:           845
  close evaluable:   168
  insufficient:      677

1800s:
  matured:           842
  pending:             3
  close evaluable:   164
  insufficient:      676
  partial:             2
~~~

Sample-readiness distribution:

~~~text
300s / 600s:
  >=1 evaluable:       7 wallets
  >=5 evaluable:       6 wallets
  >=10 evaluable:      4 wallets
  >=25 evaluable:      3 wallets
  >=50 evaluable:      1 wallet
  >=100 evaluable:     0 wallets
  >=200 evaluable:     0 wallets

1800s:
  >=1 evaluable:       7 wallets
  >=5 evaluable:       5 wallets
  >=10 evaluable:      4 wallets
  >=25 evaluable:      3 wallets
  >=50 evaluable:      1 wallet
  >=100 evaluable:     0 wallets
  >=200 evaluable:     0 wallets
~~~

Interpretation:

- the profile engine is validated on live campaign data;
- sample depth is sufficient for descriptive per-wallet analysis;
- current evaluable coverage is still limited relative to total observed trades;
- the cohort remains too narrow to calibrate a robust global Wallet Quality
  Score without further prospective evidence and robustness analysis;
- quality and confidence remain intentionally unimplemented and separate.


## Replay cutoff hardening

After the initial live-data validation, historical replay was tightened:
`--now-utc` now excludes any market-price observation whose observation time
is later than the requested evaluation time.

This change does not alter the already observed present-time live baseline. It
closes a future-data path for historical evaluation and must pass regression
validation before the hardened revision is marked fully validated.


## Replay hardening validation

The historical `--now-utc` observation cutoff has passed regression
validation. Future market observations are now excluded from historical wallet
performance evaluation.
