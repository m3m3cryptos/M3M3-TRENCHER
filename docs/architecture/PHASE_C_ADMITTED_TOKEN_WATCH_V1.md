# Phase C admitted token watch V1

The prospective calibration campaign can follow admitted tokens through
the C5 close protocol. The fixture path uses an injected provider. To use
CoinGecko Demo in a shadow campaign, pass `--admitted-token-watch coingecko-demo`
and supply an exact admission profile digest for each chain. The manager reads
`COINGECKO_DEMO_API_KEY` from the environment or the repository's local `.env`.
Campaigns with price follow-up disabled retain their existing contracts and
outcome sources.

## Selection and request accounting

The manager reads due horizons from the existing per-chain capture scheduler.
That scheduler follows the admitted decision ledger, so C3 `EXPIRED` and
`NOT_ADMITTED_LOAD` dispositions and the proposed filtered-out sample supply
no work. Discovery can stop yielding a token without taking it out of the
queue. Each pending horizon remains eligible from its due time through its
120-second window, inclusive. Future horizons stay scheduled and do not
dispatch early.

The watcher groups by exact chain, network and canonical token address. It
selects the oldest effective due time across both chains, breaking ties by
identity, then fills that request with up to the frozen batch size from the
same chain. One receipt can satisfy overlapping horizons. Already covered
horizons stop requesting while capture catches up. Attempted tokens move to
their first future cadence tick using the existing targeted-watch scheduler
arithmetic. A still-due token retains its place ahead of newly due work. With
finite work ahead and usable request slots before expiry, each slot removes at
least one token ahead of it. Excess load, closed windows and provider cooldown
can still leave horizons unserved.

The fixture contract freezes cadence, scope, a configurable batch size of at
most 10, shared requests per minute, a discovery reservation, a cumulative
request cap and cooldown. The unused portion after the reservation is a fixture
budget. The manager spaces starts by at least the ceiling of 60 seconds divided
by that rate. There is at most one request per campaign cycle, across both
chains. Every dispatch reserves its request and the token schedule atomically
before calling the provider. Failures and HTTP 429 use those same reservations.
429 delays subsequent requests by at least both the configured cooldown and
the supplied retry delay. Restart retains a reservation and its conservative
cooldown when the result is unknown. There are no inline retries or catch-up
bursts. Indexed queue reads and the existing capture pending limits bound
selection without traversing historical terminal work.

## Evidence and reports

The manager's existing feature-evidence SQLite writer owns request, schedule,
coverage and price records. Each accepted quote carries its source timestamp,
local receipt timestamp, exact identity, decimal USD price and raw source
digest. Missing, conflicting, stale, or future-timestamped quotes yield no
price row. Arrival time never substitutes for source time.

Opt-in capture reads these records as target-price fallback when its normal
fused target has no price. The reference and excursion series still use fused
evidence. Capture and outcome replay apply the recorded evaluation boundary
and the frozen target tolerance to both source time and local availability.
The distinct outcome source contract excludes fixture outcomes from
calibration builds and fixture campaigns from calibration reassessment.
Watch prices are absent from the discovery, decision intake and feature
materialization streams.

`reports/admitted-token-watch.json` records requested, budget-unserved,
outstanding and covered-but-awaiting-capture work, the last observation,
request and 429, the retry gate, and per-chain capture counters. The report
flags any truncated selection. Durable coverage is counted once per horizon.
The primary count uses an inclusive 60-second window and the diagnostic count
uses an inclusive 120-second window. Both require the quote to be observed
at or after the horizon and available by the end of the window. Coverage
records preserve the target, source and receipt times. Request details report
the exact source-to-receipt delay when the source time supports it. These
counts describe watch evidence, which can exist even when a reference is
missing and capture cannot compute a return.

The manager checks stop and deadline before dispatch and before publishing a
returned price. It freezes acquisition before the C5 stop seal, which covers
the feature-evidence database and the frozen report. Close-only retry uses
the sealed read-only prices through existing C5 capture drain. It does not
initialize acquisition or rewrite the frozen report.

## Earlier public-provider assessment

The technical batch cap is a local bound. The director supplied the public
GeckoTerminal API documentation for pools/multi and simple token prices and
reported roughly 60-second caching and a variable shared limit around 10
requests/minute. The fixture does not establish batch capacity, provider
availability or timestamp semantics on either chain. Paid CoinGecko limits
are outside this budget. The v0 copy estimated separate per-chain p95 rates
of roughly 34 Solana and 7 Robinhood requests/minute for S0 at hypothetical
batch size 30, and roughly 5 Solana and 3 Robinhood in some active-discovery
scenarios. Those figures exclude existing discovery, backoff, missing pool
identities and retries. They do not establish a simultaneous aggregate p95.
[GeckoTerminal public API documentation](https://api.geckoterminal.com/docs/index.html)

Activation requires an authorized profile and a verified chain/provider
mapping with defensible point-in-time timestamps, measured capacity including
existing discovery and retries, a shared pacing owner with that collector,
and a bounded provider call and stop design. Manager cadence and checkpoint
pauses also constrain service and must be included in that validation. The
current GMGN targeted collector consumes one request per token and shares
quota with enrichment. This increment leaves that collector disabled for
watch acquisition.

### CoinGecko Demo preflight (2026-11-22)

CoinGecko Demo publishes 100 requests per minute, 10,000 credits per month
and data refresh starting at 60 seconds. The on-chain token-price endpoint
accepts up to 30 addresses from one chain per call. One request uses one
credit. [Plan limits](https://www.coingecko.com/en/api/pricing) ·
[Demo token price endpoint](https://docs.coingecko.com/demo/reference/onchain-simple-price)

**Demand estimate.** On the closed 2026-11-18 campaign copy, the candidate
profile with 25,000 USD minimum liquidity, 2,000 USD minimum one-hour volume,
75 minimum daily swaps and a 2,000 bps material-change threshold needed
1,200 modeled calls over 653 minutes. This counts distinct tokens with a
due horizon per chain and minute, with batches of 30. The combined p95
and maximum were both two calls per minute. In 586 minutes the model
needed more than one call. At two calls per minute, the watch would use
240–480 credits for 2–4 h and 2,880 credits for 24 h. Any other use of the
same key and additional retries add to that allowance. The local
measurement is in `<workdir>\admission-watch-demand-preflight\watch-demand.json`.

**Observed freshness.** Two live samples returned a price and last-trade
timestamp for all 30 requested tokens on each chain when the query included
`include_last_trade_timestamp=true&include_inactive_source=true`. Counts
below use source age when the response was received.

| Chain | Sample 1 ≤60 s | Sample 1 ≤120 s | Sample 2 ≤60 s | Sample 2 ≤120 s |
| --- | ---: | ---: | ---: | ---: |
| Solana | 5/30 | 16/30 | 14/30 | 18/30 |
| Robinhood | 0/30 | 4/30 | 0/30 | 0/30 |

**Campaign implication.** The modeled traffic fits the Demo allowance.
The CoinGecko Demo policy freezes one request of up to 30 tokens per chain
per minute. One manager serializes both requests and persists the per-chain
pacing and shared 429 cooldown. Its cumulative limit is derived from the
campaign duration and capped at the monthly Demo allowance. A 2–4 h shadow test should
measure how many admitted tokens get a valid target price by chain and
horizon at 60 and 120 seconds, alongside the final drain and offline replay
result, before advancing to 24 h. Source age at receipt is a preflight
measurement. Horizon coverage depends also on the target and capture
boundaries.

## Local fixture verification

The focused synthetic pressure cases use 2,000 terminal rows plus a due
burst of either 20 or 180 tokens. At five fixture requests per minute and up
to ten tokens per request, all 20 and exactly 110 of 180 have evidence
within the inclusive diagnostic window. The saturated case reports 70
unserved at the deadline. The test bounds SQLite VM work on queue reads
and checks oldest-first service without repeated covered work.

The campaign integration tests exercise two chains, overlapping horizons,
C3 dispositions, the default contract, stored-price replay, stop during a
fetch, and hard-exit recovery from a C5 seal. Unit fixtures also cover
identity errors, missing and stale prices, pacing, 429 and crash recovery,
and the microsecond boundaries of both coverage windows.

Verification used Python 3.12.10. The focused pytest groups covered the
admitted watcher, campaign capture limits and default digests, outcome
observation, calibration dataset building, and C5 hard-exit recovery.
The clone also passed `python -m compileall -q src scanner scripts tests`
and `git diff --check`.
