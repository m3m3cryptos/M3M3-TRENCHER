# Gecko Shadow V1

## Status

IMPLEMENTED. OFFLINE VALIDATED. LIVE VALIDATED.

Gecko Shadow V1 is an independent read-only discovery lane for Solana and Robinhood Chain.
It does not modify the active GMGN prospective campaign and does not influence trading decisions.

## Source contract

GeckoTerminal API V2 is called with the versioned Accept header application/json;version=20230203.

Network mapping:
- M3M3 sol -> Gecko solana
- M3M3 robinhood -> Gecko robinhood

Views:
- NEW: /networks/{network}/new_pools
- TRENDING: /networks/{network}/trending_pools
- TOP: /networks/{network}/pools

Pool requests include base_token, quote_token and dex.
Gecko is an aggregated observation source, never canonical chain truth.

## Isolated storage

Database: data/prospective/gecko_shadow_v1.sqlite3
Log: data/prospective/gecko_shadow_v1.jsonl

Tables:
- gecko_shadow_v1_raw_evidence
- gecko_shadow_v1_observations

No GMGN shadow, fusion, trade, lineage or campaign table is written.

## Stored evidence

Each pool observation preserves chain/network, source view, pool identity, DEX, base and quote token identities, pool creation time, USD price, reserve, FDV, market cap, 5m/1h/6h/24h volume, price changes and buy/sell transaction counts, local observation time, raw evidence hash/reference, and ProviderRuntime source/freshness metadata.

## Invariants

Missing values remain missing. Missing market cap is NULL, not zero. Missing volume is NULL, not zero.
Source failures never become numerical zero.
Stale cache entries are not persisted as fresh observations.

## Provider Infrastructure V1

Gecko is the first real consumer of ProviderRuntime, SingleFlight, SemanticTTLCache, ProviderBudget, ProviderHealth and typed provider failures.

The local public-source budget is intentionally conservative at 5 requests per 60 seconds after the first live cycle received an upstream RATE_LIMITED response on the sixth request.
Default delay is 12.5 seconds between source requests, so six standard reads span more than one rolling minute.
Continuous mode now uses a 30-second post-cycle wait with four requests per cycle. NEW is queried on every cycle for both chains; TRENDING and TOP alternate as slower context lanes.

The six standard reads are SOL NEW, SOL TRENDING, SOL TOP, ROBINHOOD NEW, ROBINHOOD TRENDING and ROBINHOOD TOP.

## Commands

One validation cycle:
python -m m3m3.ingestion.gecko.shadow_v1 once

Status:
python -m m3m3.ingestion.gecko.shadow_v1 status

Continuous shadow:
python -m m3m3.ingestion.gecko.shadow_v1 run

Do not start continuous mode until one live cycle has been inspected.

## Research objective

The next step is GMGN vs Gecko comparison: discovery lead, unique candidates, source disagreement, freshness, and later outcomes.

Gecko Shadow V1 does not trade, promote candidates to execution, overwrite GMGN observations, synthesize missing values or decide which provider is correct.

## First validation result — 2026-09-20

Offline validation:

- Gecko Shadow V1 tests: 10/10 passed.
- Full repository suite: 1042/1042 passed.

First live one-cycle validation persisted 100 observations:

- Solana: 60 observations.
  - NEW: 20.
  - TRENDING: 20.
  - TOP: 20.
- Robinhood: 40 observations.
  - NEW: 20.
  - TRENDING: 20.
  - TOP: 0 / not persisted in the first cycle.

Observed coverage across the 100 persisted rows:

- base token address: 100%.
- base token price USD: 100%.
- market cap USD: 38%.
- reserve USD: 94%.
- volume 1h USD: 100%.
- volume 24h USD: 100%.

Unique evidence:

- 97 pools.
- 89 base tokens.

The initial missing Robinhood TOP lane was traced to an upstream RATE_LIMITED response on the sixth request. After hardening the local budget to 5 requests per rolling 60 seconds and spacing requests by 12.5 seconds, the second live cycle completed all six standard views without errors.

The first cycle also confirms the missing-value invariant in practice:
market-cap coverage is materially lower than price/volume coverage, so missing
market cap must remain NULL rather than being coerced to zero.


## Rate-limit hardening after first live cycle

The first live validation showed:

- five successful source reads;
- one upstream RATE_LIMITED response;
- the failed source was robinhood/top_pools, which was the sixth request in the deterministic cycle order.

This is treated as observed environment behavior, not as a universal statement
about GeckoTerminal account tiers or all clients.

M3M3 therefore tightened its own anonymous/public-source policy to:

- 5 local requests per rolling 60 seconds;
- 12.5 seconds between standard source reads;
- no automatic transparent retry inside ProviderRuntime;
- no change to GMGN or the active prospective campaign.

The second one-cycle live validation completed all six standard views without source errors, so continuous Gecko shadow collection is now permitted.


## Second live validation result — 2026-09-20

The hardened configuration completed the full six-view cycle successfully:

- fetches: 6;
- persisted: 120;
- errors: 0;
- rate_limited: 0;
- Solana NEW/TRENDING/TOP: 20/20/20;
- Robinhood NEW/TRENDING/TOP: 20/20/20.

Cumulative isolated Gecko evidence after two validation cycles:

- observations: 220;
- unique pools: 154;
- unique base tokens: 138;
- base-token address coverage: 100%;
- base-token price coverage: 100%;
- reserve/liquidity coverage: 95.45%;
- market-cap coverage: 40.91%;
- 1h volume coverage: 100%;
- 24h volume coverage: 100%.

Gecko Shadow V1 is therefore LIVE VALIDATED for isolated continuous shadow use.
It remains non-authoritative and must not alter GMGN decisions until the planned
cross-source comparison has been evaluated.


## Discovery-priority cadence

The first GMGN-vs-Gecko comparison showed that overlap with GMGN Trenches came
from Gecko NEW, while the initial TOP and TRENDING cohorts had no GMGN overlap
inside the measured common window.

Continuous Gecko collection therefore prioritizes discovery:

~~~text
cycle 0
  SOL NEW
  ROBINHOOD NEW
  SOL TRENDING
  ROBINHOOD TRENDING

cycle 1
  SOL NEW
  ROBINHOOD NEW
  SOL TOP
  ROBINHOOD TOP

repeat
~~~

With the 12.5-second request spacing and 30-second post-cycle wait, each chain's
NEW lane is revisited about every 67.5 seconds under normal execution.

The one-shot validation command still reads all six standard views. This keeps
live validation exhaustive while making continuous discovery timing much closer
to the GMGN discovery cadence.

TOP and TRENDING remain useful context lanes. Their slower cadence is not a
statement that they are lower-quality data; it reflects their current role in
M3M3, where NEW is the cross-source discovery-comparison lane.
