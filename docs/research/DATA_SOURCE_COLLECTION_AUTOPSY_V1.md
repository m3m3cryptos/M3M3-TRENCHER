# M3M3 Trencher — Data Source Collection Autopsy V1

> Research snapshot: 2026-09-20  
> Scope: data acquisition and multi-source patterns extracted from the reviewed open-source trading repositories.  
> Current M3M3 primary external source: GMGN.  
> This document does not change the running prospective campaign.

## 1. Main finding

The strongest improvement is not replacing GMGN. It is changing from:

```text
GMGN
  ↓
M3M3
```

to a source-role architecture:

```text
                 SOURCE MESH
                     │
     ┌───────────────┼────────────────┐
     │               │                │
 CANONICAL        DISCOVERY       ENRICHMENT
 ON-CHAIN         / MARKET        / CONTEXT
     │               │                │
 RPC / logs      GMGN / Gecko     DEX APIs
 receipts        CoinGecko        DefiLlama
 pool state      new/top/trend    route quotes
     └───────────────┼────────────────┘
                     ↓
             NormalizedObservation
                     ↓
          Data quality / disagreement
                     ↓
               M3M3 Intelligence
```

GMGN remains valuable because it already exposes rich token, holder and wallet intelligence. The new sources should complement and verify it rather than duplicate the same fields blindly.

---

## 2. Strongest repository-derived source idea: GeckoTerminal / CoinGecko Onchain

Hummingbot Condor uses GeckoTerminal as a generic DEX discovery and market-data layer.

Its repository explicitly maps:

```text
solana-mainnet-beta          → solana
ethereum-robinhoodchain      → robinhood
```

That makes the same adapter concept applicable to both current M3M3 chains.

The implemented discovery surfaces include:

- trending pools;
- top pools;
- new pools;
- token → pools;
- pool detail;
- OHLCV.

Pool records expose or derive fields including:

- pool address;
- DEX;
- token identities;
- base/quote USD prices;
- reserve / TVL;
- volume 1h / 6h / 24h;
- price change windows;
- FDV;
- market cap;
- pool creation time.

### M3M3 use

GeckoTerminal should become a candidate **secondary discovery lane**:

```text
GMGN Trenches ───────────────┐
                             ├─→ Candidate Registry
Gecko NEW / TRENDING / TOP ──┘
```

This gives us:

1. candidates GMGN may not surface at the same time;
2. independent market observations for cross-checking GMGN;
3. pool-level rather than only token-level intelligence;
4. one common discovery concept for Solana and Robinhood.

Recommended modes:

```text
NEW       → very short prewatch / launch detection
TRENDING  → momentum / acceleration candidates
TOP       → liquidity/volume reference universe
TOKEN     → all relevant pools for a known token
```

Do not automatically promote a Gecko candidate to a trading candidate. It enters the same canonical candidate/risk pipeline as any other source.

---

## 3. Multi-pool identity is a useful new feature

The repositories repeatedly resolve a token to one or more pools rather than assuming token == market.

M3M3 should explicitly model:

```text
TOKEN
  ├─ POOL A / DEX A
  ├─ POOL B / DEX B
  └─ POOL C / DEX C
```

Useful derived features:

- number of active pools;
- liquidity fragmentation;
- dominant-pool share;
- volume fragmentation;
- price divergence between pools;
- new-pool appearance;
- liquidity migration from pool A → B;
- DEX migration;
- pool age;
- deepest executable route.

This is especially relevant to CME because capital may migrate between pools before or while it migrates between tokens.

---

## 4. DEX-native APIs as enrichment, not global scanners

Condor contains a useful lesson from Orca.

Its generic Gateway path discarded fields available from Orca's own API, so Condor reads Orca directly to recover:

- real volume;
- real fees;
- APR/APY;
- current price;
- functioning pagination.

The architectural lesson:

> Use the generic aggregator for discovery, then query the native venue only for high-value candidates.

For Solana, candidate native adapters may include:

- Orca;
- Raydium;
- Meteora;
- Jupiter route/quote information.

Do not poll every provider for every token.

Use:

```text
cheap discovery
      ↓
candidate survives
      ↓
targeted native enrichment
```

This matches M3M3's existing NERVE/reflex philosophy.

---

## 5. Executable Liquidity Probe

A market-data API can claim substantial liquidity while a real swap quote shows poor execution.

Hummingbot's router abstraction suggests a useful M3M3 feature:

```text
displayed liquidity
       vs
real executable quote
```

For shortlisted candidates only, request small standardized quotes at several sizes:

```text
$25
$100
$250
$500
```

Derived features:

- estimated slippage curve;
- price impact;
- route count;
- route stability;
- quote failure rate;
- buy/sell asymmetry;
- executable_liquidity_score.

For Solana this can use a route provider such as Jupiter.

For Robinhood, the equivalent should be implemented against the available DEX/router/pool contracts rather than forcing the Solana mechanism onto EVM.

This should be targeted and rate-limited, never part of the cheapest global scanner.

---

## 6. Cross-market context from CoinGecko

Condor combines DEX-specific data with broader CoinGecko market context:

- global market-cap change;
- BTC dominance;
- per-asset volume/market-cap;
- 24h momentum;
- trending assets.

M3M3 does not need to copy Condor's scoring formula.

Useful features for us are contextual:

```text
market_regime
sol_regime
crypto_total_mcap_change
btc_dominance_change
sol_volume_to_mcap
broad_trending_overlap
```

Purpose:

> Distinguish “this token is running” from “the entire market is risk-on and everything is running”.

This can help calibrate Wallet/CME/Token signals.

---

## 7. DefiLlama as optional macro/fundamental context

Condor also combines DefiLlama with CoinGecko for:

- TVL;
- fees;
- protocol revenue;
- historical TVL change;
- market-cap / FDV context.

This is lower priority for pure memecoin discovery, but useful for:

- infrastructure/protocol tokens;
- DEX health;
- chain-level liquidity context;
- identifying whether activity is part of a wider protocol/chain liquidity change.

Do not put DefiLlama in the hot token scan loop.

Use it as slow contextual enrichment.

---

## 8. Canonical on-chain source remains mandatory

External aggregators are observations, not canonical truth.

For both Solana and Robinhood, M3M3 should preserve direct on-chain collection for facts such as:

- transaction existence;
- block/slot;
- sender/receiver;
- token transfers;
- swaps;
- pool events;
- contract/pool identity;
- wallet balances;
- receipts;
- liquidity events when reconstructable;
- execution reconciliation.

Target hierarchy:

```text
CANONICAL FACT
direct chain evidence

ENRICHED FACT
DEX-native API / normalized provider

AGGREGATED OBSERVATION
GMGN / GeckoTerminal / CoinGecko

DERIVED FEATURE
M3M3 calculation

INTERPRETATION
ML / AI
```

Never silently promote an aggregator value to on-chain fact.

---

## 9. Source disagreement should become data

When GMGN and GeckoTerminal disagree, do not simply choose one value and discard the disagreement.

Store both:

```text
gmgn_price
gecko_price
price_delta_pct

gmgn_liquidity
gecko_reserve
liquidity_delta_pct

gmgn_volume_1h
gecko_volume_1h
volume_delta_pct

source_age_delta
```

Possible derived signals:

- stale source;
- pool mismatch;
- fragmented liquidity;
- indexing lag;
- abnormal sudden migration;
- provider anomaly.

A disagreement can be more informative than either number alone.

---

## 10. Per-field provenance

Every normalized field should be recoverable to its source.

Conceptually:

```text
value
source
source_record_id
source_timestamp
observed_at
freshness_seconds
quality
raw_reference
```

M3M3 should avoid building a merged “magic row” whose origins cannot later be reconstructed.

For derived values:

```text
derived_from[]
formula_version
computed_at
```

This is important for replay, ML audits and debugging source drift.

---

## 11. Different data deserves different TTL

Condor does not use one universal cache lifetime.

Examples from its design:

- forming OHLCV tail: minutes;
- liquidity/bin data: shorter;
- token symbol: very long;
- token's main pool: around an hour;
- pool lists: short;
- direct Orca snapshot: short.

M3M3 should adopt **semantic TTLs**, for example:

```text
token_identity          → hours/days
pool_identity           → hours
new/trending list       → seconds/minutes
price                   → seconds
liquidity               → seconds
wallet activity         → event-driven
holder distribution     → minutes
security/static flags   → long TTL + event invalidation
dev reputation          → persistent / incremental
```

This reduces API pressure without making hot market fields stale.

---

## 12. Single-flight request coalescing

Condor's `SingleFlight` implementation solves a problem a TTL cache cannot:

If ten consumers request the same cold key simultaneously, a normal cache sees ten misses and sends ten upstream requests.

Single-flight converts this to:

```text
10 identical requests
        ↓
1 upstream request
        ↓
10 consumers await same result
```

This is directly applicable to M3M3 provider adapters.

Suggested key:

```text
(provider, operation, chain, asset/pool, normalized_params)
```

Use it for:

- token enrichment;
- holder snapshot;
- pool detail;
- quote request;
- OHLCV window;
- slow reputation lookups.

---

## 13. Provider budget is a first-class resource

Condor explicitly models provider rate budget, concurrency and maximum wait time.

M3M3 should eventually maintain per-provider state:

```text
provider
requests_last_minute
remaining_budget_estimate
inflight
rate_limited
last_success
last_failure
latency_p50
latency_p95
stale_served
queue_depth
```

Scheduler decisions can then account for provider pressure rather than discovering overload through 429s.

This fits the targeted-market scheduler work already underway.

---

## 14. Stale-while-revalidate, with provenance

A failed provider call should not always erase a previously valid observation.

Candidate behavior:

```text
fresh available
   → use fresh

fresh unavailable + stale allowed for this field
   → serve stale
   → mark STALE
   → refresh in background / later

critical fact requiring current truth
   → fail closed
```

Never present stale data as current.

Include:

```text
freshness_state = FRESH | STALE | EXPIRED | UNKNOWN
age_seconds
```

---

## 15. Source health and graceful degradation

Condor's data routines often allow one context source to fail while preserving the rest of the observation.

M3M3 should distinguish:

```text
TOKEN DATA QUALITY
GMGN      OK
GECKO     RATE_LIMITED
RPC       OK
JUPITER   TIMEOUT
HOLDERS   STALE
```

The Decision Engine receives this quality matrix.

It should not convert provider failure to zero.

This reinforces the existing M3M3 invariant:

```text
MISSING != 0
UNKNOWN != 0
STALE != CURRENT
```

---

## 16. Proposed M3M3 source roles

### P0 — keep now

#### GMGN

Role:

- primary discovery currently;
- token metrics;
- security;
- holders;
- wallet tags/intelligence;
- trenches.

Do not remove or demote while the current campaign is being validated.

#### Direct RPC / chain evidence

Role:

- canonical wallet/trade/transfer facts;
- direct Robinhood and Solana truth;
- reconciliation;
- CME / lineage.

---

### P1 — next source to prototype

#### GeckoTerminal / CoinGecko Onchain

Role:

- independent discovery;
- new/trending/top pools;
- pool identity;
- OHLCV;
- pool liquidity/volume;
- cross-validation of GMGN.

Chains:

```text
Solana
Robinhood
```

This is the clearest new source discovered in the repo review.

---

### P1/P2 — targeted Solana enrichment

#### Native DEX APIs

Potential roles:

- Orca pool detail;
- Raydium pool detail;
- Meteora pool detail;
- fee/tick/bin/liquidity structure.

Only for selected candidates.

#### Jupiter / router quotes

Role:

- executable liquidity;
- slippage;
- route quality;
- price impact.

Only for shortlisted candidates.

---

### P2 — context

#### CoinGecko market endpoints

Role:

- global regime;
- market-wide flows;
- trending;
- SOL/BTC/ETH context.

#### DefiLlama

Role:

- chain/protocol TVL;
- fees/revenue;
- slower fundamentals.

---

## 17. Proposed data flow

```text
                 CHEAP DISCOVERY
          ┌───────────┴───────────┐
        GMGN                  GECKO
     Trenches             new/trend/top
          └───────────┬───────────┘
                      ↓
             Candidate Registry
                      ↓
             cheap deterministic gates
                      ↓
              Targeted Enrichment
       ┌──────────────┼──────────────┐
       │              │              │
     GMGN          direct RPC      Gecko
 holders/sec      wallet/events    pool/OHLCV
       │              │              │
       └──────────────┼──────────────┘
                      ↓
                survives?
                      ↓
          Native DEX / quote probes
                      ↓
            Multi-source features
                      ↓
          disagreement / quality
                      ↓
            Wallet/CME/Decision
```

---

## 18. Immediate experiment that does not disturb the running campaign

Do not change the live prospective collector yet.

Build an **offline/parallel Gecko shadow lane** that writes to its own store.

For each cycle collect only:

```text
chain
source
view = NEW | TRENDING | TOP
token
pool
dex
pool_created_at
price
reserve_usd
volume_1h
volume_6h
volume_24h
price_change_1h
price_change_24h
fdv
market_cap
observed_at
```

Then compare against GMGN:

```text
Who discovered the token first?
How much earlier?
Which source missed it?
Which source had fresher price/liquidity?
How often do they disagree?
Which source better predicted the later +20/+50/+100 outcome?
```

This turns source selection into an evidence problem instead of a preference.

---

## 19. Key new metrics

Add to future source research:

```text
discovery_lead_seconds_by_source
source_hit_rate
source_unique_candidate_rate
source_outcome_precision
source_latency_p50/p95
source_missing_rate
source_stale_rate
source_rate_limit_rate
cross_source_price_delta
cross_source_liquidity_delta
pool_fragmentation_score
executable_liquidity_score
```

These metrics tell us whether a new provider actually adds alpha.

---

## 20. Recommendation

Do not replace GMGN.

Prototype:

```text
GMGN
  +
GeckoTerminal
  +
direct chain truth
```

first.

That combination gives M3M3 three genuinely different perspectives:

```text
GMGN          → rich token/wallet intelligence
GeckoTerminal → independent pool/discovery/market view
RPC           → canonical on-chain truth
```

After measuring the incremental value, add native DEX and quote providers only where they improve surviving candidates.

The goal is not “more APIs”.

The goal is:

> more independent evidence per decision, with known provenance, freshness, cost and disagreement.
