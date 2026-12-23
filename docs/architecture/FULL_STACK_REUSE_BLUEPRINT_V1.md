# M3M3 Trencher — Full-Stack Reuse Blueprint V1

> End-to-end comparative architecture review  
> Snapshot: 2026-09-20  
> Goal: reuse mature external patterns wherever they add measurable value, while preserving M3M3's on-chain-first deterministic core.  
> Runtime note: this document does not modify or interrupt the active prospective wallet-intelligence campaign.

---

# 1. Decision rule

M3M3 should not reinvent a solved infrastructure problem merely to own every line of the idea.

The adoption rule is:

```text
Does an external project solve this problem better?
        │
        ├─ NO → keep M3M3
        │
        └─ YES
             ↓
Does the pattern preserve M3M3 invariants?
        │
        ├─ NO → reject it
        │
        └─ YES
             ↓
Can we reuse the concept/contracts without importing unnecessary framework weight?
        │
        ├─ YES → adapt the smallest useful part
        │
        └─ NO  → use dependency/adapter only if maintenance value is worth it
```

The target is not a collage of frameworks.

The target is:

> M3M3 intelligence + proven infrastructure patterns + stricter evidence and safety semantics.

---

# 2. Projects included

## M3M3-specific / Robinhood / memecoin references

- `h100envy/nerve`
- `Argona7/stampede`
- `cvxv666/fomo-robinhood-radar`
- `zostaff/agent-arena`
- `cvxv666/fomo-robinhood-radar`
- prior RH Trenches research
- prior FOMO ecosystem research

## General trading frameworks

- `virattt/ai-hedge-fund`
- `freqtrade/freqtrade`
- `ccxt/ccxt`
- `nautechsystems/nautilus_trader`
- `hummingbot/hummingbot`
- `hummingbot/condor`
- `elizaOS/eliza`
- `AI4Finance-Foundation/FinRL`
- `AI4Finance-Foundation/FinRL-Trading`
- `jesse-ai/jesse`

## Prediction-market / execution references

- `alsk1992/CloddsBot`
- `MrFadiAi/Polymarket-bot`
- `lihanyu81/polymarket_lp_tool`

The projects differ in market type, maturity and goals. They are not treated as equally authoritative for every subsystem.

---

# 3. M3M3 strengths that must not be lost

Several external systems are more mature operationally, but M3M3 already has valuable design properties that should remain primary.

## 3.1 Evidence-first semantics

M3M3 already distinguishes:

```text
raw evidence
normalized evidence
derived feature
score
decision
outcome
```

Do not collapse those layers.

## 3.2 Missing is not zero

Current contracts explicitly distinguish observed values from:

- UNKNOWN;
- INVALID;
- NOT_APPLICABLE.

This is stronger than many trading projects that silently coerce missing provider values to zero.

Keep it.

## 3.3 Wallet trade attribution is conservative

Current EVM/Solana work avoids the false equivalence:

```text
Transfer == Trade
```

This is essential and is reinforced by FOMO Radar and Stampede.

## 3.4 Prospective collection

The current Wallet Intelligence campaign is building evidence before outcomes are known.

That is a strategic advantage over purely retrospective datasets.

## 3.5 CME is native to the architecture

Most general trading frameworks have no equivalent of:

- wallet-level capital migration;
- downstream token flow;
- coordinated sell → buy sequences;
- wallet lineage.

This remains M3M3-specific alpha research.

## 3.6 Chain-agnostic canonical contracts

M3M3 is already moving toward canonical Solana/EVM trade/event contracts.

Do not let a provider-specific library become the domain model.

---

# 4. End-to-end comparison

| Stage | M3M3 current direction | Strongest external reference | Adoption decision |
|---|---|---|---|
| Discovery | GMGN + chain research | FOMO Radar, Condor | Add independent Gecko/source mesh |
| Source orchestration | Per-provider code | Condor, CCXT | Provider budgets + SingleFlight + semantic TTL |
| Raw evidence | Canonical/raw evidence model | Stampede, Nautilus | Keep M3M3; strengthen append-only evidence lineage |
| Normalization | Canonical contracts | Hummingbot connectors, CCXT | Keep M3M3 contracts; adapter pattern only |
| Robinhood wallet acquisition | EVM receipt/event parsing | FOMO Radar | Adopt batched topic-filter scanning + adaptive ranges |
| Trade provenance | Conservative attribution | FOMO Radar | Adopt anti-spoof provenance classifications |
| Pool/market identity | Token-centric + market watch | Condor | Add token→multi-pool model |
| Position reconstruction | Partial architecture | FOMO Radar, Hummingbot | Rebuild book from fills + reconcile actual balances |
| Token intelligence | Strong GMGN enrichment | Condor, FOMO Radar | Add cross-source pool/executable-liquidity evidence |
| Holder intelligence | M3M3-specific roadmap | GMGN/FOMO concepts | Keep M3M3; enrich rather than replace |
| Wallet intelligence | Prospective campaign active | FOMO Radar | Add sample-confidence/performance profile |
| Dev reputation | M3M3-specific | no stronger direct analogue | Keep M3M3 |
| Wallet graph | M3M3-specific | Agent Arena SPIDER concept | Keep M3M3 deterministic graph |
| CME | Implemented deterministic core | Stampede | Adopt grading/evidence/radar ideas |
| Coordination | Planned | Stampede, NERVE-style reflexes | Add distinct-wallet weighting + ambiguity grades |
| Temporal watch | Active | Freqtrade/Jesse | Add formal integrity and robustness validation |
| Outcomes | Active prospective | Stampede/Jesse | Add alert journal + strategy significance |
| ML | LightGBM multi-horizon | Jesse, Freqtrade | Add calibration/feature stability/null tests |
| Signal engine | Deterministic scoring | AI Hedge Fund, Hummingbot | Add stable Signal/Intent contracts |
| Agent layer | Future | Condor, AI Hedge Fund | LLM proposes bounded intents only |
| Risk | Deterministic but early | NERVE, Condor, AI Hedge Fund | Shrink-only, reflexes, circuit breakers, drift guard |
| Pretrade safety | Partial | NERVE SENTINEL | Simulate exit before entry |
| Paper | Planned | Agent Arena, Freqtrade, Jesse | Realistic depth/fees/slippage + same contracts as live |
| Backtest/replay | Planned | Freqtrade, Jesse, AI Hedge Fund | Same core path + lookahead/warmup/significance tests |
| Execution | Intentionally deferred | Nautilus, Hummingbot, NERVE | Intent → plan → exactly-once send |
| Reconciliation | Planned concept | Nautilus, NERVE | First-class mandatory subsystem |
| Post-buy | Planned | Hummingbot executors | PositionExecutor + residual inventory ownership |
| Streaming | Limited/polling | CCXT Pro, Hummingbot, Polymarket LP | WS-first where source supports it; REST reconcile |
| Dashboard | Future | Condor, Agent Arena, Clodds | Real telemetry only; agents central visual |
| Security | Core philosophy good | CCXT MCP, NERVE, Condor | keys outside model; final-boundary guards |
| Ops/testing | 1015 tests current branch | NERVE/Agent Arena/Freqtrade | add soak/replay/property/adversarial tests |

---

# 5. Stage 01 — Discovery and source mesh

## M3M3 now

Primary external discovery/enrichment is GMGN, with direct chain evidence growing around it.

This works, but it creates two risks:

1. one provider can shape the entire candidate universe;
2. provider lag or field mistakes are difficult to detect without an independent source.

## Best ideas found elsewhere

### FOMO Radar

Merges multiple token sources per chain and deduplicates by canonical chain/address.

### Hummingbot Condor

Uses GeckoTerminal/CoinGecko Onchain for:

- NEW pools;
- TRENDING pools;
- TOP pools;
- token pool resolution;
- OHLCV;
- pool liquidity and volume.

It explicitly maps both:

```text
solana-mainnet-beta
ethereum-robinhoodchain
```

to Gecko-compatible network identifiers.

## Adopt

Create a **Source Mesh**:

```text
GMGN ─────────────┐
GeckoTerminal ────┼─→ Candidate Registry
direct RPC ───────┘
```

Initial independent Gecko lane stays shadow-only.

Measure:

- discovery lead time;
- unique candidate rate;
- overlap rate;
- later outcome precision;
- source latency;
- missing/stale rate.

## Improve beyond references

Do not choose a single “best source”.

Store disagreement as evidence.

---

# 6. Stage 02 — Provider orchestration

## Problem

A source architecture becomes fragile when every consumer independently calls providers.

## Best external patterns

### Condor SingleFlight

One cold request per key even when many consumers ask simultaneously.

### Condor semantic TTL

Different data classes receive different lifetimes.

### CCXT / Hummingbot

Long-lived clients preserve:

- connection pools;
- provider throttling state;
- WebSocket state.

## Adopt

Introduce:

```text
ProviderManager
├── ProviderBudget
├── SingleFlight
├── SemanticTTL
├── Health
├── RetryPolicy
└── CapabilityMatrix
```

Provider budget metrics:

- requests/minute;
- in-flight;
- queue depth;
- 429 count;
- last success;
- last failure;
- latency p50/p95;
- stale-served count.

## Improvement

The scheduler should eventually allocate acquisition work based on both signal priority and provider budget.

---

# 7. Stage 03 — Raw evidence and provenance

## M3M3 now

Already strong:

- raw evidence hashes;
- source identifiers;
- observed timestamps;
- canonical evidence contracts;
- explicit availability semantics.

## External confirmation

Stampede keeps transaction hashes behind derived routes.

Nautilus preserves event provenance through execution/reconciliation.

FOMO Radar records conflicts rather than silently overwriting independently resolved wallet identity.

## Adopt

Strengthen to per-field provenance where multiple external sources populate the same normalized feature:

```text
value
source
source_record_id
source_timestamp
observed_at
freshness
quality
raw_ref
```

Derived values add:

```text
derived_from[]
formula_version
computed_at
```

## Improve beyond references

A fused value must never erase the original competing observations.

---

# 8. Stage 04 — Robinhood acquisition and wallet tracking

## Current M3M3

EVM parsing is careful and receipt-based, but the high-scale acquisition path can be improved.

## FOMO Radar pattern to adopt

For hundreds of watched EVM wallets:

- one `eth_getLogs` request can filter a topic position against many wallet addresses;
- one inbound query + one outbound query can cover the roster;
- receipts can be batched;
- token decimals can be batched and cached;
- `balanceOf` can be batched for portfolio reconciliation;
- oversized log ranges can be recursively split instead of degrading to per-wallet polling.

## Proposed Robinhood Wallet Scanner V2

```text
wallet roster
    ↓
batched topic filters
    ↓
candidate transfer txs
    ↓
receipt batches
    ↓
canonical EVM evidence
    ↓
trade attribution
```

This should reuse M3M3's existing parsers rather than replace them.

## Critical principle

Acquisition optimization must not weaken attribution validation.

---

# 9. Stage 05 — Trade provenance and anti-spoofing

## External lesson

FOMO Radar found that a token arriving in a trusted wallet can be manufactured by an outside caller.

Therefore:

```text
router → wallet transfer
!=
wallet intentionally bought
```

## Adopt

Add an explicit trade provenance classification layer where applicable:

```text
PROVEN_OWN_TRADE
LIKELY_OWN_TRADE
DIRECT_DELIVERY
DUST_DELIVERY
MASS_DISTRIBUTION
AMBIGUOUS
NOT_A_TRADE
```

Potential evidence:

- transaction target;
- router/entrypoint path;
- wallet-relative amount;
- wallet historical typical size;
- number of recipients;
- receipt route;
- quote leg;
- known relayer/entrypoint behavior.

## Improvement

This becomes a general anti-signal-poisoning layer for Smart Money and Coordination, not a FOMO-specific hack.

---

# 10. Stage 06 — Quote assets and false signals

FOMO Radar explicitly excludes quote assets that otherwise dominate raw swap feeds.

M3M3 should maintain chain/venue-specific quote-asset roles:

```text
QUOTE
GAS_WRAPPED
STABLE
TARGET
UNKNOWN
```

Examples:

- WETH;
- USDG;
- USDC;
- SOL/WSOL depending on venue semantics.

These assets can be valid balance/flow evidence without being candidate signals.

---

# 11. Stage 07 — Token ↔ pool model

## Current gap

Token intelligence is stronger than explicit multi-pool market structure.

## Condor lesson

A token can map to multiple pools and multiple DEXes.

## Adopt

Canonical entities:

```text
Token
Pool
Venue
Route
```

Derived features:

- active_pool_count;
- dominant_pool_liquidity_share;
- dominant_pool_volume_share;
- liquidity_fragmentation;
- price_divergence;
- pool_age;
- pool_creation_rate;
- DEX migration;
- liquidity migration;
- route availability.

## M3M3 improvement

Feed pool migration into CME/Coordination.

Capital can migrate:

```text
token A → token B
pool A1 → pool A2
DEX A → DEX B
```

These are different phenomena and should remain distinguishable.

---

# 12. Stage 08 — Executable liquidity

## External lesson

Displayed liquidity does not prove a usable trade route.

NERVE goes further and simulates a round trip.

Hummingbot uses route/quote infrastructure such as Jupiter.

## Adopt two layers

### Cheap quote probe

For shortlisted tokens:

```text
quote $25
quote $100
quote $250
quote $500
```

Features:

- expected slippage;
- route count;
- route stability;
- quote failure;
- buy/sell asymmetry;
- executable_liquidity_score.

### Strong pretrade simulation

Before paper/live promotion, NERVE-style:

> simulate the exit before the entry.

For supported chains/contracts:

1. simulate buy;
2. observe received amount;
3. simulate selling that actual amount;
4. derive sellability and tax/transfer effects;
5. pin all evidence to a known block/state.

## M3M3 improvement

Keep quote liquidity and simulated round-trip safety as separate features.

---

# 13. Stage 09 — Position engine

## Current M3M3

Position architecture exists conceptually and prospective trade reconstruction is active, but a full canonical Position Engine is not yet complete.

## FOMO Radar ideas

Reconstruct the book from the full fill tape rather than provider “top holdings”.

Do not infer profit from incomplete history.

If sells exceed observed buys because monitoring began late, classify history as incomplete instead of inventing a cost basis.

Then use actual on-chain balance to reconcile what remains held.

## Hummingbot idea

Residual inventory belongs to the strategy/agent that created it.

## Adopt

Position state should include:

```text
observed_cost_basis
coverage_start
coverage_complete?
onchain_balance
tape_balance
balance_drift
realized_pnl
unrealized_pnl
owner_id
source_confidence
```

Do not report exact ROI when entry history is incomplete.

---

# 14. Stage 10 — Token Intelligence

M3M3 keeps GMGN as a major enrichment source, but adds independent context.

## Reuse

From Condor / Gecko:

- pool age;
- per-pool liquidity;
- volume windows;
- OHLCV;
- DEX identity;
- FDV/MC independent observation.

From router quotes:

- execution reality.

From NERVE:

- bytecode risk selectors;
- sell simulation;
- tax measurement where technically supportable.

From Clodds:

- optional security providers such as GoPlus may become secondary evidence, never sole truth.

## Improve

Create:

```text
Token Intelligence
├── identity
├── market
├── pool structure
├── executable liquidity
├── security
├── holders
├── dev
├── wallet cohort
├── source disagreement
└── temporal behavior
```

---

# 15. Stage 11 — Holder Intelligence

This remains primarily M3M3 work.

No reviewed general trading framework has a stronger memecoin-holder model than the requirements already defined.

Continue:

- Top5/10/20 concentration;
- fresh wallet share;
- bundler/sniper/risk shares;
- holding time;
- accumulation/distribution;
- synchronized funding;
- smart-money/KOL/whale evidence;
- holder stability/pressure/quality scores.

## Reuse only infrastructure

- source mesh;
- provider budgets;
- provenance;
- semantic TTL;
- sample confidence.

---

# 16. Stage 12 — Wallet Intelligence

## Current campaign

Prospective Wallet Intelligence is now producing evaluable outcomes.

## FOMO Radar improvements to adopt

### Quality based on repeatability, not headline PnL

Wallet ranking should incorporate:

- completed trade sample;
- consistency;
- median result;
- profit factor;
- concentration of profit in one outlier;
- holding behavior;
- unresolved/incomplete history.

### Conviction weighting

FOMO Radar uses nonlinear wallet-quality weighting when aggregating holders.

M3M3 can use the concept without copying the exact formula.

Potential:

```text
wallet_contribution =
quality
× confidence
× coverage
× recency
× position_intent_strength
```

Keep these components separately inspectable.

## Important

A Wallet Quality Score must never merge:

```text
QUALITY
CONFIDENCE
COVERAGE
```

into an uninspectable single truth.

---

# 17. Stage 13 — Wallet Graph and Dev Reputation

M3M3 remains ahead conceptually for its target market.

## Reuse from Agent Arena SPIDER

The useful part is not the 3D spider.

It is the strict semantic distinction:

```text
transfer relationship
!=
common ownership
```

Continue evidence-typed edges.

## Improvement

Add graph-edge provenance and temporal decay:

```text
relation_type
strength
confidence
evidence_count
first_seen
last_seen
decay_policy
supporting_event_ids
contradicting_event_ids
```

Dev Reputation remains a dedicated M3M3 subsystem.

---

# 18. Stage 14 — Capital Migration Engine

## M3M3 now

Deterministic SELL(A) → BUY(B) detection is already implemented.

## Stampede ideas to adopt

### Distinct wallets vs sequence rows

Never let one hyperactive wallet dominate an edge by generating many sequence rows.

Keep separately:

- transition_count;
- distinct_wallet_count.

Primary breadth metrics should use distinct wallets.

### Transition grades

Stampede distinguishes:

- direct;
- clean;
- ambiguous.

M3M3 should generalize:

```text
DIRECT
CLEAN
MIXED_SOURCE
AMBIGUOUS
WEAK
```

depending on intervening trades and available funding evidence.

### Explainable edge evidence

Every CME edge should expose:

- wallet;
- source sell;
- destination buy;
- timestamps;
- gap;
- tx IDs;
- attribution quality.

### Alert journal

When a migration signal fires, record later market outcome at defined horizons.

## Improve beyond Stampede

M3M3 can combine:

- Wallet Quality;
- wallet graph independence;
- source-token concentration;
- destination-token holder quality;
- pool migration;
- Dev Reputation.

This reduces false “stampedes” caused by linked or sybil wallets.

---

# 19. Stage 15 — Coordination / Swarm

Use ideas from Stampede, Agent Arena and the Fly/Swarm research, but keep the engine deterministic.

Potential evidence:

- distinct high-quality wallets;
- independent clusters;
- time compression;
- repeated coactivity;
- source diversity;
- destination convergence;
- order-size similarity;
- shared funding;
- exit coordination.

A swarm of 10 wallets from one common funding cluster should not equal 10 independent high-quality wallets.

---

# 20. Stage 16 — Temporal market watch and outcomes

## Current M3M3

Targeted/pretrade watch and prospective outcomes are active.

## External improvements

### Stampede

Alert journal with fixed forward horizons.

### Freqtrade

Lookahead analysis and warm-up sensitivity.

### Jesse

Signal significance and Monte Carlo.

## Adopt

Every future candidate signal should attach:

```text
decision_time
evidence_cutoff
market_anchor_before
outcome_300
outcome_600
outcome_1800
coverage
evaluation_state
```

Keep:

```text
PENDING
INSUFFICIENT
EVALUABLE
```

separate.

---

# 21. Stage 17 — ML and validation

## M3M3 now

Already has:

- chronological train/validation/test;
- embargo;
- multi-horizon LightGBM;
- validation-only calibration;
- PR-AUC / ROC-AUC / Brier / log loss;
- top-percentile precision/lift;
- token overlap reporting;
- feature missing-rate reporting.

This is a solid base.

## Jesse improvements

Add:

- feature importance stability;
- calibration diagnostics;
- null/random-entry significance;
- seeded Monte Carlo;
- path perturbation.

## Freqtrade improvements

Add automatic:

- lookahead audit;
- recursive/warm-up analysis.

## Future M3M3 Research Validation Suite

```text
candidate rule/model
      ↓
Temporal Integrity
      ↓
Null significance
      ↓
Walk-forward
      ↓
Out-of-sample
      ↓
Monte Carlo
      ↓
Latency/slippage stress
      ↓
Calibration
      ↓
Promotion report
```

## Promotion rule

No model or rule reaches paper because one backtest is attractive.

---

# 22. Stage 18 — Signal Engine

## AI Hedge Fund pattern

Models/agents emit a stable signal contract.

Portfolio construction and risk remain deterministic.

## Adopt

M3M3's signal output should become a versioned immutable contract:

```text
SignalV1
├── signal_id
├── chain
├── asset
├── decision_time
├── evidence_snapshot_id
├── status
├── strength
├── confidence
├── coverage
├── positive_evidence[]
├── negative_evidence[]
├── invalidation[]
├── source_engines[]
├── rule_version
└── model_version?
```

AI may provide one bounded source signal or explanation.

It cannot write execution parameters directly.

---

# 23. Stage 19 — Agent architecture

## Best external pattern: Condor

The LLM should reason over a prepared snapshot and manipulate bounded executors, not raw order calls.

## M3M3 future agents

Possible agents:

- Scanner;
- Wallet Intelligence;
- Holder Intelligence;
- Dev Reputation;
- CME;
- Analyst;
- Risk;
- Execution Monitor.

But “agent” is an orchestration boundary, not permission to duplicate domain truth.

## Required ownership contract

Every future autonomous actor gets:

```text
agent_id
capabilities[]
budget
data_access
execution_scope
risk_scope
owner_id
```

No generic agent receives signing primitives.

---

# 24. Stage 20 — Risk Engine

## M3M3 now

Current deterministic risk scoring handles token/market/security evidence but is not yet the full portfolio/execution gate.

## Adopt from AI Hedge Fund

### Shrink-only invariant

Risk can:

- preserve;
- reduce;
- reject.

Risk cannot enlarge or redistribute proposed exposure.

## Adopt from NERVE

Cheap deterministic reflexes before:

- LLM;
- expensive enrichment;
- signer;
- execution.

## Adopt from Condor/Clodds

Circuit-breakers:

- daily loss;
- drawdown;
- consecutive failures;
- liquidity deterioration;
- volatility;
- spread;
- max exposure;
- max positions;
- max leverage;
- per-market/token cooldown.

## Critical invariant

Risk-reducing actions must remain available when new exposure is blocked.

```text
BUY/ADD  blocked
CLOSE    allowed
REDUCE   allowed
EMERGENCY EXIT allowed
```

## Book drift guard

If M3M3 cannot reconcile local state to actual wallet/chain state:

```text
BLOCK NEW EXPOSURE
```

---

# 25. Stage 21 — Pretrade SENTINEL

NERVE's strongest reusable concept is **SENTINEL**.

Before asking AI or signing:

```text
simulate buy
     ↓
measure received token
     ↓
simulate sell
     ↓
measure exit
```

Potential checks:

- sell route exists;
- sell succeeds;
- tax/transfer loss;
- block freshness;
- bytecode risk flags;
- max-wallet/blacklist clues;
- liquidity;
- quote slippage.

M3M3 should adapt this per chain/venue.

It must not guess unsupported safety facts.

Unknown critical values fail closed.

---

# 26. Stage 22 — Paper Engine

## Best reference: Agent Arena + Freqtrade + Jesse

Agent Arena PAPER demonstrates useful honesty rules:

- buy from asks;
- sell into bids;
- visible depth;
- slippage;
- explicit fees;
- stale/invalid books rejected;
- no invented closing price when market data disappears.

## M3M3 Paper Engine

Should support:

- partial fills;
- route/AMM price impact;
- fees;
- gas;
- slippage;
- stale quote rejection;
- time-to-fill;
- failed quote;
- liquidity consumed;
- residual inventory;
- post-buy watch.

Paper must consume the same approved intent contract as future live.

---

# 27. Stage 23 — Replay and backtesting

## AI Hedge Fund

One core cycle for backtest/paper/live is preferable to separate strategy implementations.

## Stampede

Replay/live use the same data structures and an explicit session clock.

## Adopt

Build a canonical M3M3 clock:

```text
Clock
├── LiveClock
└── ReplayClock
```

And a common event stream.

Strategies/engines should not call wall-clock time directly when replayable time matters.

## Reproducibility

Replay input:

- raw event stream;
- provider observations;
- versions;
- source timestamps.

Replay output:

- same canonical events/features/signals;
- deterministic decision journal where no stochastic model is involved.

---

# 28. Stage 24 — Strategy laboratory / arena

Agent Arena and NERVE both converge on a useful future concept:

> many strategies, one audited runtime, same market tape.

M3M3 should eventually support:

```text
Strategy protocol
      ↓
same replay
      ↓
same costs
      ↓
same risk envelope
      ↓
comparable results
```

No strategy is promoted because its own custom simulator says it wins.

This is later than core Wallet/Token/CME work but should shape contracts now.

---

# 29. Stage 25 — Execution Intent

## FinRL-X / AI Hedge Fund lesson

Use stable desired-state contracts.

## Proposed M3M3 contract

```text
TargetExposureIntentV1
├── intent_id
├── owner_id
├── chain
├── asset
├── current_exposure
├── desired_exposure
├── max_notional
├── max_slippage
├── max_price_impact
├── validity_window
├── signal_id
├── evidence_snapshot_id
├── risk_policy_version
└── created_at
```

Risk may shrink it.

Execution does not reinterpret the signal.

---

# 30. Stage 26 — Quote / Requote

From Polymarket bots, Hummingbot and Clodds:

Before execution:

1. obtain current quote;
2. compare to signal-time assumptions;
3. reject stale signal;
4. apply max repricing delta;
5. check slippage/impact;
6. apply short cooldown after fills or violent price jumps;
7. requote immediately before send where practical.

Useful anti-sniping controls from the Polymarket LP tool:

- midpoint jump filter;
- stable confirmation window;
- EMA/median filtering;
- fill cooldown;
- maximum chase/reprice distance.

For AMM memecoins, translate the principle rather than the exact orderbook formulas.

---

# 31. Stage 27 — Execution

## Best references

- NautilusTrader;
- NERVE;
- Hummingbot.

## Required state model

```text
INTENT_CREATED
PREPARED
SUBMISSION_STARTED
SUBMITTED
CONFIRMED
PARTIAL
FILLED
REVERTED
FAILED_LOCAL
UNCERTAIN_EFFECT
RECONCILING
RECONCILED
CANCELED
```

## NERVE rule

Unknown send outcome must never be blindly retried.

## Exactly-once intent

The same execution intent must have an idempotency identity.

Transport retry and economic action retry are different concepts.

---

# 32. Stage 28 — Execution reconciliation

This should be mandatory, not an optional repair script.

## Nautilus/NERVE model

On startup:

```text
restore local state
      ↓
read chain/venue truth
      ↓
orders / tx / receipts / balances
      ↓
resolve unknown intents
      ↓
reconcile positions
      ↓
any unresolved drift?
  YES → no new exposure
  NO  → trading may start
```

## Continuous reconciliation

Periodically compare:

- expected token balance;
- actual balance;
- pending tx;
- last known receipt;
- open position ownership;
- residual inventory.

## External/manual activity

Manual wallet actions must be representable as external events rather than corrupting the ledger.

---

# 33. Stage 29 — Post-buy Watch

Hummingbot executor lifecycle reinforces the M3M3 Post-buy Watch idea.

A position remains owned and monitored after entry.

Watch:

- top holders;
- dev activity;
- liquidity;
- sellability;
- CME reversal;
- smart-wallet exits;
- wallet-cluster distribution;
- route quality;
- price impact;
- residual inventory;
- chain balance.

Exit/reflex conditions should be deterministic where possible.

---

# 34. Stage 30 — Streaming architecture

## CCXT/Hummingbot/Polymarket LP lesson

Prefer WebSocket/event streams where supported, but reconcile with snapshots.

Distinguish:

```text
STATE STREAM
current coherent state

EVENT STREAM
ordered discrete events
```

A partial delta cannot masquerade as full state.

## M3M3

Use:

- sequence IDs;
- cursors;
- freshness;
- reconnect/backfill;
- dedupe;
- bounded buffers;
- periodic authoritative snapshot.

---

# 35. Stage 31 — Dashboard / Command Center

Reuse UI ideas, not fake metrics.

Central visualization should show **agents only**, per current design preference.

Panels should be backed by real engine state:

- source health;
- scheduler;
- candidate funnel;
- risk;
- agent status;
- activity log / WHY;
- outcomes;
- equity/PnL in paper/live;
- CME;
- wallet intelligence.

Every displayed number should resolve to a canonical metric or event.

No decorative PnL.

---

# 36. Stage 32 — Security boundaries

## CCXT MCP / Condor / NERVE

Adopt:

- private keys never appear in model context;
- AI tool schemas cannot accept raw secret values;
- write capabilities are explicit;
- final execution handler rechecks safety;
- live mode requires explicit opt-in;
- read-only reconciliation must not instantiate a signer;
- dangerous action approval binds to exact payload;
- one-shot authorization;
- stale authorization is invalid.

## M3M3

The model can request:

```text
ExecutionIntent
```

It cannot request:

```text
sign_arbitrary_transaction(raw_payload)
```

---

# 37. Stage 33 — Source and runtime failure semantics

Avoid generic “error”.

Use typed states:

```text
RATE_LIMITED
TIMEOUT
UNAVAILABLE
BAD_RESPONSE
STALE
UNSUPPORTED_CAPABILITY
INVALID_EVIDENCE
CHAIN_DIVERGENCE
UNCERTAIN_EFFECT
```

Capability gaps are not transient failures.

Do not retry “unsupported” forever.

---

# 38. Stage 34 — Observability

Borrow from mature projects:

- append-only decision journal;
- transition history;
- source health;
- queue pressure;
- provider budgets;
- execution latency;
- fill latency;
- reconciliation drift;
- risk clamp events;
- circuit-breaker state;
- model invocation rate;
- cost.

Every important transition needs:

```text
WHAT
WHY
WHEN
EVIDENCE
VERSION
RESULT
```

---

# 39. Stage 35 — Test strategy

Current branch already has over one thousand passing tests. Preserve that discipline.

Add test classes inspired by external projects:

## Deterministic replay

Same fixture → same canonical result.

## Adversarial evidence

- duplicate logs;
- spoof deliveries;
- incomplete history;
- stale provider;
- conflicting provider values;
- chain reorg/replaced receipt;
- malformed token metadata.

## Property/invariant tests

Examples:

- Risk never increases exposure;
- unknown critical safety does not pass;
- duplicate execution intent never creates two economic actions;
- reconciliation does not invent fills;
- missing != zero;
- Transfer alone never becomes canonical BUY/SELL.

## Soak tests

Before live:

- 24h+ paper;
- restart during active position;
- provider outage;
- RPC rate limiting;
- network partition;
- stale market data;
- process crash during submission.

---

# 40. What should be reused directly vs conceptually

## Good candidates for small direct adaptations

- SingleFlight request coalescing;
- adaptive `eth_getLogs` range splitting;
- JSON-RPC batch patterns;
- source health/budget counters;
- semantic cache TTL;
- deterministic replay clock;
- typed circuit-breaker state;
- monotonic event cursor patterns.

These are generic infrastructure patterns.

## Adapt concept, not code

- NERVE SENTINEL;
- Nautilus reconciliation;
- Hummingbot executors;
- Freqtrade lookahead analysis;
- Jesse significance/Monte Carlo;
- Stampede rotation grading;
- FOMO Radar provenance;
- AI Hedge Fund shrink-only risk.

Their domain assumptions differ enough that a direct copy would create coupling.

## Keep as external dependency/adapter only if needed

- CCXT for future CEX;
- Hummingbot Gateway if later useful for execution/quotes;
- chain-specific market APIs.

## Do not import wholesale

- Eliza;
- CloddsBot;
- FinRL;
- Freqtrade;
- Jesse;
- Nautilus;
- Hummingbot core.

M3M3's domain model should remain its own.

---

# 41. Immediate adoption backlog while the campaign collects

These items can be developed without changing the running experiment's semantics.

## P0-A — Gecko Shadow V1

Independent new/trending/top discovery for:

- Solana;
- Robinhood.

Own DB/store.

No decision influence yet.

## P0-B — Provider Infrastructure V1

Implement:

- SingleFlight;
- provider budget;
- health state;
- semantic TTL contract;
- rate-limit metrics.

Initially use in new providers; migrate GMGN later after tests.

## P0-C — Temporal Integrity Audit V1

Offline only.

Tests:

- cutoff lookahead;
- sliced replay;
- warm-up sensitivity;
- training-serving feature contract.

## P0-D — Wallet Performance Profile V1

Use current prospective outcomes to build:

- sample size;
- coverage;
- consistency;
- median outcomes;
- outlier dependence;
- trade cadence;
- hold/exit profile.

## P0-E — Robinhood Batched Acquisition Experiment

Offline/new collector:

- topic-list `eth_getLogs`;
- inbound/outbound roster queries;
- adaptive range splitting;
- batched receipts;
- batched decimals/balance reads.

Compare against current canonical evidence.

Do not replace the existing parser.

---

# 42. Near-term backlog after prospective coverage stabilizes

## P1-A — Research Validation Suite

- significance;
- Monte Carlo;
- walk-forward;
- calibration;
- latency/slippage perturbation.

## P1-B — Multi-pool Market Structure

Token↔pool/DEX model plus fragmentation features.

## P1-C — Trade Provenance V2

Anti-spoof classifications.

## P1-D — CME V2

- distinct-wallet weighting;
- direct/clean/ambiguous grades;
- wallet quality;
- cluster independence;
- outcome journal.

## P1-E — Executable Liquidity Probe

Targeted router quotes for shortlisted candidates.

---

# 43. Before autonomous paper

> **Superseded once merged (2026-11-01):** the unified advancement table in [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md) replaces this list after it is merged point by point. Until then this list stays the detailed checklist for that gate.

Mandatory:

1. `SignalV1`;
2. `TargetExposureIntentV1`;
3. shrink-only Risk;
4. portfolio circuit breakers;
5. Position Engine;
6. realistic fill simulator;
7. quote/requote;
8. Decision Journal;
9. Temporal Integrity Audit;
10. Research Validation baseline;
11. Post-buy Watch.

---

# 44. Before controlled live

> **Superseded once merged (2026-11-01):** the unified advancement table in [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md) replaces this list after it is merged point by point. Until then this list stays the detailed checklist for that gate.

Mandatory additional layers:

1. SENTINEL-equivalent pretrade simulation where supported;
2. final-boundary execution guard;
3. intent persisted before transport;
4. idempotent execution identity;
5. exactly-once economic send semantics;
6. `UNCERTAIN_EFFECT`;
7. startup reconciliation;
8. continuous reconciliation;
9. balance/book drift guard;
10. external/manual activity representation;
11. emergency exits;
12. close/reduce paths usable under risk lock;
13. secrets structurally outside AI context;
14. restart and outage soak testing.

---

# 45. Revised target architecture

```text
                           SOURCE MESH
         ┌──────────────┬───────────────┬──────────────┐
         │              │               │              │
       GMGN           GECKO           RPC          NATIVE DEX
         │              │               │              │
         └──────────────┴───────┬───────┴──────────────┘
                                ↓
                    RAW EVIDENCE / PROVENANCE
                                ↓
                     CANONICAL NORMALIZATION
                                ↓
       ┌────────────────────────┼────────────────────────┐
       │                        │                        │
 TOKEN / POOL INTEL       WALLET INTEL            DEV / GRAPH
       │                        │                        │
       └───────────────┬────────┴────────┬──────────────┘
                       │                 │
                      CME          COORDINATION
                       └────────┬────────┘
                                ↓
                         OUTCOME ENGINE
                                ↓
                         SIGNAL ENGINE
                                ↓
                      TargetExposureIntent
                                ↓
                        SHRINK-ONLY RISK
                                ↓
                         QUOTE / REQUOTE
                                ↓
                           SENTINEL
                                ↓
                         ExecutionPlan
                                ↓
                   FINAL EXECUTION GUARD
                                ↓
                 PERSIST INTENT BEFORE SEND
                                ↓
                          EXECUTION
                                ↓
                    EFFECT / UNCERTAINTY
                       ↓              ↓
                     FILL      UNCERTAIN_EFFECT
                       └───────┬──────┘
                               ↓
                        RECONCILIATION
                               ↓
                   POSITION / POST-BUY WATCH
                               ↓
                        DECISION JOURNAL
                               ↓
                         OUTCOME / REPLAY
                               ↓
                      VALIDATION / FEEDBACK
```

---

# 46. “Do not reinvent” list

The following problems are considered solved enough externally that M3M3 should not invent a novel version without a reason:

- request coalescing;
- rate-limit accounting;
- semantic cache TTL;
- adaptive log-range splitting;
- RPC batching;
- replay clock abstraction;
- order/intent idempotency;
- uncertain execution state;
- startup reconciliation;
- circuit breakers;
- risk-reducing-action exemptions;
- lookahead audit;
- warm-up sensitivity audit;
- Monte Carlo robustness;
- null-model significance;
- WebSocket reconnect + snapshot reconciliation;
- anti-chase/cooldown execution guards.

M3M3 should implement the semantics required for its domain, but not rediscover why these mechanisms are needed.

---

# 47. “Improve the wheel” list

The combination of M3M3 modules allows improvements the reference projects generally do not have.

## 47.1 Execution risk enriched by wallet intelligence

Position sizing can use:

- wallet quality;
- dev reputation;
- holder concentration;
- CME;
- cluster independence;
- downstream flow.

## 47.2 CME quality weighting

A capital migration involving five independent high-quality wallets is different from fifty linked fresh wallets.

## 47.3 Source disagreement as alpha/risk evidence

Provider disagreement becomes measurable signal rather than cleanup noise.

## 47.4 Post-buy graph deterioration

Exit logic can watch:

- holder redistribution;
- dev-linked wallets;
- capital migration away;
- coordinated high-quality wallet exits.

## 47.5 Prospective wallet alpha

M3M3 can learn from wallet behavior using evidence collected before outcomes, reducing retrospective bias.

---

# 48. Final adoption position

Do not rebuild M3M3 around another project.

Do this instead:

```text
M3M3 domain intelligence
        +
FOMO Radar acquisition/provenance lessons
        +
Stampede rotation/evidence lessons
        +
NERVE reflex/SENTINEL/exact-send lessons
        +
Condor/Hummingbot executor/agent boundaries
        +
Nautilus reconciliation architecture
        +
Freqtrade temporal-integrity checks
        +
Jesse robustness/statistical validation
        +
CCXT provider/stream safety patterns
        +
Agent Arena paper/replay honesty
        +
Polymarket anti-sniping/WS/reconciliation patterns
        +
Clodds modular strategy/risk infrastructure
```

The result should be narrower than those general frameworks, but more rigorous for Solana/Robinhood memecoin intelligence.

The project should continue to prioritize:

```text
truth
→ evidence
→ prospective data
→ repeatable edge
→ risk
→ paper
→ execution
```

rather than:

```text
agents
→ dashboard
→ live wallet
→ hope
```
