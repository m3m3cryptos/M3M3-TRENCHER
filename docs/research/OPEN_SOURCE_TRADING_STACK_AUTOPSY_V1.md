# M3M3 Trencher — Open Source Trading Stack Autopsy V1

> Research snapshot: 2026-09-20  
> Scope: architectural lessons from eight public trading/agent repositories referenced in external research.  
> Status: research input only. No runtime dependency is approved by this document.

## 1. Purpose

M3M3 does not need another trading framework grafted onto its core.

The useful question is narrower:

> Which proven design patterns should M3M3 absorb without giving up its deterministic, on-chain-first architecture?

Repositories reviewed:

1. `virattt/ai-hedge-fund`
2. `freqtrade/freqtrade`
3. `ccxt/ccxt`
4. `nautechsystems/nautilus_trader`
5. `hummingbot/hummingbot` and its `hummingbot/condor` agent layer
6. `elizaOS/eliza`
7. `AI4Finance-Foundation/FinRL` and its production-oriented successor `FinRL-Trading` / FinRL-X
8. `jesse-ai/jesse`

The review prioritizes code paths, contracts, failure semantics, validation and execution architecture over marketing claims or screenshots.

This research must not interrupt the active Prospective Wallet Intelligence campaign. Runtime changes should be introduced only through the normal test/replay/paper progression.

---

## 2. Executive findings

The repositories repeatedly converge on the same core principles already emerging in M3M3:

- deterministic code should own mechanical trading and hard risk;
- AI should produce bounded interpretations, signals or intents rather than raw wallet actions;
- research, replay, paper and live should share contracts and as much code as practical;
- execution state must be auditable and reconciled against external truth;
- backtests require explicit anti-lookahead and robustness checks;
- risk must be enforced at the final action boundary, not only during analysis;
- agents or strategies need ownership boundaries so exposure and PnL cannot bleed between them.

The highest-value refinements for M3M3 are:

1. **Risk is shrink-only.** A risk stage may reject or reduce proposed exposure but must never increase or redistribute exposure on its own.
2. **Execution can be uncertain.** A locally successful API/RPC call does not prove an on-chain/venue effect. `UNCERTAIN_EFFECT` must be a first-class state and must not trigger blind retries.
3. **Reconciliation is part of execution.** Startup and continuous reconciliation must compare M3M3 state with chain/venue state before new exposure is permitted.
4. **Persist intent before transport.** The execution intent and identity should exist durably before the first potentially money-moving call.
5. **Risk-reducing actions remain available.** A breached risk limit may block new exposure, but must not trap the system by blocking close/reduce/emergency actions.
6. **Book/state drift is a gate.** If local position state cannot be reconciled with external truth, new exposure fails closed.
7. **Temporal Integrity Audit.** M3M3 should automatically test for lookahead leakage and feature warm-up/history sensitivity.
8. **Research Validation Suite.** Signal significance, Monte Carlo/path perturbation, walk-forward/out-of-sample validation and calibration should precede paper/live promotion.
9. **Canonical target-exposure contract.** Decision → Risk → Execution should communicate through one stable, versioned desired-exposure/intent contract.
10. **State streams and event streams are different.** Future WebSocket/API/dashboard code must not treat incremental deltas as complete snapshots.
11. **Secrets stay outside model context.** Agent/model interfaces must structurally exclude private keys, seeds and execution credentials.
12. **Agent/strategy ownership is explicit.** Future agents should receive isolated logical portfolios, exposure budgets and execution ownership IDs.

---

## 3. Repository autopsies

### 3.1 AI Hedge Fund — `virattt/ai-hedge-fund`

#### What is real and useful

The current v2 architecture is substantially more interesting than the headline “multi-agent hedge fund”.

Its core pipeline is:

```text
point-in-time data
      ↓
alpha models / agents
      ↓
portfolio construction
      ↓
deterministic risk
      ↓
execution
      ↓
cycle record / ledger
```

Important implementation principles found in the repository:

- point-in-time data is treated as a hard invariant;
- infrastructure failures fail loudly instead of silently becoming “no signal”;
- LLM agents produce views/signals, not direct trades;
- portfolio/risk/order construction is deterministic;
- one `run_cycle` path is intended to serve replay/backtest, paper and live by changing clock/broker rather than business logic;
- hard risk limits produce explicit clamp events;
- when risk removes exposure, that exposure remains cash rather than being redistributed.

The last point is especially valuable. A risk module that redistributes rejected capital could accidentally create or enlarge another position. Risk should be monotonic with respect to exposure.

#### Adopt in M3M3

- Add a formal **shrink-only Risk invariant**.
- Persist **RiskClampEvent** records with before/after values and the rule that fired.
- Treat infrastructure failure separately from valid `MISSING/UNKNOWN`.
- Preserve one core decision path across replay, paper and live.

#### Do not copy

- Equity-specific portfolio abstractions.
- LLM personas as trading authority.
- The whole framework as a dependency.

M3M3's unit of action is better expressed as token exposure/intents than equity portfolio weights.

---

### 3.2 Freqtrade — `freqtrade/freqtrade`

#### What is real and useful

Freqtrade provides mature operational and research machinery around:

- dry-run and live loops;
- order lifecycle and fill callbacks;
- order timeouts and price adjustment;
- persistence;
- fees and fill simulation;
- explicit lookahead analysis;
- recursive/warm-up analysis.

Its **lookahead-analysis** is particularly relevant. It runs a baseline and additional sliced backtests, then compares indicators and entries/exits to detect future leakage rather than merely trusting the strategy code.

Its **recursive-analysis** checks how an indicator changes when calculated from different amounts of historical startup data. This detects an important class of backtest/live mismatch where the same nominal feature differs because the live process has less history.

#### Adopt in M3M3

Create a **Temporal Integrity Audit** with at least two lanes:

```text
A. LOOKAHEAD AUDIT
canonical historical stream
      ↓
baseline replay
      +
cutoff/sliced replays
      ↓
compare features / decisions
      ↓
flag future-sensitive values

B. WARMUP SENSITIVITY
same evaluation timestamp
      +
different historical windows
      ↓
compare feature values
      ↓
flag unstable features
```

Also adopt:

- explicit signal expiry/staleness policy;
- paper fills that model fees, slippage, liquidity and timeout behavior;
- a parity report documenting which callbacks/semantics differ between replay, paper and live.

#### Why this matters now

M3M3 has already encountered training-serving and temporal-integrity issues. These checks should become automated gates rather than one-off forensic work.

---

### 3.3 CCXT — `ccxt/ccxt`

#### What is real and useful

CCXT itself is connectivity, not a trading brain. It is not a replacement for M3M3's strategy, risk or execution architecture.

The newer official CCXT MCP design, however, contains several strong safety/streaming patterns:

- credentials are structurally absent from model-visible tool parameters;
- write guards are enforced inside the money-moving handler, not only in a prior preflight call;
- intent is journaled before dispatch;
- live writes require explicit opt-in;
- long-lived instances preserve rate-limit state;
- WebSocket **state streams** and **event streams** are treated differently;
- incremental state deltas are merged into coherent snapshots;
- event streams use bounded buffers and monotonic cursors;
- large responses are projected/bounded rather than dumped into model context.

#### Adopt in M3M3

For future execution:

```text
ExecutionIntent persisted
        ↓
final execution-boundary guard
        ↓
transport / RPC / signer
        ↓
ExecutionEffect / UNCERTAIN_EFFECT
```

For future API/dashboard:

- distinguish `STATE_STREAM` from `EVENT_STREAM`;
- merge partial state updates before publishing “current state”;
- use sequence/cursor semantics for event consumers;
- bound event buffers and expose freshness/lag;
- keep secrets structurally outside AI/tool payloads.

#### Do not copy now

CCXT is not needed for the current Solana + Robinhood core. It remains a possible future CEX adapter.

---

### 3.4 NautilusTrader — `nautechsystems/nautilus_trader`

#### Why it is the strongest execution reference

NautilusTrader uses an event-driven kernel with explicit:

- Data Engine;
- Risk Engine;
- Execution Engine;
- Portfolio;
- Message Bus;
- Cache;
- venue adapters.

The trading path is structurally close to M3M3's target:

```text
strategy / intent
      ↓
Risk Engine
      ↓
Execution Engine
      ↓
venue adapter
      ↓
venue
      ↓
order/fill reports
      ↓
Execution Engine / Portfolio / Risk
```

Its reconciliation model is particularly important.

A successful call into an execution adapter does **not** imply venue acceptance. A process may fail after an external venue receives an order but before local state becomes durable. At startup, cached state and venue reports are reconciled, and strategies are held behind a startup barrier until reconciliation completes.

The repository also uses deterministic reconciliation identifiers so replaying reconciliation does not create duplicate logical fills.

#### Adopt in M3M3

Define a first-class execution state machine, conceptually:

```text
INTENT_CREATED
PREPARED
SUBMISSION_STARTED
SUBMITTED
CONFIRMED
PARTIALLY_FILLED
FILLED
REJECTED
CANCELED
FAILED_LOCAL
UNCERTAIN_EFFECT
RECONCILING
RECONCILED
```

Exact names can change, but the invariant cannot:

> “RPC/API returned” is not the same as “external effect is proven”.

Add a future **Execution Reconciliation Manager**:

- runs before live trading is enabled after startup;
- compares M3M3 positions/orders with chain/venue truth;
- reconstructs missing local events when evidence permits;
- recognizes external/manual activity;
- blocks new exposure when reconciliation is incomplete;
- never blindly retries an uncertain submission.

Use deterministic/idempotent IDs for reconciliation-generated events.

This should become a hard prerequisite for live execution.

---

### 3.5 Hummingbot + Condor — `hummingbot/hummingbot`, `hummingbot/condor`

#### What is real and useful

Hummingbot V2 separates controllers from executors. Controllers decide what executor actions should occur; executors own mechanical order lifecycle, fill events, retries, fees and PnL.

Condor adds an agent layer and makes the boundary even clearer:

```text
LLM reasoning tick
       ↓
bounded executor action
       ↓
deterministic executor
       ↓
orders / fills / position state
```

Its agent architecture explicitly argues that LLMs are poor at mechanical accounting/state and should not place individual orders directly.

Strong patterns found in Condor:

- each agent's executors are tagged with an ownership/controller ID;
- agent exposure/PnL can be treated as a logical sub-portfolio;
- residual inventory can remain attributed to the originating agent after an executor closes;
- risk fails closed if it cannot compute trustworthy state;
- max exposure, executor count, drawdown, leverage and state drift are explicit limits;
- risk-reducing actions stay allowed even after a breach;
- approved actions update in-tick exposure so multiple actions cannot all validate against the same stale pre-action snapshot;
- dry-run precedes live promotion.

#### Adopt in M3M3

Create a future **ExecutionPlan / PositionExecutor** boundary:

```text
Decision
   ↓
ExecutionIntent
   ↓
Risk
   ↓
PositionExecutor
   ├─ acquire
   ├─ track partial fills
   ├─ retry only safe/idempotent operations
   ├─ manage residual inventory
   └─ close/reduce
```

Add:

- `owner_id / strategy_id / agent_id` on execution intents and positions;
- logical exposure/PnL accounting by owner;
- a **Book Drift Guard** comparing M3M3's state with wallet/chain state;
- risk-reducing-action exemption from new-exposure blocks;
- in-batch risk accumulation;
- dry-run journal review before any future live promotion.

Future agents should manipulate bounded execution plans, not raw signing primitives.

---

### 3.6 elizaOS — `elizaOS/eliza`

#### What is real and useful

Eliza is a general agent runtime rather than a trading engine. Its plugin/runtime abstractions are broader than M3M3 needs.

Useful ideas come from its privileged-action contracts:

- actions/providers/evaluators/services are explicit capability types;
- authorizations bind to a specific action/request context;
- approvals are one-shot;
- stale authorization/state invalidates execution;
- shared privileged resources can use leases;
- when a mutation cannot be proven to have taken effect, the result is `UNCERTAIN_EFFECT`.

#### Adopt in M3M3

Do not adopt Eliza as M3M3's core runtime.

Borrow:

- exact intent/action digests for future human-authorized execution;
- one-shot confirmation tokens/grants;
- stale-context rejection;
- explicit capability allowlists per future agent;
- `UNCERTAIN_EFFECT` semantics.

This reinforces the rule that no agent receives unrestricted wallet authority.

---

### 3.7 FinRL / FinRL-X — `AI4Finance-Foundation/FinRL`, `FinRL-Trading`

#### What changed

The classic FinRL repository now positions itself primarily as an educational/research framework and points new production-oriented work toward FinRL-X / FinRL-Trading.

FinRL-X uses a modular contract where strategies output target portfolio weights and downstream timing/risk/execution preserve that interface.

Its backtesting includes transaction costs and optional market-impact style cost models using volume/volatility inputs.

#### Adopt in M3M3

M3M3 should use the same **contract-preserving transformation** idea, but not equity weights.

Candidate contract:

```text
TargetExposureIntent
├── chain
├── asset
├── desired_exposure
├── current_exposure
├── max_price_impact
├── max_slippage
├── validity_window
├── evidence_snapshot_id
├── decision_id
├── owner_id
└── policy_version
```

Then:

```text
Decision Engine
      ↓
TargetExposureIntent
      ↓
Risk overlay / clamp
      ↓
approved TargetExposureIntent
      ↓
Quote / Requote
      ↓
ExecutionPlan
```

Replay, paper and live should consume the same versioned intent contract.

Also adopt transaction-cost and market-impact modeling before judging a strategy by simulated PnL.

#### Do not adopt yet

Reinforcement learning is not a priority until M3M3 has:

- enough prospective data;
- deterministic baselines;
- stable replay;
- reliable cost/fill simulation;
- clean out-of-sample evaluation.

---

### 3.8 Jesse — `jesse-ai/jesse`

#### What is real and useful

Jesse has mature research-oriented features that are directly relevant to M3M3:

- backtesting and live/paper workflows;
- partial fills;
- ML gather/train/deploy flow;
- feature importance and calibration reporting;
- rule significance testing;
- Monte Carlo robustness analysis.

Its rule significance tooling compares an entry rule against bootstrap/randomized baselines rather than assuming that historical profitability proves edge.

Its Monte Carlo tooling distinguishes path-dependent metrics from metrics that are invariant under simple trade-order shuffling, avoiding meaningless confidence bands.

#### Adopt in M3M3

Build a **Research Validation Suite** with reproducible seeds and several independent tests:

```text
Signal / Strategy Candidate
        │
        ├─ Temporal Integrity Audit
        ├─ Random-entry / null-model significance
        ├─ Monte Carlo path perturbation
        ├─ Trade/order sequencing stress
        ├─ latency perturbation
        ├─ slippage / impact perturbation
        ├─ walk-forward / out-of-sample
        ├─ calibration
        └─ feature stability / importance
        ↓
Promotion evidence
```

A strategy should not graduate because one backtest looks attractive.

---

## 4. M3M3 adoption matrix

| Pattern | Source inspiration | M3M3 fit | Priority | Action |
|---|---|---:|---:|---|
| Shrink-only deterministic risk | AI Hedge Fund | Very high | P0 design | Adopt |
| Risk clamp audit events | AI Hedge Fund | Very high | P0 design | Adopt |
| Lookahead audit | Freqtrade | Very high | P0 research | Adopt |
| Warm-up/history sensitivity audit | Freqtrade | Very high | P0 research | Adopt |
| Realistic paper fills/fees/slippage | Freqtrade/Jesse/FinRL-X | Very high | P1/P2 | Adopt |
| Intent-before-dispatch journal | CCXT MCP | Very high | P2 | Adopt |
| Final-boundary write guard | CCXT MCP | Very high | P2 | Adopt |
| State-stream vs event-stream semantics | CCXT MCP | High | API/dashboard | Adopt |
| Execution uncertainty state | Nautilus/Eliza | Critical | Before paper/live | Adopt |
| Startup/continuous reconciliation | Nautilus | Critical | Before live | Adopt |
| Deterministic reconciliation IDs | Nautilus | Critical | Before live | Adopt |
| Strategy/agent logical ownership | Condor | High | P2/later agents | Adopt |
| Book drift guard | Condor | Critical | Before live | Adopt |
| Risk-reducing actions always permitted | Condor | Critical | Risk implementation | Adopt |
| In-batch risk accumulation | Condor | Critical | Risk implementation | Adopt |
| One-shot exact-action approval | Eliza/CCXT MCP | High | Human execution | Adopt |
| Canonical target exposure contract | FinRL-X adapted | Critical | P2 | Adopt |
| Signal significance testing | Jesse | Very high | P1 research | Adopt |
| Monte Carlo robustness | Jesse | Very high | P1 research | Adopt |
| Full CCXT dependency in core | CCXT | Low now | Later | Defer |
| General Eliza agent runtime | Eliza | Low | Later/none | Do not adopt |
| DRL as primary strategy engine | FinRL | Low now | Later research | Defer |
| External framework wholesale | all | Negative | Never | Reject |

---

## 5. Proposed M3M3 additions

### 5.1 Temporal Integrity Audit V1

Purpose: prove that a feature or decision at time `T` does not depend on evidence that was unavailable at `T`.

Checks:

- cutoff replay;
- sliced replay;
- future-record removal;
- alternate startup history lengths;
- feature equality/tolerance;
- decision equality;
- model input contract hash;
- label exclusion from serving path.

Output:

```text
PASS
FAIL_LOOKAHEAD
FAIL_WARMUP_SENSITIVITY
FAIL_TRAINING_SERVING_SKEW
INSUFFICIENT_COVERAGE
```

### 5.2 Research Validation Suite V1

Purpose: decide whether a signal/strategy deserves promotion.

Minimum evidence:

- prospective sample size;
- random/null baseline;
- out-of-sample performance;
- walk-forward stability;
- fees/slippage/impact;
- latency sensitivity;
- drawdown;
- calibration;
- concentration in a small number of lucky trades;
- Monte Carlo path robustness.

### 5.3 Execution Effect Contract V1

Separate command outcome from external effect:

```text
LOCAL_REJECT
NOT_SENT
SENT_UNCONFIRMED
CONFIRMED
PARTIAL
FAILED_CONFIRMED
UNCERTAIN_EFFECT
```

An `UNCERTAIN_EFFECT` blocks blind resubmission and routes to reconciliation.

### 5.4 Execution Reconciliation Manager V1

Before new live exposure:

```text
restore local state
       ↓
query chain / venue truth
       ↓
match intents / txs / fills / balances
       ↓
materialize supported missing events
       ↓
detect drift / unknowns
       ↓
RECONCILED ? enable new exposure : fail closed
```

### 5.5 Canonical Target Exposure / Execution Intent

The Shared Decision Engine should not directly construct transaction calls.

It should produce a versioned desired-state contract that Risk may only preserve or reduce.

Execution then converts the approved intent into quotes and an execution plan.

---

## 6. Revised target execution architecture

```text
Discovery / Wallet / CME / Holder / Dev / Market
                    ↓
             Decision Engine
                    ↓
        TargetExposureIntent
                    ↓
           Deterministic Risk
      reject / preserve / shrink
                    ↓
          Approved Intent
                    ↓
             Quote / Requote
                    ↓
           ExecutionPlan
                    ↓
       FINAL execution guard
                    ↓
    persist intent-before-transport
                    ↓
        chain / venue adapter
                    ↓
      Effect / UNCERTAIN_EFFECT
                    ↓
        Fill Reconciliation
                    ↓
     Portfolio / Post-buy Watch
                    ↓
         Decision Journal
```

AI may contribute to the Decision Engine or explanations. It does not bypass Risk, ExecutionPlan, final guards, reconciliation or ownership boundaries.

---

## 7. What to do while the prospective campaign runs

Do **not** alter the active campaign simply because this research found better future execution patterns.

Safe parallel work:

1. document the new contracts;
2. build Temporal Integrity Audit against offline fixtures/replay;
3. design Research Validation Suite;
4. continue collecting prospective wallet/outcome data;
5. implement Wallet Performance Profile V1 when the sample is sufficient;
6. use the growing prospective dataset to validate significance and calibration.

Avoid for now:

- live signing;
- execution adapters;
- wholesale framework migrations;
- DRL;
- dashboard-heavy work that steals time from data quality and validation.

---

## 8. Promotion gates

### Before autonomous paper

Required:

- canonical `TargetExposureIntent`;
- deterministic Risk that is shrink-only;
- decision journal;
- realistic fill/slippage/fee model;
- Temporal Integrity Audit passing;
- Research Validation Suite baseline;
- PositionExecutor lifecycle.

### Before controlled live

Additionally required:

- intent-before-dispatch persistence;
- exact final-boundary risk guard;
- `UNCERTAIN_EFFECT` handling;
- startup and continuous reconciliation;
- deterministic/idempotent reconciliation event IDs;
- external/manual activity detection;
- book drift gate;
- emergency exit tested;
- risk-reducing actions proven available during blocks;
- credentials structurally excluded from model context.

---

## 9. Final conclusion

The eight repositories do not reveal a hidden “AI trading secret”.

Their real value is architectural.

The strongest lessons for M3M3 are not “use more agents”. They are:

```text
point-in-time truth
        +
deterministic contracts
        +
hard risk
        +
execution uncertainty
        +
reconciliation
        +
robust validation
        +
auditable ownership
```

M3M3 should continue building its own on-chain intelligence core and absorb these patterns selectively.

The active prospective campaign remains the correct immediate priority because every later scoring, signal, paper-trading and autonomy layer depends on trustworthy real data.
