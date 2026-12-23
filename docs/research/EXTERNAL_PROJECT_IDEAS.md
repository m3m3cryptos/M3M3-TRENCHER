# M3M3 Trencher — External Project Ideas

> Research backlog for ideas extracted from external projects and public experiments.
> These are architectural candidates, not commitments to copy implementations.

## Purpose

Capture useful patterns before they are forgotten, while keeping the M3M3 architecture deterministic, reproducible and independent from any particular external project.

---

## 1. Smart Money / Agent Trading Pattern

### Source concept
A two-layer system in which an external AI agent operates a terminal that tracks and ranks top memecoin traders, maintains a live leaderboard, and another agent reacts to movements by high-ranked wallets.

### Ideas for M3M3

- Smart Money / Wallet Alpha leaderboard.
- Wallet scoring based on consistency, not only absolute PnL.
- Confidence and sample-size adjustment to reduce one-hit-wonder bias.
- Real-time Wallet Watcher.
- Event-driven reaction to high-quality wallet entries/exits.
- Explicit signal-latency measurement.
- Missed Opportunity analysis.
- Separate deterministic detection from LLM interpretation.

### Architectural fit

```text
Wallet Intelligence
        ↓
Smart Money Ranking
        ↓
Real-Time Wallet Watcher
        ↓
CME / Coordination
        ↓
Signal Engine
        ↓
Risk Engine
```

### Important principle

A language model must not be required to detect a critical on-chain wallet event. Detection and timing should be deterministic and asynchronous. LLMs may interpret or arbitrate complex signals above that layer.

---

## 2. ZooLab Pattern

### Source concept
A multi-agent trading laboratory/simulator with specialized agents, deterministic replay, virtual positions, fees, drawdown tracking and a decision journal.

### Ideas for M3M3

#### Decision Journal
Every decision should preserve:

- timestamp
- token
- action
- available evidence
- active rules
- scores
- risk state
- model/version
- confidence
- decision reason / WHY
- subsequent outcome

#### Deterministic Replay Engine
Run different M3M3 versions against the exact same historical event stream.

```text
Same historical events
        ↓
   M3M3 V1 ──→ results
        ↓
   M3M3 V2 ──→ results
        ↓
   compare
```

Candidate comparison metrics:

- signal precision
- false positives
- false negatives
- PnL
- ROI
- drawdown
- latency
- missed opportunities
- alpha capture

#### Strategy / Agent Competition
Allow multiple strategies or specialized agents to compete against the same replay dataset without changing the underlying evidence.

### Architectural fit

```text
Historical Event Stream
        ↓
Deterministic Replay
        ↓
┌────────┬────────┬────────┐
│Strategy│Strategy│Strategy│
│   A    │   B    │   C    │
└────────┴────────┴────────┘
        ↓
Evaluation
        ↓
Decision Journal
```

---

## 3. Fly / Connectome / Swarm Pattern

### Source concept
Public experiments inspired by the mapped fruit-fly connectome and by biological-style reactive/swarm systems. The useful architectural concept is not the biological claim itself, but fast distributed pattern detection and reaction.

### Ideas for M3M3

#### Swarm Intelligence Engine
Treat high-quality wallets as independent sensors and detect convergence between them.

Potential inputs:

- wallet Smart Money score
- temporal convergence
- wallet graph relationships
- funding relationships
- position sizing similarity
- repeated co-activity
- token overlap
- historical cluster success
- capital migration
- post-entry behaviour

Example:

```text
Wallet A ─┐
Wallet B ─┼─→ Swarm Engine → convergence score → M3M3 signal
Wallet C ─┤
Wallet D ─┘
```

Possible output:

```text
SWARM SCORE: 93/100
SMART WALLETS: 7
CLUSTERS: 4
CONVERGENCE: 3.2 min
CAPITAL: $84,200
CONFIDENCE: 0.94
```

#### Reactive Risk Layer
Fast deterministic reactions to pattern deterioration:

- smart-money distribution
- liquidity collapse
- coordination breakdown
- volatility spike
- dev selling
- signal invalidation

The conceptual goal is:

```text
EVENT → FEATURES → PATTERN → REACTION
```

rather than requiring an LLM for every reaction.

### Architectural fit

```text
Wallet Graph
     +
Wallet Intelligence
     +
Coordination Engine
     +
CME
     ↓
SWARM INTELLIGENCE ENGINE
     ↓
Signal Engine
     ↓
Risk Engine
```

---

## 4. Dashboard / Command Center

A separate future component inspired by live agent-trading dashboards.

### Candidate panels

- system status / uptime / engine mode
- capital / PnL / trades / win rate
- equity curve
- PnL and drawdown
- alpha capture
- live Activity Log
- WHY / explainability for each decision
- agent status and counters
- Smart Money Leaderboard
- Wallet detail view
- CME activity
- risk alerts
- Decision Journal
- PAPER / LIVE mode indicator

### Visual direction

Dark, compact, technical command-center UI. The dashboard should expose actual system observability rather than become a decorative frontend.

### Priority

Future architecture item. Do not prioritize frontend implementation ahead of the canonical data, event, wallet, CME, signal, risk and replay foundations.

---

## 5. Cross-project conclusions

Several external projects converge on the same underlying pattern:

```text
RAW / LIVE EVENTS
       ↓
DETERMINISTIC FEATURES
       ↓
WALLET / TOKEN INTELLIGENCE
       ↓
RELATIONSHIPS / SWARM / CME
       ↓
SPECIALIZED SIGNAL AGENTS
       ↓
RISK GATE
       ↓
PAPER / EVENTUAL EXECUTION
       ↓
DECISION JOURNAL
       ↓
OUTCOME
       ↓
REPLAY / EVALUATION
       ↓
FEEDBACK
```

M3M3 should absorb the useful architecture rather than reproduce external projects or depend on their branding, agents or implementation choices.

## 6. Validation rule

Claims of extraordinary trading performance from external projects must be treated as unverified until independently reproduced with controlled data, realistic fees/slippage, temporal integrity and deterministic replay.

The research value of a project is therefore assessed primarily by its architecture, data model, observability and reproducibility, not by claimed PnL screenshots.


---

## 7. Open Source Trading Stack Autopsy V1

A deeper repository-level review was completed for:

- `virattt/ai-hedge-fund`
- `freqtrade/freqtrade`
- `ccxt/ccxt`
- `nautechsystems/nautilus_trader`
- `hummingbot/hummingbot` + `hummingbot/condor`
- `elizaOS/eliza`
- `AI4Finance-Foundation/FinRL` + `FinRL-Trading`
- `jesse-ai/jesse`

Full research note:

`docs/research/OPEN_SOURCE_TRADING_STACK_AUTOPSY_V1.md`

### Accepted architectural refinements

The following patterns are now retained as M3M3 design candidates:

- Risk is **shrink-only**: it may reject or reduce proposed exposure but never create or redistribute additional exposure.
- Risk clamps should produce explicit before/after audit events.
- Execution needs a first-class **UNCERTAIN_EFFECT** state when an external effect cannot be proven.
- Unknown execution effects must route to reconciliation, never blind retry.
- Persist canonical execution intent before the first money-moving transport call.
- Revalidate hard guards at the final execution boundary.
- Add startup and continuous chain/venue reconciliation before live exposure.
- Block new exposure when local portfolio state and external truth materially disagree.
- Keep risk-reducing actions available even while exposure-increasing actions are blocked.
- Accumulate newly approved exposure inside a decision/execution batch so later actions cannot validate against a stale risk snapshot.
- Future strategies/agents require explicit ownership IDs and isolated logical exposure/PnL accounting.
- Build a Temporal Integrity Audit for lookahead and feature warm-up/history sensitivity.
- Build a Research Validation Suite with null-baseline significance, Monte Carlo robustness, walk-forward/out-of-sample, latency/slippage stress and calibration.
- Introduce a canonical Target Exposure / Execution Intent contract between Decision, Risk and Execution.
- Treat API/WebSocket state streams differently from event streams; incremental deltas must not masquerade as full state.
- Keep wallet credentials/private keys structurally outside AI/model/tool context.
- Model realistic fees, slippage, partial fills and market impact before promoting simulated strategies.

### Deferred / rejected adoption

- Do not import any reviewed framework wholesale.
- Do not make CCXT part of the current Solana/Robinhood core; reserve it for optional future CEX adapters.
- Do not replace M3M3's deterministic core with Eliza or another generic agent runtime.
- Do not prioritize reinforcement learning before sufficient prospective data, deterministic baselines and robust replay exist.
- Do not interrupt the active Prospective Wallet Intelligence campaign to implement future execution architecture.

### Priority

```text
NOW
Prospective data collection
+ offline temporal/validation research

NEXT
Wallet Performance Profile
+ Research Validation Suite

BEFORE PAPER
TargetExposureIntent
+ shrink-only Risk
+ realistic PositionExecutor / fill simulation
+ intent journal

BEFORE LIVE
UNCERTAIN_EFFECT
+ reconciliation manager
+ book drift guard
+ idempotent reconciliation
+ emergency/risk-reducing paths
```
