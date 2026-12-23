# M3M3 Product Vision

Status: **official product canon**

Scope: product architecture, client responsibilities, interaction principles,
and safety boundaries.

## 1. Product statement

M3M3 is a causal market-intelligence system with a local operational Command
Center and a remote Android cockpit. Its value is not visual spectacle alone;
it is the ability to explain what was observed, what evidence was available at
the time, why a decision was reached, which risk policy applied, and what later
happened without rewriting history.

The product principle is:

> **FUTURISTIC APPEARANCE. REAL CAUSAL MEANING.**

Every number, badge, connection, animation, status, alert, and graph must map to
real persisted evidence or an explicitly labelled unavailable/unknown state.
The interface must never invent activity, confidence, lineage, outcomes, or
provider health to make the system look alive.

## 2. Canonical product architecture

```text
M3M3 Core
  ingestion · evidence · fusion · decision · risk · durable ledger
        │
        ▼
M3M3 Service / API
  canonical read contracts · identity · authorization · event delivery
        │
        ├──────────────────────┐
        ▼                      ▼
Local Web Command Center   Android Remote Cockpit
```

**WEB AND ANDROID SHARE THE BRAIN, NOT THE INTERFACE.**

Both clients consume the same canonical service contracts. They have distinct
information architecture, density, navigation, interaction patterns, and
offline/error behavior appropriate to their form factors. Neither client owns
decision, scoring, risk, readiness, calibration, provider, or execution logic.

## 3. Product surfaces

### Local Web Command Center

The web experience is the high-density operational and forensic workstation.
It is local by default, normally bound to `127.0.0.1`, and may be made available
on a trusted private LAN when explicitly configured. The full Command Center is
never exposed through a public Cloudflare route.

It provides:

- current and historical run selection;
- system pulse and provider health;
- candidate and watchlist exploration;
- evidence, fusion, decision, risk, ledger, replay, and outcome inspection;
- Token Lab for explicit read-only token analysis;
- durable activity and causal timelines;
- settings and capability visibility;
- dense desktop analytics and operational diagnostics.

### Android Remote Cockpit

Android is a focused remote companion, not a portable clone of the desktop.
The backend at home remains the brain. Scanner code, datasets, provider
credentials, signing material, and canonical databases never move to the phone.

Android focuses on:

- health and run status at a glance;
- alerts and durable activity;
- token/candidate summaries and causal detail;
- watchlist access;
- Share-to-M3M3 analysis requests;
- connection/session management;
- safe degraded and offline behavior.

## 4. Core experience principles

### Causality before decoration

- Display observation time, freshness, provenance, availability, and quality.
- Distinguish `AVAILABLE`, `PARTIAL`, `MISSING`, `DEGRADED`, and `PENDING`.
- Never render `MISSING` as a numerical zero.
- Never imply a provider result existed before its source cutoff.
- Never silently replace one provider's evidence with another's.
- Preserve disagreements as evidence with explicit reason codes.

### Operational truth

- `LIVE`, `CLOSED`, `HISTORICAL`, and `UNKNOWN` describe run evidence, not age
  alone.
- A stopped collector in a closed run is `STOPPED · RUN CLOSED`, not a system
  failure.
- Stale, disconnected, rate-limited, and degraded states stay visible.
- Readiness, replay, and ledger status are scoped to the selected run.

### One brain

- Clients call versioned service contracts.
- Browsers and phones do not query SQLite or PostgreSQL directly.
- Frontend JavaScript contains presentation logic, never a parallel decision
  engine.
- A manual Token Lab request uses the same read-only evidence and
  materialization pipeline as automated discovery.
- A visual contribution or WHY explanation comes from canonical persisted
  evidence, not a frontend reconstruction.

### Safety by capability

Current product surfaces are read-only. Capabilities must be advertised by the
service and enforced server-side. A hidden or disabled button is not a security
boundary.

Execution, signing, transaction submission, automated trading, and fund
deployment are not enabled by this canon. Settings may show such capabilities
as `READ_ONLY`, `DISABLED`, or `FUTURE`; they may not activate them.

## 5. Primary workflows

### Observe a live or historical run

1. The client reads the run index.
2. The default selection prefers a demonstrably live run, then the newest
   closed run, then the newest valid historical run.
3. Every view carries the selected run identity.
4. Health, evidence, decisions, readiness, outcomes, and replay stay isolated to
   that run.
5. Live views update conservatively; closed views do not poll aggressively.

### Understand a decision

```text
Discovery
  → observations available at T
  → component evidence and provenance
  → component materialization
  → fusion contributions
  → analytical decision
  → risk decision
  → durable ledger receipt
  → later outcomes
```

The experience must make missing evidence and late evidence visible. Later
evidence may inform a later evaluation but never rewrites an earlier decision.

### Analyze a token in Token Lab

The user pastes a contract address or searches for a token. M3M3 detects the
chain or asks for disambiguation, resolves canonical identity, and invokes the
real read-only pipeline. Results may include market, liquidity, activity,
holders, wallets, developer, security, GMGN enrichment, lineage, migration/CME,
fusion, decision, and risk—only when evidence exists.

Token Lab is an explicit analysis request, not an alternative scoring system.

### Maintain a manual watchlist

Manual watchlist membership is user intent and remains distinct from automated
scanner candidacy or decisions. A future watchlist contract may include:

- canonical token identity;
- user label and notes;
- created/updated timestamps;
- alert preferences;
- tags and priority;
- source of addition (web, Android, share intent, API);
- archived state.

Watchlist membership must never boost a model score or force an action.

### Follow a token timeline

A token timeline contains only durable events: discovery, observations,
evidence acquisition, materialization, evaluation, risk, ledger, provider
degradation, alerts, and outcome observations. Narrative summaries may condense
these events, but an LLM may not create events or causal links that are absent
from the ledger.

## 6. Alerts and notifications

Alerts are future service-owned policies delivered to subscribed clients. The
canon anticipates in-app, Android push, and optional external channels. Each
alert needs a durable identity, run/token scope, source event, severity,
creation time, delivery status, and acknowledgement state.

Potential alert sources include decision or risk changes, liquidity drops or
spikes, developer sells, holder-concentration changes, smart-money or whale
activity, CME migration, new security risk, score/confidence movement, provider
degradation, campaign failure, and outcome maturity. Potential channels include
Android push, Telegram, and email; none is implied to exist until advertised by
capabilities.

Notification delivery failure must not mutate the source decision. Channel
credentials remain server-side.

## 7. Themes, motion, and accessibility

M3M3 supports `Dark`, `Light`, and `System` themes. Light is a purpose-designed
palette with its own contrast, elevation, chart, and status treatment—not an
inversion filter.

Motion is semantic:

- micro feedback: 150–300 ms;
- normal panel/state transitions: 500–1000 ms;
- ambient system activity: 5–20 s.

Reduced-motion preferences remove ambient motion and simplify transitions.
Random flicker, casino-like celebration, fake pulses, and motion unrelated to
state are prohibited.

The product targets keyboard navigation, clear focus, readable contrast,
non-color status cues, screen-reader labels, scalable type, and safe responsive
layouts.

## 8. Product boundaries

This canon does not:

- change thresholds, scores, decisions, risk, readiness, or calibration;
- authorize paper or live trading;
- implement a second data pipeline in a client;
- expose the full Command Center publicly;
- store provider secrets on Android;
- make GMGN or any enrichment provider mandatory;
- promise that every conceptual panel already has backing data;
- turn concept-art values into fixtures or production facts.

## 9. Delivery sequence

1. Stabilize canonical read contracts and capability discovery.
2. Keep the local Command Center truthful. Run data stays read-only; the only
   writes are local operator settings, which seed the next campaign, and board
   layouts (loopback bind, per-process token). Neither touches campaign data
   or execution.
3. Add Token Lab and watchlist through service-owned contracts.
4. Add event delivery with polling as a valid interim transport and WebSocket as
   the future live transport.
5. Build Android as a separate remote cockpit using the same API.
6. Add secure pairing and remote gateways only after identity, authorization,
   revocation, audit, and rate limiting are complete.
7. Treat all mutation and execution capabilities as separate, explicitly gated
   future projects.

## 10. Definition of product integrity

M3M3 has product integrity when a user can answer all of the following without
guesswork:

- Which run and environment am I viewing?
- Is this state live, closed, historical, stale, or unknown?
- Which evidence existed at evaluation time?
- Which providers supplied it, and how healthy were they?
- What was missing or degraded?
- Why did fusion, decision, and risk produce their outputs?
- Can replay reconstruct the same result?
- Which functions are available, read-only, disabled, or future?

Visual polish serves these answers. It never substitutes for them.
