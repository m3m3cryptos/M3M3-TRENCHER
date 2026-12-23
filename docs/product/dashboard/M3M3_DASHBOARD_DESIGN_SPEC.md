# M3M3 Dashboard Design Specification

Status: **official dashboard design canon**

Surface: local read-only M3M3 Command Center

Principle: **FUTURISTIC APPEARANCE. REAL CAUSAL MEANING.**

## 1. Scope and safety

This specification defines information architecture, visual language, component
semantics, responsive behavior, and data ownership. It does not authorize a
framework rewrite, runtime control, threshold editing, calibration, paper/live
trading, signing, submission, or execution.

The Command Center is local-first, normally served on `127.0.0.1`, optionally on
a trusted private LAN, and never exposed in full through Cloudflare. It remains
strictly read-only in the current phase.

## 2. Official visual references

The reference images are functional concept art. They establish product
direction and hierarchy, not literal data, exact pixels, or proof that a shown
capability exists.

### 2.1 Command Center — dark

Command Center dark reference

**Purpose:** primary dark-theme direction for a high-density operational view.

**Defines:**

- a compact command bar and explicit environment/run context;
- three-column operational focus around feed, WHY engine, and activity;
- layered analytical regions below the primary workspace;
- luminous but controlled cyan/green/amber/magenta status language;
- dense monospace-influenced telemetry and clear panel boundaries;
- a central intelligence graph as a causal navigation/inspection device;
- visible provider, readiness, ledger/replay, and system states.

**Does not define:**

- the fictitious token names, prices, rates, timestamps, scores, or decisions;
- a requirement to render every panel simultaneously at every viewport;
- permission for live execution or trading controls;
- a requirement for WebGL, particle effects, or decorative fake connections;
- canonical component names where current backend contracts differ.

### 2.2 Command Center — light

Command Center light reference

**Purpose:** first-class light-theme direction with preserved information
density and causal hierarchy.

**Defines:**

- a designed light palette rather than a CSS inversion;
- legible cards, borders, charts, badges, and hierarchy on pale surfaces;
- equivalent semantic status colors across themes;
- the same operational zones with reduced glow and stronger typographic
  contrast;
- a desktop layout that remains technical without becoming visually heavy.

**Does not define:**

- literal chart series or provider percentages;
- identical shadows/glows to the dark theme;
- reduced accessibility contrast for aesthetic softness;
- any different business behavior from the dark theme.

### 2.3 Settings — dark

Settings dark reference

**Purpose:** information architecture for settings as a first-class product
area rather than an incidental modal.

**Defines:**

- persistent settings navigation;
- sections for appearance, providers, secrets, AI models, features,
  notifications, system, security, advanced, and mobile/remote access;
- clear capability/safety states and configuration health;
- masked secret status rather than exposed values;
- contextual explanations, validation feedback, and recent changes/audit.

**Does not define:**

- editable secrets in the current read-only dashboard;
- literal providers, budgets, model assignments, versions, or health values;
- authority to enable execution or fund deployment;
- a contract that every conceptual setting is currently implemented.

## 3. Desktop information architecture

Target product navigation:

```text
Command Center · Live Trenches · Token Lab · Intelligence
· CME / Capital Flow · Decisions · Risk · Outcomes / Calibration
· Analytics · Providers · System · Logs · Settings
```

Navigation destinations are shown only when supported by server capabilities.
Unavailable future areas may be documented or labelled `FUTURE`, but must not
appear operational.

The current implementation may retain `Overview`, `Runs`, and `Candidates` as
routes while evolving toward this target. The canon does not require an
immediate navigation rewrite.

### 3.1 Top command bar

Always establishes context:

- product/instance identity;
- primary navigation;
- selected run and its `LIVE`, `CLOSED`, `HISTORICAL`, or `UNKNOWN` badge;
- environment/mode (`READ_ONLY`, and other modes only when truthful);
- theme control (`Dark`, `Light`, `System`);
- UTC clock and optional user-local time;
- connection and system health;
- global search/command palette when implemented.

Switching run cancels prior run requests, clears derived state, and reloads all
run-scoped panels coherently.

### 3.2 System pulse

The pulse strip answers in one scan:

- lifecycle state and last activity;
- candidate/evaluation throughput;
- pending and failed counts;
- ledger and replay status;
- current readiness verdict and blocker count;
- selected-run provider summary.

Each metric has a timestamp/window. No animated line is shown without actual
time-series values.

### 3.3 Live trench feed

The left workspace presents canonical candidates and a separate manual
watchlist. It supports bounded filters for chain, status/decision, freshness,
and search.

A row may display only backed fields:

- canonical token identity and abbreviated address;
- chain/network;
- market/liquidity observations and freshness;
- current analytical/risk status;
- evidence completeness cue;
- last durable activity time.

Rows never imply a recommendation or execution action. Manual watchlist state is
not an automated candidacy/score.

### 3.4 Decision Core / WHY Engine

The central workspace explains one selected candidate/evaluation. Tabs may
include `Overview`, `Evidence`, `Signals`, `Graph`, and `Trace`.

The header shows:

- canonical token and evaluation identity;
- evaluated time and age;
- analytical decision, confidence, and aggregate score when available;
- risk result and reason summary;
- policy versions/digests;
- GMGN-enriched or other provenance badges only when the selected evidence
  actually contains them.

#### Central intelligence graph

The graph is not decoration. Nodes represent real components or identities, and
edges represent persisted relationships/contributions:

- market and liquidity observations;
- activity evidence;
- holders and wallet evidence;
- developer, security, lineage, and migration evidence;
- fusion contributions;
- analytical decision and risk decision.

Node state maps to the component contract (`AVAILABLE`, `PARTIAL`, `MISSING`,
`DEGRADED`, `PENDING`). Edge visibility requires a real relationship or
contribution. No random particle may imply data flow.

Selecting a node reveals provenance, observed time, source cutoff, freshness,
coverage, quality/confidence, normalized values, reason codes, and digest when
available.

#### System mode and token mode

- **System mode:** graph summarizes current pipeline topology and aggregate
  health for the selected run.
- **Token mode:** graph is scoped to one token/evaluation and shows only its
  actual evidence/contribution path.

The active mode is explicit. Aggregate health must never masquerade as token
evidence.

### 3.5 Durable activity stream

The right workspace is a cursor-based stream of persisted events, filterable by
discovery, evidence, provider, decision, risk, outcome, system, and error.

Each item contains:

- durable event identity;
- event/source time and ingestion time where available;
- run and token/evaluation scope;
- event type, severity, and concise summary;
- provenance and links to causal detail.

Provider degradation is not presented as a token failure. A closed run's
stopped services use `STOPPED · RUN CLOSED` semantics.

### 3.6 Analytics region

Desktop analytical panels may include:

- candidate/evaluation throughput;
- analytical and risk decision distributions;
- price/liquidity observations;
- component availability/coverage over time;
- provider health and latency;
- source quality/freshness;
- system resource observations;
- readiness corpus and blocker summaries.

Every chart states run, time range, units, population, and empty/degraded state.
Avoid dual-axis ambiguity and synthetic interpolation presented as observed
data.

### 3.7 Engine topology

Topology shows conceptual service flow and operational state:

```text
Sources → Ingest → Evidence/Enrich → Materialize → Fusion → Decision → Risk → Ledger/Outcomes
```

It is a diagnostic map, not an execution controller. Clicking a stage filters
health/events; it cannot start or stop a process.

### 3.8 System and provider health

Health is scoped to the selected run when persisted per-run evidence exists.
For each provider show supported metrics only:

- `ENABLED`, `DISABLED`, `AVAILABLE`, `DEGRADED`, or `NOT_AVAILABLE`;
- requests, successes, failures, timeouts, and rate limits;
- latency p50/p95;
- cache hits, cooldown/suppression, and budget state;
- last success and freshness;
- evidence/coverage contribution.

Optional GMGN enrichment remains separate from local, RPC, and Gecko health. A
pre-GMGN run correctly shows `DISABLED` or `NOT_AVAILABLE`.

## 4. Run navigation and historical semantics

The run selector orders runs deterministically, newest first within a class.
Default selection policy:

1. newest demonstrably `LIVE` run;
2. newest valid `CLOSED` run;
3. newest valid `HISTORICAL` run;
4. explicit empty/unknown state.

`LIVE` requires lifecycle/activity evidence; recency alone is insufficient.
Historical selection freezes or greatly reduces refresh and displays the run
end time, replay status, and source freshness context.

All panels, drill-downs, routes, exports, and cache keys inherit the selected
run. Cross-run joins are prohibited unless a dedicated comparison view labels
both corpora explicitly.

## 5. Token Lab

Token Lab is an official product requirement. It lets a user paste a contract
address or search by supported identity.

### Flow

1. Normalize input without trusting symbol/name alone.
2. Detect chain/network or request disambiguation.
3. Resolve canonical token identity.
4. Invoke the backend's bounded read-only pipeline.
5. Display progressive component states without blocking indefinitely.
6. Show an immutable analysis/evaluation identity and timestamps.

### Result surface

When real evidence exists, show:

- market and liquidity;
- activity;
- holders;
- wallet/cohort evidence;
- creator/developer evidence;
- security checks;
- GMGN optional enrichment;
- lineage and CME/migration;
- fusion contributions;
- analytical decision;
- risk result;
- provenance, temporal safety, freshness, and reason codes.

The frontend must never implement parallel component or scoring logic. Missing
and unsafe evidence stays explicit. Token Lab does not force `ENTER`, orders, or
any execution behavior.

## 6. Watchlist

The watchlist is manual user organization and future alert intent. It is
separate from automated candidates and decisions.

Future UI fields may include label, tags, notes, priority, alert preferences,
created/updated time, source client, and archive state. The view may additionally
show backend-derived current score, confidence, analytical decision, risk,
market cap, liquidity, holders/top-10 concentration, developer status, security
status, and last update. Those are live evidence fields, not user-authored
watchlist metadata. A token can be watched while its evidence is missing or its
decision is reject/defer. Watchlist state must not change scoring, risk, or
discovery ranking.

## 7. Token timeline and causal trace

Timeline entries are real durable events only. Supported categories include:

- discovery and canonical identity resolution;
- market observations;
- acquisition attempts and provider state;
- evidence snapshots and transitions;
- materialization/fusion/evaluation;
- analytical and risk decisions;
- ledger/replay verification;
- alerts and acknowledgements when implemented;
- outcome observations at their actual horizons.

The timeline distinguishes observed/event time from ingestion/materialization
time. Late evidence appears later; it does not move backward to rewrite a prior
decision. LLM summaries may explain linked events but may not invent events or
causal parents.

## 8. Settings information architecture

Settings is a full destination with these sections:

1. **Appearance** — theme, density, type scale, motion, reduced motion, chart
   density, time display.
2. **Providers** — health, endpoint family, timeout/budget/cooldown summaries;
   configuration changes remain unavailable unless separately authorized.
3. **Secrets & Credentials** — status only (`CONFIGURED`, `MISSING`, `INVALID`,
   `UNKNOWN`) in the read-only phase; never reveal or return values.
4. **AI Models** — role assignments and health for configured analysis helpers;
   no model may bypass deterministic decision/risk policy.
5. **Features & Components** — capability/status inventory; future toggles need
   service-owned authorization and audit.
6. **Notifications** — future channels, event classes, quiet hours, delivery
   health, and test receipts.
7. **System** — instance identity, version, storage/read-only diagnostics,
   resource health, and time synchronization.
8. **Security** — sessions, audit status, TLS/fingerprint, and future revocation.
9. **Mobile & Remote** — connection methods, pairing status, instance identity,
   revocable mobile sessions; no provider credentials.
10. **Advanced** — diagnostics and experimental capabilities with explicit
    warnings; no execution shortcuts.

### Provider settings target

Future provider rows may cover GMGN, Gecko, Solana RPC, Robinhood RPC, and other
supported sources. Show enabled/disabled capability, health, latency, timeout,
cooldown, rate budget, freshness, and status. A future `Test connection` action
must execute server-side with authorization, budget, audit, and redacted output;
it never sends credentials to the browser.

### Secret lifecycle target

Credential UI may eventually offer `TEST`, `REPLACE`, and `ROTATE`, but only
through a dedicated backend secret store and separately authorized APIs. The
client displays `CONFIGURED`, `MISSING`, `INVALID`, or `UNKNOWN`, never the
secret value.

### AI model roles target

Future backend configuration may assign separate Fast Decision, Deep Analysis,
Audit, Summarization, Classification, and Fallback roles to approved local or
remote backends. The UI selects a server-owned configuration; models do not
bypass deterministic decision or risk policy.

### Feature/component target

Future capability inventory includes Wallet Intelligence, Developer
Intelligence, CME, Security, optional GMGN enrichment, Lineage, Outcome
Observer, Shadow mode, and calibration capture. A visible capability is not
automatically a safe toggle. Dangerous or causally significant changes require
server authorization, validation, and audit in a separate phase.

### Appearance controls

- theme: `Dark`, `Light`, `System`;
- density: `Compact`, `Comfortable`, `Spacious`;
- typography scale;
- animation intensity constrained to semantic motion;
- reduced motion;
- UTC/local timestamp preference;
- accessible contrast/high-contrast option when implemented.

Preferences affect presentation only and cannot change canonical outputs.

### Execution safety representation

Potentially dangerous capabilities show their truthful state:

- `READ_ONLY` — observable, no mutation;
- `DISABLED` — capability exists but is server-disabled;
- `UNAVAILABLE` — not implemented/present;
- `FUTURE` — design intent only.

No client-side toggle can elevate a server capability.

## 9. Theme system

Semantic tokens—not hard-coded panel colors—drive both themes:

```text
surface/canvas, surface/panel, surface/elevated
text/primary, text/secondary, text/muted
border/default, border/emphasis, focus/ring
state/healthy, state/info, state/warning, state/danger, state/unknown
component/available, component/partial, component/missing,
component/degraded, component/pending
```

Dark uses deep navy/black surfaces with controlled luminous accents. Light uses
cool neutral surfaces, crisp borders, limited shadow, and adjusted chart/status
colors. Both meet contrast targets and communicate states with icons/text in
addition to color.

## 10. Motion language

| Class | Duration | Use |
|---|---:|---|
| Micro | 150–300 ms | focus, hover, button, small state acknowledgement |
| Normal | 500–1000 ms | panel transition, graph layout, meaningful state change |
| Ambient | 5–20 s | restrained system pulse backed by current activity |

Rules:

- animation direction follows data/state transitions;
- graphs preserve spatial continuity between real snapshots;
- new stream events enter once and settle;
- reduced motion removes ambient movement and replaces large transitions with
  short fades or immediate updates;
- no random flicker, fake data flow, roulette motion, confetti, or profit-like
  celebration;
- motion stops when the tab is hidden where practical.

## 11. Refresh and partial updates

Polling is acceptable for the current architecture. A live run uses a
conservative 5–15 second interval, coalesced across panels where practical.
Closed/historical runs use manual or infrequent refresh.

Future WebSocket updates carry event IDs/cursors and patch only affected client
state. A missed cursor triggers canonical refetch. The UI never treats a
transient stream as more authoritative than durable storage.

## 12. Responsive behavior

### Wide desktop (≥1440 px)

- three-column primary workspace;
- analytics grid below;
- persistent top navigation and run context;
- optional persistent side filters.

### Desktop/tablet landscape (1024–1439 px)

- feed and activity become collapsible drawers;
- WHY Engine remains primary;
- analytics reflow to two columns;
- command bar groups secondary controls.

### Narrow web (<1024 px)

- single primary panel with explicit tabs;
- no attempt to mimic the Android app;
- tables become cards or horizontally scroll with preserved labels;
- central graph degrades to an accessible component list/trace.

Android has a separate specification and navigation model. Responsive web is
not the Android product.

## 13. Accessibility

- keyboard-reachable navigation, filters, tabs, rows, and graph alternatives;
- visible focus and logical focus order;
- semantic headings, regions, tables, lists, and live-region restraint;
- state labels/icons in addition to color;
- tooltips mirrored by accessible descriptions;
- chart summaries and tabular alternatives;
- sufficient contrast in both themes;
- zoom/type scaling without clipped critical state;
- reduced-motion support;
- no essential information available only on hover.

## 14. Loading, empty, degraded, and error states

- Skeletons represent shape only and do not contain fake values.
- Empty states explain whether there are no records, no matching filters, or no
  backing capability.
- `MISSING` is evidence status, not request failure.
- `DEGRADED` names provider/component cause and stale fallback when applicable.
- Errors retain the selected run/token context and a safe retry path.
- Partial responses keep healthy panels usable.
- Historical unavailable metrics display `NOT_AVAILABLE_FOR_THIS_RUN` rather
  than borrowing newer data.

## 15. Frontend ownership boundaries

Frontend may:

- format units, addresses, dates, and durations;
- apply deterministic presentation filters/sorts;
- compose accessible views from canonical responses;
- maintain selected run/token/tab/theme and transport state;
- visualize persisted graph nodes/edges and contributions.

Frontend may not:

- query databases directly;
- calculate component scores, confidence, readiness, or risk;
- infer lineage/migration edges;
- merge provider facts without a backend contract;
- store or reveal provider/signing secrets;
- rewrite decision history;
- start/stop runtime or expose execution;
- fill absent values with plausible demo data in real mode.

## 16. Acceptance checklist

- Selected instance, environment, run, and read-only capability are always
  clear.
- Every panel is scoped to the selected run.
- Concept-art data is absent from real mode.
- Component and provider state uses canonical semantics.
- Central graph edges have real provenance.
- Token Lab reuses the backend pipeline.
- Watchlist remains independent from automated decisions.
- Historical stopped semantics are non-alarming and truthful.
- Dark, light, and system themes are complete and accessible.
- Motion is semantic and reduced-motion compatible.
- Settings reveal status without revealing secrets.
- No client business logic, database access, or execution control exists.
