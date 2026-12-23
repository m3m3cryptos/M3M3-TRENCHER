# M3M3 Trencher Dashboard / Command Center

## Status

**Implemented** as a dependency-free local server (`src/m3m3/dashboard/`) with a static Command Center: overview, decision orbit, Logs, Settings and Boards. Implementation principles 9–12 below describe its current boundaries. Feature work is frozen until a 24h campaign closes cleanly; only bugfixes land (see [`docs/VISION_AND_ROADMAP.md`](../VISION_AND_ROADMAP.md)).

## Purpose

Provide a real-time command center for M3M3 Trencher rather than a simple collection of charts.

The dashboard must make the system observable:

- what the system is doing
- what data it is receiving
- which agents are active
- which wallets are driving signals
- why a signal or decision was generated
- how much opportunity was captured or missed
- what happened after a decision

## Visual direction

Reference style: dark, compact, technical and professional, inspired by modern AI/crypto trading control panels.

The reference concept uses:

- system/status header
- high-level performance cards
- live equity/PnL chart
- activity feed
- agent status cards
- live operating state

M3M3 should use the same information-density philosophy without copying another project's branding or implementation.

## Main layout

```text
┌───────────────────────────────────────────────────────────────────┐
│ M3M3 TRENCHER       DAY 12   UPTIME 08:42   ENGINE ● LIVE        │
│ SOLANA   DATA: ONCHAIN/GMGN   MODE: PAPER                       │
├────────────────┬────────────────┬────────────────┬───────────────┤
│ CAPITAL        │ P&L            │ SIGNALS        │ WIN RATE      │
│ $1,000         │ +$XXX          │ 82             │ 72.4%         │
├────────────────────────────────────────────────┬──────────────────┤
│                                                │ ACTIVITY LOG     │
│              EQUITY / P&L                      │                  │
│                                                │ BUY ...          │
│              ────────────────                  │ SIGNAL ...       │
│                                                │ SKIP ...         │
│                                                │                  │
├──────────────┬──────────────┬──────────────┬──┴──────────────────┤
│ 01 SCAN      │ 02 WALLET    │ 03 CME       │ SMART MONEY         │
│ ● ACTIVE     │ ● ACTIVE     │ ● ACTIVE     │ LEADERBOARD         │
├──────────────┼──────────────┼──────────────┼─────────────────────┤
│ 04 RISK      │ 05 SIGNAL    │ 06 DECIDE    │ DECISION JOURNAL    │
│ ● ACTIVE     │ ● ACTIVE     │ ● ACTIVE     │ latest decisions    │
└──────────────┴──────────────┴──────────────┴─────────────────────┘
```

## Core panels

### 1. System Status

Show:

- engine state
- uptime
- chain
- data sources
- current mode: PAPER / LIVE
- ingestion health
- event lag
- last processed block/event

Production execution remains disabled until the project explicitly reaches that stage.

### 2. Performance Cards

Initial cards:

- capital
- P&L
- trades/signals
- win rate

Potential additional cards:

- alpha capture
- max drawdown
- current exposure
- missed opportunities
- signal latency

### 3. Performance Graph

Switchable views:

- equity
- P&L
- signals
- drawdown
- alpha capture
- exposure

Overlay event markers for important BUY/SELL/SIGNAL decisions.

### 4. Activity Log

Every important event should be readable without opening raw logs.

Example:

```text
17:21:48  BUY
7xK3...Ab91
$4.1K
SMART MONEY ×3
CME +82
RISK LOW

17:21:51  SIGNAL
9xQ2...91c2
WALLET ALPHA
Score 94.7
Confidence 0.91

17:22:03  SKIP
4Fp8...A721
DEV RISK HIGH
Bundler 38%
```

Every decision should expose a concise **WHY** explanation and provide access to the underlying evidence.

### 5. Agent Monitor

The first conceptual agent set is:

```text
01 SCAN
02 WALLET
03 CME
04 RISK
05 SIGNAL
06 DECIDE
```

Agents are logical system components and do not imply six LLMs. Deterministic components remain preferred for latency-critical detection and calculations.

Each agent should expose:

- state
- last activity
- event count
- errors
- latency
- current workload

### 6. Smart Money Leaderboard

Rank wallets using the Wallet Intelligence layer.

Example:

```text
#1  7xK3...Ab91   S   94.7
#2  9Qf2...71c2   S   92.1
#3  3Lm8...8A12   A   89.4
#4  8Px1...F991   A   87.8
#5  2Kd7...91A2   A   86.3
```

Wallet detail should expose:

- score
- confidence
- win rate
- average/median ROI
- trade count
- holding time
- rug exposure
- sniper/bundler indicators
- related wallets
- recent actions

### 7. Decision Journal

The dashboard must connect directly to the Decision Journal.

Each decision should be reconstructable:

```text
DECISION
  ↓
AVAILABLE EVIDENCE
  ↓
FEATURES
  ↓
RULES / MODEL
  ↓
SIGNAL
  ↓
RISK GATE
  ↓
ACTION
  ↓
OUTCOME
```

This supports historical auditability and model/rule evaluation.

## Signal latency and missed opportunity monitoring

The dashboard should measure the time between:

```text
wallet transaction
        ↓
blockchain detection
        ↓
ingestion
        ↓
normalization
        ↓
wallet scoring
        ↓
signal generation
        ↓
decision
```

Store/display:

- detection latency
- ranking latency
- decision latency
- total signal latency

For missed opportunities, compare:

- wallet entry price
- M3M3 detection price
- M3M3 signal price
- price after 30s / 1m / 5m / 15m / 1h

This allows M3M3 to measure **alpha capture** instead of only raw P&L.

## Architecture integration

```text
DATA / MARKET
      │
      ├───────────────┐
      ▼               ▼
TOKEN INTEL      WALLET INTEL
      │               │
      │          WALLET GRAPH
      │               │
      │          DEV REPUTATION
      │               │
      └───────┬───────┘
              ▼
             CME
              │
              ▼
       SIGNAL ENGINE
              │
              ▼
         RISK ENGINE
              │
        ┌─────┴─────┐
        ▼           ▼
      PAPER       LIVE*
        │
        ▼
     OUTCOMES
        │
        ▼
  DECISION JOURNAL
        │
        ▼
     DASHBOARD

* LIVE execution remains gated and out of scope until validated.
```

## Implementation principles

1. Dashboard consumes canonical APIs/contracts. It must not become a second business-logic layer.
2. No trading logic should live in frontend code.
3. Real-time views should be backed by event streams or polling against canonical state.
4. Historical views must preserve temporal integrity.
5. Every displayed decision should be traceable to evidence and a timestamp.
6. Wallet addresses follow the M3M3 display convention: abbreviated `first4...last4`, preserving `0x` for EVM addresses.
7. PAPER and LIVE states must be visually and operationally unambiguous.
8. Errors, stale data and disconnected providers must be visible rather than silently hidden.
9. Run data is served read-only. The Logs page tails append-only log files of the selected run through `GET /api/v1/logs` (per service, byte cursors, secret redaction); it never opens SQLite.
9a. Run discovery (`GET /api/v1/runs`, startup, default-run selection) opens no SQLite: it reads small JSON metadata and file stat (mtime of each run database and non-empty `-wal`; future-dated or unreadable values count as activity now). Per-run `decision_count` comes from `finalization.json`; `pending_count`, `failed_count`, `provider_summary` and `frontier` are listed as null placeholders (`metrics_state: "LAZY"`) and are computed from SQLite only when a run is opened (`/status`, `/providers`). Those heavy metrics are memoised in RAM only for terminal runs (immutable read, no live process, no database written within the 300 s live window, every read successful), keyed by database size and mtime; live or unsure runs are never cached and nothing is written to disk. A run with terminal metadata but recent database activity is classified `UNKNOWN` (`RECENT_DB_ACTIVITY_WITH_TERMINAL_METADATA`), policy `m3m3-dashboard-run-classification-policy/v2`.
10. The Settings page is the only write path (`GET`/`POST /api/v1/settings`). It stores campaign defaults in `config/local/settings.json` and provider secrets in the repository `.env`, both git-ignored. Writes require a loopback bind and a per-process token, are audited in `config/local/settings-audit.jsonl`, and only seed the next `start`; explicit CLI flags still win. Secrets are write-only. Execution, signing and live funds are locked and are not settings.
12. Boards (`GET`/`POST /api/v1/boards`, stored in `config/local/dashboards.json`) are named widget layouts. Widget types (KPI, sparkline, log tail, providers, pinned token, decision distribution, activity, token list) each read an existing endpoint and are validated server-side with their settings; writes use the Settings token. The Overview layout itself can be rearranged per browser.
11. Motion is presentation only and follows the OS reduced-motion preference unless the user overrides it in Settings; decorative motion runs only for LIVE runs.

## Future milestones

### Dashboard v0

Read-only operational monitor:

- system health
- ingestion status
- recent events
- agent states

### Dashboard v1

Research/trading monitor:

- performance
- signals
- risk
- Smart Money leaderboard
- Decision Journal

### Dashboard v2

Full intelligence center:

- wallet graph exploration
- CME visualization
- token drill-down
- missed-opportunity analysis
- replay comparison
- strategy/agent comparison

### Dashboard v3

Optional live command center, only after execution is separately validated and gated.


---

## Web/API implementation decision

The dashboard target stack is now:

~~~text
M3M3 canonical core
        │
        ▼
      FastAPI
   REST + WebSocket
        │
        ▼
React + Vite + TypeScript
        │
        ▼
     Browser
~~~

The final dashboard should not use Streamlit as its primary UI architecture.

The dashboard remains a client of canonical APIs and must not access PostgreSQL directly.

## Android companion application

M3M3 will also have a native Android companion application based on React Native + Expo + TypeScript.

Both clients share the same API:

~~~text
              FastAPI
             /       \
            /         \
           ▼           ▼
Dashboard Web      Android App
~~~

The Android V0.1 target is read-only monitoring with:

- Home / system health
- Live Activity
- Tokens
- Wallets
- Alerts
- module status
- connection/account settings
- app updates

Client connection settings are intentionally deployment-independent:

~~~text
Servidor
Usuario
Password
~~~

The configured server may point to a VPN/private address today and to Cloudflare or another gateway later without requiring an APK rebuild.

Authentication should exchange credentials for access/refresh tokens. Passwords must not be persisted in plaintext; device session material should use Android secure storage/Keystore.

## Android update architecture

The app must be able to check the configured M3M3 server for a newer release, download an APK, verify SHA-256, and hand installation to Android.

The update contract should include:

- version
- version_code
- minimum_version
- mandatory
- apk_url
- sha256
- release_notes
- API compatibility

All production APKs must remain signed by the same release key.

Android system confirmation for installation remains mandatory.

## Updated delivery order

The dashboard no longer waits for every advanced intelligence subsystem to be complete.

Target order:

~~~text
Prospective Wallet Intelligence
        ↓
Wallet Performance Profile V1
        ↓
M3M3 API V1
        ↓
Dashboard Web V0.1 + Android V0.1
        ↓
CME / Holder / Dev / Graph panels added progressively
~~~

Full deployment and security details live in:

docs/architecture/DEPLOYMENT_WEB_MOBILE.md
