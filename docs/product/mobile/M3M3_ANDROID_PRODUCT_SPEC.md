# M3M3 Android Product Specification

Status: **official mobile product canon**

Role: remote read-only cockpit for a user-controlled M3M3 backend.

## 1. Product role

Android is not a compressed Command Center and not a standalone trading engine.
It is a focused, secure remote cockpit optimized for health, alerts, candidate
inspection, causal explanations, watchlist access, and explicit token-analysis
requests.

> **WEB AND ANDROID SHARE THE BRAIN, NOT THE INTERFACE.**

The backend at home remains the brain. The phone never hosts scanners, canonical
datasets, provider credentials, calibration artifacts, signing material, or
execution logic.

## 2. Safety boundary

Initial Android capability is `READ_ONLY`.

The app must not:

- trade, sign, submit, or manage funds;
- start/stop runtimes or campaigns;
- change thresholds, scoring, risk, readiness, or calibration policy;
- store GMGN/RPC/provider credentials;
- access databases directly;
- reproduce backend component/fusion logic;
- claim a result exists while it is pending, unavailable, stale, or unsafe;
- expose the complete desktop Command Center through a mobile web wrapper.

Future watchlist, alert acknowledgement, pairing, and Token Lab requests are
service mutations, not trading/execution actions. They require separate API
contracts, authorization, idempotency, and audit before implementation.

## 3. Mobile information architecture

Recommended primary navigation:

```text
Home · Activity · Tokens · Watchlist · Alerts
                                 └─ More / Settings
```

### Home

- connection profile and instance identity;
- selected run and `LIVE`/`CLOSED`/`HISTORICAL`/`UNKNOWN` state;
- system pulse, last update, pending/failed counts;
- ledger/replay and readiness summaries;
- compact provider/component health;
- high-priority durable alerts/events.

### Activity

- cursor-based durable activity feed;
- filters for discovery, evidence, provider, decision, risk, outcome, system,
  and error;
- causal deep links to token/evaluation details;
- truthful offline/stale markers.

### Tokens

- recent candidates/tokens scoped to the selected run;
- chain, canonical identity, evidence completeness, decision/risk summary, and
  freshness;
- search/paste entry into Token Lab when supported;
- no order controls.

### Watchlist

- manual list independent from scanner results;
- tags/notes/alert intent when backed by API capabilities;
- explicit local pending-sync state for future mutations;
- watchlist membership never changes score or risk.

### Alerts

- durable alert identity, severity, source event, token/run scope, timestamp,
  and delivery/acknowledgement state;
- category and quiet-hour filters;
- deep links to causal evidence;
- push notification content minimizes sensitive details on lock screens.

### More / Settings

- connection profiles and health;
- instance/API compatibility;
- session/security status and future revocation;
- theme (`Dark`, `Light`, `System`), reduced motion, time zone, density;
- notification preferences when supported;
- app version/update status;
- capability inventory and read-only safety state.

## 4. Token detail

Mobile token detail uses progressive disclosure:

1. identity, run/evaluation time, decision, risk, and freshness;
2. concise WHY summary derived from canonical reason codes;
3. component cards for market, liquidity, activity, holders, wallets,
   developer, security, GMGN, lineage, and migration/CME;
4. evidence provenance and temporal safety;
5. durable token timeline;
6. ledger/replay/outcome links where available.

`MISSING`, `PARTIAL`, `DEGRADED`, and `PENDING` remain visible and never become
zero. Large graph views become an accessible component/contribution list rather
than an unreadable scaled desktop graph.

## 5. Share to M3M3

Android registers a future share target for supported text/URLs.

### Flow

```text
Share text/URL/contract address
  → local extraction of candidate strings only
  → user confirmation and connection selection
  → backend canonical identity/chain resolution
  → real read-only Token Lab pipeline
  → progressive analysis result
```

The phone does not locally score, infer lineage, or query providers. Ambiguous
input asks the user to select a chain/token. Unsupported input fails safely.

A share request includes only the user-provided input and minimal client/request
metadata. It does not forward unrelated clipboard or app content.

## 6. Connection onboarding

First launch asks: **HOW DO YOU WANT TO CONNECT TO M3M3?**

Users can create profiles for:

- `LAN`;
- `VPN`;
- `CLOUDFLARE_API` (narrow mobile API only);
- future `AUTO`, ordered LAN → VPN → Cloudflare.

Each profile records:

- user-facing name;
- connection type and endpoint;
- expected M3M3 instance ID;
- TLS requirement and expected fingerprint/public identity;
- last health result and last successful connection;
- reference to revocable mobile session material.

No profile contains provider credentials or private keys.

### Manual onboarding

1. Enter/select connection type and endpoint.
2. Fetch public instance/capability identity.
3. Verify TLS and present fingerprint/instance details.
4. Authenticate/pair using the supported mobile identity flow.
5. Store only revocable session material in Android secure storage.
6. Run a read-only health/capability check.

### Future QR pairing

The QR may contain instance ID, connection method, endpoint, public
fingerprint/metadata, and short-lived pairing metadata. It never contains
provider credentials, API secrets, signing/private keys, database credentials,
or a reusable session.

## 7. Connection state model

```text
UNCONFIGURED
  → VERIFYING_INSTANCE
  → AUTHENTICATING
  → ONLINE

ONLINE may transition to:
  DEGRADED · OFFLINE · SESSION_EXPIRED · INSTANCE_MISMATCH · INCOMPATIBLE
```

The app distinguishes transport failure, API failure, provider degradation,
stale cache, and evidence missingness. It never labels an optional-provider
failure as total backend failure when canonical reads remain available.

AUTO mode never silently accepts an unexpected instance or fingerprint while
falling back between transports.

## 8. Mobile API exposure

Remote access exposes the minimum required API resources only. Cloudflare, if
used, routes the mobile API—not the full Command Center, static desktop assets,
filesystem, database, admin diagnostics, runtime controls, provider secrets, or
execution functions.

Required controls:

- TLS and origin protection;
- application authentication and least privilege;
- revocable device/mobile sessions;
- stable instance identity and fingerprint checks;
- request/auth rate limiting and bounded payloads;
- audit events;
- conservative CORS where relevant;
- no sensitive headers or tokens in logs;
- server-side authorization independent of hidden UI.

Provider authentication and Android authentication are different. A valid
mobile session never grants access to provider credentials.

## 9. Offline and cache behavior

Android may cache bounded read responses for usability. Cache keys include
instance, run, resource identity, API version, and response validator.

Rules:

- cached views show `OFFLINE` or `STALE` plus original observed/received time;
- cached data is never presented as current/live;
- secrets, raw authorization values, and sensitive headers are never cached;
- switching instance or user clears/inaccessibly rekeys scoped cache;
- run-scoped data is never merged across runs;
- future queued watchlist/acknowledgement mutations show explicit pending state
  and idempotency identity;
- no offline decision, score, or risk calculation occurs.

## 10. Refresh and notifications

Foreground live views poll conservatively until a durable event stream is
available. Background polling obeys Android lifecycle and battery constraints.
Closed/historical views do not poll aggressively.

Future push notifications are hints that cause a canonical API read; the push
payload is not the source of truth. Duplicate delivery is deduplicated by alert
or event identity.

## 11. Theme, motion, and accessibility

Android supports `Dark`, `Light`, and `System`. Themes share semantic state
tokens but use purpose-designed palettes. Motion follows the product language:

- micro: 150–300 ms;
- normal: 500–1000 ms;
- ambient: 5–20 s only when meaningful and foregrounded.

Reduced motion removes ambient effects. The app supports scalable font,
screen-reader labels, logical focus order, non-color status cues, adequate touch
targets, high contrast, and chart/table summaries.

## 12. Responsive/mobile layout

- phone: single-column cards, bottom navigation, sheets for filters/actions;
- foldable/tablet: two-pane list/detail where useful;
- landscape: preserve context without shrinking dense desktop graphs;
- long addresses/reason codes: copy affordance plus safe wrapping/abbreviation;
- critical run and freshness context remains visible during drill-down.

## 13. Settings and capability visibility

Settings renders server-advertised capabilities as:

- `READ_ONLY`;
- `AVAILABLE`;
- `DISABLED`;
- `UNAVAILABLE`;
- `FUTURE`.

The app may show provider names and health received from the API but not provider
credential forms. Potential execution/trading sections, if shown for roadmap
clarity, remain visibly disabled and cannot be activated client-side.

## 14. Application update safety

Any future self-hosted update flow must use an authenticated manifest, TLS,
version/API compatibility checks, cryptographic package digest verification,
consistent Android release signing, explicit user confirmation, and rollback or
support guidance. Update metadata must not be accepted from an unverified M3M3
instance.

This is a future capability and not implemented by this canon.

## 15. Acceptance checklist

- Android works as a remote cockpit, not a second brain.
- No scanner, database, provider secret, or signing key is on the phone.
- LAN, VPN, and narrow Cloudflare API profiles are explicit.
- Instance identity and TLS fingerprint are verified.
- Mobile sessions are separate, least-privilege, and revocable.
- Share-to-M3M3 invokes the real backend Token Lab pipeline.
- Selected-run isolation survives navigation, cache, and reconnect.
- Offline/stale states are truthful.
- Token evidence preserves provenance and temporal status.
- Themes, reduced motion, screen readers, and scalable type are supported.
- No trading, execution, threshold, calibration, or runtime control exists.
