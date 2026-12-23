# M3M3 Client/API Architecture

Status: **official target architecture**

Applies to: local web Command Center, Android remote cockpit, and future
authorized clients.

Current scope: design canon only; no new endpoints or mutations are implemented
by this document.

## 1. Governing rule

```text
M3M3 Core → M3M3 Service/API → Local Web + Android
```

**WEB AND ANDROID SHARE THE BRAIN, NOT THE INTERFACE.**

The API is the client boundary. Core domain behavior stays behind that boundary:
canonical identity, temporal filtering, evidence acquisition, materialization,
fusion, decision, risk, readiness, ledger, replay, and outcome semantics.

Clients own rendering, navigation, local preferences, safe caching of public
responses, and transport state. They do not reproduce domain policy.

## 2. Trust zones

```text
HOME / CONTROLLED INFRASTRUCTURE
┌────────────────────────────────────────────────────────────────┐
│ M3M3 Core                                                     │
│ providers · durable stores · policy · ledger · replay         │
│       │                                                        │
│       ▼                                                        │
│ M3M3 Service/API                                               │
│ identity · authn/authz · rate limits · audit · read contracts  │
│       │                                                        │
│       ├── Local Web (normally 127.0.0.1)                       │
│       └── optional private LAN                                 │
└───────┬────────────────────────────────────────────────────────┘
        │ selected remote API routes only
        │ LAN / VPN / optional Cloudflare API gateway
        ▼
ANDROID REMOTE COCKPIT
public response cache · mobile session · UI preferences
```

### Non-negotiable placement

The following remain on controlled backend infrastructure:

- scanner and acquisition processes;
- canonical datasets and databases;
- provider credentials and quotas;
- signing/private keys;
- decision, risk, readiness, and calibration policy;
- replay and ledger verification;
- execution capability, if it ever exists.

The browser and Android client never connect directly to SQLite/PostgreSQL and
never receive provider secrets.

## 3. Local web exposure

The Command Center is local-first:

- default bind: `127.0.0.1`;
- optional: explicitly trusted private-LAN bind;
- forbidden: publishing the full Command Center through a public Cloudflare
  route;
- read-only remains the current capability.

If a reverse proxy is used on a private network, it does not relax API
authorization, audit, or run-isolation requirements.

## 4. Android connection methods

Android onboarding supports connection profiles rather than embedded deployment
assumptions.

| Method | Intended use | Requirement |
|---|---|---|
| LAN | Same trusted private network | TLS/fingerprint policy and API identity verification |
| VPN | Remote access into the private network | Authorized VPN plus API session |
| Cloudflare API only | Narrow public remote gateway | Only required mobile API routes; strong access controls |
| AUTO (future) | Ordered transport discovery | Try LAN → VPN → Cloudflare without weakening identity checks |

Cloudflare is a transport/gateway option for the required Android API surface,
not a place to expose the complete Command Center.

### Connection profile

A profile contains non-provider connection metadata:

```text
name
connection_type: LAN | VPN | CLOUDFLARE_API | AUTO
endpoint
expected_instance_id
TLS requirement
expected certificate/public-key fingerprint
health state
last successful connection
mobile session reference
```

It never contains GMGN, Gecko, RPC, exchange, wallet, signing, or other provider
credentials. Provider credentials and Android authentication are separate trust
domains.

## 5. Pairing and instance identity

Future QR pairing may bootstrap a connection profile. The QR payload may contain
only:

- M3M3 instance ID;
- connection method;
- API endpoint;
- certificate/public-key fingerprint or equivalent public metadata;
- short-lived pairing metadata and expiry;
- protocol/API compatibility metadata.

It must never contain provider credentials, API secrets, private keys, signing
material, database credentials, or a reusable bearer session. Pairing produces
a revocable mobile identity/session through an authenticated exchange.

The client must bind subsequent sessions to the expected instance identity and
warn or fail closed on an unexpected fingerprint change.

## 6. Capability discovery

A future conceptual read endpoint provides explicit feature negotiation:

```http
GET /api/v1/capabilities
```

Conceptual response fields:

```json
{
  "instance_id": "stable-public-instance-id",
  "api_version": "v1",
  "environment": "local",
  "capabilities": {
    "runs": "READ_ONLY",
    "token_lab": "READ_ONLY",
    "watchlist": "UNAVAILABLE",
    "alerts": "UNAVAILABLE",
    "execution": "DISABLED"
  },
  "transports": {
    "polling": true,
    "websocket": false
  }
}
```

The example defines shape and semantics only; it is not evidence that the
endpoint exists today. Client UI is derived from server-advertised capabilities,
but the server still enforces every permission.

## 7. Read API families

The present and future read contract is organized conceptually by resource. An
implementation must reuse existing endpoint names where already canonical.

| Family | Purpose | Required scoping |
|---|---|---|
| capabilities | API and feature negotiation | instance/environment |
| runs | deterministic run index and classification | root allowlist |
| status | selected-run lifecycle and pulse | run ID |
| providers | health and contribution | run ID, provider |
| candidates/tokens | canonical identities and observations | run ID, chain, token |
| evidence | component snapshots and provenance | run ID, evaluation/token |
| decisions/risk | analytical and risk results | run ID, durable identity |
| ledger/replay | receipts and verification | run ID |
| outcomes | later observations | run ID, decision/evaluation |
| readiness | verdict, blockers, gaps | report/run/corpus identity |
| activity | durable event stream | run ID, cursor |
| token-lab | explicit read-only analysis result | request identity/token |

Every response must expose enough identity to prevent cross-run or cross-token
contamination. A request-supplied run ID resolves only against a discovered,
allowlisted run index; it is never concatenated into a filesystem path.

## 8. Future mutations

Potential future mutations—watchlist edits, alert acknowledgement, connection
pairing, preference sync, or an explicit Token Lab job request—must be designed
as authenticated service commands with idempotency, authorization, audit, and
CSRF/replay protection as applicable.

They are not implemented or authorized by this canon. In particular, this
document does not authorize:

- runtime start/stop;
- threshold/policy editing;
- calibration;
- paper/live orders;
- signing or transaction submission;
- provider-secret management from Android;
- execution controls of any kind.

### Conceptual future route catalogue

The following routes are product-planning names, not a claim of current
implementation. Existing canonical endpoints take precedence during delivery.

```http
GET /api/v1/capabilities
GET /api/v1/tokens/{id}
GET /api/v1/token-analysis/{id}
GET /api/v1/watchlist
GET /api/v1/activity
GET /api/v1/providers
GET /api/v1/models
GET /api/v1/settings/schema
GET /api/v1/alerts
```

Potential future mutations, subject to a separate security/design phase:

```http
POST   /api/v1/token-analysis
POST   /api/v1/watchlist
DELETE /api/v1/watchlist/{id}
POST   /api/v1/settings
POST   /api/v1/alerts
```

No route in the second group is implemented or authorized by this document.

## 9. Update transport

Polling is acceptable while the event contract is stabilized:

- live run: conservative interval, normally 5–15 seconds;
- closed/historical run: manual refresh or long interval;
- visibility/background state reduces or suspends polling;
- ETag/cursor semantics should avoid repeated large payloads.

WebSocket is the future live transport for partial updates. It carries durable
event identities and cursors, not an alternative source of truth. Reconnect
resumes from a cursor and falls back to canonical reads when continuity cannot
be proven.

## 10. Run and resource isolation

The selected run is an explicit client context propagated to every run-scoped
request. The backend resolves all resources from the same run root.

Prohibited combinations include:

- status from run A with providers from run B;
- readiness from a newer root over decisions from an older root;
- a frontier or outcome from a different ledger;
- global provider health presented as selected-run health.

Changing run cancels outstanding run-scoped requests, clears derived client
state, and loads a coherent new snapshot. Cache keys include instance ID, run
ID, endpoint version, and relevant canonical resource identity.

## 11. Token Lab ownership

Token Lab is an API-mediated view of the real pipeline:

```text
contract/search input
  → chain and canonical identity resolution
  → bounded read-only acquisition
  → existing component materializers
  → existing fusion/decision/risk contracts
  → persisted or explicitly ephemeral analysis receipt
  → client rendering
```

The service decides which evidence is temporally safe and available. Frontends
do not calculate substitute scores. Slow components may be `PENDING`; later
results create a new result/version rather than silently rewriting prior state.

## 12. Authentication and authorization

Mobile authentication is independent from provider credentials. The remote API
requires:

- authenticated user/device or service identity;
- least-privilege authorization;
- TLS and instance identity verification;
- short-lived access and revocable refresh/session material;
- secure Android storage for session material;
- request and authentication rate limits;
- security/audit events;
- explicit session listing and revocation in a future settings surface.

Cloudflare Access or a VPN can add a network gate; neither replaces application
authorization.

## 13. Cloudflare remote boundary

If enabled in the future, the Cloudflare route exposes only the minimum Android
API resources. It excludes:

- full web assets and Command Center routes;
- database/admin endpoints;
- diagnostics that reveal local paths or secrets;
- provider configuration and raw credentials;
- runtime control and execution;
- unrestricted file/static serving.

The boundary requires TLS, authorization, origin protection, rate limits,
request-size bounds, audit logs, stable instance identity, revocable mobile
sessions, and conservative CORS/origin policy.

## 14. Error and availability semantics

Clients distinguish:

- transport offline;
- unauthorized/session expired;
- incompatible API;
- run/resource absent;
- evidence missing;
- provider degraded;
- stale cached response;
- server partial failure.

A degraded optional provider never becomes a global failure when primary local
evidence remains healthy. Cached data displays its observed time and stale
status; it is never presented as current.

## 15. Data minimization and logging

- Redact authorization/session headers and cookies.
- Never return or log provider credentials or private keys.
- Avoid local filesystem paths in remote responses.
- Return abbreviated addresses only for display fields; retain canonical
  identities in structured protected fields as required.
- Mobile telemetry excludes token holdings or sensitive user notes unless an
  explicit privacy design authorizes them.
- Audit security-relevant actions without logging secrets.

## 16. Conformance checklist

A client/API change conforms only when:

- the backend remains the owner of business logic;
- the web remains local/private and read-only unless separately authorized;
- Android receives no scanner, database, provider, or signing secret;
- capability and run context are explicit;
- temporal/provenance semantics survive serialization;
- run isolation and path validation are tested;
- remote exposure is narrow and authenticated;
- UI settings cannot bypass server policy;
- no execution capability is implied by visual controls.
