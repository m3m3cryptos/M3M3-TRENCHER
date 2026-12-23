# Token Lab V1 — on-demand shadow analysis of one token

Status: **Design contract approved by the owner (2026-12-16). Not implemented.** Approval covers this design only: building and enabling the service follow the delivery phases below, each with its own review and owner authorization. It does not change the engine, admission profiles, thresholds, campaign contracts, calibration, readiness or the roadmap. Owner decisions of 2026-12-16 and the external advisor's two reviews (the second one approves the technical design; guarantees still have to be proven by the tests below) are recorded in the project note `claude/android-0.3.0-plan.md`.

## Purpose and limits

The owner submits one Solana mint and gets a **hypothetical shadow evaluation**: whether the active admission profile would admit or filter it and why, the signal components, the risk verdict and the analytical decision the engine would produce, and which evidence was missing or stale.

- Shadow-only, permanently. No signing, keys, orders, swaps, funds or execution path, and no setting can enable one.
- Results are **informative only**. They never enter calibration datasets, readiness, Phase 2 confirmatory evaluation, model training or any automatic memory. Manual selection is biased; at most they seed hypotheses, adversarial and regression cases, and field discovery, to be validated on independent prospective cohorts.
- A filtered token is reported as filtered, not evaluated. The lab never forces a decision the engine would not take, and never presents a result as a buy or sell recommendation.
- Solana only while Robinhood is paused.

## Exclusion from campaigns (V1)

Live provider acquisition runs **only when no campaign, close, finalization or rehearsal is active** (owner decision 2026-12-16, option A).

- The server enforces it with a lease shared with campaign start: a campaign start acquires the lease and the lab drains or cancels its in-flight work and provider calls first; the lab refuses new work while the lease is held. If campaign state is unknown or unreadable, the lab refuses (fail closed). A disabled button in a client is never the guard.
- During a campaign clients may read existing analyses only. Refreshing the history or a result never launches a provider query. There is no hidden queue that runs later while pretending to analyse "now". Clients show job state, admission result and verdict as three separate things.
- Provider limits are the frozen per-provider limits (GMGN 10–12 requests/min while in force). Budget is counted in provider calls and retries, not analyses. A separate quota on the same account or IP creates no capacity.
- Handover sequence, before any capture may start: (1) the campaign side records its intent atomically in the lease; (2) the lab stops accepting new analyses and new retries; (3) the active job is cancelled or drained to its deadline; (4) the lab confirms zero provider calls in flight. Only then is capture allowed. Every launcher takes part: campaign start and resume, close, finalization and rehearsal.
- Crash or lease expiry: before the lease is reused, its owner and any jobs it held are reconciled. A worker that has lost its permission can never resume provider calls; every call checks the lease generation it was started under and stops when it changed.
- Required tests: simultaneous starts of a campaign and an analysis, a crash during the drain, and a late retry after the lease was lost.
- Running alongside a campaign (option B) is out of scope. It would need global atomic arbitration with absolute capture priority, a replay of the 220149 traces with and without manual load, owner approval and a controlled test.

## Temporal semantics

The lab uses the same point-in-time rules as a campaign.

- Recorded times: `requested_at`, `started_at`, evidence cut-off `T` (end of the bounded acquisition window), `evaluated_at`. `T` is never the request time when responses arrive after it.
- At acceptance the lab freezes the admission profile digest, policy digests, engine code head and parser versions. Each evidence item keeps the raw response hash, `source_event_at`, `fetched_at`, `available_at`, TTL, mint and pool identity, parser version, and `MISSING` with its cause. Nothing after `T` and nothing backdated. Fields that are `POST_T_UNSAFE` in campaigns stay so here; unauthorised features stay off.
- The maximum window length and the early-close rule are fixed before the first query, frozen with the analysis, and never extended afterwards. `T` is the end of that window.
- The evaluated set is exactly the evidence with `available_at <= T`, passed through the engine's own temporal checks. A response requested before `T` but available after it is excluded. The cause of the cut (deadline, early close, cancellation) is recorded.
- Reproducibility keeps the inputs themselves or immutable references that still resolve, not only their hash.
- The acquisition window has a deadline. On expiry the result is `PARTIAL` with explicit missing evidence; the lab never waits for a token to become admissible.
- Every analysis can be replayed offline from its frozen snapshot without providers and must reproduce the same result.
- An optional, separately labelled **current provider context** view (creator history, smart labels as of now) may be shown with its date and limitations. It is outside score and risk and never presented as available at `T`, and its provider calls obey the same campaign exclusion.

## Service

- **Store:** a dedicated lab store with a single writer. The lab process has no write access to campaign `source-history`, ledgers, `trenches.db` or any active campaign store, and does not open them.
- **Engine reuse:** a pure adapter over the existing admission, signal, risk and decision code operating on frozen inputs. No second implementation of engine logic and no per-token campaign. Context the lab does not have (portfolio, history, position) is `MISSING` and is handled by the existing rules. Parity test: the same frozen input through the campaign path and the lab path gives identical admission, components, risk and decision.
- **Jobs:** one active job at a time, deadline, cancellation, safe restart. States: `QUEUED`, `RUNNING`, `COMPLETE`, `PARTIAL`, `FAILED`, `BLOCKED`, `CANCELLED`, each with reason codes. HTTP acceptance is not admission and `COMPLETE` is not readiness.
- **Retention:** lab results and their provenance are kept under an owner-approved retention rule; expiry never touches campaign data.

## API (mobile API and dashboard)

- `POST /api/v1/token-analysis` — authenticated; body `{mint, idempotency_key}` within a small size cap; returns `202` with `analysis_id`. The idempotency key is bound to user, payload and lab version with a TTL; a reused key with a different payload is rejected. Refused with an explicit reason when a campaign lease is held or state is unknown.
- `GET /api/v1/token-analysis/{analysis_id}` — status and result, only for the requesting user. `GET /api/v1/token-analysis` — the user's history with version and date, separate from campaign tokens.
- Rate limits, audit events without secrets, path sanitizer, security headers. No generic proxy, no store path or URL from the client. CORS and CSRF reviewed for the dashboard's auth mechanism. The existing GET-only campaign routes stay read-only.
- Mint validation: Solana base58 decoding to 32 bytes and identity confirmed by providers. Shared links are parsed locally by a strict parser that only extracts a mint from recognised sources; arbitrary URLs are never opened.

## Result shown to clients

Identity and times; market (price, liquidity, pool, MC and FDV labelled separately); admission profile and admit/filter reasons; each component with value, missing or stale, and source; hypothetical risk verdict and decision; score, coverage and confidence; blocking reasons. Component count comes from the server. Partial results and filtered tokens are labelled as such. Offline and stale states are explicit.

## Tests required before activation

Invalid mint and injection; cross-user access; idempotency and concurrency; 429, Retry-After and deadline; restart and cancellation; a campaign starting during an analysis; campaign store hashes unchanged after analyses; engine parity; offline replay of an analysis; no side effects outside the lab store. Mobile CI and the three project runners where the backend is touched. Delicate change: independent auditor of the other model and Opus final review.

## Delivery

1. Now: this design, and a "Analizar" tab prototype in an internal app build against clearly marked fixtures. No real providers.
2. After the B07 fixes and the scale rehearsal: the service, first replaying frozen inputs, then a smoke run with providers outside campaigns.
3. Later and separately: owner annotations (append-only store linked to `analysis_id` and evidence hash, with whether the owner had seen score or outcome; never overwriting a verdict or used as return ground truth).
