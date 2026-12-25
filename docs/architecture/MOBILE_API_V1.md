# Mobile API v1 (`m3m3-mobile-api`)

Separate, read-only HTTP API for a future Android client. It reuses the dashboard read model
(`DashboardReadModelV1` / `FixtureReadModelV1`) and adds authentication, throttling and output
sanitising. Standard library only; it is a different process from the dashboard (default
`127.0.0.1:8766`) and does not change dashboard behaviour. Shadow-only: no trading, signing, keys,
runtime control, or writes to campaign data. Design choices: user/password login, TLS optional (off by
default), no subnet allowlist.

## Routes

Everything else returns 404 JSON (`{"error":"NOT_FOUND"}`); methods other than GET/POST, or the wrong
method on a known route, return 405.

| Route | Auth |
|---|---|
| `GET /api/v1/capabilities` | none; server, `api_version`, `instance_id`, `tls`, capability map, `auth`. No run data |
| `POST /api/v1/auth/login` | none; `{username,password}` returns an access/refresh pair |
| `POST /api/v1/auth/refresh` | refresh token in body; rotates the pair |
| `POST /api/v1/auth/logout` | Bearer; revokes the session |
| `GET /api/v1/runs`, `status`, `readiness`, `providers` | Bearer |
| `GET /api/v1/activity?limit=` (default 200, max 500) | Bearer |
| `GET /api/v1/tokens?limit=` (default 50, max 200), `GET /api/v1/tokens/{id}` | Bearer |
| `GET /api/v1/admissions?limit=&offset=&state=` | Bearer; V1 runs only (below) |
| `POST /api/v1/wallet/watchlist` | Bearer; JSON `{action: add\|remove, address}`. Edits the caller's own list of public Solana addresses for the Wallet tab (32-byte addresses only; max 5 per account; other accounts' lists are neither visible nor editable); errors 400 `INVALID_ADDRESS`, `INVALID_ACTION`, `WATCHLIST_FULL`, 503 `WATCHLIST_BUSY`, `WATCHLIST_UNREADABLE`. Body errors are reported only after authentication and rate limiting. No provider call. See [WALLET_VIEW_V1](./WALLET_VIEW_V1.md) |
| `GET /api/v1/wallet` | Bearer; not run-scoped. Last snapshot of `wallet_view.collector_v1` (`UNAVAILABLE` / `NOT_COLLECTED` before the first one, `UNSAFE_PATH` when the path holds a link): the key's wallets plus the caller's own watchlist; never calls a provider. See [WALLET_VIEW_V1](./WALLET_VIEW_V1.md) |
| `GET /api/v1/candidate-register`, `outcome-reference`, `cycle-profile`, `admission-profile`, `reference-coverage`, `replay-evidence` | Bearer; V1 runs only (below) |
| `GET /api/v1/mobile/android/update?current_version_code=N` | Bearer; Android self-update check (below) |
| `GET`/`HEAD /api/v1/mobile/android/apk/{version_code}` | Bearer; streams a published APK (below) |

`run_id` follows the dashboard: empty, duplicate or invalid gives 400 `INVALID_RUN_ID`, unknown gives
404 `RUN_NOT_FOUND`. A bad `limit` gives 400 `INVALID_LIMIT`. Not exposed: static assets, logs,
settings, boards, analytics, engines, coverage, decisions, outcomes, admission-profile catalog
(`/api/v1/admission-profiles`, which is a writable local store on the dashboard).

## V1 provenance routes (read-only, Solana scope)

For campaigns read as V1 provenance (`is_provenance_v1`, dashboard commit 6042f28 and later). They reuse
the read model methods of the same name, run through the same auth, `run_id` validation, rate limits,
path sanitizer and security headers as the other data routes, and are GET only (405 otherwise). A run that
is not V1 (including fixture mode) answers 404 `V1_ONLY`, which the client treats as "not applicable to
this run", not as an outage. Capabilities: `admissions`, `candidate_register`, `outcome_reference`,
`cycle_profile`, `admission_profile`, `reference_coverage`, `replay_evidence`, `wallet`, all `READ_ONLY`; `wallet_watchlist` is `LOCAL_LIST` (the only non-auth write, below).

Solana only: `admissions` always passes `chain=solana`; `candidate-register` and `reference-coverage` drop
other chains; every body carries `chain_scope: ["solana"]` (`outcome-reference` already has `chains`).

| Route | Query | Notes |
|---|---|---|
| `admissions` | `limit` 1..100 (default 20), `offset` 0..10000 (default 0), `state` = `launch_curve` (alias `curve`), `dex`, `unknown` | Read model page: **admitted tokens only** (the bridge's FILTERED/PENDING rows are not served). `has_more` pages. Duplicate or malformed params give 400 `INVALID_LIMIT` / `INVALID_OFFSET` / `INVALID_STATE` |
| `candidate-register` | none | Read model counts (events, unique tokens, `discarded_by_reason`, `discarded_by_primary_reason`, `admitted_by_state`); `hours` limited to the newest 72 buckets (`hours_truncated`) |
| `outcome-reference` | none | Per horizon (seconds) and cohort: `eligible`, `evaluable`, `missing_by_cause`. `evaluable` means entry and exit marks both AVAILABLE; it is not one of the three coverage metrics |
| `cycle-profile` | none | Last `cycle` and `checkpoint` records of `reports/cycle-profile.jsonl` |
| `admission-profile` | none | **Mobile view, not a read model method.** Frozen Solana profile of `contract.json` (`name`, `version`, `digest`, `digest_verified` = SHA-256 of the canonical profile equals `digest`, `stale_max_age_seconds`, `launch_curve_policy`, `filters`, `state_rules`). `status`: `AVAILABLE`, `DIGEST_MISMATCH`, `UNAVAILABLE` |
| `reference-coverage` | none | **Mobile view.** `reports/reference-coverage.json` (written by the campaign close): per Solana cohort and horizon, the three metrics `known_outcome_coverage`, `price_coverage`, `economic_coverage` as `{covered, unknown, fraction}` over one shared denominator `matured`. `status`: `COMPLETE`, `INCOMPLETE` (+`reason`), `UNAVAILABLE` (+`reason: NOT_PUBLISHED`, also while a run is live). Each row carries `consistency` (`VALID` / `INVALID`) and `invalid_reasons` (below); the body carries `invalid_rows` |
| `replay-evidence` | none | **Mobile view.** `close_replay`: the campaign's sealed `reports/replay.json` (global `status` and per-chain `chains[{chain, status}]`), `UNAVAILABLE` with `reason` `NOT_PUBLISHED` or `CAMPAIGN_ID_MISMATCH`. The close certification and the independent offline replay are not in this view (single source: `certification_verdict` and `independent_replay` in `status`, below); there is no `offline_replay` field. Nothing here is a PASS; a chain MATCH never promotes the global status |

Close certification (B07). `GET /api/v1/status` passes through the shared read model's projection of
`campaign/close_certification_v1.py:status_fields`: `certification_verdict` (`PENDING` while the campaign runs,
`PASS` or `FAIL` once it is CLOSED or FAILED, re-verified against the linked receipt on every read; `FAIL` when the
contract's policy is malformed) at the top level and inside `campaign_lifecycle`. The field is absent when the
campaign contract does not enable `close_certification` (older campaigns, e.g. 220149). The mobile API adds no
verifier of its own, and the app never derives a verdict from CLOSED, COMPLETE or MATCH.

`matured` counts the origins of the row whose horizon had passed at the cutoff (`origin + horizon < cutoff`),
priced or not. With `matured = 0` the breakdowns are empty maps and every `fraction` is null.

Coverage consistency. The view re-checks each row against the identities of
`campaign/reference_coverage_v1.py:coverage_metrics`: every count is a non-negative integer;
`origins = matured + not_matured`; for each metric `covered + unknown = matured` and `fraction = covered / matured`
(null when `matured` is 0); each of the three reason maps sums to `matured`; known = `PRICE_CAPTURED` +
`LIQUIDITY_LOSS_VERIFIED` + `ZERO_LIQUIDITY_ALTERNATIVE_POOL_FOUND` exits; price = `PRICE_CAPTURED` exits;
economic = `PRICE_PAIR_CAPTURED` + `LIQUIDITY_LOSS_VERIFIED` economic reasons; `measured_return_pairs`,
`known_risk_outcomes`, `known_non_loss_outcomes` match their reason counts; with liquidity adjudication on
(opt-in, B07), `original_exit_reason_counts` also sums to `matured`. A failed check marks the row
`INVALID` and names it (e.g. `entry_reason_counts:NOT_A_COUNT`, `price_coverage:SUM_MISMATCH`,
`known_outcome_coverage:BREAKDOWN_MISMATCH`). An unusable value is returned as null, never 0; the other values
are returned as published; the run's `status` is not changed.

The three mobile views read the named JSON artifacts of the selected campaign (bounded to 2 MiB, regular
files only, symlinks refused, read errors reported as UNAVAILABLE). They open no SQLite and write nothing.
Their bodies are not checked by `validate_dashboard_payload_v1` (no key set exists for them); the other
routes are.

## Auth flow

- `login` returns `access_token` (opaque, 900 s), `refresh_token` (opaque, 30 days), `token_type: Bearer`.
- `refresh` rotates: the old refresh token stops working. Presenting an already-rotated refresh token is
  treated as theft: the whole session is revoked (audit `refresh_reuse`).
- Tokens are `secrets.token_urlsafe(32)`; only SHA-256 digests are stored.
- Passwords: `hashlib.scrypt` (n=2^15, r=8, p=1), random 16-byte salt per user, `hmac.compare_digest`,
  minimum 12 characters. Unknown users cost the same scrypt work and return the same
  `INVALID_CREDENTIALS`. Usernames are case-insensitive (`[a-z0-9][a-z0-9_.-]{0,63}`).
- Login throttle: 5 failures per (username, client IP) in 15 minutes, then 429 `LOGIN_LOCKED` for 15
  minutes, even with the correct password. Throttle state is in memory.
- Login attempts are reserved before hashing (failures + in-flight attempts per (username, IP) must stay
  below 5), so parallel guesses cannot exceed the budget. The failure map is capped (10 000 keys); when
  full of live entries, new keys are refused as `LOGIN_LOCKED`.
- Rate limits: 120 requests/min per session, 60/min per client IP for unauthenticated routes, rejected
  tokens and unknown paths, 10 logins/min per client IP and 30 logins/min overall (429 `RATE_LIMITED`,
  `Retry-After`; the per-IP budget is checked first so one IP cannot use up the global one). Limiters never
  evict live keys; when a limiter is full of live keys, new keys are treated as limited (fail closed).
- Concurrency limits: at most 3 scrypt evaluations (about 32 MB each) at once, run on a fixed pool of 3
  long-lived worker threads, waiting up to 1 s for a slot, then 503 `BUSY` with `Retry-After` (not
  counted as a failed login); at most 32 simultaneous connections and 6 per client IP (extras are closed
  immediately); headers plus body must arrive within 10 s, otherwise the
  connection is dropped (408 when it can still be answered).
- Throttle state (login failures, rate limiters) is in memory and resets on restart.
- Disabling a user or changing its password revokes its sessions; a disabled user's tokens are also
  rejected on every request. Max 10 active sessions per user (oldest revoked).
- Clients must refresh one request at a time and store the new pair before using it. The server keeps the
  last 8 retired refresh tokens per session; presenting any of them again, for example from two parallel
  refreshes, is treated as reuse and revokes the session.
- Requests: body max 4 KB, `Content-Type: application/json` required on POST, no chunked bodies.

## State (git-ignored, `<repository-root>/config/local/mobile_api/`, or `--state-dir`)

Every CLI command (`serve`, `user`, `sessions`, `publish-apk`, `updates`) accepts `--state-dir <dir>`. The API
can then serve the dashboard's campaign root (`--repository-root`) while users, sessions, the audit log and the
published APKs stay in one fixed place, so changing the served root never loses them. Without it nothing
changes. Refused, for the default as well: the served root itself, anything inside its `data/` (checked by file
identity, so junctions, extended-length paths and other spellings do not get around it), and a linked `updates/`. **Pass the same `--state-dir` to every CLI command** (users, sessions, `publish-apk`,
`updates`) as to the running API, or they act on another store. A custom state directory is not git-ignored by
itself: keep it outside any checkout, or under `config/local/`.

The dashboard and the API always run together, on the same root and run:
`python -m m3m3.mobile_api.launcher_v1` (see the dashboard rule in `CLAUDE.md`).

`users.json` (scrypt hashes, no plaintext), `sessions.json` (token digests), `instance.json`
(`m3m3-` + 16 hex, generated once), `audit.jsonl` (append-only: `login_ok`, `login_fail`, `login_locked`,
`refresh`, `refresh_reuse`, `logout`, `revoke`, `auth_rejected`, `update_check`, `apk_download`; timestamp, username, client IP, 8-char
session prefix; never passwords, tokens or headers). Atomic writes (temp + `os.replace`), mode 0600/0700
best effort. The server re-reads changed files, so CLI changes apply to a running server. Every
read-modify-write of `sessions.json` and `users.json` (server and CLI) runs under an inter-process lock
file (`sessions.lock`; `fcntl.flock` on POSIX, `msvcrt.locking` on Windows) with a 5 s bounded wait and
re-reads from disk inside the lock; if the lock cannot be taken the operation fails (CLI error, HTTP 503).
While a request waits for that lock it holds the server's in-process lock, so a stuck CLI process can
stall authentication for up to 5 s before requests fail with 503. Files are published with the repo's
`replace_with_retry` (Windows sharing violations are retried for up to 2 s). State reads retry a
transient `OSError` 3 times (20 ms apart), then fail closed with 503 `BUSY`, never 500. CLI errors print
a single `error:` line (no traceback, no local paths) and exit 1; `user list` and `sessions list` also
take the lock.
`sessions revoke` re-reads the file and confirms the revoke before reporting success. A write failure
leaves memory and disk unchanged. `audit.jsonl` rotates at about 10 MB (`audit.jsonl.1` to `.5`). Nothing under
`data/` is touched except through the read model.

## CLI

```
python -m m3m3.mobile_api serve --mode real|fixture --repository-root R [--state-dir S] [--run-id ID] [--fixture F]
                                 [--host H] [--port P] [--tls-cert C --tls-key K]
python -m m3m3.mobile_api user add|passwd|disable|enable <name> --repository-root R [--state-dir S]   # password via getpass
python -m m3m3.mobile_api user list --repository-root R [--state-dir S]
python -m m3m3.mobile_api sessions list|revoke <id-prefix>|revoke --all --repository-root R
python -m m3m3.mobile_api publish-apk <apk> --version-name X.Y.Z --version-code N
                                 (--sha256 HEX | --sha256-file F) [--pin-cert HEX] [--mandatory]
                                 [--minimum-version-code N] [--notes TEXT] --repository-root R
python -m m3m3.mobile_api updates list --repository-root R
python -m m3m3.mobile_api updates withdraw <version_code> [--delete-file] --repository-root R
```

`m3m3-mobile-api` is the console script for the same entry point. `serve` runs in the foreground and
prints `instance_id`, URL and TLS state. Run the CLI against a development clone, never an operational
checkout's `data/`.

## Security notes

- Default transport is plain HTTP on loopback. `--host` can expose it over plain HTTP, at your own risk; no host or subnet restriction is enforced. Network controls (firewall, VPN, reverse proxy)
  are the operator's responsibility. Passwords and tokens travel in clear text over HTTP: use `--tls-cert`
  and `--tls-key` (TLS 1.2+) or a trusted tunnel when leaving loopback. The client IP is the socket peer;
  forwarded headers are not trusted.
- Responses carry `Cache-Control: no-store`, `nosniff`, `no-referrer`, `X-Frame-Options: DENY`; no CORS
  headers. Request bodies and Authorization headers are never logged; the access log is disabled.
- Every data response passes a recursive filter that redacts Windows drive paths (including spaces, up to
  a quote or the end of the string), UNC and `//server/share` paths, `file:` URIs and other non-http(s)
  `scheme:/` prefixes (URLs end at whitespace and `\ , ; ( ) [ ] { } < > " '`, so a path glued after
a URL is still redacted; credentials in `user:pw@host` URLs are stripped), absolute POSIX paths with two or more segments or under common system roots, `~/`
  paths, the repository root, cwd and home. http(s) URLs (token images) are kept. Dict keys are cleaned
  too; colliding keys are dropped and counted in `_redacted_keys`. Repo-relative logical paths
  (`runs[].logical_roots[].path`, e.g. `data/shadow/...`) are not absolute and are passed through.
- HEAD (except on the APK route) and OPTIONS return 405 with headers only. `serve` reports missing or invalid TLS files and bind
  errors as a one-line error, not a traceback.
- Unhandled errors return `500 INTERNAL_ERROR` with no detail.

## Android self-update

Contract `m3m3.mobile.android_update.v1`, shared with the Android app. Read-only for clients: nothing
can be uploaded through the API. Capability `"android_updates": "READ_ONLY"`.

### `GET /api/v1/mobile/android/update?current_version_code=N`

Bearer required. `N` must be a single positive integer (max 2147483647), else 400 `INVALID_VERSION_CODE`.
Answer: `schema_version`, `package` (`com.m3m3.trencher`), `available` (a published APK has a higher
version code than `N`), `current_version_code`, `latest` (highest published release or `null`:
`version_name`, `version_code`, `sha256`, `size_bytes`, `signing_cert_sha256`, `mandatory`,
`minimum_version_code`, `release_notes`, `published_at_utc`) and `download_path`
(`/api/v1/mobile/android/apk/<latest code>` when available, else `null`). Client rule: update when
`available` and (`latest.mandatory` or `current_version_code < latest.minimum_version_code`).
`release_notes` passes the path sanitizer; the other fields are fixed-format.

### `GET|HEAD /api/v1/mobile/android/apk/{version_code}`

Bearer required. `version_code` must match `[1-9][0-9]{0,7}` and be at most 10^7, otherwise 404
`NOT_FOUND` (not a route); a well-formed but unpublished code gives 404 `APK_NOT_FOUND`. Headers:
`Content-Type: application/vnd.android.package-archive`, `Content-Length`, `ETag: "<sha256>"`,
`Accept-Ranges: bytes`, `Content-Disposition: attachment; filename="m3m3-android-<version_name>.apk"`,
plus the usual `no-store` security headers. HEAD returns the headers only and takes no download slot.

- Ranges: one `bytes=N-` or `bytes=N-M` gives 206 with `Content-Range`. Anything else (multiple
  ranges, suffix `bytes=-N`, other units, malformed, start at or past the end, `M` past the last byte,
  `M < N`) gives 416 `RANGE_NOT_SATISFIABLE` with `Content-Range: bytes */<size>`. `If-Range` with a
  validator other than the ETag serves the full file (200).
- Streaming: 64 KiB chunks read from disk; the file is never loaded into memory. The 10 s request
  deadline covers reading the request only. Writing the response is bounded per chunk by an idle write
  timeout (30 s per 64 KiB chunk), so slow mobile links work and a stalled reader is dropped. A
  download is also dropped after 20 minutes in total, or when, after the first 60 s, its average rate
  falls below 8 KiB/s (clients resume with `Range`). A read error after the headers were sent just closes
  the connection; no JSON error is written into the body. The download slot is released as soon as the
  last byte has been written.
- Limits: downloads have their own cap, independent of login/scrypt limits (they never consume
  `LOGIN_*` budgets and are not blocked by login throttling): at most 2 concurrent APK downloads
  globally and 1 per session, otherwise 429 `DOWNLOAD_BUSY` with `Retry-After: 5`. A download counts as
  one request in the per-session rate limit (120/min). The normal connection caps (32 total, 6 per IP)
  still apply, and the slot is released when the transfer ends or the client disappears.
- Fail closed: an unreadable or malformed manifest (including a `published_at_utc` that is not strict
  `YYYY-MM-DDTHH:MM:SSZ`), a manifest `file` that is not exactly `m3m3-android-<version_name>.apk`, an APK
  that is a symlink (opened with `O_NOFOLLOW` where available, and its real path must be that file name
  inside `updates/`), not a regular file, or whose size differs from the manifest gives 503 `BUSY`
  (transient `OSError` is retried 3 times first); a missing APK file gives 404 `APK_NOT_FOUND`.
- Audit: `update_check` (session prefix, IP, `current_version_code`, `latest_version_code`,
  `available`) and `apk_download` (`version_code`, `range_start`, `bytes_sent`, `completed`). Numbers
  and flags only; no tokens, headers or paths.

### Storage (git-ignored, `<repository-root>/config/local/mobile_api/updates/`)

`manifest.json` (`{"schema_version", "releases": [...]}`: the contract fields plus `file`),
`policy.json` (`{"signing_cert_sha256": "<hex>"}`) and `m3m3-android-<version_name>.apk` files.
The CLI writes them while holding the same inter-process state lock as users and sessions
(`sessions.lock`, 5 s bounded wait, otherwise a clean `error:`), publishing JSON through a temp file
and `replace_with_retry`. `publish-apk` first copies the source (opened once) into a private temp file in `updates/` and runs
every check (size, SHA-256, ZIP, signing certificate) on that copy through one open handle, so swapping
the source afterwards changes nothing. Then, under the lock, it re-checks the version order, re-reads the
pin and compares it with the APK's certificate (the pin is set only here, when still absent, so two
concurrent first publishes cannot pin different certificates), writes the policy, moves the APK into
place and writes the manifest. If the manifest write fails, the manifest stays as it was, a newly
created APK file is removed and a pin written by this call is removed again. The server reads without the lock (writes are atomic replaces).

### CLI

`publish-apk` refuses (single `error:` line, exit 1, no traceback, no local paths) unless all hold:
the file exists (at most 512 MiB) and is a ZIP containing `AndroidManifest.xml` and `classes.dex`; its
SHA-256 equals `--sha256` (or the first token of `--sha256-file`, the `<hex>  <name>` format of the
release `.sha256`); `--version-name` is `X.Y.Z` with no leading zeros and each part at most 99,
`--version-code` equals `X*10000+Y*100+Z` (the rule of `apps/mobile/scripts/version-from-tag.js`), and
it is greater than every published version code; `--minimum-version-code` (default 1) lies between 1
and the version code; notes are at most 2000 characters; the signing certificate matches the pin.
`--mandatory` is meant only for changes incompatible with the API. `updates list` prints one tab
separated row per release. `updates withdraw <code>` removes the release from the manifest and keeps the
APK file unless `--delete-file`; clients stop seeing it immediately.

### Trust model

- Android refuses an update not signed with the same key as the installed app; the client verifies the
  SHA-256 and size of the downloaded file against `latest` before installing.
- `publish-apk` pins the signing certificate. It parses the APK Signing Block in pure Python (EOCD,
  central directory offset, `APK Sig Block 42` magic, pairs; v2 id `0x7109871a`, v3 id `0xf05368c0`),
  takes the first signer's first X.509 certificate, and requires its SHA-256 to equal
  `policy.json`'s `signing_cert_sha256`. The first publish must give `--pin-cert <hex>` (it must equal
  the APK's certificate); later publishes use the stored pin, and a different `--pin-cert` is refused.
  If both a v2 and a v3 block are present they must carry the same certificate. Any parse problem,
  missing block or non-DER certificate is refused (fail closed). Rotating the pin is a deliberate manual
  step (edit or delete `policy.json` after review).
- This check reads the certificate; it does not verify signatures (stdlib only). It catches
  an APK built with the wrong key or unsigned; it is not a defence against a forged signing block, and
  it does not replace the install-time check by Android or the client's SHA-256 check. The operator
  supplies the expected SHA-256 from a trusted source (the GitHub release).
- Fingerprint of the official builds (a fork signs with its own key and pins its own): `2f01dfc71f5792227ced8c9a3195670c3f83368d2e02b2584e78cc69744b4a9d`.
- The APK is served over the same transport as the rest of the API: use TLS or a trusted tunnel off
  loopback (see Security notes).

### Publishing a release

1. Download the release asset `.apk` and its `.sha256` from the GitHub release of the tag
   `android-vX.Y.Z` into a scratch directory outside the repository.
2. Check that the `.sha256` file belongs to that `.apk` (`<hex>  <name>`; the CLI recomputes the hash).
3. First release only: add `--pin-cert 2f01dfc71f5792227ced8c9a3195670c3f83368d2e02b2584e78cc69744b4a9d`.
4. Run, against the checkout that runs the mobile API:
   `python -m m3m3.mobile_api publish-apk <file>.apk --version-name X.Y.Z --version-code N --sha256-file <file>.apk.sha256 --repository-root R [--state-dir S]`
   (add `--mandatory` only for API-incompatible changes; `--minimum-version-code` to force older
   clients; `--notes "..."`).
5. Verify with `updates list`; a running server picks the release up immediately (no restart). To pull
   a release: `updates withdraw N`.
