# M3M3 Android app (`apps/mobile`)

[Connection guide](../../START.md) · [Conexión en español](../../START.es.md)

Read-only remote cockpit for a user-controlled M3M3 backend. React Native + Expo (SDK 58) + TypeScript (strict).
The mobile API is served by `m3m3-mobile-api`.

**Shadow-only.** The app does not trade, sign, hold keys, control runtimes or change server settings. The only
non-GET requests it can make are `auth/login`, `auth/refresh` and `auth/logout` (enforced by code and by a static test).

## What A3 (app base) contains

- Expo project, package `com.m3m3.trencher`, app name "M3M3", Spanish UI, no EAS, no Expo cloud services,
  no `expo-updates`, no analytics or crash-reporting dependencies.
- **Connection screen**: Servidor (`host[:port]`), Usuario, Contraseña, switch "Usar SSL (HTTPS)" (off by default).
  Flow: `GET /api/v1/capabilities` (shows server, `api_version`, `instance_id`, tls) -> `POST /api/v1/auth/login`.
- **Secure storage** (`expo-secure-store`, Android Keystore): refresh token and connection profile only.
- **API client** (`src/api/`): typed fetch wrapper, timeout, Bearer, typed errors, `Retry-After`, single-flight refresh.
- **Connection state machine** (`src/connection/machine.ts`, pure TypeScript) and a controller around it.
- **Shell UI**: bottom tabs Inicio / Actividad / Tokens / Ajustes. Inicio, Actividad and Tokens are placeholders;
  Ajustes shows server, `instance_id`, API version, app version + git commit, theme toggle, "Cerrar sesión" and the
  "Solo lectura" state.
- **Design**: same tokens as the web dashboard (`src/theme/tokens.ts`), native components, JetBrains Mono bundled.
- **Tests**: Jest (`jest-expo`), including the CSS parity test and the no-writes static test.

## What A4 (data screens) adds

All data comes from the mobile API through `ConnectionController.request()`; no new
fetch call site exists (`__tests__/no-writes.static.test.ts` and `__tests__/data-layer.static.test.ts` enforce it).
Wire types are in `src/api/types.ts`, lenient parsers in `src/data/parsers.ts`, view models in `src/data/model.ts`.

| Screen | Endpoints | What it shows |
|---|---|---|
| Run context bar (top of every data screen) | `GET /runs` | selected run id + state chip (`LIVE/CLOSED/HISTORICAL/UNKNOWN`), "Cambiar" opens a run sheet, "último dato hh:mm:ss" and the `OFFLINE`/`STALE` marker |
| Inicio | `status`, `readiness`, `providers` (+ `runs`) | pulse (run/system/runtime state, last activity, counts, ledger/replay, frontier, safety flags, component health), readiness (verdict, blockers, sufficiency gaps, coverage per component), provider health (state, success ratio, attempts/failures/rate limits, observations as "aportación", last success, p50 latency). Pull-to-refresh |
| Actividad | `activity?limit=200` | event feed, filter chips by `category` (DISCOVERY, EVIDENCE, PROVIDER, DECISION, RISK, OUTCOME, SYSTEM, ERROR, as the payload lists them), time, component, status, reason codes; events with a `token` open the detail |
| Tokens | `tokens?limit=100` | symbol + the server's short address (shown as sent), chain, decision/risk chips, evidence completeness (`coverage` + `component_statuses` counts), freshness; client-side search by symbol/name/address; one row per token (newest evaluation) |
| Detalle de token (stack, `app/token/[id].tsx`) | `tokens/{id}` | identity, run + evaluation time, decision, risk, score/confidence/probability/coverage/freshness, WHY reason codes as chips, market and insights, 12 component cards (market, liquidity, activity, holder, wallet, developer, lineage, migration, security, fusion, decision, risk) in the web's colours, a collapsible provenance/temporal section, https links only when the payload provides them |

Every request carries the selected `run_id`. Choosing another run aborts all in-flight requests (one shared
`AbortController` per run epoch), clears the in-memory cache and ignores late responses of the old run
(`src/data/runStore.ts`, pure and unit tested). By default the app follows the server's preferred run; once the user picks one,
that choice is kept until the run disappears.

### Missing data semantics

`null` in a view model means MISSING (absent or ill-typed in the payload). It is never shown as 0, blank or "N/A".
`MISSING`, `PARTIAL`, `DEGRADED`, `PENDING` and `UNAVAILABLE` render as chips that carry their own text and a distinct glyph
(`∅ ◐ ▼ … ⊘`) with a dashed border, so colour is never the only cue (`src/data/status.ts`). Unrecognised status text becomes
`UNKNOWN` (the raw text is kept next to it). Colours follow the web `tone()`: bad (red) > warn (amber) > good (green) > neutral.
Campaign readiness (`source_schema_version = m3m3-prospective-calibration-readiness/v1`) is labelled "Avance de campaña (no es un
veredicto)", as the web does. Fixture payloads (`fixture_synthetic`) are flagged "DATOS SINTÉTICOS".

### Polling policy

`shouldPoll({ appState, focused, runState })` (`src/data/polling.ts`) is true only when the app is `active` AND the screen is
focused AND the selected run is `LIVE`; then the focused screen refreshes every 10 s (and once when polling starts). In every other
case (background, another tab, `CLOSED`/`HISTORICAL`/`UNKNOWN` runs) data is refreshed by the user only (pull-to-refresh, "Reintentar").
There is no background polling. The only automatic non-polled loads are the first load of a screen, a reload after a run switch, and
the run index when the session starts or the app returns to the foreground. Request budget: Inicio makes 4 requests per tick
(runs, status, readiness, providers), well inside the server's 120 requests/min per session.

### Cache, stale and offline behaviour

The cache is in memory only (never written to disk) and is dropped on logout, instance change and run switch. A failed refresh keeps the
last data. `computeFreshness` (`src/data/freshness.ts`) decides the marker: connection `OFFLINE` -> `OFFLINE`; connection `DEGRADED` or the last
refresh failed -> `STALE`; a `LIVE` run's data older than 30 s (polling paused) -> `STALE`; otherwise current. "Último dato hh:mm:ss" is always
shown, and cached data is never presented as current when the marker is on. The A3 connection banner now sits above the navigator and
owns the top safe-area inset; screens below it skip that inset (`src/ui/insets.ts`), which fixes the doubled inset.

### Accessibility

Interactive rows and buttons are at least 44 dp (48 dp by default), have `accessibilityLabel`/`Role`/`State`, system font scaling is
honoured (capped at 1.6x), the run sheet respects reduced motion (no slide) and the app adds no other animation.

### Test fixtures

`__tests__/fixtures/mobile-api-fixture.json` holds the responses of `FixtureReadModelV1` (what `m3m3-mobile-api serve --mode fixture` serves) for the
endpoints that `src/m3m3/dashboard/fixture_v1.json` alone cannot produce (runs, activity, token detail panels, per-run status). The tests also read
`fixture_v1.json` itself from the repository root. Regenerate from the repository root with:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src python3 - <<'PY'
import json
from m3m3.dashboard.fixture_v1 import FixtureReadModelV1 as F
live, closed = F(run_id=F.LIVE_RUN_ID), F(run_id=F.CLOSED_RUN_ID)
tid = live.tokens()["tokens"][0]["id"]
out = {"_comment": "Generated from m3m3.dashboard.fixture_v1.FixtureReadModelV1 ...", "runs": live.runs(),
       "live": {k: getattr(live, k)() for k in ("status", "readiness", "providers", "activity", "tokens")} | {"token": live.token(tid)},
       "closed": {k: getattr(closed, k)() for k in ("status", "readiness", "providers", "activity", "tokens")}}
json.dump(out, open("apps/mobile/__tests__/fixtures/mobile-api-fixture.json", "w"), indent=1, sort_keys=True)
PY
```

## What v0.2.0 adds (UI fixes and self-updater)

**UI fixes** (from the on-device test of v0.1.0):

- One shared `Row` component (`src/ui/components.tsx`, decision in `src/ui/rowLayout.ts`) is used by every label/value pair. Labels never break inside
  a word: the row stays "label left, value right" only while the longest label word and the value fit (the font is monospaced, so widths are
  computed, not measured); long values (addresses, hashes, ids, run names, more than 28 characters), a font scale of 1.3x or more, or a label wider than
  half the row stack the label above the value.
- The run bar and the run sheet show the full run id on up to two lines (tail ellipsis only) plus a chain tag. The runs payload has no chain
  field (`logical_roots` are server file-system paths and are not shown), so the tag comes from the id suffix: `-robinhood`, `-solana`, and
  "principal" for an unsuffixed id that is the root of such siblings (`src/data/runLabels.ts`). A standalone run gets no tag.
- Run list fragments the payload does not carry are omitted (no `MISSING` inside a sentence). `MISSING` chips stay in data cards.
- Timestamps use `formatSmartTime`: `hh:mm:ss` for today (device local time), `dd/mm hh:mm:ss` otherwise. Used by Actividad, "Último dato", Inicio, token cards.
- "Procedencia y tiempos" groups provenance by prefix (Adaptadores, Políticas, Fuentes, Contexto de riesgo, Otros), shows the short name (after the last
  `:` or `.`) and keeps the full key behind long-press and the accessibility hint (`src/data/provenance.ts`).

**Self-updater** (contract: `GET /api/v1/mobile/android/update?current_version_code=` and `GET /api/v1/mobile/android/apk/<versionCode>`):

| Piece | Where | Notes |
|---|---|---|
| Check | `src/update/controller.ts`, `src/update/parse.ts`, `src/state/UpdateProvider.tsx` | Through `ConnectionController.request` (a GET). After login or session restore, and when the app returns to the foreground if the last check is older than 6 h. Parsing validates package, sha256 (64 hex), sizes, `version_code` > own, `download_path` exactly `/api/v1/mobile/android/apk/<code>`. Malformed answers and 404 (older servers) are logged and ignored. |
| Mandatory rule | `isMandatoryUpdate` | `available` and (`latest.mandatory` or own `versionCode` < `minimum_version_code`). Shows a blocking screen (notes, progress, "Actualizar", "Cerrar sesión"); the navigator is not mounted until updated. |
| Optional update | `src/ui/UpdateUi.tsx` | Dismissible banner "Nueva versión X disponible" and a card in Ajustes (notes, size in MB, "Descargar e instalar"). On a metered network the card says "Se descargarán N MB con datos móviles"; it never blocks. |
| Download | native, `modules/m3m3-updater` | Authenticated GET with the Bearer token (refreshed first through the single-flight logic), to the app cache directory, with progress, cancel and `Range` resume (`.part` file). Wi-Fi and mobile data are both allowed. |
| Verify | native + JS | size equals `size_bytes`, streaming SHA-256 equals `sha256` (hashed natively), then package name, `versionCode` and signing certificate of the APK are compared with the installed app (and with `signing_cert_sha256` when the server sends it). Any mismatch deletes the file and shows an error; install is never called. |
| Install | native, `PackageInstaller` session | The bytes streamed into the session are hashed again and compared with the announced SHA-256 and size before `commit` (mismatch: session abandoned). Silent update is attempted from the second self-update on Android 12+ (`USER_ACTION_NOT_REQUIRED` plus the `UPDATE_PACKAGES_WITHOUT_USER_ACTION` permission); it is device dependent, and otherwise the system confirmation is launched. The status receiver is registered not-exported on every API level, the PendingIntent carries a random per-session nonce and the session id (anything else is ignored), and the system's confirmation intent is launched only if it resolves to a system app, with URI-grant flags stripped. A confirmation blocked in the background stays pending and is launched when the app returns to the foreground. Result arrives as events (`pending`, `success`, `failure`, `aborted`); with no status for 120 s the install fails as resumable, and "Abrir confirmación" / "Reintentar" are offered while waiting. |

Why the download is native and not `fetch` or `expo-file-system`: the APK is about 90 MB, so it must be streamed to disk, resumed with `Range` after
interruptions on mobile data, hashed without reading it into JS, and cancelled. `fetch` in React Native buffers whole responses, and `expo-file-system`'s
resumable download is not dependable for header-authenticated Range resumes on Android. A native `HttpURLConnection` loop does all of it in about 150 lines,
adds no dependency, and keeps `src/api/client.ts` as the only JS call site of `fetch`.

The native module (`modules/m3m3-updater/`, Kotlin, Expo Modules API, autolinked) has no other capability: no shell, root or device admin. Its functions
only accept paths inside `cache/m3m3-update`, the downloader performs GET only and never follows redirects (the token never leaves the server the user typed),
and the module manifest adds only `ACCESS_NETWORK_STATE` (to tell Wi-Fi from metered data). The app config adds `REQUEST_INSTALL_PACKAGES`; the blocked
permissions list is unchanged. `__tests__/updater.static.test.ts` pins all of this, and `__tests__/data-layer.static.test.ts` lists `UpdateProvider` as the
third state file that forwards `request()` (for the update check).

Read-only rule, restated: the update check is a GET through `ConnectionController.request`; the APK download is a GET of
`/api/v1/mobile/android/apk/<code>` obtained from `ConnectionController.authorizeDownload` (which refuses any other path); the only non-GET requests
remain `auth/login`, `auth/refresh` and `auth/logout`.

Update flow and the one-time permission are described in [`RELEASE.md`](RELEASE.md).

## What v0.2.1 adds (decision nucleus, logos, icons, arm64)

**Decision nucleus** (`src/ui/nucleus/`): a native port of the owner's mockup, drawn with `@shopify/react-native-skia` on the same 360x314 logical canvas
(scaled to the available width) and driven by a Reanimated clock. It shows eight signals around a sphere: `market`, `activity`, `holder`, `wallet`,
`developer`, `lineage`, `migration`, `security` (Mercado, Actividad, Holders, Wallets, Developer, Lineage, Migración, Seguridad: the seven backend
`FEATURE_COMPONENTS` plus market; liquidity is part of the market data and is not a separate signal). Where it appears: top of **Detalle de token**
(above the identity card, which keeps the address/DEX/pool details) and **Inicio** ("Último token evaluado": the newest token of the selected run from the
shared tokens-list request; "Ver detalle del token" opens it; no tokens shows the empty state).

| Piece | Where | Notes |
|---|---|---|
| State -> visual tone | `signals.ts` (`beamTone`) | `AVAILABLE` (and `VALUE`) solid beam with pulses; `PARTIAL`/`DEGRADED`/`PENDING`/`STALE` dashed beam, slower pulses; `MISSING`/`UNAVAILABLE`/unknown/absent dotted beam, dotted node border, no pulses. The node and the detail card always show the **real** status text (`MISSING` when the payload has none, the raw text when unknown); nothing is relabelled. Non-colour cues: dash pattern, border style, a status glyph on the node, text. |
| Colours | `NucleusPanel.tsx` `buildPalette` | Web palette only (`tokens.ts`, parity-tested): beam/border colour = status (cyan available, amber partial-like, muted missing); icon and detail stripe = the component colour of the existing mapping; mockup mint/aqua/lavender -> cyan/blue/violet, ice -> text, slate -> muted. Works in the light theme. |
| Layout | `layout.ts` | 8 nodes every 45 degrees on an ellipse (rx 136, ry 126 logical units), rotated by 22.5 degrees so none sits on the vertical axis. Node boxes are computed from the monospaced label width (label font 11 sp, capped at font scale 1.3) and a Jest test checks that no two overlap and all stay inside the field at 320 / 360 / 412 dp and font scale 1.0 / 1.3; the field grows in height instead of clipping a large label. |
| Drawing | `geometry.ts` (pure), `draw.ts`, `NucleusCanvas.tsx` | Rings, ticks, stars, bezier beams with travelling pulses, 17 tilted orbits with comets, breathing sphere with accent ring and the switch ripple. The static layer is recorded once per theme; the animated layer is recorded into an `SkPicture` by a Reanimated derived value on the UI thread, so the JS thread does no per-frame work. Clock: `useFrameCallback`, at most one update per 25 ms. |
| Centre | `NucleusPanel.tsx` | The token logo in a circle (allow-listed https URL only), otherwise the symbol (or the first letters of the name, or `?`) with the chain as caption. |
| Interaction | `NucleusPanel.tsx` | Each node is a button "<señal>, <estado>" (>= 44 dp); selecting one shows the signal card (status, coverage, freshness, provider, reason codes on Detalle; Inicio only has the list payload and says so). Default selection: the first signal that is not AVAILABLE, else market. Metrics strip: Decisión, Riesgo, Cobertura (+ thin bar); absent values stay MISSING. |
| Animation control | `animation.ts`, Ajustes | Panel "Animación" with "Pausar animación" / "Reanudar animación" (the same persisted switch as Ajustes > "Animación del núcleo"). The clock runs only when the switch is on, the system has no reduced motion, the app is in the foreground, the screen is focused and the panel is inside the viewport (`ViewportScrollView`, re-measured on layout and on throttled scroll). Otherwise one static frame stays on screen. |

**Token logos** (`TokenAvatar`): Tokens rows, token mentions in Actividad (symbol and logo come from the tokens-list cache), the token header and the nucleus
centre. Only `https` URLs on `gmgn.ai`, `assets.geckoterminal.com` and `coin-images.coingecko.com` are ever loaded (same list as the backend's
`TOKEN_LOGO_HOSTS`, enforced again in `src/data/logo.ts` and pinned by a test that reads the Python file; exact host match, no userinfo, no port other than 443).
The image is shown over a coloured initial badge (colour derived from the symbol with palette tokens), which stays for a missing URL, a disallowed host, a
load error and while the image loads. **Privacy:** the phone downloads each logo directly from those CDNs, so those hosts see the phone's IP address and
which logos are requested; the M3M3 server does not proxy them. Ajustes > "Cargar logos de tokens" (default on) turns this off completely: only initials are shown and
nothing is requested from those hosts. Images use `expo-image` (memory and disk cache).

**Header and navigation:** every screen starts with the M3M3 mark, "Solo lectura" with a lock, the `SHADOW` eyebrow and the title; the bottom tabs have Lucide icons
(the text labels stay). Icons are Lucide (ISC), see [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md).

**arm64-only APK:** `plugins/withArm64Only.js` sets `reactNativeArchitectures=arm64-v8a` and an app `abiFilters 'arm64-v8a'`; the release workflow checks the finished APK.
It also builds a separate x86_64 APK for emulators. See [`RELEASE.md`](RELEASE.md).

New dependencies: `@shopify/react-native-skia` 2.14.0, `react-native-reanimated` 4.7.1 and `react-native-worklets` 0.13.0 (both were already in `node_modules` as
transitive packages and are now direct), `react-native-svg` 15.16.0, `expo-image` ~58.0.18, `lucide-react-native` 1.72.0 (all from the SDK 58 bundled versions except Lucide, which Expo does not pin), and `expo` ~58.0.25 (patch bump required by `expo-doctor`).

## What v0.3.0 adds (V1 campaigns, read-only)

- **Admisión** tab: Solana scope chip; close evidence shown literally and kept apart: the close certification
  ("Certificación de cierre", the server's B07 `certification_verdict` PENDING / PASS / FAIL; "no disponible" when the
  campaign has none; "inconsistente" when the two copies in one status payload differ; never derived from CLOSED,
  COMPLETE or MATCH), lifecycle and finalization, the close replay (global and per chain), the offline replay ("no
  disponible" until one is linked), ledger and reason codes; readiness stays on its own screen. The frozen admission
  profile (id, digest, digest verification, filters); the funnel with filter reasons from the candidate register
  (discarded tokens are shown aggregated by reason in 0.3.0, not one by one); the paged list of admitted tokens with
  market cap and FDV as separate labelled values, liquidity, pool age and bases; cycle profile.
- Coverage rows that fail the server's consistency checks (or whose covered + unknown misses the denominator) are
  never shown as results: a warning, the reasons, and the published values under a closed "Diagnóstico" section
  without percentages. The app never computes a percentage the server did not publish.
- **Precios y resultados** screen (from Admisión): the three coverage metrics (known outcome, price, economic) side by
  side over their shared `matured` denominator, never merged, plus the outcome reference (eligible, evaluable,
  missing causes). Outcome labels are labels, not decision accuracy and not a return measure.
- Token detail: V1 provenance per component (source, fetched, available, materialized, snapshot, MISSING with cause)
  and the market state at admission.
- The decision nucleus is server-driven: it draws the components the payload sends (8, 9, fewer, unknown ones),
  lists missing core ones as text and moves anything past 10 into a text list.
- Offline start: with a stored session the app stays signed in and shows OFFLINE (instance unverified, no requests
  until the server answers). Only a refused refresh token (`INVALID_REFRESH_TOKEN`) ends the session.
- Legacy runs keep working; V1 screens say the run has no V1 provenance (V1 routes answer 404 `V1_ONLY`).
- **Wallet** tab: the owner's wallets bound to the GMGN API key, read-only, from the last collector snapshot
  (total value, curve across snapshots, period PnL, SOL cash, positions, activity, stats; no deposit, swap or
  order action). Public addresses can be added or removed from the tab (the only non-auth POST the app makes;
  never a key). See `docs/architecture/WALLET_VIEW_V1.md`.

### V1 fixtures

`__tests__/fixtures/v1/<case>/<route>.json` and `__tests__/fixtures/legacy/fixture-v1/` are the real responses of the
mobile API over synthetic campaigns (every `_meta.json` carries `synthetic: true` and lists hand-crafted parts).
Regenerate with (from the repository root, Python 3.12 venv with `pip install -e ".[test]"`):

```
python scripts/mobile/generate_v1_fixtures.py
```

## Run locally

```bash
cd apps/mobile
npm ci
npx tsc --noEmit        # typecheck
npx eslint .            # lint
npx jest                # tests (no device needed)
EXPO_NO_TELEMETRY=1 npx expo start   # Metro dev server
```

Expo Go ignores this project's native build configuration (notably the cleartext-HTTP setting below), so plain-HTTP
connections to a LAN/VPN address may fail there. Use a **development build** instead:

```bash
# Local only. Generates android/ (git-ignored). Needs the Android SDK + JDK; not part of A3's CI.
# Without M3M3_VERSION_NAME this is a dev build: 0.0.0-dev, package com.m3m3.trencher.dev, name "M3M3 DEV",
# so it installs next to the release app; dev builds never check for release updates (a release APK cannot
# replace them, so a mandatory offer would block the app).
M3M3_GIT_COMMIT=$(git rev-parse --short HEAD) npx expo prebuild --platform android
cd android && ./gradlew assembleDebug
```

Never commit `android/`, `ios/`, `.expo/` or `dist/` (see `.gitignore`). `npx expo export --platform android`
is a quick way to check that the JS bundle builds. Set `EXPO_NO_TELEMETRY=1` when running Expo CLI commands
(the CLI's own telemetry is a dev-machine matter; the app ships none).

`app.config.ts` injects `extra.gitCommit` from the environment variable `M3M3_GIT_COMMIT` (default `dev`); Ajustes shows it.

## Layout

```
apps/mobile/
  app.config.ts            Expo config (package, cleartext, blocked permissions, extra.gitCommit)
  app/                     expo-router routes: connect, (tabs)/{index,activity,tokens,settings}, token/[id]
  assets/fonts/            JetBrains Mono (OFL 1.1, license in OFL.txt)
  src/api/                 client.ts (fetch wrapper), errors.ts, types.ts, url.ts (server input parsing)
  src/data/                pure data layer: parsers, view models, status mapping, polling policy, freshness, run store
  src/connection/          machine.ts (pure state machine), controller.ts (side effects), profile.ts
  src/storage/             secureStorage.ts (expo-secure-store wrapper)
  src/update/              self-updater: contract parser, download state machine, controller (pure, unit tested)
  modules/m3m3-updater/    local Expo module (Kotlin): resumable download, SHA-256, APK identity check, PackageInstaller
  src/theme/               tokens.ts (CSS parity), ThemeProvider.tsx
  plugins/                 withReleaseSigning.js, withArm64Only.js (Expo config plugins)
  src/ui/ src/state/       components, data widgets, banner, BrandHeader, TokenAvatar; ConnectionProvider, RunProvider, PreferencesProvider, data hooks
  src/ui/nucleus/          decision nucleus: signals/layout/geometry/animation (pure), draw.ts + NucleusCanvas.tsx (Skia), NucleusPanel.tsx
  src/i18n/es.ts           Spanish strings
  __tests__/               Jest suites
```

Navigation: **expo-router**. It is the Expo default, file-based, gives typed routes and `Stack.Protected` guards, which
express "no data screens unless signed in" directly in the root layout. React Navigation (which expo-router wraps)
would have needed the same dependencies plus hand-written guard logic.

## Connection state machine

`UNCONFIGURED -> VERIFYING_INSTANCE -> AUTHENTICATING -> ONLINE`; from `ONLINE`: `DEGRADED`, `OFFLINE`,
`SESSION_EXPIRED`, `INSTANCE_MISMATCH`, `INCOMPATIBLE`.

| Situation | State |
|---|---|
| `server != "M3M3 Trencher"` or `api_version != "v1"`, or a non-M3M3 answer (404/405/garbage) | `INCOMPATIBLE` |
| stored `instance_id` differs from the server's | `INSTANCE_MISMATCH` (blocks; only "Confiar en la nueva instancia" or disconnect leave it; trusting clears the session and re-logs in) |
| fetch rejected / timeout | `OFFLINE` (last-good time kept, never shown as current) |
| 503 `BUSY`, 429 `RATE_LIMITED`, 429 `LOGIN_LOCKED`, 5xx | `DEGRADED` with retry (honours `Retry-After`) |
| 401 `UNAUTHORIZED` / `INVALID_REFRESH_TOKEN` / `INVALID_CREDENTIALS` | `SESSION_EXPIRED` |

Fail closed: unknown errors degrade, incompatibility wins over mismatch, and every data request goes through
`ConnectionController.request()`, which refuses (`BLOCKED`) unless the state is signed in. Errors that concern one
request only (`INVALID_RUN_ID`, `RUN_NOT_FOUND`, `TOKEN_NOT_FOUND`, `ABORTED`, ...) do not change the connection state.
The first successful login records the `instance_id` (trust on first use). Typing a different `host:port` is a new server
and forgets the previous expected id and stored session.

## Network / HTTP decision

Use plain HTTP only for local USB testing. Use trusted TLS for LAN connections. Android blocks cleartext by default from API 28, so `app.config.ts` enables it **explicitly** through
`expo-build-properties` -> `android.usesCleartextTraffic: true`. With "Usar SSL (HTTPS)" on, the app uses `https://` and the
standard Android trust store: no custom trust manager, no pinning, no self-signed workarounds (use a certificate trusted by the app). Without SSL, credentials and tokens travel in clear text on the
network path. `allowBackup` is off and unneeded permissions are blocked, so the Keystore-backed token is not exported by backups.

## Secure storage rules

- Stored in `expo-secure-store`: the **refresh token** and the **connection profile** (`server`, `ssl`, `username`,
  `expectedInstanceId`). Also the theme preference (not secret).
- **Never stored: the password** (it exists only as a parameter of `connect()`; the form clears it when the attempt ends)
  and the **access token** (memory only). A test asserts that no write to secure storage contains the password.
- Logout calls `auth/logout` (best effort), then always wipes the refresh token locally. The profile is kept for pre-fill.

## Single-flight refresh rule

The server treats two parallel refreshes with the same refresh token as token theft and revokes the whole session.
Therefore `ApiClient` allows **at most one refresh in flight**: concurrent 401s (and a concurrent app-start restore)
await the same promise; a request whose 401 arrives after another refresh already finished simply retries with the new
token. The rotated refresh token is persisted **before** the new access token is used. Refresh is never auto-retried.
`INVALID_REFRESH_TOKEN` -> `SESSION_EXPIRED` for every waiter (stored token wiped). Transport or `BUSY` errors during refresh
keep the session. Tested with 5 concurrent 401s -> exactly one refresh call.

## Design

`src/theme/tokens.ts` holds the colours of `src/m3m3/dashboard/static/styles.css` (`:root` dark and
`:root[data-theme="light"]`) and the `.component-*` mapping. `__tests__/theme-parity.test.ts` parses the CSS and fails on any
difference. Sizes are mobile-legible (min 12 sp, system font scaling honoured and capped at 1.6x), touch targets >= 48 dp,
reduced motion is respected (`useReducedMotion`), and controls carry accessibility roles and labels. JetBrains Mono is
SIL OFL 1.1 (`assets/fonts/OFL.txt`).

## Dependencies that talk to the network

None at runtime besides the M3M3 server the user types in, **except token logos (v0.2.1)**: the phone fetches each logo image straight from `gmgn.ai`,
`assets.geckoterminal.com` or `coin-images.coingecko.com` (nothing else is allowed), which see its IP address; switch it off in Ajustes > "Cargar logos de tokens".
No telemetry, analytics, crash reporting or third-party update service. (Since v0.2.0 the app can download its own
APK, but only from that same server, through the authenticated `/api/v1/mobile/android/apk/<code>` route.)
(`expo-asset` contains the constant `classic-assets.eascdn.net`, used only for legacy hosted assets; nothing in this app
requests it.) Dev tooling (Expo CLI, expo-doctor) may contact Expo services on a developer machine.

## Releases

Signed APKs are built by GitHub Actions on `android-vX.Y.Z` tags. Keystore creation, secrets, tagging, verification and sideload: [`RELEASE.md`](RELEASE.md).

## Left for later

- Pending: an on-device pass (TalkBack, font scale 1.6x, light theme) of the A4 screens,
  which has only been verified by typecheck, lint, unit tests and `expo export`; and an on-device pass of the v0.2.1 nucleus (Skia drawing on the UI thread, frame
  rate, battery, node labels at font scale 1.3, light theme) and of the logos.
- Not provided by the mobile API (so not shown): the web's pulse rates and sparklines (`analytics`), outcome horizon coverage (`outcomes`),
  decision/risk distributions (`decisions`), engine graph and coverage timeline. The mobile API exposes only runs, status, readiness, providers, activity and tokens.
