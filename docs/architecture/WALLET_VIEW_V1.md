# Wallet view V1 (owner wallets, read-only)

Status: implemented on `feat/android-v0.3.0-compat` (Android 0.3.0), requested by the owner on 2026-12-17.
Not part of the engine, campaigns, calibration or readiness. Shadow-only: it never signs, swaps, orders or
moves funds.

## What it shows

The Android **Wallet** tab shows the wallets bound to the owner's GMGN API key (`portfolio info`, Solana
only) plus the public addresses each mobile account adds from the app (its own list, at most 5; the
collector follows at most 5 wallets in total, key wallets first). On 2026-12-19 GMGN returned
no wallet bound to the owner's API key, so in practice the list comes from the app: total value, a curve of the total value across collected snapshots, period PnL
(1d / 7d / 30d / all, `portfolio profits`), SOL cash balance, open token positions, recent activity
(`portfolio activity`) and stats (7d / 30d, `portfolio stats`). It has no deposit, send, swap or order
action.

## Hard boundaries

- **No signing material.** `portfolio holdings` is never called: GMGN requires `GMGN_PRIVATE_KEY` for it, the
  key that also enables swaps and orders. Open positions come from the public Solana RPC
  (`getBalance`, `getTokenAccountsByOwner`, both programs SPL Token and Token-2022) with prices from GMGN
  `token info`. `GMGNClient` removes `GMGN_PRIVATE_KEY` from the child environment in any case.
- **Allowlists.** GMGN: `portfolio info|stats|profits|activity` and `token info` only, always `--raw`.
  RPC: `getBalance` and `getTokenAccountsByOwner` only. Anything else raises before any call.
- **Never during a campaign.** The collector reads the repository's run index and refuses (exit 3, writes
  nothing) while any run is not `CLOSED` or `HISTORICAL`, i.e. LIVE or UNKNOWN, and when the index cannot be
  read (fail closed). It also lists every run root itself: a directory the index does not account for (the
  index skips a run whose `contract.json` it cannot read, and such a run may be LIVE) or a root it cannot list
  refuses too (`RUN_NOT_IN_INDEX`, `RUN_ROOT_UNREADABLE`). Only a `<campaign>-<chain>` folder outside the
  campaign root, for a campaign folder that exists and is indexed, counts as part of that campaign (same rule
  as the dashboard). The check is repeated before every GMGN and RPC call and once more before writing, so a
  campaign that becomes visible mid-collection stops it with no output. The guard cannot see a campaign that
  starts during the final write (milliseconds) or starts and closes between two calls; real exclusion would
  need the campaign start to take a lock the collector also takes (not in this change).
  GMGN and RPC budget belong to campaigns. Rehearsals or campaigns in another repository root are not visible
  to it: run it only from the root that hosts the campaigns.
- **One collector at a time.** An OS file lock (`collector.lock`, released by the kernel when the process
  exits) is held for the whole run; there is no age-based takeover, so a slow run is never joined by a second.
- **Bounded.** At most 60 GMGN calls per run, paced at one every 6 s (the free plan allows about 10 per
  minute; a first real run on 2026-12-19 at one per second hit the limit after 7 calls); a GMGN rate limit stops every further
  GMGN call (no retry) and the snapshot is `PARTIAL`. At most 20 tokens are priced per wallet.
- **Nothing invented.** A value that was not obtained stays null with a reason in `errors`. A position
  without price has no value. The positions subtotal and the wallet total are null, and the snapshot is
  `PARTIAL`, unless every part is known: SOL cash, both token-account lookups (a failed lookup, a response
  without an account list or an unparseable account makes the holdings unknown) and the price of every held
  token (`PRICE_MISSING:<n>`, `PRICE_NOT_REQUESTED:<n>` beyond the 20 priced). A token balance is raw /
  10^decimals (raw a u64, decimals 0-255). For legacy SPL accounts `uiAmountString` must equal it exactly;
  for Token-2022 accounts it is the balance (scaled-UI and interest-bearing mints legitimately differ) as long
  as it agrees on zero/non-zero. A negative, non-finite or underflowing value, or a per-mint sum that
  overflows, makes the holdings unknown. A partial sum is never shown or charted as a value. A GMGN rate limit is recognised in
  the payload (`code` 429, a 429 or rate-limit message), in stderr, or in stdout after a failed exit (a
  successful response's stdout is data and is never scanned); a response that is not JSON also stops further
  GMGN calls.
- **Own files only.** `var/wallet-view/latest.json` (atomic replace) and `history.jsonl` (append, trimmed to
  5000 lines) under the repository root, git-ignored. No campaign store, no `data/`. The directory is fixed
  (there is no `--output-dir`); a symlink or junction anywhere on the path, a `..` component, or a linked or
  hard-linked file (including `collector.lock`) refuses the run (`UNSAFE_OUTPUT_PATH`). All checks run again
  just before the first write, and new files are created exclusively (removed if writing fails), so a planted
  link is never followed and a refusal never leaves a half-published snapshot. A local process that can write
  inside the repository and swaps a directory in the instant between that check and the write is out of scope
  (it could edit the code too).
- **The mobile API stays read-only for data.** `GET /api/v1/wallet` (bearer, not run-scoped) reads the last
  snapshot (size-capped; a link on the path gives `UNAVAILABLE` / `UNSAFE_PATH`) and never calls a provider.
  Each account sees the key's wallets (`source: gmgn_key`) and the wallets of its own watchlist only, and for
  a watched wallet only the snapshot and history points of collections that read the watchlist strictly after
  that account added it (microsecond stamps; the collector takes its read time under the same lock that
  stamps and publishes an addition, and a collection that read the list earlier never counts, however late it
  finished), so adding a known address never reveals that another account followed it earlier. The
  `snapshot_status` and `WALLETS_NOT_COLLECTED:<n>` it sees come from its own wallets, the key's wallets and
  snapshot-wide errors only; how many other accounts' wallets did not fit is never shown. Hard-linked files
  are not read. There is no route to trigger a collection.
- **The watchlist is the only non-auth write** (owner request, 2026-12-19). `POST /api/v1/wallet/watchlist`
  with `{"action": "add"|"remove", "address": "<public address>"}` (bearer, JSON, body at most 4 KiB) edits
  the caller's own list in `var/wallet-view/watchlist.json`
  (`{"version": 2, "users": {account: [{"address", "added_at_utc"}]}}`, `added_at_utc` a canonical UTC stamp
  with microseconds),
  re-read and replaced atomically under an inter-process lock, so concurrent API processes never lose an
  accepted address. Only an address that decodes to exactly 32 bytes is accepted, so a private key (64 bytes)
  or a seed phrase is always rejected (`INVALID_ADDRESS`); at most 5 per account (`WATCHLIST_FULL`). A file
  that exists but cannot be read (damaged, linked, oversized, duplicate keys or entries, more than 5 entries, or
  the unreleased version-1 format of the 0.3.0 dev builds) is never treated as empty or trimmed: changes are refused with 503 `WATCHLIST_UNREADABLE` and the GET shows
  `watchlist_error`. Authentication and the rate limiters run before any body error is reported. The accepted
  request is audited before the change (no address in the audit); if that record cannot be written the
  request fails with the list unchanged. The app does not retry the POST, except one resend after refreshing
  an expired access token (a 401 is answered before any change). It never triggers a provider call: the
  collector includes the lists on its next run, taking one address from each account in turn (key wallets
  first, skipped in the accounts' lists so they never use up a turn, starting from a randomly chosen account
  each run, so none is always last) up to 5 wallets in total;
  any that do not fit, key wallets included, are recorded and reported to the accounts they belong to
  (`WALLETS_NOT_COLLECTED:<n>`, `PARTIAL`). Dev builds (`com.m3m3.trencher.dev`) never check for release
  updates, neither automatically nor from the Ajustes button.

## Running it

Outside campaigns, closes and rehearsals, from the repository root that hosts the campaigns:

```
python -m m3m3.wallet_view.collector_v1 --repository-root <root>
```

Exit codes: 0 complete, 1 partial, 3 refused (campaign active or unknown, or another collector running),
4 failed. It needs `GMGN_API_KEY` and `GMGN_CLI` (as for the campaigns) and uses `SOLANA_RPC_URL` or the
public mainnet RPC.

## Known limits

- GMGN does not document the response of `portfolio info`; the parser accepts the usual envelopes and
  validates every address. A real response must be captured outside a campaign before the release.
- No per-position cost basis or PnL (that list needs the signing key).
- The curve only exists once at least two snapshots have a known total.
- The tab loads like the other tabs, once the app has a run selected.
- A dev-build `watchlist.json` from before 2026-12-24 (version 1, no accounts, or version 2 without a
  microsecond `added_at_utc`) must be removed by hand; the addresses are then added again from the app.
- Run-scoped views served from the shared dashboard read model (`status`, `cycle-profile`) still read campaign
  files without the link check that `reference-coverage`, `replay-evidence` and `campaign-contract` now apply.
  This predates the Wallet tab and needs its own reviewed change to the read model.
