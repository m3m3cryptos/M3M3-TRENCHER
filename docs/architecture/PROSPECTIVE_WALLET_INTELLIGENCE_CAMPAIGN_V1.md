# Prospective Wallet Intelligence Campaign V1

Prospective Wallet Intelligence Campaign V1 continuously coordinates the
existing evidence, market-watch, Fusion, outcome, and lineage components. Its
purpose is to collect prospective real-world data. It does not decide, score,
recommend, sign, or execute trades.

```text
explicit seed wallets or enabled Wallet Candidate Registry V1 entries
  -> Solana wallet activity and live trade detection
  -> CanonicalWalletTradeV1
       -> shared TargetedMarketWatchV1 -> Shadow V1 -> Fusion V1 -> outcomes
       -> BUY root -> bounded live lineage -> transfers and child trades
```

A configured seed is only an observed wallet. It is not labelled smart, whale,
KOL, insider, or successful. V1 performs no Smart Money ranking, CME scoring,
PnL, copy decision, or common-ownership inference.

## Existing authorities

The campaign is orchestration. Trade detection and canonicalization remain in
Solana Live Trade Detection V1. Transfer evidence and attribution remain in
Downstream Token Flow and Live Downstream Lineage Watch V1. Targeted Temporal
Market Watch writes normal `GMGN:token/info` observations into Shadow V1.
Fusion V1 remains the only fused market snapshot path, and Wallet Trade Outcome
Intelligence remains the outcome authority. Canonical trade, transfer, activity,
watch, and lineage stores remain separate and authoritative.

## Shared polling

Seed wallets are deduplicated before each cycle. A cycle-local RPC wrapper
caches `SolanaTransactionEvidenceV1` by signature. The seed poller sends its
new evidence batch directly to the lineage consumer. If a seed is also an
active lineage wallet, the lineage watcher consumes that batch and does not
call `getSignaturesForAddress` again. A signature visible through several
wallets or lineages invokes `getTransaction` at most once in that campaign
cycle. The cache is discarded after the cycle.

Child wallets that are not seeds continue through the bounded shared-wallet
lineage poller. RPC failures are isolated by seed where possible. No cursor is
destroyed or advanced by a failed required persistence operation.

## Market observations and Fusion

Market traffic is opt-in. `--market-provider none` is the default and performs
no GMGN request. `--market-provider gmgn-token-info` uses the existing optional
collector. Watch identity remains shared by chain and asset, so trades from
several wallets renew one watch and append separate trigger evidence.

Fusion supports two modes:

- `external` (default): the existing Shadow Campaign Supervisor owns Fusion.
- `in-process`: one bounded `materialize_cycle()` runs after the targeted-watch
  cycle. This is useful for isolated operation and acceptance.

No alternate price database is introduced.

## Outcome readiness and no-lookahead

The campaign projects outcomes from canonical trades plus currently available
fused prices. It does not persist premature outcome rows. For each 300, 600,
and 1800 second horizon it reports:

- `pending`: the horizon has not elapsed;
- `matured`: the horizon has elapsed;
- `evaluable`: matured and Outcome Intelligence has usable coverage;
- `insufficient`: matured but anchor or forward evidence is insufficient.

Pending is not a data-quality failure. A watch created after a trade cannot
manufacture a pre-trade anchor. If an asset was already watched due to another
wallet, an earlier trade, or manual registration, its real pre-trade snapshot
can be used normally.

`OUTCOME_EVALUABLE` is an activity transition, not a per-cycle heartbeat. The
campaign reconstructs already announced `(event_id, horizon_seconds)` keys from
the append-only activity log at startup and emits each evaluable transition only
once, including across process restarts.

## Operational state and activity log

Campaign state contains only start/stop timestamps, cycle count, last successful
cycle, and error count. It does not duplicate domain stores. State writes use
an atomic replacement file. The JSONL activity log records deterministic facts
such as `TRADE_DETECTED`, `MARKET_WATCH_REGISTERED`, `LINEAGE_CREATED`,
`TRANSFER_DETECTED`, `CHILD_WALLET_ADDED`, `DOWNSTREAM_SELL`,
`MARKET_OBSERVATION`, `OUTCOME_EVALUABLE`, `RPC_RATE_LIMIT`, and `ERROR`.

Human display abbreviates addresses to `first4...last4`; persisted canonical
records retain complete addresses. Credentials, authorization headers, private
keys, and signed transactions are outside this campaign.

### Single-writer runtime guard

`run` and `once` acquire a local writer lock scoped by the canonical
`--campaign-state` path before runtime stores are opened or early configuration
is evaluated. A second writer for the same runtime is rejected with
`CAMPAIGN_ALREADY_RUNNING`; `status` remains read-only and does not require
the writer lock.

The lock records the owning PID and a random ownership token. Dead-PID locks are
reclaimed, unreadable fresh locks fail closed, and normal, Ctrl+C, and exception
shutdown paths release the lock. Windows PID inspection uses a query-only
process handle rather than `os.kill(pid, 0)`, because that call is not a safe
existence probe on Windows.

The compatibility field `lineage.active_lineages` counts lineages that are
operationally observable, currently `ACTIVE` plus `AMBIGUOUS`.
`observable_lineages`, `ambiguous_lineages`, and `expired_lineages` expose
the distinction explicitly. Downstream sell status separately reports observed,
strongly attributed, and ambiguously attributed child sells.

## CLI

The portable entry point supports `once`, `run`, and `status`:

```powershell
python -m m3m3.campaign.wallet_intelligence_v1 run `
  --wallet FLp6zRgsuVK6MwhdPafFLpJEgAt87SzSe9Cpk2ifwaaa `
  --quote-spl EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v `
  --quote-native `
  --market-provider gmgn-token-info `
  --fusion-mode external `
  --poll-seconds 10 `
  --activity-db data/prospective_activity.sqlite3 `
  --trade-db data/prospective_trades.sqlite3 `
  --transfer-db data/prospective_transfers.sqlite3 `
  --lineage-db data/prospective_lineages.sqlite3 `
  --targeted-watch-db data/prospective_market_watches.sqlite3 `
  --shadow-db data/shadow.sqlite3 `
  --campaign-state data/prospective_campaign.json `
  --campaign-log data/prospective_campaign.jsonl
```

`--wallet` is repeatable and `--wallet-file` accepts a JSON list or one address
per text line. `--wallet-registry` adds enabled candidates from Wallet Candidate
Registry V1 for `--wallet-registry-chain` (default `solana:mainnet`). The three
inputs are merged and deduplicated at process startup; registry changes made
while `run` is active require a controlled restart to change the seed set. All
paths are explicit. Ctrl+C performs a cooperative exit and records the stopped
timestamp. Production defaults remain ten-second campaign
polling, sixty-second targeted observation cadence, ten active market watches,
and the existing three-hop/twenty-wallet/24-hour lineage bounds.
