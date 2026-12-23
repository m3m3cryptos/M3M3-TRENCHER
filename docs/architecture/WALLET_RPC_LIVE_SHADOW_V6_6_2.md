# Wallet RPC Live Shadow V6.6.2

## Purpose

The live-shadow runtime feeds real Solana read-only RPC evidence through the
validated Wallet RPC V6 pipeline. All durable effects, work state, cursors,
authority barriers, evidence, logs, reports, and replay exports remain inside
one explicit shadow root.

```text
allowlisted Solana RPC
  -> CapturingReadOnlyRpcV1
  -> Wallet RPC V6 pipeline
  -> isolated functional/work SQLite stores
  -> immutable evidence archive
  -> V6.6.1 replay bundle + telemetry JSON
```

The runtime has `mode = SHADOW` and `execution_enabled = false`. Its provider
surface contains only signature discovery and transaction hydration. Static
startup checks and a dynamic tripwire reject signer, private-key, submission,
swap, buy/sell, order, and execution capabilities.

## Isolated paths

Repository-local runs are accepted only below:

```text
data/shadow/v6_6_2/<run>/
  state/activity.sqlite3
  state/trades.sqlite3
  state/transfers.sqlite3
  state/lineage.sqlite3
  state/market-watches.sqlite3
  state/wallet-rpc-work.sqlite3
  state/campaign-state.json
  evidence/archive.sqlite3
  reports/telemetry.json
  reports/activity.jsonl
  replay/bundle.json
```

Known prospective, runtime, backup, replay, and production database paths are
rejected. The existing campaign writer barrier protects each complete cycle,
and the credential it issues is scoped to the shadow campaign-state path.

## Evidence archive

`m3m3-wallet-rpc-shadow-evidence/v1` stores provider pages, immutable signature
facts, per-wallet membership and chronology, normalized transaction evidence,
verified bootstrap boundaries, hydration failures, and snapshots of V6 stream,
generation, obligation, receipt, and lineage-scope context. Exact repeats are
idempotent. A repeated signature or evidence identity with a different payload
raises `ShadowEvidenceContradictionError`; prior evidence is not overwritten.

The deterministic exporter writes the existing
`m3m3-wallet-rpc-replay/v1` schema. Missing transaction evidence remains an
explicit `MISSING_INPUT:SOLANA_TRANSACTION_EVIDENCE` warning. Complete captures
are replayable offline with original evidence provenance preserved.

## CLI

One bounded cycle (the default bootstrap processes at most one historical
signature per seed wallet):

```powershell
python -m m3m3.campaign.wallet_rpc_shadow_v1 once `
  --shadow-root data/shadow/v6_6_2/run-001 `
  --wallet-registry data/prospective/wallet_candidates.sqlite3 `
  --wallet-limit 1 `
  --quote-native
```

Controlled loop:

```powershell
python -m m3m3.campaign.wallet_rpc_shadow_v1 run `
  --shadow-root data/shadow/v6_6_2/run-001 `
  --wallet-file cohort.json `
  --quote-native `
  --interval-seconds 10 `
  --stop-file data/shadow/v6_6_2/run-001/STOP
```

Offline export:

```powershell
python -m m3m3.campaign.wallet_rpc_shadow_v1 export-replay `
  --shadow-root data/shadow/v6_6_2/run-001 `
  --quote-native
```

The endpoint is taken from the named environment variable (default
`SOLANA_RPC_URL`) or the existing public read-only endpoint. Endpoint values
are never written to telemetry or the evidence archive.

## Restart and telemetry

Stores and evidence are opened in place on restart. The cohort and archive
metadata must match the original run. Provider facts, functional identities,
receipts, and V6 obligations are replay-idempotent; the activity log records a
`RECOVERED_AFTER_RESTART` event before the next cycle.

Solana providers treat `until` as exclusive. When that produces a
`PROVIDER_ASSUMED` sealed seed generation, the runtime uses the separately
fingerprinted signature captured by the bootstrap page to invoke V6's durable
boundary-promotion protocol. Promotion is limited to the matching `SEED`
stream; lineage boundaries are never inferred from seed evidence. Authority
commit and cursor projection occur only on a later cycle after the generation
has become `VERIFIED`.

`reports/telemetry.json` is atomically replaced after each cycle. It includes
runtime health, wallet/cycle/signature counts, obligations, generations,
boundary confidence, effects, lineage and watch counts, RPC calls/rate limits/
timeouts/retries/latency, backlog age, evidence coverage, database sizes,
last success/error, throughput, duration, and RSS.
