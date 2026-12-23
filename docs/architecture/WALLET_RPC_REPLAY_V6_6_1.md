# Wallet RPC deterministic replay V6.6.1

V6.6.1 is an offline shadow/replay harness. It cannot activate the production
Wallet RPC authority, project into a production legacy cursor, or select a
remote RPC client. The campaign entry point accepts only a validated replay
bundle and constructs `ReplayRpcProviderV1` itself.

## Data flow

```text
local activity DB or normalized capture (read-only)
  -> m3m3-wallet-rpc-replay/v1 bundle
  -> ReplayRpcProviderV1
  -> existing V6 discovery
  -> existing V6 hydration
  -> existing V6 obligation processing
  -> sandbox activity/trade/transfer/lineage/market-watch SQLite stores
  -> sandbox Wallet RPC work SQLite store
  -> m3m3-wallet-rpc-replay-report/v1 JSON
```

There is no signer, swap, transaction submission, live order, GMGN, Gecko, or
Internet dependency in this path. Wallet RPC discovery and hydration already
use an injected provider interface; the replay provider implements that same
interface with immutable bundle data.

## Portable input

`m3m3-wallet-rpc-replay/v1` contains a canonical bundle ID, chain,
commitment, fixed replay time, quote policy, source identity/hash, warnings,
and sorted wallet histories. Each history contains an optional verified
boundary and newest-first signature rows with history position, slot, block
time, provider metadata, normalized transaction evidence or an explicit
hydration error. Optional lineage scopes contain the lineage, members, and
the canonical root BUY required to reconstruct that scope.

The bundle ID is the SHA-256 digest of canonical JSON excluding the ID field.
Load rejects unknown/missing fields, invalid chronology, contradictory shared
signature evidence, and a mismatched bundle hash.

## Historical sources

The repository's prospective activity SQLite databases preserve normalized
activity observations and cursors but not complete
`SolanaTransactionEvidenceV1`. The read-only exporter can therefore preserve
real discovery chronology, slots, times, wallet, signature, commitment, and a
verified older-signature boundary. It marks hydration as `UNAVAILABLE` and
the report as `NOT_REPLAYABLE / MISSING_INPUT`; it does not fabricate raw or
normalized transaction evidence. Exact functional replay requires a bundle
created from a source that retained full normalized evidence, such as the
existing canonical transaction fixtures/captures.

The exporter opens SQLite with `mode=ro&immutable=1` and verifies the source
database SHA-256 before and after export. It never writes a source cursor,
authority record, or functional receipt.

## Isolation and restart

Every run requires an explicit empty output directory. All six writable
SQLite databases and the replay campaign lock live under it. Known production
paths are rejected, and repository-local output is allowed only below
`data/replay/v6_6_1`. The harness does not open a Wallet RPC authority store.

The optional restart point raises a synthetic hard interruption after one of:
discovery, hydration, a functional effect, before generation commit, or after
generation commit. Stores are closed and reopened, then the same bundle is
replayed through normal idempotency and receipt recovery. Runs continue to an
operational fixed point so newly created lineage scopes are discovered even
when budget size or interruption timing changes.

## Deterministic result

The report has per-category digests for generations, obligations, receipts,
activity, trades, transfers, lineage, market watches, and authoritative
cursors/watermarks. The aggregate semantic digest excludes harness duration,
absolute paths, runtime timestamps, functional database instance IDs,
receipt-chain hashes/sequences, and pagination-page identity. The full report
still includes all operational watermarks, timing, throughput, peak-ish RSS,
and final SQLite sizes for diagnosis.

Different page/hydration/processing budgets may change cycle count and page
identity but must converge to the same functional and semantic result.

## CLI

```powershell
python -m m3m3.campaign.wallet_rpc_replay_v1 export-activity `
  --activity-db <read-only-source.sqlite3> --bundle-out <bundle.json> `
  --wallet <address> --quote-spl <mint>

python -m m3m3.campaign.wallet_rpc_replay_v1 run `
  --bundle <bundle.json> --output <empty-replay-directory>
```

The JSON report is written to `replay-report.json`; stdout contains only the
short replay summary.
