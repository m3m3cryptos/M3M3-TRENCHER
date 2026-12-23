# Solana Live Wallet Activity Feed V1

## Purpose and boundary

The V1 feed discovers standard Solana transactions from an explicit wallet and
persists exact wallet-level economic deltas. Its pipeline is:

`wallet -> getSignaturesForAddress -> getTransaction -> SolanaTransactionEvidenceV1 -> project_solana_wallet_deltas -> SolanaWalletActivityObservationV1`

The feed records evidence. It does not select target or quote assets, classify
BUY or SELL, identify a venue or protocol, value assets, calculate PnL, enrich
from external services, or submit transactions. Those decisions belong to a
later Trade Detection layer.

**NO CHAIN-SPECIFIC SEMANTICS ABOVE THE CHAIN ADAPTER BOUNDARY.**

## Standard RPC acquisition

`SolanaWalletActivityRpcV1` permits only the read-only methods
`getSignaturesForAddress`, `getTransaction`, and optional `getVersion`. The
default endpoint is the unauthenticated Solana public mainnet endpoint when
`SOLANA_RPC_URL` is unset. Core operation requires no paid provider, API key,
GMGN, FOMO, or Solscan.

Every request has a finite timeout and a fixed retry budget. HTTP 429, server
errors, timeouts, and transport errors receive capped exponential backoff with
small jitter. Provider error text and endpoint URLs are absent from output.
The maximum discovery and explicit backfill sizes are both 100 signatures.

V1 polls over HTTP. It has no WebSocket subscription and no unbounded retry or
poll loop inside the discovery function. The `run` command calls the bounded
function repeatedly and defaults to a ten-second interval.

## Bootstrap and polling

Without `--backfill-limit`, a wallet and commitment with no cursor uses
FROM_NOW bootstrap. It requests only the newest signature, stores that position,
and does not retrieve or emit historical transactions. The next poll passes the
stored signature as `until`, so discovery contains only newer activity.

`--backfill-limit N` explicitly retrieves at most `N` recent signatures. It is
the only historical bootstrap mode. The feed refuses values above the hard
ceiling. A resume page that fills its configured bound is treated as possibly
incomplete: the feed fails without moving the cursor, preventing a truncated
range from silently losing activity.

Solana returns signature history newest first. The feed deduplicates that list,
then reverses it before requesting transactions and building observations. A
completed range therefore reaches storage oldest to newest. The cursor advances
to the newest discovered signature only after every required transaction in the
range has parsed and projected successfully.

## Finality and cursor identity

Supported commitments are `confirmed` and `finalized`; `confirmed` is the
default. `processed` is rejected. Each observation stores the commitment used
to acquire it, and a confirmed observation is never represented as finalized.

Cursors are isolated by `(chain, wallet_address, commitment)` and contain the
newest signature, newest slot, and UTC update time. A temporary discovery or
transaction RPC error leaves both the cursor and the new observation batch
unchanged. Local timestamps never determine the chain position.

## Observation contract

`SolanaWalletActivityObservationV1` uses schema
`solana-wallet-activity-observation/v1`. Its deterministic identity is derived
from schema, chain, explicit wallet, and signature. It preserves slot, nullable
block time, success or failure, transaction version, requested commitment,
signer and fee-payer roles, evidence ID, raw evidence hash, raw and fee-adjusted
native deltas, observation time, and a source identifier.

Asset entries are descriptive wallet deltas only. Each nonzero entry records
NATIVE or SPL kind, optional mint identifier, signed raw integer, decimals,
exact decimal string, contributing token accounts, explicit ownership status,
and token-account lifecycle states. The adapter reuses
`project_solana_wallet_deltas()` and the existing mint consolidation. It uses no
floating-point arithmetic. Zero native movement remains visible in the native
observation fields but is omitted from the nonzero asset list.

A failed on-chain transaction remains observable with `success=false` and all
evidence and deltas available from the standard response. An RPC failure is not
an on-chain failed transaction and creates no processed observation.

## Persistence, deduplication, and recovery

`SolanaWalletActivityStoreV1` owns a dedicated SQLite database. It refuses a
database containing unrelated tables and never touches WalletEventStoreV1,
Shadow/Fusion, Campaign Supervisor, or another application database.

`wallet_activity_observation` is append-only. Its unique chain, wallet, and
signature identity makes replay and restart idempotent while permitting the same
signature to be observed independently for two explicit wallets.
`wallet_activity_cursor` is mutable by design. A poll inserts its complete
observation batch and updates the corresponding cursor in one SQLite
transaction. An interruption before commit leaves the prior cursor available
for a safe retry.

The observation points to immutable parsed evidence through `evidence_id` and
`raw_evidence_hash`; the acquisition source identifier contains a hash of the
standard RPC response rather than the RPC endpoint.

## CLI

Run one FROM_NOW bootstrap or resume poll:

```text
python -m m3m3.ingestion.solana.wallet_activity_v1 once --wallet <wallet>
```

Run an explicit bounded backfill:

```text
python -m m3m3.ingestion.solana.wallet_activity_v1 once --wallet <wallet> --backfill-limit 20
```

Run repeated polling:

```text
python -m m3m3.ingestion.solana.wallet_activity_v1 run --wallet <wallet> --poll-seconds 10
```

Output is canonical JSON, one document per completed poll. Runtime SQLite files
belong under ignored runtime or research paths and are not repository artifacts.
