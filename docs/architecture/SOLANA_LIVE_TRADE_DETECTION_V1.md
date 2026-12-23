# Solana Live Trade Detection V1

## Layer boundaries

Live trade detection is an optional consumer of the Solana wallet activity
feed. The four stages have different responsibilities:

1. **Activity Evidence** discovers a signature once, parses its standard
   `getTransaction` response, and projects explicit-wallet deltas.
2. **Candidate Selection** applies an explicit Solana quote policy to nonzero
   wallet deltas. It selects only when exactly one configured quote and exactly
   one non-quote asset are present.
3. **Strict Trade Classification** receives the original
   `SolanaTransactionEvidenceV1`. The existing classifier remains responsible
   for direction, ownership, exact arithmetic, transfer correlation, ephemeral
   accounts, extra assets, failures, and conflicts.
4. **Canonical Trade** is created only for a strict BUY or SELL by the existing
   `canonicalize_solana_wallet_trade()` adapter.

Activity Evidence != Candidate Selection != Strict Trade Classification !=
Canonical Trade.

**NO CHAIN-SPECIFIC SEMANTICS ABOVE THE CHAIN ADAPTER BOUNDARY.**

## Explicit quote policy

`SolanaTradeDetectionPolicyV1` is chain-specific and contains the complete set
of permitted quote assets. Quotes can be native SOL, explicit SPL mints, or
both. There is no built-in stablecoin list and the detector does not assume
USDC, WSOL, or any other mint is a quote.

The CLI configures this policy with repeatable `--quote-spl <mint>` and optional
`--quote-native`. The default signer gate requires the monitored wallet to be a
transaction signer. The policy models this gate explicitly so a later actor or
executor attribution version can choose a different setting without changing
the strict classifier.

## Conservative candidate selection

The detector considers only nonzero economic asset deltas explicitly attributed
to the monitored wallet. Exactly one active asset must match the quote policy,
and exactly one remaining asset must exist. Candidate selection assigns those
roles but does not inspect signs or choose BUY or SELL.

Missing candidates produce `NO_CANDIDATE`. Multiple quote or target candidates
produce `AMBIGUOUS`. The detector never tests alternative combinations until a
classification succeeds. A failed transaction and a non-signer wallet are
explicit safe results. If the strict classifier returns `UNKNOWN`, the detector
emits `CLASSIFIER_UNKNOWN` with the classifier reason codes and creates no
canonical trade.

## One acquisition and cursor safety

For every discovered signature, the integrated pipeline calls `getTransaction`
once. The same in-memory evidence object feeds both
`observe_solana_wallet_activity()` and `detect_solana_live_trade()`. The
detector never performs RPC acquisition.

The activity feed exposes an optional pre-commit batch processor. Activity-only
operation omits it and behaves as before. Live trade orchestration uses it to
classify every observation and append every resulting canonical trade before
the activity observation batch and cursor commit.

This gives at-least-once crash safety across the two dedicated SQLite stores:

- If detection or canonical persistence fails, the activity cursor does not
  advance and the observation batch is not committed.
- A retry may encounter canonical trades written before the failure.
  `CanonicalWalletTradeStoreV1` treats an identical event ID and payload as an
  idempotent success.
- Only after the complete detection batch succeeds does the activity store
  atomically append observations and advance its cursor.

No distributed transaction coordinator is required. An integrated live-trade
instance should use its own activity database rather than reuse a cursor that an
independent activity-only process already advanced.

## Detection and canonical contracts

`SolanaLiveTradeDetectionResultV1` records deterministic detection identity,
activity and evidence identity, wallet, signature, status, optional candidates,
strict classification identity, optional canonical event identity, and sorted
reason codes. Supported statuses are `TRADE`, `NO_CANDIDATE`, `AMBIGUOUS`,
`CLASSIFIER_UNKNOWN`, `FAILED_TRANSACTION`, and `WALLET_NOT_SIGNER`.

It contains no price, USD value, PnL, venue, protocol, provider enrichment, or
execution instruction.

`CanonicalWalletTradeStoreV1` is chain-agnostic and owns a dedicated append-only
SQLite database. It stores the complete serialized `CanonicalWalletTradeV1`
with indexed chain, wallet, transaction, time, trade type, and target identity.
Queries support all of those dimensions. Decimal amounts remain canonical
strings backed by raw integers; no float enters storage.

## CLI

One bounded backfill with an explicit SPL quote:

```text
python -m m3m3.ingestion.solana.live_trade_v1 once \
  --wallet <wallet> \
  --quote-spl <mint> \
  --backfill-limit 20
```

Repeated polling:

```text
python -m m3m3.ingestion.solana.live_trade_v1 run \
  --wallet <wallet> \
  --quote-spl <mint> \
  --poll-seconds 10
```

Each completed poll prints deterministic JSON containing one detection per new
activity and every canonical trade produced. RPC endpoints and secrets are not
included.
