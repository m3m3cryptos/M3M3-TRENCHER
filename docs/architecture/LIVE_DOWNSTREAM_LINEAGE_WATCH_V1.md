# Live Downstream Lineage Watch V1

Live Downstream Lineage Watch V1 makes the existing offline downstream-token
flow analysis operational while preserving its evidence rules.

```text
Canonical BUY
  -> bounded lineage watch
  -> root wallet activity
  -> canonical target transfer
  -> child wallet watch
  -> canonical target SELL or canonical re-transfer
```

The watcher follows one demonstrated target asset through wallets reached from
one demonstrated BUY. It is not a general blockchain crawler. Each lineage is
bounded by the existing `LineageWatchPolicyV1`: three hops, twenty wallets, and
24 hours by default.

## Evidence and semantics

The live layer reuses `SolanaTransactionEvidenceV1`, wallet-delta projection,
the strict trade classifier and canonicalizer, the canonical transfer
extractor and store, and `evaluate_wallet_token_lineage()`. It does not infer a
trade from a balance decrease or transfer.

Three distinctions remain explicit:

```text
TRANSFER != SELL
PROPAGATION != COMMON OWNERSHIP
CANONICAL SELL != LOT ATTRIBUTION
```

A target-aware selector receives the lineage target and an explicit quote
policy. It requires exactly one configured quote with a nonzero economic delta
before calling the strict classifier. The selector does not choose direction.
BUY, SELL, or UNKNOWN remains classifier output. USDC and native SOL are CLI
configuration, never hardcoded classifier truth.

For each transaction, trade classification and canonical persistence happen
before transfer extraction. A canonical swap therefore vetoes its routing
outflow from becoming a propagation transfer. Only a canonical SELL for the
same wallet and target is downstream sell evidence.

## Inventory attribution

When a transfer creates a child membership, the watcher sums explicit PRE token
balances for that child owner and mint from the same transaction evidence. Zero
is a clean candidate, a positive balance is mixed, and insufficient ownership
coverage remains unknown. No extra balance RPC is made.

An independent BUY of the target after receipt changes the child inventory to
`MIXED`. A demonstrated inbound transfer from outside the lineage also makes it
mixed. Later canonical sells remain factual, but their lineage attribution is
`AMBIGUOUS`; V1 does not apply FIFO or LIFO. Clean inventory alone permits
strong attribution and exact remaining raw amounts.

Root-wallet sells remain direct sells on the root node. Child sells are counted
as downstream sells. A re-transfer creates another propagation edge and child
membership until a hop, wallet, or age limit stops expansion. Attribution
ambiguity does not stop factual observation.

## Observation state is not attribution quality

Live observation and lineage attribution are deliberately separate concerns.

`ACTIVE` and `AMBIGUOUS` lineages are both observable. Their members remain
eligible for bounded polling and factual persistence. `AMBIGUOUS` means the
system cannot strongly attribute some transfer or sell to the root BUY; it does
not mean the wallet should stop being watched.

This preserves facts such as a later transfer or canonical child SELL while
keeping attribution conservative. A canonical SELL may therefore be observed
with `downstream_sell_attribution=AMBIGUOUS` and zero strongly attributed
amount. No FIFO/LIFO inference is introduced.

`EXPIRED`, `COMPLETED`, and `LIMIT_REACHED` are terminal for live polling.
Observable ambiguous lineages still expire at the normal `expires_at_utc`
boundary, and newly discovered children inherit the ambiguous observation state
when their parent lineage is already ambiguous.

## Shared polling and RPC bounds

Polling is grouped by `(chain, wallet)`, so a wallet participating in several
lineages receives one `getSignaturesForAddress` call sequence per cycle. A
cycle-local `signature -> SolanaTransactionEvidenceV1` cache ensures one
`getTransaction` per unique signature even when several watched wallets or
lineages observe it. The cache is discarded after the cycle.

Only standard public Solana methods are used:

- `getSignaturesForAddress`
- `getTransaction`
- optional `getVersion` through the existing RPC transport

No API key, authenticated provider, explorer, or paid RPC is required.

New child wallets bootstrap from their receipt slot, or receipt timestamp when
the slot is unavailable. Discovery pages backward with production defaults of
100 signatures and five pages. Signatures before the receipt boundary are not
processed. If the bounded search cannot reach the boundary, the membership is
marked `WATCH_BOOTSTRAP_COVERAGE_PARTIAL`. Its activity observations may be
persisted idempotently, but its cursor is not advanced, so the system never
claims complete negative coverage.

Canonical trades and transfers, balance evidence, and membership changes are
persisted before a wallet cursor advances. A crash can replay work, while all
canonical stores and registrations are idempotent. Confirmed and finalized
cursors remain separate through the existing activity store.

## Optional bridges

The live trade detector can receive a lineage store. After a canonical BUY is
persisted, it registers the root at hop zero and records receipt evidence when
available. SELL does not create a lineage. A registry failure is reported and
does not invalidate the canonical trade.

The downstream watcher can also receive a targeted market-watch store. A newly
demonstrated child BUY or SELL can renew temporal price observation for that
target. The default is `None`; registration failure cannot invalidate trade
truth.

## CLI and metrics

The independent CLI uses explicit activity, trade, transfer, and lineage DB
paths:

```powershell
python -m m3m3.wallet_intelligence.live_lineage_v1 once `
  --activity-db data/live_lineage_activity.sqlite3 `
  --trade-db data/canonical_wallet_trades.sqlite3 `
  --transfer-db data/canonical_asset_transfers.sqlite3 `
  --lineage-db data/live_lineages.sqlite3 `
  --commitment confirmed `
  --quote-spl EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v `
  --quote-native
```

`run` adds `--poll-seconds`. Cycle status reports watched wallets, active and
expired/ambiguous lineages, signature calls and discoveries, unique signatures,
transaction calls and cache hits, canonical trades/transfers, children, and
partial bootstrap coverage. Runtime databases remain separate; canonical trade
and transfer data are not duplicated in the lineage-watch store.
