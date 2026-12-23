# Wallet Trade Sequence Intelligence V1

## Boundary

Wallet Trade Sequence Intelligence is a deterministic, chain-agnostic
projection over immutable `CanonicalWalletTradeV1` records. It reconstructs how
economic exchanges connect over time without changing, merging, deleting, or
reinterpreting any canonical trade.

Canonical Trade != Trade Sequence != User Intent != Trading Strategy.

A canonical trade states which economic exchange occurred. A sequence states
that chronologically adjacent exchanges share the same intermediate asset
within a configured time window. Neither statement demonstrates motivation,
strategy, protocol, venue, ownership outside the explicit wallet evidence, or
the source of any amount difference.

Intermediate trades remain independent economic facts even when they form a
larger capital movement. A sequence such as `A → B → C → A` is a derived view
over three canonical records, never a replacement canonical trade.

**NO CHAIN-SPECIFIC SEMANTICS ABOVE THE CHAIN ADAPTER BOUNDARY.**

## Canonical flow projection

`CanonicalTradeFlowV1` gives each canonical trade one directed economic edge:

- BUY: quote asset → target asset
- SELL: target asset → quote asset

The flow retains event, chain, wallet, transaction, timestamp, trade type, both
asset identities, raw integer amounts, decimals, and exact Decimal amounts. It
does not import or depend on Solana, EVM, Robinhood, or another chain adapter.

## Conservative adjacency

`project_wallet_trade_sequences()` first partitions trades by exact chain and
wallet identity. Within each partition it sorts by canonical block timestamp
and event ID as a deterministic tie-breaker.

Only trade N and the immediately following trade N+1 are considered. They link
when both conditions hold:

1. N's output asset exactly equals N+1's input asset.
2. Their timestamp gap is no greater than `max_gap_seconds`, default 300.

The algorithm does not skip an intervening trade, search combinations, or use
temporal proximity without an asset match. An asset mismatch or excessive gap
ends the current sequence. A single unlinked trade is retained as a standalone
sequence.

## Exact amount relations

`WalletTradeSequenceLinkV1` records the shared intermediate asset, exact time
gap, prior output and next input raw amounts and decimals, and one structural
relation:

- `EXACT`
- `NEXT_INPUT_LESS_THAN_PREVIOUS_OUTPUT`
- `NEXT_INPUT_GREATER_THAN_PREVIOUS_OUTPUT`

The same asset must use the same decimals on both sides; disagreement is a
contradiction and is rejected. Relations compare raw integers directly. Time
gaps use integer microseconds converted to exact Decimal values. No float is
used or stored.

An unequal handoff does not explain where the difference came from or went. It
may reflect other balances or activity, but V1 makes no such inference.

## Sequence contract and roles

`WalletTradeSequenceV1` preserves ordered event IDs, the full asset path,
adjacent links, start and end timestamps, exact duration, and loop status. Its
deterministic ID depends on schema, chain, wallet, and ordered canonical event
IDs.

Structural roles describe positions only:

- one trade: `STANDALONE`
- multi-trade sequence: `START`, zero or more `INTERMEDIATE`, `END`

`is_closed_asset_loop` is true exactly when the first and last canonical asset
identities match. This is structural equality, not evidence of user intent or a
trading strategy.

## Reproducible history view

Sequences require no new database. The history helper queries
`CanonicalWalletTradeStoreV1` by wallet and optional chain, then applies the
pure projection. Re-running it against unchanged canonical history produces the
same sequences and IDs.

The audit CLI is:

```text
python scripts/audit/replay_wallet_trade_sequences_v1.py \
  --db <canonical-trades.sqlite3> \
  --wallet <wallet> \
  --chain <chain> \
  --max-gap-seconds 300
```

It emits deterministic JSON containing wallet, sequence IDs, timestamps,
duration, event order, asset paths, loop status, structural roles, and exact
link relations. It performs no RPC, enrichment, price lookup, valuation, PnL,
scoring, ML, LLM inference, or execution.
