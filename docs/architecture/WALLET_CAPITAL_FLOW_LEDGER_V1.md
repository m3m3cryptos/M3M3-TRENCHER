# Wallet Capital Flow Ledger V1

## Meaning and boundary

Wallet Capital Flow Ledger V1 is a deterministic, chain-agnostic projection of
canonical trades into signed per-asset changes.

Canonical Trade != Trade Sequence != Observed Capital Flow != Wallet Balance
!= PnL.

A canonical trade records one demonstrated exchange. A trade sequence records
how adjacent exchanges share intermediate assets. Observed capital flow sums
the exact asset changes produced by those trades. It does not replace either
prior view.

Observed trade-derived flow is not an on-chain wallet balance. Canonical trades
do not necessarily cover starting balances, transfers, airdrops, rewards,
deposits, withdrawals, or activity outside the observation window. A positive
observed delta therefore does not establish current holdings or total position.

**NO CHAIN-SPECIFIC SEMANTICS ABOVE THE CHAIN ADAPTER BOUNDARY.**

## Signed trade flows

`project_trade_asset_flows()` maps every `CanonicalWalletTradeV1` to two
`CanonicalAssetFlowDeltaV1` values:

- BUY: target positive, quote negative
- SELL: target negative, quote positive

Positive means the explicit wallet received the asset in the canonical trade;
negative means it delivered the asset. Raw signed integers are authoritative.
Exact Decimal values are constructed from sign, digits, and exponent without
using the active Decimal context. Floats are never used.

Each delta retains its canonical asset identity, decimals, and contributing
event IDs. This layer contains no Solana, EVM, Robinhood, provider, venue, or
protocol logic.

## Sequence net flow

`project_sequence_net_flow()` requires the exact canonical event set referenced
by one `WalletTradeSequenceV1`. It projects every trade and sums every asset,
including all intermediate assets. It never estimates a sequence result from
only the starting and ending assets.

For one canonical asset, decimals must remain identical across all contributing
trades. A contradiction is rejected rather than normalized. Equal positive and
negative raw deltas cancel exactly. Assets with a final raw total of zero are
omitted from `asset_net_flows`; the underlying trades and structural path remain
unchanged.

The sequence path and sequence net flow answer different questions:

- Gross path shows the ordered movement through assets.
- Net flow shows the residual signed change per asset after exact cancellation.

Neither view supersedes the other.

## Observed capital flow

`WalletObservedCapitalFlowV1` aggregates canonical trades for exactly one chain
and one wallet over the queried history or time window. It records ordered event
IDs, exact nonzero per-asset flows, trade count, optional sequence count, and
observed time bounds.

The contract deliberately uses the name **Observed Capital Flow**. It does not
claim actual holdings, opening balance, ending balance, cost basis, average
entry, FIFO or LIFO inventory, realized PnL, unrealized PnL, profit, loss, or
investment intent.

## Reproducible history report

The history helper queries the existing `CanonicalWalletTradeStoreV1` by
wallet, optional chain, and optional inclusive-start/exclusive-end bounds. It
returns chronological canonical trades, reconstructed sequences, one net-flow
projection per sequence, and the wallet's observed trade-derived flow. No new
persistence is required.

The offline audit CLI is:

```text
python scripts/audit/replay_wallet_capital_flow_v1.py \
  --db <canonical-trades.sqlite3> \
  --wallet <wallet> \
  --chain <chain> \
  --start <optional-utc> \
  --end <optional-utc> \
  --max-gap-seconds 300
```

Its deterministic JSON preserves both structural paths and net vectors. Runtime
databases remain external derived inputs and are not repository artifacts.

## Future consumers

Future CME logic may choose among individual canonical trades, structural
sequences, and sequence net flows according to its documented algorithm. It
must not automatically interpret every intermediate trade as a strategic
migration.

Future Smart Money analysis may combine frequency, accumulation or
distribution, sequence behavior, capital flow, and later valuation or PnL
evidence. V1 performs none of that scoring or valuation. It also performs no
price lookup, USD conversion, ML or LLM inference, attribution, or execution.
