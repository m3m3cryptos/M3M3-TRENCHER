# Solana Wallet Trade Classification V1

## Boundary

Solana wallet trade classification is a derived layer. It consumes a validated
`SolanaTransactionEvidenceV1` and its explicit-wallet projection. It does not
modify canonical transaction evidence or infer a wallet, target asset, quote
asset, execution venue, price, or protocol.

```text
SolanaTransactionEvidenceV1
        -> Explicit Wallet Delta
        -> SolanaWalletTradeClassificationV1
        -> future CanonicalWalletEventV1
```

Evidence and classification remain separate contracts. Evidence describes the
transaction. Classification applies a conservative economic interpretation to
three caller-supplied inputs: wallet, target asset, and quote asset.

`UNKNOWN` is a first-class safe result. It is returned for ambiguity or
insufficient evidence and is not a parser failure.

M3M3 does not require knowledge of the execution venue to classify a wallet
trade when canonical wallet asset deltas provide sufficient evidence.

## Contracts

`SolanaAssetReferenceV1` supports:

- `NATIVE`, with `mint=None`; and
- `SPL`, with a required canonical Solana mint address.

`SolanaWalletAssetDeltaV1` consolidates one wallet and asset. SPL values sum
only token-account deltas whose pre or post owner explicitly matches the wallet.
It records exact signed raw delta, decimals, contributing token accounts,
lifecycle states, owner evidence status, and arithmetic status. Multiple token
accounts for one mint are summed as integers. Conflicting decimals remain an
explicit conflict.

For native SOL the raw unit is lamports and decimals are 9. The consolidation
uses the fee-adjusted lamport delta when the wallet is the fee payer and the raw
lamport delta otherwise. This prevents the network fee alone from creating an
economic direction.

`SolanaWalletTradeClassificationV1` uses schema
`solana-wallet-trade-classification/v1`. Its deterministic classification ID
binds the source evidence, explicit inputs, consolidated deltas,
classification, and reason codes. All contracts are immutable and contain no
floating-point values.

## Classification rules

`BUY` requires all of the following:

- the transaction succeeded;
- the explicit wallet is evidenced;
- target and quote differ;
- both wallet deltas are observable, exact, nonzero, and sufficiently owned;
- target delta is positive;
- quote delta is negative;
- there is no additional nonzero wallet asset delta; and
- available parsed-transfer evidence does not contradict the deltas.

`SELL` applies the same gates with a negative target delta and positive quote
delta.

`UNKNOWN` covers zero or absent deltas, same-sign deltas, failed transactions,
target equal to quote, missing or conflicting owner evidence, decimal conflict,
additional nonzero wallet assets, and contradictory or ambiguous instruction
correlation.

No stablecoin registry exists in this layer. An SPL mint has quote meaning only
because the caller explicitly supplied it as the quote asset.

## Lifecycle and ownership

`PERSISTING`, `ACCOUNT_APPEARED`, and `ACCOUNT_DISAPPEARED` token accounts are
supported. For an appeared account, the explicit post owner is sufficient; for
a disappeared account, the explicit pre owner is sufficient. A persisting
account requires both sides. Owner contradictions force `UNKNOWN`.

The classifier also checks every transaction delta for the selected mint. A
nonzero row with genuinely missing owner evidence can conceal wallet
attribution, so classification remains `UNKNOWN`.

## Transfer correlation

Parsed SPL `transfer` and `transferChecked` instructions are correlated by
exact integer amount and source/destination token account. Instruction amounts
are signed from the wallet perspective. Transfers between two contributing
wallet accounts are internal and do not affect the consolidated delta.

Each selected asset receives one status:

- `EXACT_SINGLE`: one instruction equals the signed asset delta;
- `EXACT_PARTITION_SUM`: multiple signed instructions sum exactly to it;
- `NO_EXACT_MATCH`: relevant instruction amounts contradict the delta;
- `NOT_AVAILABLE`: no usable parsed correlation exists, including native SOL;
- `AMBIGUOUS`: relevant parsed evidence cannot be resolved uniquely.

`NO_EXACT_MATCH` and `AMBIGUOUS` force `UNKNOWN`. `NOT_AVAILABLE` does not block
classification when canonical balance deltas and ownership evidence are
sufficient; an evidence flag records the limited correlation.

Correlation is descriptive. It does not attribute a protocol or execution
venue.

## Additional and ephemeral assets

A nonzero consolidated wallet delta outside the explicit target and quote is
marked `ADDITIONAL_WALLET_ASSET_DELTA` and forces `UNKNOWN` in V1 because the
operation may be composed of multiple economic legs.

A token account created, explicitly initialized for the wallet, and closed in
the same transaction can be retained as `EPHEMERAL_ROUTING_EVIDENCE` when it is
absent from canonical pre/post token snapshots. Its instruction flow is
execution evidence only. It never creates an economic asset delta. Its presence
makes overall wallet coverage `PARTIAL`, but does not invalidate otherwise
sufficient target and quote deltas.

Coverage values are:

- `COMPLETE`: selected asset deltas are sufficient and no ephemeral omission is
  demonstrated;
- `PARTIAL`: selected deltas are sufficient, while ephemeral execution evidence
  exists outside snapshot deltas;
- `INSUFFICIENT`: wallet, ownership, arithmetic, target, or quote evidence is
  insufficient.

## Offline replay

`scripts/audit/replay_solana_wallet_trade_v1.py` reads an existing standard
transaction response or bounded local capture. Its CLI requires explicit
wallet, target kind/mint, and quote kind/mint. It imports no network or database
client and performs no acquisition or writes.

The implementation has no database, GMGN, collector, training, scoring,
pricing, profit/loss, or trading dependency.
