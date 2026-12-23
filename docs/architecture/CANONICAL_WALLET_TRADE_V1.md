# Canonical Wallet Trade V1

## Purpose and boundary

`CanonicalWalletTradeV1` is the chain-agnostic representation of a trade that a
chain-specific classifier has already demonstrated from an explicit wallet
perspective.

```text
chain-specific evidence
        -> chain-specific wallet perspective
        -> chain-specific trade classification
        -> CanonicalWalletTradeV1
        -> future valuation layer
        -> future USD-valued canonical trade
        -> CME
```

The canonical contract does not classify. An `UNKNOWN` chain-specific result
produces no canonical trade. Only demonstrated `BUY` or `SELL` classifications
cross the adapter boundary.

## Why this is separate from CanonicalWalletEventV1

`canonical-wallet-event/v1` cannot generically preserve two arbitrary asset
identities and their exact quantities. Its `native_amount` cannot represent an
SPL or ERC-20 quote, and `usd_value` requires actual valuation evidence.

A multi-asset trade must retain:

```text
target identity + exact target amount
quote identity  + exact quote amount
```

The quote is not assumed to be native currency or USD. A nominal stablecoin
quantity is not a demonstrated dollar valuation. The new contract therefore
does not contain `usd_value`, price, slippage, profit/loss, protocol, or venue.
`CanonicalWalletEventV1` and its storage semantics remain unchanged.

## Generic contracts

`CanonicalAssetReferenceV1` has kind `NATIVE` or `TOKEN`. Native identity is
represented by `identifier=None`; token identity is an opaque nonempty string.
The generic contract does not validate Solana mints or EVM addresses. That
validation belongs to each chain adapter.

`CanonicalAssetAmountV1` binds:

- a canonical asset reference;
- a nonnegative integer raw amount;
- nonnegative integer decimals; and
- an exact, finite, nonnegative `Decimal` amount.

The invariant is:

```text
amount = raw_amount * 10^-decimals
```

The value is constructed from the integer's decimal digits and exponent, so it
does not depend on binary floating point or the active Decimal precision
context. Serialized amounts are strings.

`CanonicalWalletTradeV1` uses schema `canonical-wallet-trade/v1` and contains
chain, transaction, wallet, block timestamp, trade type, target amount, quote
amount, and source provenance. Optional derived metadata retains evidence
coverage and classification reason codes.

Target and quote assets must differ. Both amounts must be positive. Direction
is represented by `trade_type`; canonical amounts are absolute magnitudes.

The deterministic event ID binds schema, chain, transaction, wallet, trade
type, target identity, quote identity, and source classification ID. It excludes
provider details, observation time, valuation, and future enrichment.

## Solana adapter

`canonicalize_solana_wallet_trade(evidence, classification)` accepts only
validated `SolanaTransactionEvidenceV1` and
`SolanaWalletTradeClassificationV1` instances. It does not run classification
rules again. It rejects rather than repairs any contradiction in:

- source evidence ID;
- chain;
- signature/transaction;
- explicit wallet evidence;
- selected target and quote assets;
- recomputed wallet asset deltas and decimals;
- classification direction;
- transaction success; or
- demonstrated block time.

The adapter maps SPL mints to `TOKEN` identifiers and native SOL to `NATIVE`.
For `BUY`, positive target and negative quote deltas become positive canonical
magnitudes. For `SELL`, negative target and positive quote deltas do the same.
The signs are preserved by `trade_type`, not by negative canonical amounts.

Source evidence ID, source classification ID, source identifier, exact raw
evidence hash, evidence coverage, and reason codes are retained.

## Offline replay

`scripts/audit/replay_solana_canonical_trade_v1.py` performs:

```text
local capture -> evidence -> explicit classification -> canonical trade
```

Its CLI requires wallet, target, and quote explicitly. It performs no network
or database access and writes no application state.

## Future multi-chain use

An EVM or Robinhood adapter can produce the same canonical contract by mapping
its validated chain-specific asset identities and classified signed deltas. The
canonical contract requires no change.

**NO CHAIN-SPECIFIC SEMANTICS ABOVE THE CHAIN ADAPTER BOUNDARY.**

No CME integration exists in V1. The legacy CME requires demonstrated USD
value, which this layer deliberately does not manufacture. A future valuation
layer may add evidence-backed pricing before a downstream CME, or a future CME
may normalize capital by explicitly configured quote assets.
