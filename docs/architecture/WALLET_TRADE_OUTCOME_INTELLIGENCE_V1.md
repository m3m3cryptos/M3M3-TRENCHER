# Wallet Trade Outcome Intelligence V1

## Scope

This layer measures the observed market movement of the target asset after a
`CanonicalWalletTradeV1`. Its distinctions are contractual:

`Canonical Trade != Market Outcome != Wallet PnL != Smart Money Score`

A canonical trade describes wallet-attributable executed asset amounts. A
market outcome describes later external market observations. It does not
derive execution price from `quote_amount / target_amount`, calculate cost
basis, infer holdings, rank wallets, recommend trades, or execute trades.

## Market observation boundary

`CanonicalMarketPriceObservationV1` contains a canonical chain and asset,
timezone-normalized observation time, an exact positive `Decimal` price, an
explicit valuation unit, source identity, source observation identity, source
quality, and schema version. Missing prices are absent observations; zero is
invalid. Serialized prices are decimal strings and no contract emits floats.

V1 adapts `CanonicalFusedSnapshotV1.features["price_usd"]`. The adapter requires
`Availability.VALUE`, unit `USD`, a positive finite numeric value, an original
`source_observed_at`, complete source provenance, and fused quality `ACCEPT` or
`DEGRADED`. `REJECT` is excluded. It converts the Feature Contract unit `USD`
to `USD_REFERENCE`; it does not convert it to a USDC asset. USD is a reference
unit, while USDC is an on-chain token with independent identity and behavior.
The adapter maps the existing Fusion chains `SOL` and `ROBINHOOD` to the
canonical namespaces `solana:mainnet` and `robinhood:mainnet`.

The adapter and audit CLI read existing SQLite data only. The pure evaluator
has no SQLite, RPC, provider, Solana, or network dependency.

## Temporal semantics

The default horizons are 300, 600, and 1800 seconds, but callers may supply
any unique positive integer horizons.

The anchor is the latest valid target-asset observation whose timestamp is at
or before the trade timestamp and no more than 120 seconds old by default. A
future observation can never anchor a trade. If no anchor exists, coverage is
`INSUFFICIENT` with `NO_ANCHOR_PRICE` and all prices, returns, excursions, and
hit flags remain null.

The horizon close is the observation nearest `trade time + horizon` within a
configurable 60-second tolerance. This lookup can select either side of the
endpoint, as the contract explicitly measures endpoint proximity. MFE, MAE,
maximum, minimum, and threshold flags use only observations in the strict
interval `(trade time, trade time + horizon]`; an observation selected after
the endpoint as the nearest close never enters those interval statistics.
`HORIZON_PRICE_MISSING` never becomes a zero price.

All observations are filtered by canonical chain and target asset. Quote
prices are not evaluated. Observations in another valuation unit are excluded
and reported as `VALUATION_UNIT_MISMATCH`. Ties are deterministic: anchor ties
use the greatest observation ID, and close ties prefer the earlier timestamp
then observation ID.

## Returns, excursions, and thresholds

Conventional market return is always `(future price / anchor price) - 1`.
Prices are converted exactly from `Decimal` to `Fraction`. Basis points are
signed integers truncated toward zero, so `1/3` becomes `3333 bps` and `-1/3`
becomes `-3333 bps`. Threshold comparisons use exact fractions before bps
conversion, including exact +20%, +50%, +100%, -20%, and -50% boundaries.

For a BUY, favorable excursion is upside and adverse excursion is downside.
For a SELL, favorable excursion is a later drop and adverse excursion is a
later rise. `max_favorable_excursion_bps` is a nonnegative directional
magnitude; `max_adverse_excursion_bps` is a nonpositive directional magnitude.
The conventional signed close return and market maximum/minimum remain present
for both sides. SELL outcomes additionally expose explicitly named 20% and 50%
post-sale drop flags. None of these values is wallet PnL.

## Coverage and profile

`COMPLETE` requires a valid anchor, at least one forward interval observation,
an endpoint price, consistent units, and no degraded or rejected relevant
evidence. `PARTIAL` preserves useful interval results when the endpoint is
missing or usable evidence is degraded. `INSUFFICIENT` means the anchor or all
forward interval observations are missing. Reason codes explain each missing,
rejected, degraded, or unit-incompatible component. Boolean flags are null
when the interval cannot be evaluated, keeping missing distinct from false.

`evaluate_wallet_trade_outcomes` emits deterministic trade-by-horizon results.
`WalletTradeOutcomeProfileV1` groups only by chain and wallet and reports
descriptive BUY/SELL counts, hit counts, coverage, and integer mean close bps
per horizon. It has no score, prediction, or SMART/NOT_SMART label.

## Relationship to the legacy label builder

The existing label builder correctly uses strictly future observations in
`(entry, entry + window]`, including 300, 600, and 1800 seconds, and checks
maximum values for +20% and 2x hits. It remains unchanged. Its subject is
snapshot `market_cap`, its entry is a dataset snapshot, it uses floats, and it
does not have a trade anchor, endpoint tolerance, BUY/SELL direction, quality,
or price provenance. It therefore is not authority for this market-price
contract even though the strict future-window rule is coherent.

## Offline audit

`scripts/audit/replay_wallet_trade_outcomes_v1.py` reads a canonical trade DB
and Fused V1 DB in SQLite read-only mode. It accepts wallet, target, and a list
of horizons and returns deterministic JSON with outcomes, profiles, coverage,
source, and an explicit `network_access: false` marker.
