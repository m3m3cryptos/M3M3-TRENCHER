# V6.7.3 reflex/risk gate

The reflex/risk gate is a pure deterministic safety boundary above the fast
decision gate. The decision gate asks whether evidence merits continuing; the
risk gate asks whether the supplied, explicit context permits that analytical
decision to continue. `ALLOW` is not an order or execution permission. This
module has no network, persistence, signer, router, balance reservation, quote
acquisition, portfolio mutation, or transaction capability.

## Contracts

`RiskGateInputV1` binds one validated `DecisionV1`, an explicit UTC evaluation
time, the policy version, and four typed contexts:

- `SystemRiskContextV1`: kill switch and informational execution-enabled state.
- `PortfolioRiskContextV1`: current/start value, total exposure, and signed daily
  realized/unrealized PnL.
- `MarketRiskContextV1`: identity, liquidity, source timestamps, slippage, price
  impact, and typed fee context.
- `PositionRiskContextV1`: identity, requested/current token exposure, existing
  position state, and token cooldown timestamps.

Every monetary value is `MoneyValueV1(amount, unit)`. Units are explicit and
canonical; incomparable units fail closed instead of being converted or
assumed. Bps and ratios remain separately named numeric fields.

`RiskDecisionV1` contains identity, source analytical decision, final
`ALLOW`/`DEFER`/`BLOCK`, priority-ordered typed reflex/block/defer codes, typed
warnings, propagated source risk flags, observed metrics, policy thresholds,
source/input/policy/result digests, and latency. Latency is excluded from all
semantic digests.

## Reflex order and authority

All cheap detectable checks run for auditability. The canonical priority is:

1. kill switch;
2. execution-disabled observation (informational only);
3. digest, evaluation time, policy version, identity, units and value sanity;
4. source decision compatibility and critical source risks;
5. daily loss;
6. duplicate position;
7. global exposure;
8. token exposure and sizing consistency;
9. token cooldown;
10. liquidity floor and liquidity/position ratio;
11. quote, market and liquidity freshness;
12. slippage;
13. price impact;
14. chain-appropriate fee/gas estimate;
15. final classification.

Any block dominates every defer; any defer dominates allow. A source `REJECT`
always blocks and a source `WATCH` always defers. Neither can become `ALLOW`.
An `ENTER` only becomes `ALLOW` when no blocking or deferring reflex remains.

Known prohibited state is `BLOCK`: kill switch, exceeded daily loss, duplicate
position, exposure excess, invalid sizing/state, known insufficient liquidity,
or excessive slippage/impact/fee. Missing, stale, or transient state is `DEFER`
by default: cooldown, absent liquidity/quote/preflight estimate, stale market
data, or noncomparable fee estimate. Missing behaviors are versioned and may be
made stricter (`BLOCK`), never permissive (`ALLOW`).

`execution_enabled=false` produces `EXECUTION_DISABLED` while preserving
analytical `ALLOW`. It does not grant, simulate, or create execution capability.

## Provisional V1 policy

All numeric defaults are conservative placeholders and the policy is explicitly
marked `CALIBRATION_REQUIRED`. They are not tuned on PnL or outcome labels.

| Field | Default | Rationale |
|---|---:|---|
| `max_daily_loss_absolute` | 500 USD | Explicit bounded absolute loss placeholder |
| `max_daily_loss_ratio` | 0.05 | Blocks a 5% daily portfolio loss |
| `max_total_exposure_ratio` | 0.50 | Retains half the portfolio outside requested exposure |
| `max_token_exposure_ratio` | 0.10 | Conservative single-token concentration cap |
| `allow_position_increase` | false | No pyramiding in V1 |
| `token_cooldown_seconds` | 3600 | One-hour transient token cooldown |
| `min_liquidity_absolute` | 50,000 USD | Known lower liquidity is unsafe for V1 |
| `min_liquidity_to_position_ratio` | 20 | Liquidity must be at least 20x requested exposure |
| `max_quote_age_seconds` | 30 | Short-lived preflight evidence |
| `max_market_age_seconds` | 60 | Stale market state cannot allow |
| `max_liquidity_age_seconds` | 60 | Stale liquidity cannot allow |
| `max_slippage_bps` | 100 | 1% provisional ceiling |
| `max_price_impact_bps` | 200 | 2% provisional ceiling |
| `max_fee_absolute` | 25 USD | Explicit comparable fee estimate ceiling |
| `max_fee_to_position_ratio` | 0.01 | Fee cannot exceed 1% of requested exposure |
| missing/stale behaviors | DEFER | Unknown is never imputed as safe |

Limits use strict exceedance: equality with a maximum is allowed; equality with
a minimum is allowed.

## Chain handling and replay

Fee context is explicitly `SOLANA_FEE`, `EVM_GAS`, or `NOT_APPLICABLE`.
Solana does not evaluate EVM gas fields; Robinhood/EVM does not evaluate Solana
fee fields. A chain-inapplicable supplied estimate is ignored with a typed
warning rather than mixed into another unit. An applicable but absent estimate
defers. `NOT_APPLICABLE` carries no fee values and does not penalize eligibility.

`replay_risk_decision_v1` reconstructs input and policy from serialized data and
runs the same offline gate. The input digest commits to the source decision
digest and all semantic contexts, excluding the source decision's latency.
Canonical enum ordering and policy serialization make replay independent of
mapping order, process, restart, and implicit wall clock.

## Limitations

V6.7.3 validates an explicitly requested exposure; it does not size one. It has
no portfolio ledger, durable risk-decision store, quote/router integration,
currency conversion, reservations, transaction preflight, or execution path.
Native-token fees require either a comparable policy unit or an explicit ratio.
Automatic persistence and lifecycle audit belong to V6.7.4 Shadow Decision
Ledger. Threshold calibration and per-venue production policy remain future
work.
