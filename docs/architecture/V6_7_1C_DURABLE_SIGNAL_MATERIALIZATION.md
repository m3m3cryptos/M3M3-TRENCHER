# V6.7.1c durable signal materialization

This boundary is read-only, offline and point-in-time. An evaluation at `T`
uses a source only when both its source observation time and its durable
availability time are no later than `T`. It never substitutes evaluation time
for an unknown source timestamp.

## Durable source map

| Component | Existing repository/store | Identity and token linkage | Governing source time | Point-in-time support | Materializer status and limitation |
|---|---|---|---|---|---|
| Wallet performance | `wallet_intelligence.performance_profile_v1`, derived from canonical trades and fused observations | wallet profile has chain/wallet but no token; V6.7.1c history envelope supplies explicit chain/network/token | profile `last_trade_at_utc`; envelope `observed_at_utc` and `persisted_at_utc` | Historical only through `signal_source_history_v1` | PARTIAL: token linkage must be captured explicitly; no linkage is inferred |
| Live lineage | `LiveTokenLineageWatchStoreV1` (`live_token_lineage`, wallet/balance tables and functional receipts) | lineage asset plus canonical chain; envelope adds network/token | captured lineage observation plus durable persistence time | Mutable live rows cannot be rewound exactly; versioned history is required | CONNECTED when versioned history is present; otherwise MISSING. Robinhood is NOT_APPLICABLE |
| Activity and trades | `WalletEventStoreV1`, `CanonicalWalletTradeStoreV1` | chain and token/target identity are native | event `observed_at_utc`; trade `block_timestamp_utc` (no separate durable observation time) | Native stores are filtered at/before `T` and canonically sorted | CONNECTED; late trade backfill is a documented limitation until trades carry durable observation time |
| Targeted market watch | `TargetedMarketWatchStoreV1` plus trigger/attempt tables | watch chain and asset | captured watch observation plus durable persistence time | Mutable current watch rows are not sufficient for historical renewal/expiry state | CONNECTED when versioned history is present; otherwise MISSING |
| Market snapshot | `fused_v1_snapshots` | chain/address | `fused_at_utc` | Native `latest_at_or_before(T)` | CONNECTED |
| Liquidity | same canonical fused snapshot store, separate decision namespace | chain/address | `fused_at_utc` | Native `latest_at_or_before(T)` | CONNECTED |
| Security/risk | legacy `RiskAssessment`; no versioned token-scoped repository | history envelope supplies assessment identity and token linkage | explicit observed time plus persistence time | Only captured versioned assessments are historical | PARTIAL; unknown timestamp is INVALID and the reflex gate is never run |
| Holder metrics | `wallet_intelligence.holders.holder_metrics`; previously an unversioned calculation | history envelope supplies token identity | explicit observed time plus persistence time | Additive history supports future captures; no historical rows are synthesized | PARTIAL |
| Developer reputation | `dev_reputation.repository` entity/token/activity tables; reputation is recalculated | history envelope supplies developer/source identity and token linkage | explicit reputation snapshot time plus persistence time | Existing current repository is not treated as a historical snapshot | PARTIAL; without captured history historical evaluation is MISSING |
| Migration/CME | no productive durable runtime result | explicit result must carry exact evaluation identity | explicit observed and persisted times | No automatic lookup | MISSING at runtime; an explicitly supplied durable result is accepted |

## Timestamp and query rules

Timestamp priority is source event/observation/completion time, then durable
`persisted_at_utc`, then a trustworthy source `created_at`. Missing time is
INVALID. Native point-in-time queries contain an upper bound; versioned history
requires both `persisted_at_utc <= T` and `observed_at_utc <= T`. A central
guard rejects a future source even if a repository violates its query contract.

`signal_source_history_v1` is append-only. Its composite
`ssh_component_identity_time` index covers component, chain, network, token and
time selection. Update/delete triggers prevent silent historical rewriting.
The history is additive: it does not migrate or reinterpret existing mutable
state.

## Determinism and digest

The materialization digest covers the requested identity and evaluation time,
source identities, source versions, source digests, source timestamps,
materializer versions, statuses and policy outcomes. Canonical ordering removes
SQLite/insertion-order dependence. Runtime latency, PID and implicit wall clock
are observability only and are excluded.

The high-level composition remains three independently testable boundaries:

1. `materialize_signal_sources_v1`
2. `bind_signal_sources_v1`
3. `fuse_signals`

`materialize_and_fuse_v1` only composes those boundaries; it adds no policy or
decision gate and performs no network calls or writes.
