# V6.8.2 Outcome Observation

## Boundary

Outcome observation is a descriptive layer after the immutable shadow decision
ledger. It reads a sealed ledger entry and durable market evidence, then writes
to a separate append-only outcome database. It never changes a decision, risk
result, source store, trigger priority, admission state, fusion policy, or
decision/risk threshold.

The implementation is offline and read-only with respect to both inputs. It
does not contain a provider, network client, signer, transaction builder, order
router, or execution path. The CLI requires `--shadow --execution-disabled` and
always reports `execution_enabled=false`.

## Contract

`OutcomeObservationV1` is `m3m3-outcome-observation/v1`. It preserves:

- the outcome, ledger, evaluation, chain/network/token, decision-time, horizon,
  and target-observation identities;
- analytical/risk decisions and their digests plus the immutable ledger hash;
- reference and target snapshot identities, versions, digests, timestamps,
  prices, market caps, and liquidity;
- the reference delta from decision time and target delay from `T + horizon`;
- Decimal price return ratio/percent, market-cap return ratio, liquidity change
  ratio, and optional maximum upside/drawdown;
- status, stable reason codes, policy identity, schema, and observation hash.

The contract deliberately contains no outcome label such as success, failure,
good/bad call, or rug. A return is an observed numeric fact, not a judgement.
Binary floats, NaN, and infinities are rejected by the semantic contract.

## Source policy

V1 uses one source priority only:

1. `m3m3-canonical-fused-snapshot/v1` (`fused_v1_snapshots`).

Gecko, legacy shadow snapshots, and other providers are not mixed in as
fallbacks. If the canonical fused store cannot satisfy either point, the result
is deterministically `MISSING_INPUT`.

## Time selection

For a decision at `T`, reference evidence is the first canonical fused snapshot
at or after `T`, bounded by `reference_tolerance_seconds` (120 seconds by
default). An older snapshot is never selected.

For horizon `H`, the target time is exactly `T + H`. Target evidence is the
first snapshot at or after that target, bounded by
`target_tolerance_seconds` (120 seconds by default). Evidence beyond the
explicit evaluation boundary is invisible. No interpolation is performed.

The selected snapshot IDs and timestamps, reference delta, target delay,
policy, and evaluation boundary are persisted. SQLite insertion order is not a
tie-break: equal timestamps use the stable snapshot ID.

Default independent horizons are 300, 600, 1800, and 3600 seconds. Policies may
add longer horizons such as 21600 or 86400 seconds. One horizon never overwrites
another.

## Completeness

- `COMPLETE`: reference/target price, market cap and liquidity are valid and a
  sufficiently deep durable price series exists for excursions.
- `PARTIAL`: price return is valid, but market-cap/liquidity return or the
  minimum three-point excursion series is unavailable.
- `MISSING_INPUT`: reference or target canonical fused evidence is absent in
  its allowed interval, or the horizon is not yet reached.
- `NOT_APPLICABLE`: reserved for an explicitly unsupported source/identity
  policy.
- `INVALID`: selected durable evidence violates identity, chronology, unit, or
  numeric rules.

Maximum upside and drawdown require at least three valid price points from the
selected reference through the selected target. They remain null with only two
points; valid remaining metrics are retained and the observation is `PARTIAL`.

## Persistence and late arrivals

`outcome_observation_v1` is append-only. SQLite triggers reject `UPDATE` and
`DELETE`. The observation ID is a digest of ledger identity, horizon, source
evidence identities/versions/digests, and policy. An exact repeated append is
idempotent; the same ID with a different payload fails closed.

Scheduler state is durable but separate from observation content. Its states
are `PENDING`, `WAITING_HORIZON`, `OBSERVABLE`, `RECORDED`, `MISSING_INPUT`, and
`FAILED`. Evaluation always receives an explicit temporal boundary.

A missing observation is never updated. If new canonical fused evidence arrives,
the scheduler may explicitly requeue the task and append a new observation
whose `supersedes_observation_id` points to the earlier record. Missing attempts
include their boundary in identity, so repeated bounded evaluations remain an
auditable version history rather than last-write-wins state.

## Crash/restart and replay

The regression suite interrupts before evidence selection, after reference
selection, after target selection/derivation, after the durable append, and
before scheduler state commit. Reopening the same root converges to one logical
observation without loss or duplication.

`replay_decision_outcome_v1` reuses the immutable ledger entry, horizon, frozen
policy, explicit boundary, and durable fused store. It compares observation ID,
reference/target identities, derived Decimal metrics, status, and semantic hash.
Its outcomes are `MATCH`, `DIVERGED`, and `MISSING_INPUT`.

## Query surface

The store provides lookup by outcome ID and lists by ledger entry, evaluation,
token, horizon, analytical decision, and risk decision. It also exposes latest
outcome per ledger entry (optionally as-of a recorded time) and missing-input
observations.

## Real seven-entry fixture

The read-only decision fixture is:

`data/shadow/decision_runtime/v6_8_1/smoke-recert-20261015-091718`

The available canonical fused store contains 39,063 snapshots ending at
2026-09-22T19:28:32Z, before these seven decisions on 2026-10-14. The offline
fixture therefore scheduled and evaluated seven entries at each 300, 600, 1800,
and 3600 second horizon: 28 deterministic `MISSING_INPUT`, zero complete, zero
partial. It did not synthesize prices or silently fall back to another source.
SHA-256 checks before and after confirmed both the original decision ledger and
fused store were unchanged.

## CLI

The future bounded offline command shape is:

```powershell
python -m m3m3.campaign.shadow_outcome_observer_v1 `
  --shadow --execution-disabled `
  --outcome-root data\shadow\outcome_observation\v6_8_2\<run-id> `
  --ledger-db <immutable-shadow-decision-ledger.sqlite3> `
  --fused-snapshots-db <durable-fused.sqlite3> `
  --evaluation-boundary <UTC> `
  --max-cycles 1
```

Omit `--fused-snapshots-db` only to explicitly record the absence of a durable
canonical fused source as `MISSING_INPUT`. The runtime has no unbounded default:
exactly one of `--duration` or `--max-cycles` is mandatory.
