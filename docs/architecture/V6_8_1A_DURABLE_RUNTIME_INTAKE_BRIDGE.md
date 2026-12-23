# V6.8.1a Durable Runtime Intake Bridge

## Scope and safety boundary

`DurableDecisionIntakeBridgeV1` turns existing durable facts into the three
offline inputs consumed by the V6.8.1 shadow decision runtime. It never calls a
provider, imports an execution namespace, signs, submits, trades, or writes a
source database. Every configured SQLite source is opened with `mode=ro` and
`PRAGMA query_only=ON`. The only writable location is a run-id directory below
`data/shadow/decision_inputs/v6_8_1a/` (tests may opt into a temporary root).

The bridge writes:

- `source-history.sqlite3`
- `triggers.jsonl`
- `risk-contexts.json`
- `bridge-state.sqlite3`
- `telemetry/snapshots.jsonl`
- `telemetry/warnings.jsonl`
- `process/start.json` and `process/pid.json`
- `reports/smoke-input-report.json`

The CLI requires both `--shadow` and `--execution-disabled`, plus an explicit
evaluation boundary and a finite `--duration` or `--max-cycles` bound.
An optional `--shadow-risk-seed-json` accepts only the versioned
`m3m3-shadow-risk-seed/v1` contract. Omitting it deliberately produces typed
incomplete risk records rather than implicit zero/false values.

## Durable source mapping

| Component | Durable source | Identity and timestamp | Trigger | History | Risk |
|---|---|---|---|---|---|
| Wallet activity | `wallet_event_v1_events` | `event_id`; `observed_at_utc` in validated payload | `ACTIVITY` | cumulative canonical activity | indirect |
| Canonical trades | `canonical_wallet_trade` | `event_id`; `block_timestamp_utc` | `CANONICAL_TRADE` | cumulative canonical activity | indirect |
| Market watches | `targeted_market_watch_trigger` joined to current watch | `watch_trigger_id`; `registered_at_utc` | `MARKET_WATCH_TRIGGER` | only when the current row proves the unmutated creation state | no |
| Live lineage | `functional_effect_receipt_v1` plus current lineage | receipt/effect identity; receipt `created_at_utc` | `LINEAGE_TRANSITION` | only a transition whose digest exactly matches current lineage state | no |
| Market/liquidity | append-only `fused_v1_snapshots` | `snapshot_id`; `fused_at_utc` | `MARKET_SNAPSHOT`, `LIQUIDITY_SNAPSHOT` | market and liquidity bindings | real liquidity only |
| Existing source history | `signal_source_history_v1` | `record_id`; `persisted_at_utc` | `SOURCE_UPDATE` | exact validated copy | indirect |
| Wallet/holder/developer/security | existing versioned source-history rows | source-history contract | `SOURCE_UPDATE` | exact copy only | indirect |
| Portfolio/position/system | explicit `ShadowRiskSeedV1` | versioned seed digest | none | none | `SHADOW_SIMULATED` only |

Wallet profiles are never attached to a token heuristically. Holder, developer,
and security state is copied only when it already has a durable token-scoped
source-history envelope. CME/migration remains missing unless a versioned
source-history record exists.

## Trigger and point-in-time semantics

Trigger IDs are the canonical digest of chain/network/token, trigger kind,
source identity, evaluation timestamp, stable durable order, and source digest.
SQLite row order and random UUIDs are not inputs. `PERIODIC_REFRESH` is not
generated.

On initial bootstrap, evaluation time is the source's durable timestamp. A row
whose timestamp is beyond the explicit evaluation boundary stays untouched. A
row discovered after bootstrap at or behind the source watermark is a late
arrival: it is recorded at the current cycle boundary, preserving the original
event timestamp in metadata/history without rewriting an earlier historical
view. Every history row associated with a trigger is persisted at or before the
trigger evaluation time. Source history queries retain V6.7.1c point-in-time
guards.

Fused snapshots use a conservative material-change policy. The first snapshot
for each token/component triggers. Thereafter a trigger is emitted if any
tracked value changes between missing and present or if
`abs(new-old)/abs(old) * 10_000 >= market_material_change_bps`. A zero baseline
changing to a nonzero value is material. The default threshold is 100 bps.
Non-material snapshots still enter source history; the material baseline moves
only with a trigger. Baseline and source consumption commit in the same local
SQLite transaction.

## Publication frontier (B8 prefix semantics)

> Owner-approved contract change, 2026-11-14 (B8). It replaces the earlier rule
> "close the frontier only when the intake backlog is empty". Runs recorded
> before this change keep their original semantics and are replayed with their
> own `code_head`; this document describes the code from the B8 commit on.

The frontier is the cumulative set of durable triggers the downstream runtime
may evaluate (`decision_intake_publication_frontier_v1` plus
`decision_intake_publication_closed_trigger_v1`; schema unchanged). Each cycle
that is not paused and whose configured sources are all bootstrapped closes it
up to a cut. The intake backlog no longer gates the close.

**Closed set.** The closed set is the chronological prefix of the durable
triggers: every trigger with `evaluated_at_utc <= closed_through_utc`, and no
other. A cut on `evaluated_at_utc` never separates triggers that share it, so
the set is contiguous in the chronology key
`(evaluated_at_utc, durable_order, trigger_kind, trigger_id)`.
`closed_through_utc` is therefore an *inclusive* bound.
`durable_trigger_count` is the number of **closed** members (it equals the
number of all durable triggers only when nothing lies beyond the cut, e.g.
after the final freeze). The identity digest is unchanged: the digest of the
sorted closed identities.

**Cut rule.** After the cycle's writes, let `R` be every source row still
pending (rows beyond the cycle boundary included). Each row projects the
lowest `evaluated_at_utc` a trigger created from it in a later cycle can get,
derived from `_available_at`:

- a *late-type* row receives a future cycle boundary, which is `>=` the current
  boundary, and projects the current `boundary`. A row is late-type when its
  parsed event time is `<=` the frontier's `closed_through_utc`, or its source
  is bootstrapped and its raw event string is `<=` the source watermark
  `last_event_at_utc` (the same string comparison `_available_at` makes; a
  bootstrapped source without a watermark treats every row so). Both thresholds
  only grow, so judging with today's values is conservative;
- any other row receives its own event time and projects it.

`P` is the minimum projection over `R` (no constraint when `R` is empty).

- `P > boundary`, or `R` empty: **unconstrained**. The frontier closes through
  the boundary, inclusive: `closed_through_utc = boundary`. With an empty
  backlog every durable trigger has `evaluated_at_utc <= boundary` (a trigger is
  never stamped after its own cycle's boundary), so the frontier is exactly the
  one the earlier rule produced: same generation, member set, digest, maximum
  key, `closed_through_utc` and `producer_closed_at_utc`. Triggers recorded
  exactly at the boundary (late rows) are closed.
- `P <= boundary`: **constrained**. The frontier closes strictly below `P`, i.e.
  the triggers with `evaluated_at_utc < P`, persisted as
  `closed_through_utc = P - 1 microsecond` so that the persisted value keeps
  the inclusive meaning that `_available_at` relies on. A pending row exactly
  at `P` can still produce triggers at `P` with any `durable_order`; they stay
  outside the prefix, and because `P` is above `closed_through_utc` the row keeps
  its own event time instead of being shifted to a boundary. Late-type pending
  rows project the boundary, so while any is pending the triggers recorded at
  exactly the boundary are closed one cycle later.

`producer_closed_at_utc` is always the cycle boundary. The generation increases
only when the closed set grows.

**Late-row guarantee.** After a close, a trigger created in a later cycle has
`evaluated_at_utc > closed_through_utc`: a row with event time `<=` the new
`closed_through_utc` is late-type and is stamped with the later boundary, which
is above it (boundaries strictly increase; a repeated boundary with pending
late rows regresses `closed_through_utc` and fails closed), and any other row,
including rows not visible yet, has an event time above it by construction. The
state store enforces this: a close whose additions include a trigger with
`evaluated_at_utc <` the previous `closed_through_utc` raises
`publication frontier chronology regressed`, in addition to the existing checks
(no member removed, member count not regressed, additions strictly after the
previous maximum key, timestamps not regressed).

**Monotonicity.** `closed_through_utc` never regresses. When a non-late row
constrains the cut its event time is above the previous `closed_through_utc`
(otherwise it would be late-type), so `P - 1 microsecond` is not below it; when
a late-type row constrains it, `P` is the boundary. The state refuses any
regression (`publication frontier closure timestamp regressed`).

**Final freeze.** `freeze_existing_publication_frontier` (finalization, after
the admission barrier, without source intake) closes *every* durable trigger
regardless of pending rows, as before; the frozen final frontier and the drain
contract are built from all durable triggers. While a run is live the closed
set can be a strict subset of the durable triggers, so consumers must not
assume equality before the final freeze.

**Telemetry (observation only).** Each cycle record carries
`frontier_cut_utc` (the boundary when unconstrained, `P` when constrained,
`null` when no close was attempted), `frontier_cut_constrained`,
`frontier_closed_through_utc`, `frontier_closed_triggers` and
`durable_triggers_not_closed`.

## Risk context semantics

No portfolio value, exposure, quote, slippage, impact, fee, liquidity, or kill
switch value is defaulted. Without a complete explicit `ShadowRiskSeedV1`, the
bridge stores an incomplete context with named missing fields and exports no
runtime-consumable fake context.

When the seed is complete, its provenance is always `SHADOW_SIMULATED`, the
requested exposure is labeled `SHADOW_HYPOTHETICAL_EXPOSURE`, and
`execution_enabled` is always false. Real liquidity may be read from the most
recent fused snapshot at or before the trigger. Quote, slippage, price impact,
and fee remain missing, so the existing risk gate is expected to return
`DEFER`; policy is not weakened to obtain `ALLOW`.

## Idempotency, restart, fairness, and backpressure

`bridge-state.sqlite3` stores a processed-set and a monotonic watermark per
source. Re-reading the same durable row produces no new trigger, history row,
or risk context. A crash after history append but before source commit is safe:
the append-only history identity is reused on replay, then the source/trigger/
risk/watermark transaction completes. Policy and risk-seed digests are frozen
for a run root and contradictory restart configuration fails closed.

Each cycle takes at most `batch_per_source` rows from a source and at most
`max_rows_per_cycle` globally. The starting source rotates durably. Stable
source ordering and canonical row identities make physical insertion order
irrelevant. When downstream pending count reaches its configured limit, intake
pauses before selecting a row; no processed marker or watermark advances.

Telemetry records scans, processed rows, trigger types, duplicates, history and
risk counts, missing risk fields, watermarks, backlog, pause state, point-in-time
rejections, identity failures, per-source latency, cycle duration, and RSS.
Warnings use stable typed codes and a durable cooldown.

## Known limitations

- Existing watch storage retains immutable triggers but not a full watch-state
  transition journal. A mutated current watch is therefore not backdated into
  history; its trigger is skipped when it has no other safe materializable
  envelope.
- Existing lineage storage retains receipts but only the current lineage row.
  Historical transitions whose receipt digest no longer matches current state
  are not reconstructed from future state.
- Portfolio/position state has no productive durable source yet. A complete
  shadow seed is explicit operator configuration, not a representation of real
  capital.
- Quote/slippage/impact/fee acquisition is outside V6.8.1a, so risk results are
  normally `DEFER`.
- Source databases do not all record insertion timestamps. Their validated
  source timestamp governs bootstrap; the cycle boundary governs detected late
  arrivals.

## Offline workflow and future real read-only smoke

Run preparation is intentionally separate from runtime evaluation. The bridge
must finish and release its writer lock before the V6.8.1 runtime reads the
generated files. A real read-only smoke command must pass explicit local DB
paths and a UTC boundary; it must not contain RPC configuration. The final
handoff gives the exact command once the operator-selected source paths are
known.

The offline benchmark is:

```powershell
$env:PYTHONDONTWRITEBYTECODE='1'
& '.venv\Scripts\python.exe' scripts\benchmark_decision_intake_bridge_v1.py --rows 10000 --batch 1000
```

It builds only temporary SQLite stores and reports rows/s, triggers/s,
per-row average/p95/p99/max, exact dedup overhead, state size, and RSS.
