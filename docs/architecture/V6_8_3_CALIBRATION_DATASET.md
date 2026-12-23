# V6.8.3 Calibration Dataset

## Scope

V6.8.3 builds reproducible analytical evidence. It does not calibrate
probabilities or thresholds, create labels, train a model, backtest a strategy,
or alter fusion, decision, risk, admission, runtime, or outcome policies.

The offline flow is:

```text
immutable shadow decision ledger at T
  + immutable outcome observation at T+H
  + frozen runtime policy metadata
  -> validated join
  -> CalibrationDatasetRowV1
  -> append-only SQLite + canonical JSONL
  -> quality report + leakage audit
```

No provider, network, execution, signer, transaction, LLM, or live-runtime
capability is present in the builder.

## Row schema

`m3m3-calibration-dataset-row/v1` has four explicit namespaces:

- `identity`: deterministic row, ledger, outcome, evaluation, asset, decision
  time, and horizon identities;
- `features_at_T`: the durable decision, policy references, nine-component
  source coverage, and signal/fusion digests available at decision time;
- `outcome_after_T`: descriptive status, evidence timestamps, continuous
  prices/capital/liquidity/return/excursion facts, and no categorical label;
- `provenance`: decision ledger hash, outcome observation hash, source-stage
  digests, and build-policy digest.

The row ID is the canonical SHA-256 digest of `ledger_entry_id`,
`outcome_observation_id`, and `dataset_build_policy_digest`. The row hash covers
the full semantic row. A repeated ID with different bytes is a contradiction,
not an update.

The V6.7.4 ledger does not persist `stale_ratio` or a distinct materialization
policy digest. V1 records those unavailable values as `null`; it never rebuilds
them from current code. Fusion and decision policy digests are taken from the
runtime's frozen `process/start.json`, with versions checked against every
ledger entry. Risk and outcome policy digests come directly from their durable
records.

## Join and supersession

The primary join key is `ledger_entry_id`. The builder additionally requires
exact matches for evaluation ID, chain, network, token, analytical and risk
decisions, decision and risk digests, decision timestamp, and ledger entry
hash. Any mismatch fails closed.

For multiple observations at one ledger entry and horizon, V1 walks the
explicit `supersedes_observation_id` chain. Exactly one non-superseded tip must
cover the complete chain. Timestamp or SQLite insertion order is never used to
guess the winner; forks, cycles, missing parents, and unrelated observations
are contradictions.

One row is emitted per selected ledger entry and observed horizon. The default
policy admits 300, 600, 1,800, 3,600, 21,600, and 86,400 seconds, while only
materializing horizons actually present in the outcome store.

## Leakage boundary

`features_at_T` and `outcome_after_T` are separate structural namespaces. The
central auditor rejects any outcome field inside the feature tree and verifies
all declared feature timestamps are at or before the immutable decision time.

An outcome target must be exactly `T + horizon`. Reference evidence cannot
precede T or follow the target; target evidence cannot precede the target; and
all evidence must be at or before the outcome evaluation boundary. These
checks supplement the outcome policy's own point-in-time selection.

`MISSING_INPUT`, `PARTIAL`, `NOT_APPLICABLE`, and `INVALID` observations remain
descriptive rows when accepted by policy. Missing numeric outcome facts stay
`null`. The default deliberately retains `MISSING_INPUT` and applies no minimum
coverage filter.

## Build policy

`m3m3-calibration-dataset-build-policy/v1` freezes:

- included horizons and accepted outcome statuses;
- optional chain/network scopes;
- optional minimum decision coverage;
- whether missing outcomes are retained;
- the row schema and canonical ordering.

Canonical order is decision time, chain, network, token, ledger entry ID, then
horizon. It is independent of source row order and SQLite row IDs.

## Storage, restart, and deterministic replay

`dataset.sqlite3` is append-only. Dataset rows and immutable build metadata have
update/delete triggers. The unique logical key is ledger entry plus horizon.
An identical append is idempotent; a changed payload fails closed.

`dataset.jsonl` is written through a temporary file using sorted-key compact
JSON, ASCII escaping, and LF line endings. A rebuild from the same logical
sources and policy yields the same row IDs, rows, dataset digest, and JSONL
bytes, independent of output path, PID, wall clock, and SQLite page layout.

The builder can resume a partial database. Its explicit crash checkpoints are
before row build, after join, after a committed insert, before manifest update,
and during export. Restart reuses identical rows and atomically regenerates
derived artifacts.

## Manifest and reports

`manifest.json` records build ID/time, code HEAD, schemas, full build policy,
logical and file source digests, row/status/decision/risk/horizon counts,
temporal range, dataset digest, and the shadow-only execution-disabled flags.
The dataset digest covers ordered row IDs and hashes plus the build-policy
digest, not paths or runtime observability.

`quality-report.json` contains counts, coverage/confidence distributions,
missing-component frequencies, outcome availability, temporal range, and
continuous price-return min/p05/p25/p50/p75/p95/max. It creates no class and
draws no performance conclusion.

`audit-report.json` reports `VALID` or `INVALID` after checking feature and
outcome time boundaries, namespace leakage, ledger hashes, join identities,
duplicate row IDs, horizons, policy references, source coverage, row hashes,
and the logical dataset digest.

## Query surface

The read-only dataset reader supports token, analytical decision, risk
decision, horizon, outcome status, evaluation-time range, missing outcome, and
complete outcome queries. Indexes cover each of those access patterns.

## Known limitations

- The decision ledger V1 lacks `stale_ratio`; V1 records `null` instead of
  retroactively recomputing it.
- The decision root's frozen start metadata is required for fusion and decision
  policy digests because those digests are absent from the ledger row.
- V1 can rebuild deterministically into a new build root when prospective
  observations arrive. In-place replacement of a horizon is intentionally not
  supported by the append-only logical key.
- V1 exports JSONL, not Parquet, to avoid an unnecessary storage dependency.
- No binary outcome labels or calibration statistics exist in this phase.

## Offline command

```powershell
.venv\Scripts\python.exe -m m3m3.campaign.calibration_dataset_builder_v1 `
  --decision-root data\shadow\decision_runtime\v6_8_1\smoke-recert-20261015-091718 `
  --outcome-root data\shadow\outcome_observation\v6_8_2\fixture-seven-20261015 `
  --output-root data\shadow\calibration_dataset\v6_8_3\<build-id> `
  --code-head <git-head>
```

The command is bounded by finite source rows and has no live mode.
