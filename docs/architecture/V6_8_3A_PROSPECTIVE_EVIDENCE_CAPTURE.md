# V6.8.3a Prospective Evidence Capture

## Boundary

V6.8.3a captures future descriptive evidence for immutable shadow decisions.
It does not calibrate, label, tune thresholds, change weights, train a model,
or feed an observation back into fusion, decision, risk, admission, or
execution. The implementation has no provider or network client and requires
`--shadow --execution-disabled`.

The flow is:

```text
read-only shadow decision ledger
  -> durable capture scheduler
  -> read-only m3m3-canonical-fused-snapshot/v1
  -> append-only OutcomeObservationV1
  -> deterministic CalibrationDatasetV1 rebuild
```

## Run root

Production-shaped roots are restricted to
`data/shadow/prospective_evidence/v6_8_3a/<run-id>`. Each contains:

- `capture-state.sqlite3`, the mutable cursor/scheduler and append-only state
  transition audit;
- `outcomes/state/outcomes.sqlite3`, the append-only V6.8.2 outcome store;
- `calibration-datasets/build-NNNNNN/`, immutable logical dataset builds;
- `calibration-datasets/latest.json`, a replaceable reference to the newest
  completed build (not the dataset itself);
- `telemetry/snapshots.jsonl` and `warnings/warnings.jsonl`;
- process metadata, writer lock, data-sufficiency report, and final report.

Decision ledgers, fused stores, older outcomes, and older datasets are never
opened for write by this runtime.

## Discovery and scheduler

Ledger discovery uses the ledger's verified global `sequence`, then preserves
`evaluated_at_utc` and `ledger_entry_id`; SQLite rowid is not an identity or
cursor. A decision and capture-policy digest deterministically create one task
per horizon. Discovery of every decision and all of its horizons plus the
cursor update share one `BEGIN IMMEDIATE` transaction.

The explicit states are:

```text
DISCOVERED
  -> WAITING_REFERENCE
  -> WAITING_HORIZON
  -> OBSERVABLE
  -> OUTCOME_RECORDED -> DATASET_RECORDED
                    \-> MISSING_INPUT
                    \-> FAILED
MISSING_INPUT + late durable evidence -> OBSERVABLE -> new outcome version
```

The transition table is append-only. Scheduling metadata is mutable; outcome
and dataset facts are not. Ready work is selected round-robin by token with
stable temporal/ledger/task tie-breaks. `max_scheduled_pending`,
`max_observations_per_cycle`, and `max_decisions_discovered_per_cycle` bound
work. Saturation pauses discovery before advancing the durable cursor.

## Time semantics

Default independent horizons are 300, 600, 1,800, and 3,600 seconds. Optional
long horizons can be explicitly configured. A target is never evaluated before
`decision.evaluated_at + horizon`.

Reference and target evidence use only
`m3m3-canonical-fused-snapshot/v1`:

- reference: nearest at-or-after decision time within 120 seconds;
- target: nearest at-or-after the exact horizon within 120 seconds;
- no earlier snapshot, interpolation, Gecko, legacy, or alternate provider;
- while the target tolerance window remains open, absence remains waiting;
- once the window closes, absence is an explicit `MISSING_INPUT` observation.

## Exactly-once and late evidence

Capture task, outcome observation, and dataset row identities are deterministic.
Exact repeats are idempotent; the existing V6.8.2/V6.8.3 stores reject an
identity with changed bytes.

Late evidence never updates an observation or dataset row. A missing task is
requeued only after both reference and target points become durable. The new
observation points to the old one with `supersedes_observation_id`, and a new
dataset build resolves the explicit supersession chain. Earlier build roots and
JSONL bytes remain unchanged.

## Crash and restart

The independently committed databases are reconciled on restart. If an outcome
append committed before capture-state advancement, the scheduler discovers the
committed observation and advances without another logical effect. If a dataset
build completed before its state commit, the same build ordinal is reopened
idempotently and finalized.

Regression failpoints cover:

1. after decision discovery;
2. after schedule insertion but before cursor commit;
3. after outcome append;
4. before capture-state commit;
5. after dataset build;
6. before final dataset-state commit.

## Replay, audit, and deterministic rebuild

Every non-missing captured outcome is immediately replayed with the immutable
ledger entry, frozen outcome policy, explicit evaluation boundary, and durable
fused evidence. A result other than exact `MATCH` fails closed. Missing outcomes
retain the V6.8.2 `MISSING_INPUT` replay semantics.

Every completed dataset rebuild uses the V6.8.3 join and leakage auditor and
must be `VALID`. Identical ledger/outcome/policy inputs produce identical row
IDs, dataset digest, and canonical JSONL bytes independent of run root.

## Source immutability and live-growing snapshots

Startup verifies the ledger hash chain, the fused V1 table, all policies, the
isolated root, and execution-disabled mode. Source SQLite databases are opened
with read-only readers. Certification runs record database and WAL size, mtime,
and SHA-256 after read-only SQLite preflight and compare them at shutdown.

For a run in which separate, trusted shadow producers append new ledger or
fused rows, `--allow-source-growth` must be explicit. It does not grant this
process a write handle to either source and it does not disable mutation
detection.

Each calibration build opens one SQLite read transaction per durable source and
freezes a logical snapshot before it joins rows:

- decision ledger cutoff sequence, entry identity, chain head hash, logical
  digest, and schema digest;
- outcome cutoff sequence, observation hash, logical digest, and schema digest;
- exact frozen-policy digest and file hash.

All build queries are bounded by those cutoffs. Appends after the cutoff are
excluded from the current build and become eligible for the next build. Before
publishing success, the builder opens fresh readers and proves that each prefix
through its cutoff is unchanged and that the durable head did not regress.
`UPDATE`, `DELETE`, prefix replacement, hash-chain contradiction, schema
change, and policy change therefore fail closed even in live-growth mode. The
manifest persists the complete logical snapshot and its canonical digest.

With `allow_source_growth=false`, the original certification contract remains:
both the exact logical heads and all physical SQLite file hashes must remain
unchanged. This also detects an append still resident in a WAL, even when the
main database file hash has not changed.

## Process registry and finalization barrier

Prospective runs use the V1 durable process registry. Every physical session
records component, wrapper PID, worker PID, start and expected stop timestamps,
actual worker and wrapper stop timestamps, their separate real exit codes,
shutdown mode, stop reason, status, and (when applicable) writer-guard path.
Reopening a registry requires the same run identity.

A collector segment is successful only when its real exit code is zero and its
durable stop reason is one of `DURATION_REACHED`, `MAX_CYCLES_REACHED`, or
`GRACEFUL_STOP`. A planned intermediate segment is persisted as
`SCHEDULED_RESTART`; a nonzero exit is `PROCESS_FAILED` and cannot be relabelled
as a restart. A crash initiates coordinated shutdown instead of normal outcome
or dataset finalization.

Writers stop in dependency order: collector, decision runtime, intake, then
market producer. The coordinator first requests graceful stop, then uses
bounded terminate/kill escalation. A missing exit code, a process still alive,
or a remaining registered writer guard makes finalization fail closed. Final
outcome observation and dataset construction run only after this barrier is
verified. Their exit codes and the finalizer's own exit code are durable too.

## Telemetry and sufficiency

Structured telemetry exposes discovered decisions, scheduled/waiting/due
horizons, outcomes, missing and superseding outcomes, rebuild count/rows,
coverage, backlog, oldest due age, and cycle latency. Typed warnings use stable
codes and a durable cycle cooldown.

`data-sufficiency-report.json` records, by horizon, scheduled, due, complete,
partial, missing, coverage ratio, unique tokens, and unique decisions. Global
metrics include temporal range, unique days, and analytical/risk decision
distributions. `CalibrationReadinessPolicyV1` is an inactive future hook with
no thresholds and no readiness verdict.

## Bounded long-run template

This is a command template only; V6.8.3a implementation validation does not run
it:

```powershell
$env:OPENBLAS_NUM_THREADS = "1"
$env:OMP_NUM_THREADS = "1"
$env:MKL_NUM_THREADS = "1"
$env:PYTHONDONTWRITEBYTECODE = "1"

& ".venv\Scripts\python.exe" `
  -m m3m3.campaign.prospective_evidence_capture_v1 `
  --shadow --execution-disabled `
  --root "data\shadow\prospective_evidence\v6_8_3a\<run-id>" `
  --decision-root "data\shadow\decision_runtime\v6_8_1\<decision-run>" `
  --fused-snapshots-db "data\prospective\cohort_gmgn_v1\shadow.sqlite3" `
  --code-head "<git-head>" `
  --duration 21600 `
  --cycle-interval 30 `
  --allow-source-growth
```

Omit `--allow-source-growth` for a certification against frozen source files.
There is no unbounded default: exactly one of `--duration` or `--max-cycles` is
mandatory.

## Execution thread in a V6.8.13 campaign

Inside a V6.8.13 campaign the capture runs in a dedicated per-chain thread
(`capture_worker_v1`, contract section 4.5 of `V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md`).
The thread alone creates, starts, cycles and closes the capture. The capture
contract itself is unchanged.

## Known limitations

- V6.8.3 still records historical `stale_ratio` and materialization policy
  digest as null when the ledger never persisted them; V6.8.3a does not invent
  either value.
- V1 rebuilds a whole new dataset root after new observations instead of
  incrementally updating a prior root.
- External source growth can be allowed explicitly, but filesystem hashes alone
  cannot attribute an external writer; read-only SQLite handles are the process
  isolation guarantee in that mode.
- Data sufficiency is descriptive. No sample-size, coverage, class-balance, or
  calibration-readiness threshold is active.
