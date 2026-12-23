# Wallet RPC Shadow Endurance V6.6.3

## Scope

V6.6.3 is an orchestration layer over the validated V6.6.2 shadow runtime and
the V6.6.1 offline replay. It does not introduce another wallet pipeline and
never exposes an execution surface. `execution_enabled` is always `false`.

The runner has a mandatory finite duration, supports one to five wallets, and
keeps every mutable artifact under a validated `data/shadow/v6_6_3/<run>/`
root (or an explicit external test root). A missing cohort, empty cohort, or
missing RPC environment variable is a fail-closed configuration error.

## Predictable run layout

```text
process/pid.json
process/start.json
process/expected-stop.json
process/sessions.jsonl
process/stop.request
stdout.log
stderr.log
state/*.sqlite3
evidence/archive.sqlite3
telemetry/snapshots.jsonl
telemetry/health-warnings.jsonl
replay/checkpoints/*-bundle.json
replay/checkpoints/*-replay-report.json
replay/final-bundle.json
replay/final-replay-report.json
divergence/checkpoints/*.json
divergence/final.json
reports/session-<n>.json
reports/final-report.json
```

Telemetry, warnings, sessions, PID metadata, expected stop metadata,
checkpoints, and the final report use versioned JSON or JSONL. Endpoint values
and credentials are never persisted.

## Safety and lifecycle

Before opening the loop, the runner applies the V6.6.2 static provider check,
including camelCase signing/submission names, and verifies that the shadow
runtime declares execution disabled. The pipeline only receives
`CapturingReadOnlyRpcV1`, whose dynamic tripwire refuses execution-shaped
attributes.

The original start timestamp and expected finish timestamp are durable. A
restart over the same root retains the logical `run_id`; each physical process
gets a new `session_id` and incremented session number. A cooperative
`process/stop.request` pauses the logical run after the current cycle, closes
SQLite, releases the writer guard, and permits a later restart. Reaching the
deadline performs final export, offline replay, divergence comparison, report
generation, cleanup, and process exit without external coordination.

## Replay and divergence

The first complete-evidence checkpoint, midpoint, and final checkpoint export
the existing V6.6.1 bundle. Replay runs in a temporary isolated directory with
the in-memory replay provider, so it cannot use the network. The durable
checkpoint artifacts remain under the endurance root.

The divergence report compares all nine semantic categories directly. Every
category is classified as `MATCH`, `DIVERGED`, `NOT_COMPARABLE`, or
`MISSING_INPUT`; the global result is `MATCH`, `DIVERGED`, or `INCOMPLETE`.
Reports include stable identities, counts, digests, complete identity lists,
and a bounded first useful example. Missing input or unfinished work never
becomes a false divergence or a false global match.

## CLI

The RPC endpoint must already exist in the named environment variable. The
runner deliberately has no public-endpoint fallback.

```powershell
$env:PYTHONPATH = "src"
python -m m3m3.campaign.wallet_rpc_endurance_v1 run `
  --shadow-root data/shadow/v6_6_3/endurance-YYYYMMDD-HHMMSS `
  --wallet-registry data/prospective/wallet_candidates.sqlite3 `
  --max-wallets 5 `
  --duration 2h `
  --cycle-interval 10 `
  --quote-native `
  --allow-nonsigner
```

For an autonomous Windows launch, invoke that command with `Start-Process`, a
repository working directory, a hidden window, and stdout/stderr redirection
to the run root. The duration watchdog is inside the Python runner; the
launching PowerShell or Codex session is not part of the lifecycle.
