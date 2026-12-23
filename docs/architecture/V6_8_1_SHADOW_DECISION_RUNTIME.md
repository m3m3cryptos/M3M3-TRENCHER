# V6.8.1 Shadow Decision Runtime

## Scope and guarantees

This runtime observes durable decision triggers, evaluates the already validated
point-in-time decision stack, and records the result in the append-only shadow
decision ledger. It never creates an order, signs a transaction, submits a
transaction, reserves capital, requests a quote, or calls a network provider.

Both the code-level and configuration-level invariants are fixed to
`shadow_only=true` and `execution_enabled=false`. Startup fails closed if either
value changes, if an injected surface exposes a prohibited execution capability,
if the runtime module imports an execution namespace, if the source store is
absent, if the state policy changes for an existing root, or if ledger
verification is not `VALID`.

The only writable locations are beneath:

```text
data/shadow/decision_runtime/v6_8_1/<run-id>/
```

Source history is opened read-only. The runtime writes its queue/state database,
shadow ledger, telemetry, warnings, process metadata, writer lock, and final
report inside the run root.

## Lifecycle

```text
durable trigger
  -> durable inbox
  -> bounded admission
  -> point-in-time materialization at trigger T
  -> source binding
  -> signal fusion
  -> Fast Decision Gate
  -> Reflex Risk Gate
  -> durable LEDGER_PENDING prepare
  -> canonical closed-frontier publication
  -> append-only shadow ledger
  -> atomic state link + monotonic high-water commit
```

The durable pipeline states are:

```text
PENDING -> MATERIALIZED -> FUSED -> DECIDED -> RISK_EVALUATED
        -> LEDGER_PENDING -> LEDGER_COMMITTED
        -> DEFERRED (bounded retry for typed transient failures)
        -> FAILED   (deterministic or exhausted failure)
```

Each stage digest is checkpointed before the next stage. Before the ledger is
touched, runtime SQLite persists the expected ledger entry ID, exact content
digest/payload, chronology key, and the `advance_high_water` / `late_arrival`
classification. The ledger append is idempotent. One state transaction then
links the exact ledger identity and advances the token high-water only by `max`.
Startup reconciles either legal crash window: a prepared effect without a ledger
row is appended and linked; an exact existing row is only linked. A different
payload or multiple effects for one evaluation fail closed.

## Trigger contract and evaluation identity

`ShadowDecisionTriggerV1` supports activity, canonical trade, market-watch,
lineage-transition, market-snapshot, liquidity-snapshot, generic durable source
update, and explicit periodic-refresh triggers. A trigger contains chain,
network, token, source identity/digest, evaluation time, durable order, and
optional causal trigger IDs. Its ID is the SHA-256 digest of that semantic
payload.

The evaluation time is always the trigger time. The runtime never substitutes
its wall clock. Materializers therefore see only source versions available at or
before T.

The evaluation ID is deterministic over:

```text
runtime schema + chain/network/token + trigger_id + evaluated_at_utc
+ frozen policy fingerprint
```

The policy fingerprint commits to materialization and adapter versions plus the
fusion, decision, risk, and runtime policy versions/digests. Re-admitting an
identical trigger under identical policy is idempotent. Changing policy produces
a distinct evaluation ID and an existing run root rejects a policy mismatch.

## Durable queue, backpressure, and fairness

Every validated trigger has a durable runtime record. By default, saturation
of the admitted slots produces `WAITING`. Admission has independent global and
`(chain, network, token)` slot limits. Active slot counters are reconstructed from
SQLite at startup and updated under the single writer guard.

Ready work is ordered canonically within each token by evaluation time, durable
order, trigger kind, and trigger ID. Scheduling is deterministic round-robin
across sorted token identities, beginning after the last scheduled token. A hot
token can reach its per-token limit without preventing a quiet token from using
available global capacity. Completed capacity is returned to waiting work after
each evaluation.

Ledger publication has a stronger global contract. The intake bridge closes an
exact cumulative prefix only after every configured source has drained through a
durable boundary. The persisted prefix contains its exact trigger identity set,
digest, maximum chronology position, and closure timestamp. Open-frontier work
cannot reach the ledger. Closed work is published only in:

```text
evaluated_at_utc, durable_order, trigger_kind, trigger_id
```

order. A later frontier may only extend the previous set with keys after its
maximum. Source rows discovered after closure with older event timestamps use
their later durable availability boundary, so they cannot reopen history. Replay
uses the identical publisher contract. Consequently arrival permutations have
the same causal parents, ledger IDs, previous hashes, entry hashes, and head.

The per-token runtime cursor is a high-water, not an ordering gate. Its key is
`(evaluated_at_utc, durable_order, trigger_id)`: newer advances it, an exact
duplicate is idempotent, and an older valid arrival is committed with
`late_arrival=true` without regressing the high-water.

Telemetry reports `NORMAL`, `THROTTLED`, or `PAUSED` pressure globally and for
each `(chain, network, token)` identity. `WAITING` rows form the durable paused
inbox; the active `ADMITTED` queue remains bounded.

## Optional hard pending limit

A new campaign can freeze `max_runtime_queued_triggers` using
`--max-runtime-queued-triggers` on `start` or the `campaign` section of local
`config/local/settings.json`. The CLI takes precedence. Omit the key to disable
the limit. Legacy contracts and disabled policy fingerprints retain their
serialized form. The setting takes whole numbers from 1 to 2,147,483,647, a
signed 32-bit configuration range. It has no production default and may be
lower than either admitted-slot limit. Resume and replay read the frozen
contract.

Solana and Robinhood each get the configured capacity. A queued identity is
WAITING or ADMITTED, including deferred retries and a prepared ledger effect
awaiting its durable link. Completion, terminal failure or signal expiry
releases capacity. Reassignment between WAITING and ADMITTED keeps the same
reservation. The existing global and per-token slot rules still schedule work
that has a reservation.

Admission uses the caller's durable arrival order. The campaign bridge reads
its append-only trigger table in SQLite insertion order for this policy. Each
cycle records a disposition for every newly visible trigger in that order before
evaluating the accepted batch. The engine records admission decisions in
individual atomic SQLite transactions. A resumed pass encounters previously
recorded identities as duplicates and continues with the remaining arrivals.
Publication still follows the separate canonical chronology. A hot token may
fill the total pending queue and cause later arrivals, including quiet tokens,
to receive load rejections.

At the cap, a new identity gets `NOT_ADMITTED_LOAD` with reason
`RUNTIME_QUEUE_LIMIT_REACHED`. The original source and intake records remain
available. SQLite commits the runtime trigger, terminal status, receipt and
tally together. The receipt binds the trigger and would-be evaluation identity,
source digest, chain, frozen policy fingerprint, admission time and generation,
and the recorded depth and limit at that admission event. Repeated arrivals
keep their first disposition. Rejection creates no decision or ledger effect,
so outcome capture has no ledger entry to discover for it. When signal validity
is enabled, the expiry guard still runs on accepted work at the normal attempt
boundary.

Replay verifies the receipt as a record of what the engine observed at
admission. It checks that the recorded depth equals the frozen limit and
validates the trigger, disposition, receipt digest, intake membership,
canonical position and absence of a ledger effect. Replay does not reconstruct
the historical numeric queue depth from independent evidence. Rolling replay
advances the verified source position through terminal dispositions, including
segments with zero ledger appends. Sealed replay verifies the complete
frontier and reconciles the durable tally with runtime records. Decisions
retain the original ledger sequence and token high-water.

Enabled telemetry reports cumulative `accepted` and `not_admitted_load` and
current `admitted`, `waiting`, `queued` and `configured_limit` by chain.
`accepted` includes terminal results of work that received a reservation.
The per-token pressure summary describes pending work for this policy.
Checkpoint and final drain expose the same per-chain counts. Load rejection
is a terminal disposition and therefore does not block technical closure.
Campaign progress and the campaign-level V2 reassessment surface overload as
a readiness blocker in addition to the existing scientific checks.

The cap bounds decision-engine work. Source ingestion, canonical frontier
evidence, receipts, ledger and other append-only history can still grow. The
runtime tally and pending selection use bounded state or indexed pending ranges.
The existing input snapshot, frontier verification and sealed audits still read
historical evidence.

## Retry and DEFER semantics

Failures have stable typed codes. Only errors explicitly marked transient are
retried. Retry count and next retry time are durable; delay is the fixed policy
backoff multiplied by the attempt number. The retry limit is finite.
Deterministic failures become `FAILED` after one attempt and cannot form a retry
storm.

No current runtime error qualifies as a nonblocking failed-work disposition.
The two retryable `MISSING_SOURCE` sites represent a missing causal ledger
parent or missing risk context. Retry exhaustion at either site gives
insufficient evidence to waive continuity or risk requirements. The durable
reason is reported in the campaign checkpoint and final drain. Prepared ledger
effects, materialization integrity failures, contradictions, and other
`FAILED` rows remain blocking. Expiry and load rejection continue to use
their existing individually verified no-ledger-effect receipts.

An analytical `WATCH` or risk `DEFER` is still a successful logical evaluation
and is appended once to the ledger. V1 deliberately does not create automatic
temporal re-evaluation triggers. A later evaluation requires a new durable source
trigger or an explicit periodic-refresh trigger.

## Optional signal validity

The campaign can freeze `signal_validity_seconds` in its start contract.
Omission disables expiry, including for legacy contracts. The accepted range is
one whole second through 30 days, the existing maximum campaign duration. That
ceiling bounds configuration and does not prescribe a validity period.

The signal time is the durable trigger's `evaluated_at_utc`. The runtime
captures one explicit UTC attempt boundary per cycle and subtracts the signal
time at the trigger contract's microsecond precision. Age equal to validity is
eligible. Greater age expires. A trigger ahead of the boundary waits. A
regressed requested boundary pauses new decisions until the clock catches up
to the durable floor. A cooperative yield preserves the effective boundary
across calls and restarts. The normal campaign requests its post-acquisition
pipeline boundary, the checkpoint drain requests its fixed checkpoint boundary,
and final drain batches request the same fixed stop-barrier boundary. A yielded
pass finishes at its retained boundary before a fresh pass starts.
Queued work, retries, and materialization all use that boundary for the guard.
Evaluation inputs continue to use the original trigger time.

An expiry writes `EXPIRED` and its receipt in the same state transaction.
The receipt binds the chain, trigger and evaluation IDs, trigger source digest,
frozen runtime fingerprint, both UTC timestamps, exact age in microseconds,
validity, and reason `SIGNAL_VALIDITY_EXCEEDED`. WAITING and ADMITTED work can
expire. ADMITTED work releases its global and token slot. A prepared ledger
effect is reconciled before the guard runs. Expirations leave token high-water
at the last qualifying ledger commit and do not create ledger parents.
An explicit dependency on a ledger parent still requires that parent.

Canonical expiry and decision attempts share the per-cycle work budget.
Indexed closed positions make a validated expiry a terminal step in the
canonical prefix. An unresolved head still blocks later decisions. The
existing runtime admission limits and capture limits govern separate queues.
This policy changes neither outcomes nor the signal production schedule.

## Crash and restart

The test harness injects crashes at nine boundaries:

1. before materialization;
2. after materialization;
3. after fusion;
4. after analytical decision;
5. after risk evaluation;
6. after durable ledger prepare and before append;
7. after ledger append;
8. before the runtime state commit;
9. after the state link update but before its transaction commit.

At every boundary, reopening the same root preserves the trigger inbox, pending
work, retry metadata, generation, and committed token cursor. The append-only
ledger remains valid and contains one logical effect per evaluation. Runtime
generation increments on each physical open, while existing item generation is
preserved.

## Replay

Enabled campaign replay walks the source frontier's closed positions and
validates each expired receipt against runtime state, frozen policy, and durable
intake membership. It evaluates surviving decisions with their recorded attempt
boundaries and original policy and compares the ordered ledger. Rolling replay
tracks a source position and cumulative disposition digest alongside the ledger
sequence. An expiry-only segment advances the former. Final replay revalidates
the sealed prefix and checks the tail against the full source head and
disposition digest. Offline replay independently validates and replays the copy
of the full sealed input and compares its proof against the recorded close.
Receipt validation uses source evidence, with replay wall time used only for
execution budgets and progress.

Rolling replay with this policy requires canonical publication. Full runtime
replay also covers standalone append order, including older late arrivals.

Runtime replay reads the original durable trigger set and the same read-only
source stores under the frozen policies, rebuilds into a fresh root, and compares
the ordered ledger on:

- evaluation ID;
- materialization digest;
- fusion input and result digests;
- decision digest;
- risk digest;
- ledger entry ID;
- entry hash.

Physical insertion order does not affect logical trigger order or the resulting
ledger chain. Final drain additionally requires `FAILED=0`, `LEDGER_PENDING=0`,
no null/broken runtime-to-ledger links, exact identity anti-joins, no pending
work, a valid ledger, and replay `MATCH`.

## Telemetry and warnings

Each cycle persists a versioned JSONL snapshot and the equivalent durable SQLite
record. It includes queue/admission state, pending/committed/failed/retry counts,
per-token progress, oldest pending age, source missing/stale/invalid counts,
decision and risk totals, per-stage latency, RSS, and the fixed safety flags.

Stable health codes cover growing queue, no progress, retry storm, ledger
contradiction, ledger verification failure, source staleness, evaluation latency,
token starvation, and forbidden execution capability. Persistent conditions use
a cycle-based cooldown to avoid warning amplification.

## CLI contract

The CLI requires both `--shadow` and `--execution-disabled`, a validated run-root
subdirectory, a read-only signal-history SQLite database, an explicit trigger
JSONL file, and explicit versioned point-in-time risk contexts. Exactly one of
`--duration` or `--max-cycles` is required. Duration must be finite and positive;
cycle count must be positive. With neither bound the runtime refuses to start.

The start metadata records run ID, PID, UTC start/deadline, code HEAD, safety
flags, all policy versions/digests, capacity limits, and the combined policy
fingerprint. No endpoint, provider, or network fallback exists.

Future smoke command, after an operator has prepared the three durable input
files (this command has intentionally not been executed during V6.8.1):

```powershell
$repo = '<repo-root>'
$python = '.venv\Scripts\python.exe'
$runId = 'smoke-' + (Get-Date).ToUniversalTime().ToString('yyyyMMdd-HHmmss')
$root = Join-Path $repo "data\shadow\decision_runtime\v6_8_1\$runId"
$history = Join-Path $repo 'data\shadow\decision_inputs\source-history.sqlite3'
$triggers = Join-Path $repo 'data\shadow\decision_inputs\triggers.jsonl'
$risk = Join-Path $repo 'data\shadow\decision_inputs\risk-contexts.json'
if (-not (Test-Path -LiteralPath $history)) { throw "Missing read-only history: $history" }
if (-not (Test-Path -LiteralPath $triggers)) { throw "Missing triggers: $triggers" }
if (-not (Test-Path -LiteralPath $risk)) { throw "Missing risk contexts: $risk" }
$env:OPENBLAS_NUM_THREADS = '1'
$env:OMP_NUM_THREADS = '1'
$env:MKL_NUM_THREADS = '1'
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:PYTHONPATH = (Join-Path $repo 'src')
Set-Location -LiteralPath $repo
& $python -m m3m3.campaign.shadow_decision_runtime_v1 --shadow --execution-disabled --shadow-root $root --history-db $history --trigger-jsonl $triggers --risk-context-json $risk --max-cycles 3 --cycle-interval 1
```

## V1 limitations and V6.8.2 boundary

- Trigger acquisition is SQLite-authoritative; JSONL is a compatibility/audit
  export. The same bridge SQLite carries the closed publication frontier.
- Risk contexts must be supplied as explicit versioned point-in-time snapshots.
- Only one writer may own a run root.
- Automatic time-based re-evaluation of `DEFER` is intentionally omitted.
- No router, execution engine, quote acquisition, signing, submitting, trading,
  or capital reservation is present.
- Operational service management, richer trigger-store integration, and any
  execution-facing design remain outside V6.8.1 and require a separately scoped
  V6.8.2.
