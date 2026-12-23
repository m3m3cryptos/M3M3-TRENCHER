# Wallet RPC Catch-up V6 Design

Status: DESIGN ONLY / NOT IMPLEMENTED / LIVE NOT ACTIVATED

## Purpose and constraints

Wallet Intelligence currently couples signature discovery, transaction hydration,
classification, lineage processing, and cursor advancement inside one campaign
cycle. The first measured V4 cycle hydrated 2,166 transactions. At the configured
1.5-second RPC pacing interval, `getTransaction` alone has a theoretical floor of
54 minutes 9 seconds, before latency, retries, discovery, parsing, SQLite, or
post-RPC work.

V6 must bound wallet RPC work without weakening evidence semantics. It must not
change canonical trade, lineage, market-watch, Fusion, risk/execution, V4
scheduler, or V5 heartbeat behavior. V5 remains responsible for market service
opportunities between RPC calls; V6 is responsible for durable, bounded, fair
wallet catch-up.

Priority order:

1. correctness and no silent loss;
2. bounded campaign latency;
3. restart safety;
4. fairness;
5. live-data sensitivity;
6. observability;
7. throughput.

## 1. Current-state autopsy

### 1.1 Seed wallet discovery and cursor movement

`poll_solana_wallet_activity_once()` reads the activity cursor keyed by
`(chain, wallet_address, commitment)`.

- With no cursor and no explicit backfill, `FROM_NOW` requests one signature,
  writes that signature directly as the cursor, and deliberately hydrates no
  transaction. Existing history, including that newest transaction, is outside
  the feed by design.
- Explicit backfill requests one page of at most 100 signatures, hydrates the
  returned range oldest-to-newest, and advances to the newest returned
  signature. Older history beyond that explicit page is intentionally not
  represented.
- Resume discovery requests up to `discovery_pages` pages, each of
  `discovery_limit`, with `until=old_cursor` and `before=last_page_signature`.
  Solana returns newest-to-oldest. The combined range is deduplicated while
  preserving provider order and reversed for oldest-to-newest hydration.
- If a resume page is short, the old boundary is considered reached. If all
  configured pages are full, the code conservatively raises
  `new activity exceeds bounded paginated discovery capacity`; it performs no
  hydration and does not advance the cursor. Exactly-full capacity is also
  rejected because the code cannot prove that the boundary is next.
- During successful hydration, each activity observation is currently appended
  independently. The cursor is written only after all signatures in the range
  have completed. The architecture document describing a single final
  observation-batch transaction is therefore older than the current
  implementation; current code deliberately preserves transaction-by-transaction
  observation progress while retaining the old cursor until range completion.

For the live profile, one seed wallet can discover approximately
`10 * 100 = 1,000` signatures per cycle. A range larger than that makes no
forward progress. Lowering the limit alone makes this failure threshold smaller;
it does not create safe incremental catch-up.

### 1.2 Seed hydration and functional side effects

For each not-yet-observed signature, oldest first:

1. call `getTransaction`;
2. validate discovery slot against transaction evidence;
3. project a wallet activity observation;
4. invoke the live-trade batch processor;
5. persist canonical trade, market-watch registration, and root lineage
   registration where applicable;
6. append the activity observation;
7. after the complete range succeeds, advance the cursor to the newest
   discovered signature.

The order is important: required trade processing happens before the activity
observation becomes the replay marker. If a process exits after a canonical
trade is stored but before its observation is stored, replay rehydrates the
transaction and the canonical store accepts the identical deterministic event.

Market-watch and root-lineage bridge failures are caught and reported rather
than invalidating canonical trade truth. Market watches have a later campaign
reconciliation pass. Root-lineage registration has no equivalent full trade
reconciliation in the seed path; a transient root registration failure can
therefore remain missing after the activity observation causes future seed
polls to skip the signature. V6 should represent functional obligations
explicitly instead of treating one observation row as proof that every optional
bridge completed.

### 1.3 Seed failure and restart behavior

- Discovery failure: no new observation and no cursor movement.
- Individual transaction RPC/parse/slot failure: prior transaction observations
  may already be durable, the failing and later transactions are not, and the
  old cursor remains. On restart the range is rediscovered; existing
  observations are skipped and remaining signatures are retried.
- Crash after an observation but before final cursor advancement: the old cursor
  causes rediscovery, but the unique observation causes that signature to be
  skipped. When all remaining signatures complete, the cursor advances.
- Crash after final cursor commit: the next poll begins after the newest fully
  completed range.
- More than bounded discovery capacity: no signatures are persisted as pending,
  no transaction is hydrated, and every retry encounters the same condition.

The campaign catches a seed-wallet failure, records
`SEED_POLL_FAILED:<abbreviated-wallet>`, and continues to later seed wallets.
Wallet ordering is sorted and fixed, not rotating; a successful high-volume
wallet can therefore consume most cycle time before a later low-volume wallet
is reached.

### 1.4 Storage identities and idempotence

Current replay protections are strong but distributed across separate SQLite
databases:

- activity observation: unique `(chain, wallet_address, signature)`, inserted
  with `INSERT OR IGNORE`; the same signature is intentionally distinct for two
  wallets;
- activity cursor: mutable primary key `(chain, wallet_address, commitment)`;
- canonical trade: deterministic `event_id` primary key; replay validates that
  the payload is identical;
- canonical transfer: deterministic `transfer_id` primary key with identical
  payload validation;
- root lineage: deterministic lineage/root-buy identity; existing registration
  is returned;
- lineage child: primary key `(lineage_id, wallet_address)`;
- lineage balance: primary key `(lineage_id, evidence_id, wallet_address)` with
  `INSERT OR IGNORE`;
- market watch: unique asset identity plus deterministic trigger identity;
- `CycleCachedRpcV1`: successful `getTransaction` evidence is cached only in
  memory for the current cycle and keyed by signature. It is not restart state.

There is no transaction spanning activity, trade, transfer, lineage, market
watch, and campaign databases. Restart safety is therefore at-least-once plus
idempotent effects, not cross-database exactly-once delivery.

### 1.5 RPC retries and counters

The base RPC client allows an initial attempt plus two retries. HTTP 429, 5xx,
timeouts, and transport errors retry with bounded exponential delay. Pacing is
applied to every network attempt, not only each logical method call.

`CycleCachedRpcV1` counts logical calls, errors, cache hits/misses, accumulated
logical-call time, and maximum logical-call time. Base-client `attempts` and
`method_counts` include retries, but V6 metrics must expose their per-cycle
deltas explicitly. A synchronous call can still occupy roughly three
30-second timeouts plus backoff. A monotonic wall-time admission check can stop
starting new calls, but cannot make an already-running call preemptible. A hard
cycle deadline requires a compatible per-call timeout/cancellation design; V6
must document this one-call overrun rather than claim a strict deadline.

### 1.6 Lineage live polling

Lineage groups active memberships by wallet. A seed wallet present in lineage
reuses the seed batch and cycle cache. Other lineage wallets are discovered
separately.

For an already-bootstrapped lineage wallet with a cursor, discovery requests one
page up to `policy.discovery_limit` with `until=cursor`. A full page is rejected
as potentially truncated. Thus lineage live polling can also make no progress
under sustained activity above one page.

For a new/partial lineage wallet, bootstrap pages backward toward the earliest
relevant receipt slot/time. It stores:

- `bootstrap_before` pagination position;
- the newest signature/slot observed when bootstrap began;
- a partial-coverage flag.

When the boundary is reached it marks memberships bootstrap-complete and later
advances the activity cursor to the saved newest signature. New activity that
arrived during bootstrap is then discovered in the next live poll.

### 1.7 Lineage bootstrap restart hazard

The current partial-bootstrap checkpoint is not fully restart-safe:

1. discovery collects a bounded page/range;
2. `bootstrap_before` is advanced and committed immediately when coverage is
   partial;
3. only afterwards are transactions hydrated and functional effects applied;
4. activity observations for the wallet are appended after processing the
   collected range.

A crash or transaction failure after step 2 but before all of steps 3-4 causes
the next bootstrap call to continue older than the committed `before` value.
Unprocessed signatures from the checkpointed range need not be rediscovered.
The existing required-persistence retry test covers a one-page case that has not
entered the partial path; it does not cover this checkpoint-before-processing
hazard.

Lineage also discovers all wallets, then hydrates all unique signatures before
processing any wallet. Unique signatures are hydrated in lexical signature
order. One hydration failure aborts the complete lineage pass. The cycle-local
cache avoids duplicate calls for shared seed/lineage signatures and signatures
seen by several watched wallets, but it does not persist work across cycles.

### 1.8 Temporal behavior while backlog drains

- Seed: the old cursor remains until the entire discovered range completes.
  Activity arriving during hydration is newer than the range high watermark and
  will be discovered next cycle after the cursor advances. No gap exists while
  the range is within capacity, but the next live discovery is delayed by the
  complete hydration duration.
- Seed over capacity: the range is never durably captured, so neither old
  backlog nor new activity progresses.
- Lineage bootstrap: the bootstrap's newest watermark is fixed when scanning
  begins. Later activity is intended to be caught after bootstrap completes,
  but the partial-checkpoint hazard can create a gap after a failure.
- Lineage live over one page: cursor does not advance and no pending work is
  retained.

## 2. Failure and restart matrix

### Current implementation

| Failure point | Durable state | Restart behavior | Silent-loss risk |
|---|---|---|---|
| Before seed discovery returns | old cursor only | repeat discovery | no |
| Resume exceeds page capacity | old cursor only | repeat same failing range | no silent skip, but permanent no-progress |
| Seed hydration fails at item K | observations/effects for earlier items; old cursor | rediscover all; skip observations; retry K onward | generally no |
| After canonical trade, before observation | trade/effects may exist; old cursor | replay; deterministic trade dedupes | no canonical loss |
| After observation, before cursor | observation/effects exist; old cursor | rediscover and skip observed signature | no required seed-work loss under current ordering; optional lineage bridge may already have failed and will not retry |
| After cursor commit | complete observations/effects and new cursor | discover only newer signatures | no |
| Lineage live full page | old cursor | repeat same failure | no silent skip, but permanent no-progress |
| Lineage discovery/hydration fails before any cursor | no new cursor | repeat discovery | no for non-partial path |
| Partial lineage checkpoint committed, then crash during hydration | `bootstrap_before` points past current page; observations may be absent | next scan starts older | **yes: unprocessed checkpointed signatures may be skipped** |
| Lineage canonical effect written, cursor absent | canonical rows may exist | replay paths dedupe | no if signature is rediscovered |
| Process exits after all effects, before campaign state save | canonical stores/cursors may be ahead of campaign state/log | next cycle reconstructs totals from stores | no canonical loss; duplicate diagnostic/error events are possible |

### Proposed V6 invariants

| Failure point | Durable state | Restart action | Loss possible? |
|---|---|---|---|
| Before enqueue-page transaction commits | prior scan checkpoint | request same page again | no |
| After enqueue-page commit, before next page | queue rows plus matching `scan_before` | continue from committed `scan_before` | no |
| After scan seals, before hydration | complete durable generation | scheduler drains it later | no |
| During RPC/429/timeout | obligation remains pending/retryable | retry after backoff; other wallets remain eligible | no |
| After one side effect, before obligation DONE | side effect may exist; task still pending | replay idempotently | no |
| After activity observation, before lineage obligation | explicit lineage obligation still pending | process lineage; observation is not treated as universal completion | no |
| After every obligation DONE, before generation completion | all tasks done | recompute and seal generation completion | no |
| After generation completion, before compatibility cursor update | queue checkpoint authoritative | repair cursor projection | no |
| Validation conflict/slot contradiction | BLOCKED obligation and blocked generation | alert/manual resolution; never advance past it | no silent loss |

## 3. Alternatives A-F

| Alternative | Advantages | Risks/limits | Schema/tests | V5/restart/fairness |
|---|---|---|---|---|
| A. Global cycle budget | Simple upper bound on admitted calls/transactions; protects campaign cadence | Alone it cannot truncate a discovered range safely, and wallet A can consume everything. Wall time can overrun by one synchronous retried call | Configuration and scheduler tests; durable state still required | Compatible with V5; not restart-safe or fair by itself |
| B. Per-wallet budget | Prevents one wallet monopolizing a pass; natural round-robin unit | Requires a durable partial checkpoint. `N * wallets` is not a global bound. Processing first N then advancing the old cursor loses the remainder | Per-wallet progress state and crash/fairness tests | Compatible; fairer, but safe only with queue/checkpoint foundation |
| C. Persistent catch-up queue | Separates cheap discovery from expensive hydration; page progress and pending work survive restart; supports metrics and retries | New schema, migration, queue compaction, cross-database at-least-once discipline | Highest schema/test impact; directly solves restart and capacity failure | Best correctness foundation; fully compatible with V5 and fairness scheduler |
| D. Live lane + backlog lane | Keeps recent eligible work responsive while old history drains; makes backlog explicit | Blind overtaking can change lineage results. Newer lineage work may depend on an older transfer that creates a child membership | Lane/dependency columns and temporal-order tests | Compatible only when head-of-line dependencies are enforced; improves fairness/latency |
| E. Watermarks/checkpoints | Compact representation of scanned and committed boundaries; enables formal no-gap proof | A watermark without durable signatures cannot represent a partially processed interval. Confusing discovered vs processed watermarks recreates the current bug | Discovery generation/checkpoint tables and crash tests | Necessary companion to C, insufficient alone |
| F. Decoupled worker | Isolates campaign latency and can scale hydration independently | Adds process lifecycle, leases, writer coordination, shutdown, V5 placement, and more failure modes. Does not remove the need for C/E | Largest operational and integration burden | Potentially fair and restart-safe, but premature for current single-writer scale |

## 4. Recommendation

Use **C + E as the correctness core**, with **A + B as bounded/fair
scheduling controls**, and a **dependency-constrained D** for live sensitivity.
Do not introduce F in the first V6 implementation.

The initial V6 should remain a single Wallet Intelligence process and writer:

~~~text
durable discovery generations + durable obligations
        -> bounded deterministic scheduler
        -> existing RPC through CycleCachedRpcV1
        -> existing seed/lineage processors
        -> idempotent canonical stores
        -> obligation completion
        -> contiguous generation commit
~~~

V5 stays around the RPC boundary exactly as today. V6 calls the same wrapped
RPC less often per campaign cycle and yields between bounded calls; it does not
replace heartbeat servicing.

### Safety and liveness contract

The design separates safety from liveness:

- **No gap:** a scan checkpoint can advance only in the same queue-DB
  transaction that durably inserts/validates every signature in that page.
- **No silent loss:** a processed watermark can advance only over a sealed
  generation whose required obligations are all DONE. BLOCKED work remains
  visible and blocks that contiguous commit.
- **Restart safety:** functional work remains PENDING until its existing
  idempotent effects have committed; a crash causes replay, not omission.
- **No duplicate functional state:** execution is at-least-once, while
  deterministic primary keys and identical-payload checks make canonical state
  idempotent. Diagnostic attempt records may legitimately show retries.
- **Eventual catch-up:** every non-blocked wallet receives recurring positive
  deficit and backlog quota. Catch-up is guaranteed when the long-run allocated
  processing rate exceeds the arrival rate and RPC/provider failures eventually
  recover. No finite-budget design can promise convergence if arrivals
  permanently exceed service capacity; metrics must expose that condition.

### Budget model

V6 should configure independent ceilings:

- maximum logical RPC calls admitted per cycle;
- maximum transaction hydrations admitted per cycle;
- maximum discovery pages admitted per cycle;
- maximum transactions per wallet per round;
- monotonic cycle target duration, checked before each new RPC;
- reserved live/backlog shares with borrowing when one lane is empty.

The synchronous RPC timeout/retry envelope means target duration is an admission
bound with at most one-call overrun. Metrics must report both target and actual
duration. A stricter hard deadline is a separate transport change, not something
the queue can honestly guarantee.

### Fairness policy

Use a persisted deterministic deficit round-robin:

1. combine seed and lineage wallet obligations into one sorted wallet ring;
2. resume after the last wallet served in the previous cycle;
3. grant each wallet a small transaction quantum;
4. alternate until the global call/transaction/time budget is exhausted;
5. give LIVE and BACKLOG separate deficits; lend unused quota;
6. count one shared `getTransaction` once globally, while marking all eligible
   obligations it satisfies for accounting.

This lets a wallet with two transactions complete promptly while a wallet with
900 transactions makes bounded progress over many rounds.

### Temporal-order rule

Solana discovery order must be persisted explicitly. For each generation,
assign `history_position` in provider newest-to-oldest order. Existing semantic
processing order is the reverse: descending `history_position`, which also
preserves provider-authoritative order for signatures sharing a slot.

LIVE priority is allowed only for an obligation whose predecessors are
complete:

- seed trade detection may use a relaxed dependency because each canonical
  trade is transaction-local and deterministic;
- lineage obligations must remain chronological per wallet/lineage boundary;
  newer lineage work cannot overtake an older transfer that might create a
  membership or alter inventory;
- activity observation completion must not be used as a proxy for seed and
  lineage obligation completion.

This constraint preserves lineage semantics while still allowing live seed
work and idle wallets to receive service during a large unrelated backlog.

## 5. Proposed state machines

### Discovery generation

~~~text
IDLE
  | start from durable discovered watermark C0
  v
SCANNING
  | each page: INSERT signatures + UPDATE scan_before in one transaction
  | crash: repeat last uncommitted page
  v
SEALED
  | boundary C0 proven reached; high watermark H fixed
  v
DRAINING
  | obligations processed under budgets
  v
COMMIT_READY
  | every required obligation in generation DONE
  v
COMMITTED
  | processed watermark/cursor projected to H
  v
IDLE (next generation starts from H)

Any validation conflict -> BLOCKED (visible, no cursor advancement)
~~~

### Signature obligation

~~~text
DISCOVERED / PENDING
  | selected by fair scheduler
  v
HYDRATING (in-memory attempt; durable row remains pending)
  | RPC retryable failure
  +----------------------> RETRY_WAIT -----> PENDING
  |
  | evidence validated
  v
PROCESSING
  | write existing idempotent functional effects
  | crash before DONE => replay
  v
DONE

Evidence contradiction or deterministic persistence conflict -> BLOCKED
~~~

`HYDRATING` and `PROCESSING` need not be durable states in the initial
single-process implementation. Keeping the durable row PENDING until all
effects commit makes a crash naturally replay. If they are persisted for
diagnostics, startup must convert abandoned claims back to PENDING using a
lease/owner protocol.

## 6. Schema proposal

Use a new dedicated queue database, for example
`wallet_rpc_work_v1.sqlite3`. This avoids changing canonical databases and keeps
discovery checkpoint plus enqueue atomic within one SQLite transaction. No
migration is executed by this design.

### `wallet_rpc_discovery_stream_v1`

| Column | Meaning |
|---|---|
| `stream_id TEXT PRIMARY KEY` | deterministic identity |
| `chain TEXT NOT NULL` | `solana:mainnet` |
| `wallet_address TEXT NOT NULL` | explicit wallet |
| `commitment TEXT NOT NULL` | confirmed/finalized isolation |
| `purpose TEXT NOT NULL` | `SEED`, `LINEAGE_BOOTSTRAP`, `LINEAGE_LIVE` |
| `state TEXT NOT NULL` | state machine above |
| `processed_high_signature TEXT` | last fully committed high watermark |
| `processed_high_slot INTEGER` | diagnostic/validation slot |
| `scan_before_signature TEXT` | next backward page boundary |
| `scan_high_signature TEXT` | newest signature of current generation |
| `scan_high_slot INTEGER` | high slot |
| `boundary_signature TEXT` | prior discovered watermark for live scans |
| `boundary_slot INTEGER` | lineage bootstrap boundary when available |
| `boundary_time_utc TEXT` | fallback lineage boundary |
| `generation_number INTEGER NOT NULL` | monotonic stream generation |
| `updated_at_utc TEXT NOT NULL` | observability only, never ordering truth |

Unique index: `(chain, wallet_address, commitment, purpose)`.

### `wallet_rpc_generation_v1`

| Column | Meaning |
|---|---|
| `generation_id TEXT PRIMARY KEY` | deterministic stream/generation ID |
| `stream_id TEXT NOT NULL` | owning discovery stream |
| `generation_number INTEGER NOT NULL` | contiguous order |
| `low_boundary_signature TEXT` | C0/exclusive boundary |
| `high_signature TEXT` | H/newest included signature |
| `high_slot INTEGER` | validation and metrics |
| `state TEXT NOT NULL` | `SCANNING`, `SEALED`, `DRAINING`, `COMMITTED`, `BLOCKED` |
| `discovered_count INTEGER NOT NULL` | durable count |
| `created_at_utc`, `sealed_at_utc`, `committed_at_utc` | metrics |

Unique index: `(stream_id, generation_number)`.

### `wallet_rpc_signature_v1`

One discovery fact per chain/commitment/signature, shared for cycle hydration
deduplication:

| Column | Meaning |
|---|---|
| `chain`, `commitment`, `signature` | composite primary key |
| `slot INTEGER NOT NULL` | discovery slot |
| `block_time INTEGER` | nullable provider time |
| `transaction_index INTEGER` | nullable same-slot ordering evidence |
| `discovered_at_utc TEXT NOT NULL` | metrics |
| `last_rpc_attempt_at_utc TEXT` | metrics/backoff |
| `rpc_attempt_count INTEGER NOT NULL` | logical attempts |
| `next_attempt_at_utc TEXT` | retry backoff |
| `last_error_code TEXT` | sanitized diagnostic code |

Do not mark a signature globally processed; processing is obligation-specific.
The initial V6 may keep hydrated evidence only in the existing cycle cache. A
crash can re-fetch it without correctness loss. Persisting parsed evidence is a
separate optimization requiring a validated `from_dict` contract.

### `wallet_rpc_obligation_v1`

| Column | Meaning |
|---|---|
| `obligation_id TEXT PRIMARY KEY` | deterministic task identity |
| `generation_id`, `stream_id`, `signature` | discovery provenance |
| `wallet_address`, `commitment` | task scope |
| `kind TEXT NOT NULL` | `ACTIVITY`, `SEED_TRADE`, `LINEAGE` |
| `scope_key TEXT NOT NULL` | seed identity or lineage/member scope |
| `lane TEXT NOT NULL` | `LIVE` or `BACKLOG` |
| `history_position INTEGER NOT NULL` | newest-to-oldest provider position |
| `state TEXT NOT NULL` | `PENDING`, `RETRY_WAIT`, `DONE`, `BLOCKED` |
| `attempt_count INTEGER NOT NULL` | processing attempts |
| `next_attempt_at_utc TEXT` | retry eligibility |
| `last_error_code TEXT` | sanitized failure |
| `completed_at_utc TEXT` | metrics |

Indexes:

- `(state, lane, next_attempt_at_utc, wallet_address)` for scheduling;
- `(stream_id, generation_id, state)` for contiguous commit;
- `(wallet_address, kind, state, history_position)` for predecessor checks;
- `(signature, state)` for one-hydration/many-obligations grouping.

### `wallet_rpc_scheduler_state_v1`

Persist `last_wallet_address`, live/backlog deficits, and scheduler version. It
contains no functional evidence and can be rebuilt deterministically if absent.

## 7. Algorithm pseudocode

### Durable discovery

~~~text
for wallet in round_robin_wallets while discovery_budget_available:
    stream = load_or_create_stream(wallet, purpose)

    if stream.state == IDLE:
        C0 = stream.processed_or_discovered_high_signature
        generation = begin_generation(boundary_signature=C0)
        stream.state = SCANNING
        stream.scan_before = null

    page = getSignaturesForAddress(
        wallet,
        before=stream.scan_before,
        until=generation.low_boundary_signature,
        limit=page_limit,
    )

    validate provider page and non-regressing pagination

    BEGIN queue_db transaction
        for signature in page:
            INSERT OR VALIDATE wallet_rpc_signature_v1
            INSERT OR IGNORE required obligations
            assign generation-local history_position newest -> oldest
        UPDATE stream.scan_before = page.last.signature
        UPDATE generation.discovered_count
        if page proves boundary reached:
            SET generation.high = first signature from first page
            SET generation.state = SEALED
            SET stream discovered watermark = generation.high
    COMMIT

    # Never persist scan_before unless every signature in that page is queued.
~~~

The discovered watermark, not the legacy processed cursor, starts the next live
generation. Therefore new signatures can continue to be discovered and queued
while earlier generations drain.

Only SEALED generations are eligible for hydration. This preserves the current
oldest-to-newest semantic order: V6 must prove the older boundary and know the
complete generation before processing its oldest item.

### Bounded fair hydration/processing

~~~text
deadline = monotonic_now + target_cycle_seconds
wallet_ring = eligible_wallets_starting_after(persisted_last_wallet)

while budgets remain and monotonic_now < deadline:
    wallet = next_deficit_round_robin(wallet_ring)
    obligation = oldest_eligible_head(wallet, preferred_lane=LIVE)
                 or oldest_eligible_head(wallet, lane=BACKLOG)
    if none:
        continue

    signature = obligation.signature
    evidence = cycle_cache.get(signature)
    if evidence is absent:
        if rpc_budget exhausted:
            break
        try:
            evidence = rpc.get_transaction(signature)
            validate evidence.signature and discovery slot
            cycle_cache[signature] = evidence
            metrics.transactions_hydrated += 1
        except retryable RPC error:
            mark all selected obligations RETRY_WAIT with backoff
            record 429/timeout/retry metrics
            continue with another wallet unless provider-wide backoff says stop
        except deterministic contradiction:
            mark obligation and generation BLOCKED
            emit actionable diagnostic
            continue

    for task in eligible_pending_obligations(signature):
        # Keep durable task pending until effects are durable.
        if task.kind == ACTIVITY:
            append observation idempotently
        elif task.kind == SEED_TRADE:
            run existing detection/canonicalization and bridges idempotently
        elif task.kind == LINEAGE:
            assert all required chronological predecessors are DONE
            run existing targeted trade/transfer/child/balance logic idempotently
        mark task DONE only after its required effects return successfully

    charge wallet quantum and global transaction budget
    persist scheduler rotation periodically

for generation in commit_ready_generations_in_order:
    if every required obligation is DONE:
        mark generation COMMITTED
        project compatibility activity cursor to generation.high
        advance stream processed watermark
~~~

Cursor projection occurs only after a sealed generation is fully processed.
Discovery itself may be several generations ahead. If cursor projection crashes,
the committed generation remains authoritative and startup repairs the cursor.

### No-gap argument for `S10 ... S1 C0` with budget three

1. Discovery receives newest-to-oldest `S10 ... S1` and atomically enqueues all
   ten before sealing generation G with low boundary C0 and high S10.
2. The processed cursor remains C0.
3. Hydration processes the oldest eligible obligations first, for example
   `S1, S2, S3`, and marks only those obligations DONE.
4. A crash leaves `S4 ... S10` pending. Restart reads the queue; it does not need
   to rediscover them.
5. Later cycles finish `S4 ... S10`. Only then can G commit and project the
   processed cursor to S10.
6. Activity `S11` arriving meanwhile is discovered in a new generation from the
   durable discovered watermark S10. It cannot erase or imply completion of G.

No operation advances a boundary over a signature that is neither durably
queued nor completed according to the boundary's meaning.

## 8. Migration plan

1. Keep V6 behind an explicit disabled-by-default runtime mode. Do not infer
   activation from the presence of tables.
2. Validate schema and algorithm entirely on temporary databases and recorded
   fixtures.
3. At a future approved maintenance boundary, stop the old writer gracefully,
   copy all campaign databases, and record cursor/lineage snapshots.
4. Create the separate queue DB. Import each existing activity cursor as both
   initial discovered and processed high watermark for the seed/live stream.
   This preserves the current no-history/FROM_NOW boundary.
5. For lineage memberships marked bootstrap-complete, initialize live streams
   from their existing safe cursor/high watermark.
6. For every incomplete/partial lineage bootstrap, **do not trust
   `bootstrap_before` as processed progress**. Reset pagination to
   `before=NULL`, retain the earliest active receipt slot/time as the lower
   boundary, and enqueue the complete relevant interval. This deliberately
   includes activity that arrived after the old bootstrap began. Existing
   observations, trades, transfers, balances, and memberships deduplicate
   replay.
7. Do not infer lineage-obligation completion solely from an activity
   observation created by the seed path. Re-evaluate applicable lineage work
   idempotently from its receipt boundary during migration.
8. Run a shadow queue audit that discovers/enqueues and reports counts without
   hydrating or moving compatibility cursors.
9. Compare queue coverage with existing cursor, observations, and lineage
   boundaries. Activation requires zero unexplained gaps.
10. Activate one controlled V6 writer only after V4/V5 settings are preserved
    explicitly. Keep rollback as disabling V6 and restoring the copied DB set;
    never delete queue evidence during rollback.

## 9. Test plan

### Required correctness and restart tests

- crash after discovery page receipt but before enqueue commit: page repeats;
- crash after enqueue commit: resume from matching `scan_before`;
- crash during hydration: obligation remains pending and cursor does not move;
- crash after observation persistence but before task completion: remaining
  seed/lineage obligations still run;
- crash after canonical trade/transfer persistence but before DONE: replay is
  identical and does not duplicate rows/effects;
- crash after generation COMMITTED but before activity-cursor projection:
  startup repairs cursor;
- wallet with more than 1,000 signatures: multiple cycles eventually seal and
  drain without capacity failure or gap;
- new activity during catch-up: next generation starts from durable discovered
  high watermark and captures it;
- `S10 ... S1 C0`, budget three: restart at every boundary yields all ten exactly
  once in canonical stores and at least once in task execution;
- two wallets, one with 900 transactions and one with two: the small wallet is
  served within one fair round;
- HTTP 429 and timeout: bounded base retries, persisted retry state, no cursor
  advancement, later recovery;
- repeated/per-page duplicate signatures: unique queue facts and deterministic
  obligations;
- same signature for two wallets: one hydration per cycle, distinct wallet
  observations;
- lineage + seed shared signature: one hydration, both explicit obligations,
  no duplicate canonical effects;
- process restart with nonempty queue and persisted scheduler rotation;
- repeated complete run: no new canonical rows, triggers, children, balances, or
  campaign detection events;
- slot contradiction or conflicting deterministic payload: BLOCKED state and
  no boundary advancement;
- same-slot signatures: provider chronology is preserved exactly;
- confirmed/finalized streams and obligations remain isolated;
- lineage bootstrap partial-page crash specifically reproduces and eliminates
  the current `bootstrap_before` gap hazard.

### Budget, fairness, and observability tests

- global RPC, hydration, page, and per-wallet budgets are never exceeded except
  the documented single synchronous-call wall-time overrun;
- persisted round-robin starts after the previous cycle's last wallet;
- LIVE quota is reserved, unused quota is borrowable, and lineage predecessor
  constraints prevent unsafe overtaking;
- V5 progress callback runs before/after every actual RPC and market heartbeat
  behavior is unchanged;
- metrics reconcile exactly with queue transitions and base RPC attempt deltas.

### Metrics required per cycle

- signatures discovered and newly queued;
- transactions hydrated;
- pending obligations/signatures;
- oldest backlog age;
- wallets with backlog;
- live versus backlog selections and completions;
- logical RPC calls and physical attempts;
- rate limits, retries, timeouts, and blocked contradictions;
- per-wallet budget consumed;
- discovery pages consumed;
- cycle target and actual monotonic wall time;
- generations scanning, sealed, draining, committed, and blocked.

## 10. What V6 must not change

V6 changes orchestration and durable work accounting only. It must reuse and
preserve:

- canonical trade classification and identity semantics;
- canonical transfer and lineage evaluation semantics;
- lineage receipt boundaries, hop/wallet limits, attribution, and ambiguity;
- market-watch registration, cadence, duration, capacity, and reconciliation;
- Fusion inputs, materialization, and price semantics;
- risk and execution boundaries;
- V4 scheduler selection;
- V5 heartbeat opportunities around RPC calls;
- RPC commitment isolation and standard Solana read-only method allowlist.

V6 must not claim exactly-once execution across separate databases. Its contract
is durable no-gap discovery, at-least-once task execution, deterministic
idempotent functional effects, and cursor advancement only after contiguous
completion.
