# V6.8.13 Prospective Calibration Campaign

Operator and developer contract for the campaign orchestrator. `CLAUDE.md`
("Campaign rules", "Dashboard rule") is the operational rule source; this
document describes the mechanism and what the code does and does not prove.
Original line references use `4bf54b0` (2026-11-11). Updated references for
certified close, recovery and offline replay use `0acc7a5`.
Where code and `CLAUDE.md` disagree, or a fact could not be established from
code, it is listed in section 8 instead of being resolved here.

Citation keys (all under `src/m3m3/`):

| Key | File |
|---|---|
| `C` | `campaign/prospective_calibration_campaign_v1.py` |
| `O` | `campaign/offline_replay_v1.py` |
| `M` | `campaign/close_manifest_v1.py` |
| `V` | `campaign/close_certification_v1.py` |
| `S` | `campaign/shadow_v1.py` (market supervisor) |
| `L` | `campaign/local_settings_v1.py` |
| `R` | `campaign/shadow_decision_runtime_v1.py` |
| `W` | `storage/prospective_campaign_v1.py` |

## 1. Status and scope

- Shadow-only observation. The orchestrator composes the market supervisor,
  feature-evidence acquisition, the durable intake bridge, the shadow decision
  runtime and the prospective outcome capture; it owns no scoring, risk or
  readiness thresholds (`C:1-8`).
- Execution flags are constants, not configuration. The contract hard-codes
  `shadow_only: True`, `execution_enabled: False`, `signer_present: False`,
  `private_key_present: False`, `swap_enabled: False`, `orders_enabled: False`,
  `live_money_possible: False`, `gmgn_read_only_only: True` (`C:464-473`). Each
  checkpoint repeats the same literals (`C:961-964`). They are written, never
  read back as a gate.
- `FORBIDDEN_ENVIRONMENT_KEYS = (GMGN_PRIVATE_KEY, PRIVATE_KEY,
  SIGNER_PRIVATE_KEY, EXECUTION_PRIVATE_KEY)` (`C:112-114`).
  `_sanitise_process_environment` removes them from the manager's `os.environ`
  and from the environment passed to the market supervisor, and sets
  `M3M3_EXECUTION_ENABLED=0` and `M3M3_SHADOW_ONLY=1` (`C:1086-1093`). It strips
  silently; it does not abort. It is called only from `_start_market`
  (`C:1112`) and that method returns early, before sanitising, when a market
  supervisor is already RUNNING (`C:1099-1101`).
- The campaign never starts the dashboard (no dashboard reference in `C`). The
  dashboard start and health check are an operator step required by `CLAUDE.md`,
  always together with the Android mobile API on the same root
  (`python -m m3m3.mobile_api.launcher_v1`, see the dashboard rule in `CLAUDE.md`).
- The acquirer opens `data/trenches.db` of the repository root read-only
  (`C:1180`, `campaign/live_feature_evidence_acquisition_v1.py:532`).
- `campaign/prospective_shadow_finalization_v1.py` is **not** part of this
  campaign. `C` does not import it, and only its own unit tests do. It is a
  separate process-registry and shutdown coordinator (`F` registry under
  `process/process-registry.json`, `process/shutdown-state.json`) that also
  writes a `reports/finalization.json`, but with a different schema
  (`m3m3-prospective-finalization-report/v1`) and a different root. Do not
  confuse it with the campaign's `reports/finalization.json` (section 5).

### Campaign chain scope

The owner paused Robinhood/EVM research on 2026-12-08 while shadow research
focuses on demonstrating Solana viability. Use `--chains solana` on the next
24-hour campaign, alongside `--duration-seconds 86400 --checkpoint-interval 1800`
and the approved Solana admission profile. Multichain code, contracts and CI
coverage remain available. Omitting `--chains` keeps the historical two-chain
campaign contract and digests.

The start command freezes the opt-in scope in the digested policy and the
contract's chain and artifact lists. Legacy contracts resolve to both chains.
`resume` and `resume-close` use the frozen scope. A Solana-only start rejects a
Robinhood admission-profile option. CoinGecko Demo admitted-token watch requires
the profile for each in-scope chain.

In a Solana-only campaign, the supervisor schedules Solana GeckoTerminal
discovery and optional GMGN discovery and enrichment. GeckoTerminal retains
the nominal Solana discovery cadence. Acquisition, intake, decision runtime,
outcome capture, checkpoints, drain proofs, replay and readiness operate on
Solana. Reference coverage, signal expiry reports and the dashboard use the
same scope. The close seal requires the Solana artifacts. An independent
offline replay reports one chain,
`solana`, plus `chain_scope: ["solana"]`. Replay rejects a request for a chain
outside the contract.

GeckoTerminal reference collection and liquidity verification share the same
request permits as discovery. Pausing Robinhood discovery frees shared
capacity. The reference scheduler's frozen rate, primary point priority and
liquidity lookup cap still apply.

### Decision-usable acquired evidence

A final `AVAILABLE` or `PARTIAL` snapshot without a `POST_T_UNSAFE` or
`NOT_SAFE_FOR_DECISION_AT_T` reason requires acquired source history with
`source_identity` equal to its `snapshot_id`. The acquirer appends the final
snapshot, then commits the encoded payload to source history. The checkpoint
identity audit checks that link, and both the decision runtime and offline
replay read the projected history through the durable intake bridge.

After provider merging, an `AVAILABLE` or `PARTIAL` result with a `None` payload
and no explicit safety exclusion becomes `MISSING` with `PAYLOAD_ABSENT`. The
acquirer retains its normalized values and provenance. The existing `MISSING`
contract excludes it from usable coverage and the snapshot-to-history check.
Results with either explicit safety exclusion retain their availability and
reasons.

GMGN security provides normalized facts and references for optional enrichment.
Its decision payload is deliberately absent, even when GMGN supplies an
observation timestamp. An RPC security payload can still back a merged
snapshot. Existing snapshots are append-only. The two stores commit separately.
The original crash window remains between those commits, when an interruption
can leave a final snapshot without its source-history row.

**Open question for the owner.** Should evidence without a provider observation
time remain decision-usable with the acquisition finish time? In the measured
8-hour campaign on 2026-11-24, 394 of 1,583 decision-usable final snapshots
(about 25%) used that fallback.

## 2. CLI

Entry: `python -m m3m3.campaign.prospective_calibration_campaign_v1 <command>`
(parser `C:2649-2666`, dispatch `C:2683-2738`).

| Command | Flags (default) | Behaviour |
|---|---|---|
| `start` | `--campaign-id` (`calibration-v1-<UTC YYYYmmdd-HHMMSS>`, `C:2686`); `--duration-seconds` (**30 days = 2 592 000 s**, `C:93`, `C:2654`); `--cycle-interval` (none); `--checkpoint-interval` (none); `--gmgn-mode` `auto\|enabled\|disabled` (none); `--foreground` | Validates policy, refuses a bad checkpoint cadence, writes the contract once, then spawns a detached manager (`run`) and waits up to 180 s for RUNNING, DEGRADED or FAILED. Exit 0 for RUNNING/DEGRADED, else 2 (`C:2684-2707`). With `--foreground` the manager runs in-process (`C:2699`). |
| `run` | `--campaign-id` (required) | Internal manager entry. Verifies the contract and policy digests, then uses the frozen policy from `contract.json`. |
| `status` | `--campaign-id` | Prints `campaign_status_v1` JSON. Exit 2 for `DEGRADED` or `FAILED`, readiness blockers, invalid latest or a missing checkpoint named by a `RUNNING` lifecycle, or an active lifecycle with `live=false`. Otherwise exit 0, including an idle or cleanly closed campaign without blockers. |
| `checkpoint` | `--campaign-id`; `--wait-seconds` (60); `--full-audit` | Writes `control/checkpoint.request.json` and waits for a new verified `checkpoints/latest.json` report. Exit 0 acknowledges delivery, including a report with blockers. Timeout raises `TimeoutError`. |
| `stop` | `--campaign-id`; `--wait-seconds` (60) | Writes `control/stop.request.json`, waits for CLOSED or FAILED, exit 0 only for CLOSED (`C:2726-2730`). Uncaught `TimeoutError` otherwise; the manager keeps finalizing (see section 8). |
| `resume` | `--campaign-id`; `--wait-seconds` (60) | `assert_resumable_v1`, delete `control/stop.request.json`, spawn manager, wait for RUNNING/DEGRADED/FAILED (`C:2732-2738`). |
| `recover-finalization` | `--campaign-id` | `recover_stopping_campaign_v1` (`C:7486-7536`). See section 4. |
| `resume-close` | `--campaign-id`, optional `--repository-root` | Foreground recovery of an interrupted stop or close on the same campaign and path. |

Duration, cadence and policy resolution for `start`:

- **Default duration is 30 days** (`DEFAULT_DURATION_SECONDS`, `C:93`) and is
  also the maximum (`C:396`). The policy accepts `1 s .. 30 d`. A calibration run
  must pass `--duration-seconds` explicitly, as `CLAUDE.md` requires.
- Default checkpoint interval is 24 h (`C:110`); accepted `1 s .. 86 400 s`
  (`C:402`).
- `start` refuses `checkpoint_interval >= duration` with stderr JSON error
  `CHECKPOINT_INTERVAL_NOT_BELOW_DURATION` and exit 2 (`rolling_replay_cadence_error_v1`,
  `C:2668-2680`, `C:2696-2698`). Reason in code: rolling replay only advances at
  checkpoints, so the close would otherwise replay the whole run. The check runs
  before any file is written. Example for 24 h: `--duration-seconds 86400
  --checkpoint-interval 1800`.
- Precedence: built-in `CampaignPolicyV1` default, then `config/local/settings.json`
  overrides, then explicit CLI flags (`C:2689-2695`). Local settings accept
  narrower ranges than the policy (for example checkpoint 60..86 400 s, cycle
  5..3600 s; `L:33-43`) and are validated with `CampaignPolicyV1(**values)`
  (`L:95-99`). Settings only seed `start`; a running campaign keeps its contract.
- Outcome-capture limits are set with `--max-observations-per-cycle` and
  `--max-scheduled-pending` or the corresponding local Settings fields in
  section 3.1.
- After a backward UTC step, the manager and capture workers pause time-bound
  work until UTC reaches their previous boundaries. Startup and running
  catch-up waits poll every 0.5 seconds and run for at most 900 monotonic
  seconds. The manager refreshes the heartbeat with `clock_wait_utc` and
  records `CLOCK_BEHIND_DURABLE_FLOOR` and `clock_gap_seconds` in lifecycle.
  A stop request or the absolute UTC campaign deadline sends the manager
  directly to the stop path. A checkpoint request stays pending while the
  clock is behind. Once admission is closed, finalization waits for up to
  600 monotonic seconds within the remaining budget and preserves the cleanup
  reserve. Clock-wait expiry records terminal `CLOCK_ROLLBACK_EXCEEDED_BOUND`.
- `--gmgn-mode` values: `disabled` builds no GMGN provider; `auto` enables it
  only when `GMGN_API_KEY` is non-empty; `enabled` requires the key and raises
  `GMGN_API_KEY_REQUIRED_FOR_ENABLED_MODE` otherwise (`C:1158-1161`). The market
  supervisor applies the same auto/enabled rule to discovery and raises
  `ALL_DISCOVERY_PROVIDERS_UNAVAILABLE` when neither native nor GMGN discovery is
  available (`S:281-285`).
- The campaign id must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$` (`C:92`, `C:161-164`).
  The Solana chain run id equals the campaign id; Robinhood uses `<id>-robinhood`
  (`C:333-334`).
- `ProspectiveCampaignWriterGuardV1` holds an OS lock for the owner’s lifetime,
  including any stale-marker takeover. The JSON owner marker remains at
  `process/campaign-state.json.writer.lock` for readers. The sibling `.gate`
  file is the permanent OS lock path. The checkpoint publisher uses the same
  guard in its own lock domain.

## 3. Policy constants

`contract.json` stores the frozen `CampaignPolicyV1` under `policy` and its
canonical digest under `policy_digest`. The manager verifies both the contract
and policy digests on every start. A different contract for an existing id
raises `IMMUTABLE_CAMPAIGN_CONTRACT_MISMATCH`.

| Constant | Value | Bounds enforced | Where |
|---|---|---|---|
| `duration_seconds` | 2 592 000 (30 d) | 1 .. 30 d | `C:93`, `C:396` |
| `cycle_interval_seconds` | 60 | 0.1 .. 3600 | `C:94`, `C:398` |
| `checkpoint_interval_seconds` | 86 400 | 1 .. 86 400 | `C:110`, `C:402` |
| `max_candidates_per_cycle` | 8 | 1 .. 64 | `C:368`, `C:413` |
| `max_evidence_age_seconds` | 172 800 | none | `C:369` |
| `max_concurrency` | 2 | 1 .. 8 | `C:370`, `C:415` |
| `rpc_max_requests_per_minute` | 12 | none in policy (settings: 1..600) | `C:371`, `L:37` |
| `gmgn_max_requests_per_minute` | 6 | none in policy (settings: 1..120) | `C:372`, `L:38` |
| `max_disk_bytes` | 150 GiB | none in policy (settings: 1..4000 GiB) | `C:373`, `L:40` |
| `minimum_free_disk_bytes` | 2 GiB | none in policy (settings: 1..500 GiB) | `C:374`, `L:41` |
| `in_campaign_dataset_builds` | `False` | bool | `C:380`, `C:408` |
| `dataset_build_interval_seconds` | 21 600 | 60 .. 30 d | `C:381`, `C:410` |
| `finalization_timeout_seconds` (global close budget) | 900 | 30 .. 10800 | `C:389`, `C:404` |
| `replay_timeout_seconds` (close replay budget) | 300 | 10 .. 1800 | `C:390`, `C:406` |
| `replay_no_progress_seconds` | 60 | 5 .. replay timeout | `C:391`, `C:408` |
| `gmgn_mode` | `auto` | `auto/enabled/disabled` | `C:392`, `C:416` |
| Chains | `solana`, `robinhood` | `start --chains solana` selects Solana only | [Campaign chain scope](#campaign-chain-scope) |
| Outcome horizons (s) | 300, 600, 1800, 3600 | fixed | `C:91` |
| `max_observations_per_cycle` | 100 attempts per capture cycle per chain | 1 .. 300, whole numbers | `start` / Settings |
| `max_scheduled_pending` | 10,000 pending tasks per chain for capture discovery | 4 .. 10,000, whole numbers | `start` / Settings |
| Runtime policy per chain | `max_pending_global=1000`, `max_pending_per_token=25`, `max_retries=3`, `max_evaluations_per_cycle=100` | fixed | `C:96-99` |
| Rolling replay segment | 5000 decisions per chain per checkpoint | fixed | `C:102` |
| Rolling replay timeout | 600 s per chain segment | fixed | `C:109`, `C:2158-2162` |
| Cleanup/report reserve | `min(60, max(5, 0.1 * budget))` = 60 s at 900 s | derived | `C:1904` |
| Final drain | at most 256 cycles; `min(300 s, remaining budget)`; 3 stagnant cycles fail | fixed | `C:1689`, `C:1967`, `C:1867` |
| Checkpoint drain | at most 8 cycles, 60 s | fixed | `C:1394` |
| Live-evidence staleness for `status` | 300 s | fixed | `C:111`, `C:2594-2598` |
| Market supervisor stop wait | 45 s | fixed | `C:1499` |
| Solana RPC client | timeout 12 s, cache 512 | fixed | `C:1154-1156` |
| GMGN provider | min interval 1 s, timeout 12 s, cooldown 60 s, cache 128 | fixed | `C:1165-1168` |
| Acquisition gate | `max_tokens_queued=64` | fixed | `C:1172` |
| Intake export interval | `None` (publish at first cycle and at clean close) | fixed | `C:108`, `C:1195-1198`, `C:2377-2380` |

Resource guards evaluated at every checkpoint (`C:1443-1492`):
`CAMPAIGN_DISK_BUDGET_EXCEEDED` (campaign bytes over `max_disk_bytes`),
`MINIMUM_FREE_DISK_BREACHED`, and `DISK_GROWTH_FORECAST_EXCEEDS_BUDGET` (growth
rate times planned duration over budget, only after 1 h elapsed). When one of the
three is present after a checkpoint, the manager writes `control/stop.request.json`
with `requested_by: RESOURCE_GUARD` and closes normally with those reason codes
(`C:2425-2438`, `C:2463-2467`).

### 3.1 Outcome-capture limits

Use **Capture attempts per cycle per chain** (`max_observations_per_cycle`)
and **Capture discovery pending threshold per chain** (`max_scheduled_pending`)
in local Settings, or pass `--max-observations-per-cycle` and
`--max-scheduled-pending` to `start`. Explicit CLI values win over Settings.
An explicit setting or flag freezes the resolved pair in the campaign contract,
including when the chosen values equal the defaults. Contracts with the implicit
pair retain the legacy encoding and digests. Foreground, detached and resumed
managers all use the contract. Solana and Robinhood have separate capture
workers and independent quotas. Capture still discovers at most 100 ledger
decisions per cycle per chain.

- The **attempt limit** charges one slot per selected horizon task. A complete
  observation, a missing-input observation and a late retry each use a slot.
  Reconciliation of committed outcomes and checking for late evidence happen
  outside the attempt count. A cooperatively yielded cycle keeps its cycle ID,
  batch and used slots. After a hard restart, a new cycle can reselect unfinished
  tasks and reconciles committed observations without duplicating identities.
- The **discovery threshold** counts `DISCOVERED`, `WAITING_REFERENCE`,
  `WAITING_HORIZON` and `OBSERVABLE` capture tasks. A decision needs room for
  all four horizons in one transaction. When fewer than four slots are free,
  discovery leaves the cursor behind that decision and picks it up in a later
  cycle when room returns. Recorded outcomes and archived `MISSING_INPUT`
  tasks use no pending capacity. Late evidence can reactivate archived tasks
  above the discovery threshold. Their attempts use the same worker quota.

Each worker publishes its active policy and digest in its capture
`process/start.json`. Capture `telemetry/snapshots.jsonl` reports
`attempts_this_cycle` against `max_observations_per_cycle` and
`scheduler_pending_at_cycle_end` against `max_scheduled_pending` in
`capture_limits`. `attempt_limit_reached` means all attempt slots were used.
When `discovery_blocked_by_pending_limit` is true,
`scheduler_pending_when_discovery_blocked` gives the count at the discovery
gate, before later processing can reduce it. That count is null in cycles
without a discovery block. Checkpoints copy the most recent completed payload's
limits, late requeue count and cursor under
`chain_reports.<chain>.last_capture_cycle`, together with the capture cycle ID
and its UTC boundary (`recorded_at_utc`).

In the isolated two-chain fixture with an attempt limit of **2** and discovery
threshold of **5**, both workers used **2/2** slots. Solana paused discovery at
**4/5** pending with a second decision waiting and finished at **2/5**.
Robinhood also finished at **2/5** after discovering its only decision. In a
separate fixture with limits **1** and **4**, four late reactivations raised
pending from **4** to **8**. The worker used **1/1** attempt and finished with
**7/4** pending. Discovery resumed once another full group fit.

The C2 final-drain probe with limits **1** and **4** returned
`blocking_total=0` while Solana's capture cursor covered one of two committed
decisions and three due tasks remained. C5 reproduces that case and requires
bounded capture catch-up after runtime and identity work converges. Each chain
uses the same fixed cutoff and drain deadline for all batches. The drain binds
the final capture cursor to the ledger head and verifies scheduled identities
and terminal outcome links. It reports undiscovered decisions and due tasks as
blocking, separately from later horizons and evidence windows still open at
the cutoff. A horizon whose target is exactly at the cutoff can be observed
when the required evidence was available by that instant. Missing-input
outcomes still follow the capture policy's evidence window. Horizons and open
windows beyond the cutoff retain their task rows and cease occupying discovery
capacity during close. The normal observation quota and discovery group limit
still apply. The runtime backlog is a lower bound until capture is measured.

The ceiling of **300** requires opt-in and is experimental. An isolated test
used **300/300** slots from 304 due tasks on Solana while Robinhood used **4/300**.
These fixture counts measure quota enforcement. Real throughput requires
campaign evidence. The offline 70% p95 demand criterion is a validation target
external to the runtime.

## Solana discard sample

`--discard-sample` enables the candidate register and the Solana reference
worker. The register freezes one Bernoulli draw per mint in the same transaction
as its first eligible event. Discovery and acquisition events are eligible,
including forwarded, selected, and capacity-discarded candidates. Admission
events are eligible when FILTERED or PENDING. Journal sequence determines which
event wins, including when batches commit out of timestamp order. Its event
timestamp, reason and market evidence stay fixed for the draw. A mint can
continue through normal discovery and admission independently of the sample.

The versioned hash uses the campaign seed, canonical chain and mint. Original
campaigns with the v1 draw used curve, DEX and unknown rates of 0.5%, 1% and
0.25%, doubled for candidate caps, queue caps and FILTERED or PENDING admission.
The v2 draw uses 0.35% for launch curves, 8.5% for DEX pools up to 15 minutes,
and 100% for the 15–60m, 1–6h, 6–24h and 1–7d bands. The stored stratum also
includes the FDV band and reason at the first event.

`--discard-sample-expanded` opts into the v3 draw with scheduler v2, discard
sampling and a reference budget of at most 120 requests per rolling hour. It
uses 0.115% for launch curves, 5.8% for DEX pools up to 15 minutes, 100% for
the four intervening age bands, and 70% for pools older than seven days.
Other strata have zero inclusion probability. The campaign contract freezes
the version, rate table and its digest, including the default probability.
The draw remains Bernoulli and the weight is the inverse of the configured
probability. Age-band targets are projections for a 24h run. The finer FDV and
reason cells remain available for analysis, where realized cell sizes vary.

The reference worker uses the event's fixed pool or an available GeckoTerminal
anchor at that event time. The entry is the first valid price observed strictly
after the event within 120 seconds. Exit windows start 5, 10, 30 and 60 minutes
after the event and allow 120 seconds for a mark. Any admission, bridge
trigger publication, or decision excludes the mint from `sampled_non_admitted`.
The original draw and provisional reference rows remain available for audit.
The `sampled_non_admitted` view contains one row per horizon, with both price
marks, their causes, and the fractional return when both marks are available.

The default reference budget is 60 GeckoTerminal requests per hour. In
scheduler v2 with the expanded sample, admitted and decided fixed entries and
exits fill batches first. If only sample or watch points are due and a
registered primary fixed point is due before the next slot, the scheduler
withholds the sample. `--discard-sample-requests-per-hour` defaults to 12
sample-only price requests per rolling hour inside the reference limit. A value
of zero permits only piggybacking. All requests also share the public quota
with discovery.

Existing candidate-register writers own the event and draw transaction. The
reference worker owns the price, exclusion, and sampling request records. At
close the manager drains the register before the reference worker seals its
points. `reports/final-report.json` includes the sample proof and per-stratum
seen, drawn, excluded, sampled and evaluable counts. The `seen` and `drawn`
denominators are counted before exclusions. Applying the inverse-probability
weights to retained mints assumes admission, decision and publication
exclusions are independent of the draw within each stratum. Report price
coverage alongside weighted analyses because missing marks can depend on the
stratum or request schedule. Offline replay recomputes the draw from the sealed
journal and verifies the sample proof without calling the provider.

## Price originals and channel sizes

`--capture-market-originals` requires `--reference-scheduler v2`. It freezes
`policy.market_originals_version = geckoterminal-pools-multi/v2` and
`policy.reference_store_max_bytes = 536870912`. The reference worker
writes the exact HTTP entity for each retained JSON price response
to `reference_market_originals_v1` in `outcome-reference.sqlite3`, in the
same transaction as the derived response and its attempts. The research
row links by request ID and includes the source, query-free endpoint path,
start, observation and availability times, HTTP status, media type, capture
version, SHA-256, byte length and body BLOB. Headers, redirect URLs and query
parameters are excluded. The engine and coverage use only derived data.
Under this version a JSON boolean in the selected price or reserve yields
`INVALID_PRICE_BOOLEAN` or `INVALID_RESERVE_BOOLEAN`, including on review of
an apparent `AVAILABLE` mark. Old contracts retain their original semantics.

A transport failure before any HTTP response uses an empty body with a
null status and an explicit response error. A complete non-JSON entity
(including HTML, empty HTTP entities and malformed JSON) has no stored body.
The worker uses the decoded content regardless of the advertised media type.
It writes only the request link, SHA-256, byte length, sanitized media type,
HTTP status and `NON_JSON_MARKET_ORIGINAL` in `reference_market_omissions_v1`
alongside the normal empty error projection. Replay requires exactly one
evidence row per response and checks the error projection. The manifest
binds the metadata, but the omitted bytes cannot be rehashed. An unretainable
body that would otherwise yield marks is rejected as an interrupted request.
Resuming a historical v1 contract retains complete non-JSON bodies verbatim
under its original key checks and 256 MiB limit. Only v2 uses omissions.
Only decoded JSON object keys are checked
for credentials. Public text such as names and symbols is never scanned.
An interrupted read or unsafe body leaves the durable request and scheduler
slot, including any sample reservation, without a derived response. The
worker records request ID, reason, status and known byte count in
`reference_market_interruptions_v1`, maintains the 429 pause and continues
at the next eligible slot. In `reports/outcome-reference.json`,
`rejected_originals` counts all recorded omissions and interruptions by
reason, including provider errors. Scheduler `interrupted_requests` also
includes crashes with no known response. Both the reference and final
reports give the run-wide v2 `omitted_originals` count from the omission
table. If the count is unavailable the final report shows `UNKNOWN`.

**Capacity at start.** New originals campaigns get 512 MiB (131,072 pages
at 4 KiB), enforced on each writer open. With the flag off the limit
remains 65,536 pages (256 MiB at 4 KiB). For the 220149 fixture, repacking 1,031 pools
from 453 liquidity pages into 34 complete groups of 30 produced a mean
48,784-byte compact body. The 30 largest resources together used 51,470
bytes. These are proxies for the public multi-pool endpoint. Allow 64 KiB
per start including metadata, index and page rounding. The same store
already used 64 MiB in 24 h with 1,427 price requests and 455 liquidity
lookups. Allow another 64 KiB per start for the shared tables, with a floor
of 64 MiB per day prorated by duration for low request rates.

For new captures, let `N = ceil(duration_seconds * reference_requests_per_hour / 3600)`.
Charge all combined starts as full price batches. Refuse creation with
`REFERENCE_STORE_CAPACITY` if `N * 64 KiB + max(N * 64 KiB, prorated floor)`
exceeds 75% of the cap (384 MiB). At 120/hour, 2 h (240 starts, 30 MiB)
and 24 h (2,880 starts, 360 MiB) fit. Seven days (20,160 starts, 2,520 MiB)
is refused. Cleanup prices actual SQLite and WAL bytes plus the manifest
hash pass. The guard estimates demand, so watch the file and counters.

For either scheduler, a startup failure or worker death sets
`logs/reference-worker.failed`. Live status and dashboard readiness show
`REFERENCE_WORKER_FAILED` immediately. The next manager cycle reports
degradation and the next checkpoint records the blocker. A new manager
clears the operational marker before starting its worker. Investigate the
failure and check the final worker report before using the run.

Only nonempty 2xx price entities enter the loss counters. A retained body
resets the streak. A rejected body (including an omission or a known
partial read) advances it. Non-2xx responses, empty bodies, redirects with
no entity, transport failures and liquidity lookups leave both counters
unchanged. Provider availability remains visible through pauses and coverage.

Five consecutive rejections or at least 12 losses in the last 20 eligible
responses raise `MARKET_ORIGINALS_SYSTEMATIC_REJECTION`. The ratio requires
a full window, about ten minutes at 120 eligible starts/hour. A 60% threshold
requires sustained majority loss and catches four losses followed by one
success repeated, while isolated rejections stay below it. The streak still
detects continuous loss about two minutes after the first rejection at that
rate. On open, the worker reconstructs both counters and any earlier alert
from request-ordered SQLite metadata. A later success cannot clear an alert.

The worker signals live readers via `logs/market-originals.rejected`.
The manager also uses the in-memory alert for checkpoints and close.
Check `originals_blockers` in both reports. CLOSED and FAILED readiness
readers consult the final report even if the marker is missing. A failure
before publication can carry the alert in lifecycle reasons. This warning
has no role in scheduling, decisions, replay proofs or certification criteria.

**Counters.** With capture enabled, each existing writer appends numeric
records to `logs/channel-bytes-v1-<channel>.jsonl`. The four channels are
GeckoTerminal discovery, GMGN discovery, GeckoTerminal price reference and
GeckoTerminal liquidity verification. The final report under
`channel_bytes.channels` lists discarded fields, totals and 24 h and 7 d
projections based on elapsed time. Missing or empty logs give `NO_RECORDS`
and corrupt logs give `INCOMPLETE`. Neither produces estimates.

- `requests_made` and `bytes_received` count live HTTP attempts and known
  body bytes or started GMGN trenches calls and stdout bytes. Partial reads
  count when exposed by the transport. Cache hits, denied permits, headers
  and unread bytes are excluded.
- `original_bytes_kept` and `mirrored_bytes` describe committed baseline
  retention. Gecko discovery retains canonical pages and a mirror, GMGN
  retains processed tokens, and liquidity retains decoded pages.
- `additional_original_bytes` estimates missing full payloads.
  `exact_body_append_bytes` also counts pages retained only in canonical form.
  `new_original_bytes_kept` counts newly committed price BLOBs. These
  overlapping measures must be compared separately.

Logs are best effort and outside the sealed evidence inventory. Reconcile
them against journals and file growth. Discovery retention, provider calls,
request rates and certification criteria are unchanged.

## Reference outcome coverage

The close report at `reports/reference-coverage.json` and the offline
`m3m3.campaign.reference_coverage_v1` analysis
report the same three measures for admitted and sampled non-admitted mints,
grouped by chain and 5, 10, 30 and 60 minute horizons. The denominator is all
eligible cohort exits due before the close cutoff. The report also shows
the count of later exits and the entry, exit and economic reason breakdowns.
The reference collector covers Solana. Robinhood admissions without a
registered reference point appear as unknown. Missing register evidence or a
missing admission journal for an enabled chain makes the report `INCOMPLETE`.

- `known_outcome_coverage` counts captured exit prices, verified terminal
  liquidity loss, and funded alternatives. `LIQUIDITY_LOSS_VERIFIED` requires
  a hashed same-mint response with explicit zero reserve and a successful
  token-pools check after the zero response becomes available. Both observations
  must be inside the exit point's window. The short first page must identify
  the anchored pool at zero reserve and show zero reserve for every returned
  pool. A funded alternative contributes to `known_non_loss_outcomes`, with
  exit price and economic return still unknown. Incomplete evidence leaves the
  liquidity outcome unknown. The lookup covers
  other pools of the same mint on page 1 of GeckoTerminal's
  `tokens/{mint}/pools` endpoint. Migration to a new mint is undetectable by
  this check. [Token-pools API](https://docs.coingecko.com/reference/top-pools-contract-address)
- `price_coverage` counts captured positive exit prices. Both zero liquidity
  and missing price remain outside the numerator.
- `economic_coverage` counts a verified liquidity loss only when an entry price
  was captured. A priced exit also requires a captured entry price, forming a
  measured return pair. The separate
  `assumed_total_loss_conservative_scenario` assigns a hypothetical −100% to
  unresolved matured exits and identifies the subset with captured entries.
  With adjudication enabled, uncertain exits with a captured entry move to
  their own disjoint scenario described below.
  The scenario leaves those exits unknown and contributes nothing to measured
  returns or PnL.

Provider errors, budget skips and unregistered points remain unknown.
`--liquidity-loss-verification` opts a scheduler v2 campaign into token-pools
lookups. The digested campaign contract freezes the opt-in at start and resume
uses the recorded value. An omitted flag disables lookups. The v2 worker can
take a slot ahead of batches that can wait, while protecting imminent fixed
primary points. It uses one shared permit per call and up to four lookup calls
per rolling hour within the combined reference cap. Offline replay verifies
the lookup slot, both rolling caps and combined pacing. The report records
reserved calls, response reasons, and the combined rolling peak. The journal
binds a lookup to its exit point and retains the zero response request as a
witness through later zero responses. Sample verification can use this reserve
while sample-only price requests are allowed. Archives without point-in-time
alternative-pool evidence retain unknown status for zero liquidity. The separate
report preserves the bytes of the historical outcome-reference report and its
replay proofs.

`--prioritize-reference-liquidity` requires liquidity-loss verification and is
also frozen in the campaign contract. It allows up to 60 lookups per rolling
hour for admitted fixed exits inside the same 120-request hourly budget. With
60 lookups in that window, up to 60 price requests remain. Both request types
still use the campaign-wide five-per-minute GeckoTerminal permit. Fixed points
take precedence over diagnostic watch points, which can wait while fixed
points are served.

## Bounded pending decisions

The next campaign can opt into `--max-runtime-queued-triggers` or set
`campaign.max_runtime_queued_triggers` in local Settings. The configured number
applies independently to each decision engine. Start freezes the value across
foreground, detached, resumed and replay paths. Omission keeps legacy admission
and policy digests. The decision cap and outcome capture limits govern different
queues. See the [shadow runtime contract](V6_8_1_SHADOW_DECISION_RUNTIME.md#optional-hard-pending-limit)
for admission order, proof and accounting.

In a synthetic hot-token lane, 150 arrivals and one decision per cycle produced
148, 297, 446 and 595 WAITING rows on the merged C2/C3 base. The fourth cycle
ended with 596 outstanding, one of them ADMITTED. The scheduler rebuilds the
WAITING view from that backlog, and terminalizing it takes additional drain
cycles. With a test cap of 64, the same four cycles ended with 63 outstanding
each. The runtime retained all 600 arrivals, accepted 67, committed four
decisions and recorded 533 load rejections.

With one pending identity and 0, 512 or 2,048 terminal load receipts, the
synthetic SQLite probe used 1,825, 1,898 and 1,898 VM steps for queue counts,
compact telemetry, slot reassignment, canonical selection and one rejection.
The full-history count used as a negative control took 20, 2,068 and 8,212
steps respectively.

A future authorized opt-in review should measure peak occupancy and queue age,
rejection rate by chain, token and trigger kind, and the resulting cohort and
outcome coverage. Measure decision-cycle, checkpoint and final drain latency,
replay cost, and history growth independently. Use those measurements to
choose any operational cap and assess selection bias.

## 4. Lifecycle, finalization, failure and resume

### 4.1 States

`STATES = STARTING, RUNNING, DEGRADED, STOPPING, CLOSED, FAILED` (`C:89`).
Each `_transition` bumps `sequence`, rewrites `lifecycle.json` atomically and
appends the same record to `lifecycle.jsonl` (`C:498-521`).

| From | To | Trigger |
|---|---|---|
| (none) | STARTING | `create_campaign_v1` if no lifecycle exists (`C:2512-2513`); `run()` start (`C:2397`) |
| STARTING | RUNNING / DEGRADED | first `_checkpoint()` after market store ready and pipeline open (`C:2406`, `C:1484-1491`) |
| RUNNING / DEGRADED | RUNNING / DEGRADED | every cycle (`C:2441-2454`) and every checkpoint; DEGRADED when `reason_codes` is non-empty |
| RUNNING / DEGRADED | STOPPING | loop exit: deadline reached or `control/stop.request.json` exists (`C:2413`, `C:2459`) |
| STOPPING | RUNNING / DEGRADED / STOPPING | during finalization `_checkpoint()` (OUTCOME_RECONCILE) and replay progress publication both call `_transition` and rewrite the state (`C:1484-1491`, `C:2314-2320`) |
| any | CLOSED | `_run_finalization` returned (`C:2463-2468`), then finalization status COMPLETE (`C:2469`) |
| any | FAILED | any `BaseException` in `run()` (`C:2471-2492`), or `recover-finalization` on a stranded close (`C:7516-7536`) |

The deadline is absolute: `created_at_utc + duration` fixed in the contract
(`C:427-431`). A resumed run past its deadline goes straight to STOPPING. Early
`stop` also yields CLOSED; the stop is visible only through `closed_at_utc` vs
`deadline_utc`.

`campaign_status_v1` reports `live` only if the manager PID is alive, and for
RUNNING additionally requires `last_durable_evidence_at_utc` within 300 s
(`C:2589-2599`). Reason codes seen by `status` include `MANAGER_NOT_RUNNING`,
`NO_RECENT_DURABLE_EVIDENCE` plus the lifecycle's own codes
(`TEMPORAL_INTEGRITY_VIOLATION`, `ROLLING_REPLAY_TIMEOUT`, `PENDING_EVIDENCE_UNMEASURABLE`,
`DUPLICATE_FINALS_UNMEASURABLE` and the three disk codes; `C:1453-1482`).

### 4.2 Finalization

Sequence in `run()` after the loop: STOPPING, finalization phase `STOP_REQUESTED`
(`C:2459-2460`), `_stop_market()` (outside the budget clock, `C:2461`), then
`_run_finalization` (`C:1897-2095`). Budget phase names differ from the persisted
finalization phases; both are listed in order.

A replacement manager verifies the surviving supervisor’s PID, creation time,
and campaign command, then requests a cooperative stop targeted at that process
identity. It requires both process exit and a matching `STOPPED` record with
its workers stopped. Observed descendants and open writer handles still veto
clean close. Unverified supervisor identity or shutdown yields `UNKNOWN` and
blocks close.

| # | Budget phase (`finalization-budget.json`) | Finalization phases written | Work and fail-closed checks |
|---|---|---|---|
| 1 | `DRAIN` | `DRAIN_STARTED`, `DRAIN_COMPLETE` | `_drain_pipeline` (`C:1689`): freeze bridge frontiers, per-chain worker threads each own their SQLite handles, drain until `blocking_total == 0`. Never calls the acquirer. Fails on timeout, rising backlog, 3 stagnant cycles, intake count change (`FINAL_DRAIN_ADMISSION_AFTER_STOP`), or 256 cycles. |
| 2 | `OUTCOME_RECONCILE` | `OUTCOME_RECONCILE_STARTED`, `..._COMPLETE` | Final `_checkpoint()`. Raises `PENDING_EVIDENCE_UNMEASURABLE`, `PENDING_EVIDENCE_REMAINS`, `TEMPORAL_INTEGRITY_VIOLATION`, `IDENTITY_CONTINUITY_MISMATCH`, `DUPLICATE_FINALS_UNMEASURABLE`, `DUPLICATE_FINAL_SNAPSHOT` (`C:1975-1993`). |
| 3 | `FREEZE_AND_QUIESCE` | `REPLAY_STARTED` (with `mutable_writers_quiesced`, `source_snapshot_digests`) | `_freeze_replay_tails` then `_close_pipeline(clean=True)`; raises `REPLAY_SOURCE_NOT_QUIESCENT` if any runtime has pending, failed or ledger-pending items (`C:2205-2213`). |
| 4 | `REPLAY` | `REPLAY_COMPLETE` | section 6.2; `REPLAY_DIVERGED` on any non-MATCH. |
| 5 | `SQLITE_CLEANUP` | `SQLITE_CLEANUP_STARTED`, `..._COMPLETE` | `_final_sqlite_cleanup` (`C:1602`): `FINAL_SQLITE_INTEGRITY_FAILED`, `FINAL_SQLITE_SIDECARS_REMAIN`. |
| 6 | `FINAL_REPORT` | `FINAL_REPORT_WRITTEN`, then `CLOSED` (status COMPLETE) | writes `reports/final-report.json` (`C:2052`). |

`FINALIZATION_PHASES` also contains `NOT_STARTED` (`C:524-529`). Every
`_finalization_transition` preserves earlier forensic keys and sets
`admission_closed = (phase != NOT_STARTED)` (`C:533-567`). The budget is checked
by `remaining()` only at phase boundaries, which raises `STOPPING_TIMEOUT` when the
900 s are used up (`C:1956-1961`); replay receives
`min(replay_timeout, remaining - reserve)` (`C:2002-2005`).

With `--close-integrity-workers 2` or `4`, the close checkpoint and final
SQLite cleanup use bounded subprocess checks. A WAL snapshot uses a read-only
hard link to the main database and a private copy of its WAL. The checker
matches the recoverable commit boundary, salts, page count and frame checksum
to the source WAL index. SQLite can recover the copy using an in-memory index.
The scratch directory and store must be on the same filesystem. A cross-device
hard-link error (`EXDEV`) fails the integrity barrier and blocks close.

On startup, the integrity coordinator checks for repository-root
`.close-integrity-*` scratch directories recorded with a coordinator PID and
process creation time. It removes identified dead-owner scratch and leaves
directories with live or unverified ownership in place, including older scratch
without an owner in its name.

### 4.3 What makes a run FAILED

`run()` catches `BaseException`, writes `reports/finalization-failure.json`
(phase, exception, traceback), marks finalization `FAILED`, best-effort stops the
market and closes the pipeline unclean, then sets lifecycle `FAILED` with
`reason_codes=[ExceptionType]` (`C:2471-2492`). Reasons that reach it (all
`RuntimeError`/`TimeoutError` unless noted):

- Checkpoint: `CHECKPOINT_IDENTITY_DRAIN_FAILED` (`C:1415`, `C:1441`; also writes
  `reports/checkpoint-drain-failure.json`), `ROLLING_REPLAY_DIVERGED` (`C:2183`).
- Startup: `MARKET_SUPERVISOR_EXITED:<rc>`, `MARKET_STORE_NOT_READY` (`C:1121-1130`),
  `MARKET_SUPERVISOR_STOP_TIMEOUT` (`C:1510`), `GMGN_API_KEY_REQUIRED_FOR_ENABLED_MODE`
  (`C:1161`), `CAMPAIGN_CONTRACT_DIGEST_MISMATCH` (`C:1073`).
- Finalization: every error named in the table above, plus
  `FINAL_DRAIN_TIMEOUT`, `FINAL_DRAIN_NO_PROGRESS`, `FINAL_DRAIN_CYCLE_LIMIT`,
  `FINAL_DRAIN_BLOCKING_BACKLOG_INCREASED`, `FINAL_DRAIN_ADMISSION_AFTER_STOP`,
  `FINAL_DRAIN_WORKER_*` (`C:1734-1870`); the drain also writes
  `reports/final-drain-timeout.json` (`C:1872`).
- Capture worker (section 4.5): `CaptureWorkerFailedV1` (reason code, from
  `CAPTURE_WORKER_FAILED:<chain>:<Type>`, `CAPTURE_WORKER_DIED:<chain>` and
  `CAPTURE_BOUNDARY_REGRESSED:<chain>:<last>:<new>`, all raised inside the worker)
  and `CaptureWorkerTimeoutV1` (`CAPTURE_WORKER_TIMEOUT:<chain>:<op>`). The reason
  code is the exception class, as for the others; the `CAPTURE_*` token is the
  message prefix.
- Not FAILED: a DEGRADED condition during the run (temporal violation, disk code,
  rolling replay timeout) only sets reason codes until the close re-checks it.
  A manager that dies leaves lifecycle RUNNING/STOPPING with `MANAGER_NOT_RUNNING`
  in `status`; nothing sets FAILED automatically.

For a stranded STOPPING campaign, `recover-finalization` requires a dead
manager and records `STOPPING_TIMEOUT` at STOP_REQUESTED or DRAIN_STARTED,
or `FINALIZATION_MANAGER_EXITED` later. FAILED and ordinary CLOSED runs stay
terminal (`C:7486-7536`). Even with certification off, the CLI now catches
`ValueError` and `OSError`, prints an error to stderr and exits 2. Previously
these exceptions propagated with exit 1. Returning a lifecycle, including
a recovered FAILED lifecycle, still exits 0 (`C:7778-7785`).

For certified close, each receipt binds the canonical digest of
`reports/close-manifest.json`. The operational exclusions apply only at
the campaign root (`M:20-24,50-82`). The walker checks entries with `lstat`
and rejects symlinks and reparse points before applying exclusions.

| Operational path | Why it can change |
|---|---|
| `logs/**` | Manager and supervisor output can grow through exit. |
| `control/**` | Operators can repeat stop and checkpoint requests. |
| `process/manager.json`, `process/.manager.json.*.tmp` | The manager publishes its exit by atomic replacement (`C:235-254,4612-4623`). |
| `process/campaign-state.json`, `process/*.writer.lock*` | Writer coordination includes the state path, lock marker, gate and stale markers (`W:123-232`). |

The process patterns match direct files only. The map includes
`process/gecko-budget.sqlite3`, nested process records and retry reports.
The lifecycle, journal, finalization and final report contain the receipt.
The manager commits their expected hashes in
`reports/close-publication.pending.json` before exposing CLOSED and seals them
in `reports/close-publication.json` afterward (`M:116-145`, `C:1102-1128,6995-7037`).
These carriers, the map, both publication files, atomic publication scratch
and operator classification are separate from the ordinary evidence map.

Readers show PENDING while a matching intent awaits publication. The manager
retries I/O errors with exponential backoff from 50 ms to 500 ms over five
seconds. An in-progress filesystem operation or verification can take longer.
After interruption, run `recover-finalization --campaign-id <id>` in the same
checkout. Recovery checks the intent against the receipt and carrier bytes,
then verifies metadata and full evidence hashes. It refuses to overwrite an
existing publication (`C:7448-7516`, `V:255-299`).

`classification.json` and `reports/close-publication.pending.json` are
**unauthenticated**. Neither can supply a PASS proof. INVALID, ABORTED and
unreadable classifications block readiness and reassessment. Removing one
can remove that veto, but all positive proofs still have to pass
(`V:344-380`). A fabricated intent can cause PENDING or interfere with
recovery. Recovery still requires an existing linked PASS receipt, recomputed
proofs and matching evidence. Local hashes establish consistency only.
They cannot authenticate the original operator decision or detect coordinated
replacement of the records and their hashes.

When the cleanup estimate no longer fits, certification fails with
`CLEANUP_REPORT_RESERVE_UNAVAILABLE`. Replay may use only the surplus above
251 s. With no surplus it records SKIPPED. A replay cut short by the floor
records TIMED_OUT. Cleanup and reporting continue under the global deadline.
Successful shutdown then yields CLOSED with a FAIL receipt and manager exit 2.
Global exhaustion and unrelated replay failures remain operational failures
(`C:5486-5495,5677-5781,6995-7024`, `V:62-96,239-251`). See section 7.1 for
the estimate.

### Close-only recovery

`resume-close` takes the campaign writer guard and verifies the previous
manager's PID and creation time. The writer guard reclaims a stale marker
when it can prove PID reuse. Current markers carry the process creation
time. For a legacy marker, close recovery can corroborate the owner with
the durable manager record. The STOP_REQUESTED record closes admission
and anchors the campaign contract and market supervisor identity. The manager
holds capture workers and records the cutoff before freezing the intake
frontiers or draining decisions and capture. If the manager dies before seal
publication, recovery verifies the recorded supervisor, requests its stop if
it is still running, and reopens only the local stores used by finalization.
If the same supervisor has published STOPPED and is still exiting, recovery
waits up to 120 monotonic seconds within the retry budget. If it is still
exiting at expiry, `CLOSE_MARKET_SUPERVISOR_EXIT_PENDING` leaves the attempt
uncharged and the campaign eligible for another invocation. Recovery still
requires the supervisor lock to be gone and the workers to have stopped.
It uses the recorded cutoff, or selects and records one after quiescence when
the stop record has no cutoff yet. Intake and admitted-watch acquisition stay
closed. Valid prepared ledger effects and committed outcomes are reconciled
from the durable stores.

The v2 stop seal is published after the drain and audited checkpoint. Its
completion proof records zero blocking work across identity, runtime, ledger
and capture at the fixed cutoff, alongside the exact ledger heads. The seal
also binds the campaign path, contract and code identity, supervisor, intake
frontiers, input digests and checkpoint archive. A crash between seal
publication and publication of its digest in the finalization record is
recoverable. A sealed retry checks the immutable inputs and exact ledger
heads, remeasures the drain at the cutoff and reuses the sealed checkpoint.
Replay takes a per-attempt copy of any verified rolling workspace. CLOSED
requires MATCH and the final integrity, sidecar and process checks.

Each invocation that passes the initial identity and stop-record checks
archives the prior manager, lifecycle,
phase and available reports under `reports/close-attempts/NNNN`. Its
`retry.json` records manager identity, disposition and reason. The fresh
finalization budget starts before validation and covers preflight, worker
startup, drain, checkpoint, replay and cleanup. A sealed preflight refusal,
including SQLite contention, records an uncharged `PREFLIGHT_FAILED` receipt.
A hard exit after staging a receipt and before the archive rename is
published as an uncharged `INTERRUPTED` attempt on the next invocation.
A durable RUNNING attempt
record charges one of three retries after worker startup and before drain
or replay. An exited manager before that record leaves an uncharged attempt.
SQLite busy/locked and timeout failures during startup are recorded and leave
the retry budget available. A crash after charging or a recoverable error in
finalization can use another retry. Exhaustion records
`CLOSE_RETRY_ATTEMPTS_EXHAUSTED`. INVALID, ABORTED, unverified identities,
contradictory checkpoints, damaged SQLite, changed sealed inputs and unsafe
finalization failures block recovery. V1 seals are refused with
`CLOSE_STOP_SEAL_V1_NO_COMPLETION_PROOF`.

At the drain deadline the manager requests cooperative abandonment and
records outstanding runtime workers in `final-drain-timeout.json`. Threads
own their SQLite handles until they exit. The writer guard remains held
while abandoned writers are still live. Local I/O and SQLite calls already
in progress can outlast the cooperative deadline. `recover-finalization`
still marks a stranded attempt FAILED for forensic use. Ordinary `resume`
refuses the stop intent and all FAILED campaigns.

On Windows with long paths disabled, the independent review measured a
`FileNotFoundError` from the first checkpoint's temporary-file creation with
a 101-character campaign ID. The failing path combines the repository root,
campaign ID, checkpoint directory and generated filename.

#### Intake frontier cost

The bridge still rebuilds its publication frontier from the trigger history.
The frontier digest, chronological prefix and trigger identity checks all
depend on the complete ordered set. A sequence cursor would need equivalent
proofs for late inputs and constrained frontiers.

**Measured.** The one-chain synthetic run used material change and seven
10-record batches at each size. Cycle, journal and incremental verification
times are medians. The full audit included the exported triggers. The
incremental admission proof agreed with the full audit at each size.

| Triggers | Journal append before / after | Incremental verification before / after | Whole cycle before / after | Full audit before / after |
| ---: | ---: | ---: | ---: | ---: |
| 771 | 3.17 / 1.20 ms | 71.62 / 27.18 ms | 0.54 / 0.21 s | 2.42 / 2.77 s |
| 1,471 | 3.48 / 3.60 ms | 70.80 / 71.64 ms | 0.82 / 0.95 s | 4.71 / 4.60 s |
| 7,071 | 3.58 / 3.88 ms | 73.39 / 73.27 ms | 3.79 / 3.86 s | 37.22 / 31.89 s |

**Inference.** Using the slope between the two larger rerun samples, an 8 h
run at 2,800 triggers per chain projects to about 1.64 s per bridge cycle
and 11.1 s per full admission audit per chain. A 24 h run at 8,400 triggers
per chain extrapolates to about 4.55 s per cycle and 38.4 s per audit per chain.
These estimates cover synthetic per-chain bridge work. Full campaign closing
time also depends on capture, replay, both chains, source mix and local I/O.

### 4.4 Resume and classification

`assert_resumable_v1` (`C:2563-2580`) raises `ValueError` when: the status says
`live`; state is CLOSED; state is FAILED; `classification.json` exists but is not
a readable JSON object; or its `classification` value (case-insensitive) is
`INVALID` or `ABORTED` (`NON_RESUMABLE_CLASSIFICATIONS`, `C:2560`).

- `classification.json` has a reader only. No code under `src/` or `scripts/`
  writes it; the operator does (`docs/CURRENT_STATE.md:83` records an ABORTED
  example). The only key the code reads is `classification`.
- A crashed run in RUNNING, STARTING or DEGRADED with a dead manager is
  resumable while admission is open and the classification permits it.
- `resume` uses the original policy, deadline, and `code_head`. Before the
  first pipeline cycle the manager restores the maximum of both intake
  frontiers, durable capture boundaries and the checkpoint history's latest
  time. A wall clock below that floor takes the bounded catch-up path before
  admitting more work.

### 4.5 Capture worker (D2-A)

Each chain's `ProspectiveEvidenceCaptureV1` runs in its own daemon thread,
`CaptureWorkerV1` (`W:72`, module `capture_worker_v1.py`). `W:` marks lines of
that module; `C:` marks the manager. The manager never holds a capture object.
Its only handle is the worker, and the worker's thread is the only thread that
creates, starts, cycles or closes the capture and opens its SQLite handles.

Rules (`__all__`: `CaptureWorkerV1`, `CaptureWorkerFailedV1`,
`CaptureWorkerTimeoutV1`):

- R1 Ownership. `factory()`, `start()`, every `cycle()` and `close()` run only in
  the worker thread. No property or return value exposes the capture.
- R2 Start. `start()` spawns the thread, which builds and starts the capture,
  then reports RUNNING. Failure raises `CaptureWorkerFailedV1` chained from the
  original error (`W:126`). A second `start()` raises `RuntimeError`.
- R3 Cadence. RUNNING runs a cycle right after start, then one every
  `interval_seconds` measured from the previous cycle start (monotonic). A late
  cycle is followed at once, but queued commands are served first. `None` means no
  autonomous cycles (`W:281`).
- R4 Commands. FIFO, each with its own one-shot reply. `HOLD` waits for the
  in-flight cycle to finish (`W:150`). `SYNC`
  is valid only in HELD and otherwise fails with
  `CAPTURE_WORKER_SYNC_WITHOUT_HOLD`, leaving the state unchanged. It runs one
  `cycle(boundary_utc, force_dataset)` and returns a copy of the payload (`W:154`,
  `W:312`). `RESUME` returns HELD to RUNNING (`W:163`). `STOP(clean)` runs
  `close(clean_shutdown=clean, verify_sources=True)`, marks STOPPED and ends the
  thread (`W:167`). If the close raises, the worker is FAILED and the caller
  gets `CaptureWorkerFailedV1`. `stop()` is idempotent and joins the thread. On a
  FAILED worker it joins (bounded) and does not raise.
- R5 Boundary monotonicity. A cycle whose boundary is earlier than the previous
  one is not run: the worker fails with `CAPTURE_BOUNDARY_REGRESSED:<chain>:<last>:<new>`
  (`W:354`, check at `W:362-365`).
- R6 Fail closed. Any `BaseException` in `factory`, `start`, `cycle` or R5 records
  `(type, message, traceback)`, marks the worker FAILED and closes the capture with
  `clean_shutdown=False, verify_sources=False`. A secondary close error is recorded
  and does not mask the first (`W:386`). Commands queued before or after get
  `CaptureWorkerFailedV1`. `raise_if_failed()` raises
  `CAPTURE_WORKER_FAILED:<chain>:<Type>:<message>`, or `CAPTURE_WORKER_DIED:<chain>`
  when the thread is gone without a recorded state (`W:201`). `hold`, `sync` and
  `resume` call `raise_if_failed()` first.
- R6a Cooperative abandon. `abandon()` is idempotent and thread-safe. It signals
  the worker, which checks between capture-cycle phases and in its loop. At the
  next check it marks FAILED, fails pending callers, and closes with
  `clean_shutdown=False, verify_sources=False` in the owner thread. An abandoned
  cycle does not update `cycles_completed` or `last_payload`. A phase blocked in
  non-cooperative work can only stop after that phase returns.
- R6b Liveness. `is_thread_alive()` reports the owner thread's liveness under
  synchronization. The manager uses this after bounded abandon waiting; it
  never closes the capture itself.
- R7 Bounded waits. Every command wait has an explicit timeout. On expiry it
  raises `CaptureWorkerTimeoutV1` with
  `CAPTURE_WORKER_TIMEOUT:<chain>:<op>`. A timed-out command may remain pending
  until served or failed by abandon; it can never report success after abandon.
- R8 Isolation. The worker touches no profiler, heartbeat, lifecycle file or
  manager attribute, and imports nothing from the manager.

Timeouts are module constants, not policy fields and not part of the contract
digest: start, hold, sync and stop are 300 s each; failure cleanup's bounded
abandon wait is also an operational module constant.

Protocol in the manager:

- Start: `_open_chain_runtime` builds the factory, starts the worker and registers
  it after `start()` succeeds (`C:1400-1416`).
- Run loop: each worker cycles autonomously at `cycle_interval_seconds`.
  `_pipeline_cycle` first calls `raise_if_failed()` on every worker, so a failed
  worker stops the cycle before any work (`C:1671`). It then reads the worker's
  last payload and does not call the capture.
- First checkpoint: `run()` HOLDs all workers before the checkpoint that
  follows `_open_pipeline` and RESUMEs them after it (`C:2843-2846`). The HOLD also
  waits for each worker's first cycle, which the sequential code ran inside
  `_open_pipeline`.
- Checkpoint: HOLD all workers (`C:1793`), take the boundary, run the bridge once,
  then for up to 8 iterations run the runtime, then SYNC each chain at the same
  boundary (`C:1820`), then `_identity_audit`. After that come the checkpoint, the
  full evidence report and rolling replay. RESUME all workers after the checkpoint
  request is cleared (`C:2896`). Workers stay HELD through the whole checkpoint.
  In particular, HOLD must complete before `_identity_audit` or any checkpoint
  that inspects capture databases.
- Finalization: `_drain_pipeline` first HOLDs all workers (`C:2113`). It then freezes
  the bridge frontiers, runs the parallel runtime drain, and per chain runs SYNC with
  `force_dataset=in_campaign_dataset_builds` (`C:2306`). Workers stay HELD through
  the reconcile checkpoint and the replay.
- Close: `_close_pipeline` publishes exports (clean only) and then sends
  STOP(clean) to every healthy worker, including workers in HELD, before any
  runtime, reader, bridge or store closes. It skips STOP only for an abandoned
  or failed worker whose thread is still alive, because that thread still owns
  its SQLite handles. A failed worker that has exited is handled by the normal
  stop path.
- Failure: `run()` abandons every registered capture worker and waits up to the
  bounded cleanup interval. `reports/finalization-failure.json` always includes
  `capture_worker_alive_at_cleanup: {chain: bool}`. If a thread remains alive,
  cleanup does not open, checkpoint, quick-check or integrity-check any SQLite
  database beneath that chain's prospective-evidence root. The failed campaign
  remains FAILED and its capture artifacts are preserved.

Residual risk: an abandoned thread blocked inside a non-cooperative capture
phase can still write to its own capture database after the run is FAILED. The
manager does not open those files while that thread remains alive.

A failed worker is never restarted in the same run. The run goes to FAILED
(section 4.3) and is not resumable (section 4.4).

## 5. On-disk layout

Campaign root: `data/shadow/calibration_campaign/v1/<campaign>/` (`C:267-269`).

| Path (under campaign root) | Producer |
|---|---|
| `contract.json` | `campaign_contract_v1` (`C:427`) via `_write_contract_once` (`C:490`); immutable, carries `code_head`, `policy`, `deadline_utc`, `chains`, `outcome_horizons_seconds`, `safety` |
| `classification.json` | operator only (optional); read at `C:2575` |
| `lifecycle.json`, `lifecycle.jsonl` | `_transition` (`C:498-521`) |
| `process/manager.json` | `run()` (`C:2398-2403`: pid, `started_at_utc`, `process_create_time`); `_record_manager_exit` adds `exit` {`recorded_at_utc`, `exit_code`, `lifecycle_state`} in the `finally` block (`C:1589-1600`, `C:2493-2498`) |
| `process/campaign-state.json.writer.lock` | `ProspectiveCampaignWriterGuardV1` (`W:116-165`) |
| `control/stop.request.json` | CLI `stop` (`C:2727`), resource guard (`C:2432`); removed by `resume` |
| `control/checkpoint.request.json` | CLI `checkpoint` (`C:2722`); removed by the manager after servicing (`C:2424`) |
| `checkpoints/latest.json`, `checkpoints/history/<checkpoint_id>.json` | `build_checkpoint_v1` (`C:890-982`) |
| `reports/finalization.json` | `_finalization_transition` (`C:533`): `finalization_phase`, `finalization_status`, `admission_closed`, `source_snapshot_digests` |
| `reports/finalization-budget.json` | `_run_finalization` `publish_budget` (`C:1905-1936`): per-phase timings, `status`, `margin_seconds` |
| `reports/finalization-failure.json` | `run()` (`C:2478`), `recover_stopping_campaign_v1` (`C:2631`) |
| `reports/checkpoint-drain-failure.json` | `_drain_checkpoint` (`C:1431`) |
| `reports/drain-progress.jsonl` | `_drain_pipeline`, one line per iteration (`C:1861`) |
| `reports/final-drain-timeout.json` | `_drain_pipeline` failure path (`C:1872`) |
| `reports/rolling-replay.json` | `_rolling_replay` / `_freeze_replay_tails` (`C:2098`, `C:2199`, `C:2222`) |
| `reports/replay-progress.json` | `_replay` (`C:2231`, `C:2286-2313`), also rewritten FAILED on divergence (`C:2030-2038`) |
| `reports/replay.json` | `_replay` (`C:2351`); rewritten with head checks and global `status` (`C:2022-2028`) |
| `reports/replay-timeout.json` | `_replay` failure path (`C:2360`) |
| `reports/final-cleanup.json` | `_final_sqlite_cleanup` (`C:1679`) |
| `reports/final-report.json` | `_run_finalization` (`C:2052`) |
| `replay/rolling/<chain>/`, `replay/rolling/<chain>-set-aside-<ts>/`, `replay/attempts/NNNN/` | rolling/close replay workspaces (`C:2100`, `C:2128`, `C:2232-2237`) |
| `logs/manager.log`, `logs/market-supervisor.log` | `_spawn_manager` (`C:2520`), `_start_market` (`C:1103`) |

Other roots written by the campaign (`CampaignPathsV1`, `C:317-358`):
`data/shadow/v6_8_3b/<id>/` (market, `shadow.sqlite3`),
`data/shadow/feature_evidence/v6_8_13/<id>/` (`feature-evidence.sqlite3`,
`source-history.sqlite3`, `developer-memory.sqlite3`, `report.json` from
`C:1388`), `data/shadow/decision_inputs/v6_8_1a/<chain-run-id>/` (intake),
`data/shadow/decision_runtime/v6_8_1/<chain-run-id>/` (runtime and ledger),
`data/shadow/prospective_evidence/v6_8_3a/<chain-run-id>/` (outcomes, capture).
`data/shadow/calibration_readiness/v6_8_13/<id>/campaign-readiness.json`
(`C:886`) is outside `data_roots()` (`C:353-360`) and outside the cleanup scan.

## 6. Replay

### 6.1 Rolling replay at checkpoints

Runs right after each checkpoint in the main loop (`C:2420-2423`), through
`_rolling_replay` (`C:2146-2199`):

1. Per chain, load the verified prefix from `reports/rolling-replay.json`
   (`verified_sequence`, `head_entry_hash`, `segments`, `timeouts`).
2. Snapshot at most 5000 new ledger entries after the prefix
   (`snapshot_shadow_decision_segment_for_replay_v1`) and replay them into
   `replay/rolling/<chain>` with `incremental=True`, 600 s timeout, 60 s
   no-progress timeout.
3. `TimeoutError`: record `last_status=TIMEOUT`, increment `timeouts`, continue;
   lifecycle becomes DEGRADED with `ROLLING_REPLAY_TIMEOUT`, which persists while
   the chain's latest attempt is a timeout (`C:1461-1463`, `C:2194-2198`).
4. Non-`MATCH` or head sequence different from the segment's last sequence:
   writes the state, raises `ROLLING_REPLAY_DIVERGED`, run goes FAILED.
5. Workspace whose ledger count or head hash disagrees with the record is
   renamed `<chain>-set-aside-<ts>` and verification restarts at 0 with
   `restart_reason` `WORKSPACE_PREFIX_MISMATCH` or `WORKSPACE_HEAD_MISMATCH`
   (`C:2109-2144`).

### 6.2 Close replay

`_freeze_replay_tails` records each chain's source head `{sequence, entry_hash}`
(`C:2201-2223`). `_replay(..., incremental=True)` (`C:2225-2367`) replays only
the unverified tail into the same rolling workspaces, two chain workers, deadline
`min(replay_timeout, remaining - reserve)`. After it, `_run_finalization` requires
`(head_sequence, head_entry_hash)` to equal the frozen source head; otherwise the
chain is set `DIVERGED` with `head_mismatch` (`C:2007-2020`). `replay.json` gets
`chains.<chain>.status`, `rolling_segments` and a global `status` (`MATCH` only if
every chain is `MATCH`, `C:2022-2028`). Any non-MATCH raises `REPLAY_DIVERGED`.
The per-chain `MATCH` is exact equality of the expected and regenerated rows
(evaluation id, materialization, fusion input, fusion result, decision and risk
digests, ledger entry id, entry hash; `R:1822`).

Because the close replay covers only the tail, `replay.json` alone does not show
that the whole ledger was re-executed. That is the purpose of the offline replay.

### 6.3 Offline replay (unbudgeted, per ladder review)

`python src/m3m3/campaign/offline_replay_v1.py` (`O:609-640`). It copies a CLOSED
campaign's artifacts to a work directory and replays every committed decision
from scratch with a 30-day timeout (`O:74,223`).

| Flag | Meaning |
|---|---|
| `--campaign-id` (required) | campaign to check |
| `--repository-root` | root holding `data/`; defaults to the checkout containing the imported code (`C:531-532`) |
| `--work-dir` | target directory; default is a new temp dir plus `/run` (`O:624`) |
| `--chain {solana,robinhood}` (repeatable) | restrict chains |
| `--allow-not-closed` | permit non-CLOSED campaigns (forensic) |
| `--allow-code-mismatch` | replay with other code; both heads are recorded |

Behaviour (`O:231-290,293-606`)

- Refuses unless lifecycle is CLOSED (or `--allow-not-closed`).
- `executed_code_head` is `git rev-parse HEAD` of the checkout providing the
  imported `m3m3` package (`O:114-124,339-347`); `code_head_match` compares it with
  `contract.code_head`. A mismatch raises (exit 2). Only campaigns without
  strict evidence can override this with `--allow-code-mismatch`.
  Hence the worktree at `code_head` plus `PYTHONPATH=<wt>/src` from `CLAUDE.md`.
- Per chain it copies the whole runtime root and the intake inputs
  `source-history.sqlite3`, `risk-contexts.json`, `bridge-state.sqlite3` plus any
  `-wal`/`-shm` (`O:79-81,139-158`), builds the campaign runtime config
  (`O:86-92`) and replays with `CAMPAIGN_RUNTIME_POLICY_V1`.
- **bridge-state copy (commit `4bf54b0`)**: before it, only the first two files
  were copied, so `_JsonRiskContextProviderV1` (which looks for
  `bridge-state.sqlite3` beside the JSON, `R:1871`) fell back to re-parsing the
  whole JSON per decision (O(n^2)). The copy lets it read one indexed row per
  decision. Each chain result carries `risk_context_source`
  (`bridge-state.sqlite3` or `risk-contexts.json`, `O:180-183,226`). Campaigns
  that predate the file fall back to the JSON.
- Replay checks runtime and intake digest trees before and after the run
  (`O:421-435,552-565`).
  For certified campaigns it also verifies the whole sealed inventory before
  opening sources and after replay (`O:260-264,566-571`). Full checks require
  identical relative paths, sizes and SHA-256, so a copy may lose timestamps. Cheap status polls
  use size and nanosecond mtime and can flag such copies as changed.
- Replay resolves the imported package's Git toplevel and checks
  `git status --porcelain`. Completed reports record `executed_tree_clean`.
  Only certified campaigns turn MATCH into ERROR for a dirty or unverifiable
  checkout at start or finish. Flag-off verdicts are unchanged
  (`O:95-111,241-246,572-606`). Only a matching receipt, clean tree, matching head,
  unchanged sources and matching chain and auxiliary proofs can clear the
  independent replay requirement. Other readiness blockers still apply.
- The work directory receives `offline-replay.json` on completed replay
  (`O:581-606`).
  Standard full-scope certified runs also write
  `data/shadow/calibration_readiness/v6_8_13/<id>/offline-replay.json`
  and refresh `campaign-readiness.json` alongside it from the final checkpoint.
  Both are outside the evidence roots. A refusal records ERROR and replacing
  a previous MATCH emits a warning on stderr (`O:252-290`). Evidence stays read-only.
  The CLI returns 0 only for MATCH, 1 for a completed non-match and 2 for
  an I/O or validation refusal (`O:621-640`).

## 7. Close acceptance checklist

Maps each `CLAUDE.md` close criterion to the field that evidences it. "Measured"
means computed from the stores or the OS at close; "constant" means a literal
written by code; "lower bound" means measured but documented as incomplete.
Paths are relative to the campaign root.

| # | `CLAUDE.md` criterion | Evidence (file, JSON key) | Nature |
|---|---|---|---|
| 1 | Lifecycle CLOSED, finalization COMPLETE, admission closed | `lifecycle.json` `state == "CLOSED"` (`C:7018-7024`), `reports/finalization.json` `finalization_phase == "CLOSED"`, `finalization_status == "COMPLETE"`, `admission_closed == true` (`C:7017`, `C:1140-1172`) | Measured state records. Certified `replay_status` comes from the final report (`C:7018-7024`). Check criterion 3 separately. |
| 2 | Drain `blocking_total=0`, `admitted_delta=0` | last line of `reports/drain-progress.jsonl`: `blocking_total`, `admitted_delta`, `blocking_by_component` (`C:1824-1826`) | Measured (intake row counts and runtime stats). `admitted_delta != 0` raises before the line is written (`C:1771`). `nonblocking_total: 0` is a literal (`C:1828`). |
| 3 | Replay MATCH globally and for every in-scope chain | `reports/replay.json` global and per-chain `status` (`C:2022-2028`) | Measured, tail only (6.2). Full coverage comes from the offline replay's global and per-chain `status` fields (6.3). |
| 4a | Zero identity failures | `reports/final-report.json` `identity_failures`; `checkpoints/latest.json` `identity_audit.failures`, `.status`; `reports/final-cleanup.json` `identity_failures` (`C:2056`, `C:808-852`) | Measured anti-joins. A missing or unreadable database yields an empty set, i.e. 0, not UNKNOWN (`C:762-771`). |
| 4b | Zero temporal violations | `final-report.json` `temporal_violations`; `checkpoints/latest.json` `temporal_audit.violations` / `.checked` (`C:608-637`) | Measured; an unreadable store counts as a violation, a missing file gives `checked: 0` and 0 violations. |
| 4c | Zero duplicate finals | `final-report.json` `duplicate_finals`; `final-cleanup.json` `duplicate_identities` (`C:985-1015`) | Measured; UNKNOWN fails the close. |
| 4d | Zero unresolved blocking pending | `final-report.json` `pending`; `checkpoints/latest.json` `durable_counts.feature_snapshots_pending`; `final-cleanup.json` `unresolved_pending_work` (`C:1018-1038`) | Measured, unresolved only. `pending_durable_work` in `final-cleanup.json` is the raw placeholder count and does not block (`C:1658-1662`). |
| 5 | Provider inflight 0 | `drain-progress.jsonl` `provider_activity.requests_in_flight` (`C:1838-1843`) | **Constant 0** with note `FINAL_DRAIN_USES_DURABLE_LOCAL_INPUTS_ONLY`. No close-time in-flight measurement found. |
| 6 | `quick_check` and `integrity_check` ok | `final-cleanup.json` `databases.<path>.quick_check`, `.integrity_check` (`C:1632-1647`); non-`ok` raises (`C:1680-1684`). Also `checkpoints/latest.json` `sqlite_integrity` | Measured, every `*.sqlite3` under `data_roots()` plus `replay/`. |
| 7 | WAL/SHM 0 | `final-cleanup.json` `residual_sidecars == []`, `databases.<path>.wal_present`/`shm_present` (`C:1649-1660`); non-empty raises (`C:1685-1686`) | Measured for the same scope only. |
| 8 | Writers 0 | `final-cleanup.json` `open_writers`; detail in `process_audit.open_writers` (`status`, `completeness`, `scope`, `held_database_files`) | Measured from this manager’s open DB handles and the supervisor’s process state. `completeness` is `LOWER_BOUND` on Windows. Unverified supervisor identity or exit yields `UNKNOWN`. |
| 9 | No orphan processes | `final-cleanup.json` `orphan_processes` (`[]`), `process_audit.orphan_processes` (`C:1550-1587`) | **Lower bound** always (`completeness: "LOWER_BOUND"`, `C:1560`); only processes still linked to the manager. `"UNKNOWN"` when the supervisor is not owned. |
| 10 | Manager terminated | `status` command: `manager_termination.status == "TERMINATED"` (`C:189-215`, `C:2605`) from `process/manager.json` `exit` plus PID/create-time check | Measured at `status` time. Not available in `final-cleanup.json` because the exit record is written afterwards (`C:2493-2498`). |
| 11 | Coherent finalization budget | `reports/finalization-budget.json` `status == "COMPLETE"`, `global_budget_seconds`, `elapsed_seconds`, `margin_seconds`, `phases[*].status/elapsed_seconds` (`C:2069-2074`) | Measured timings. For a certified close, `_coherent_budget` checks the phase order, margin, allocations and elapsed time (section 7.1). |
| 12 | Offline replay on the CLOSED run | `offline-replay.json` `status == "MATCH"`, every `chains.*.status == "MATCH"`, `sources_unchanged == true`, `code_head_match == true` (`O:581-606`) | Measured, independent of the campaign. |

Not a close criterion but reported next to it: `campaign-readiness.json`
`verdict` (`NOT_READY` or `READY_FOR_REASSESSMENT`) with `blockers`
(`C:855-886`) is written at every checkpoint. A correct close with `NOT_READY` is
valid (`CLAUDE.md`). `final-cleanup.json` `final_lifecycle_state` is read before
CLOSED is written, so it cannot show CLOSED (`C:1625`, `C:2463`).

### 7.1 Opt-in close certification

With `--close-certification`, a campaign can reach `CLOSED` with a failed
receipt. Require a verified `PASS` across the lifecycle, finalization and final
report. For offline replay, keep the shadow directory layout under the new
repository root and preserve the original contract bytes. The verifier locates
stores relative to the campaign under review. The recorded absolute roots
remain part of the frozen contract digest.

For `--capture-market-originals`, check the closed store in independent
offline replay. The close manifest seals the complete reference file.
Offline scheduler replay runs `verify_market_originals` to validate every
response link, retained body length, hash and metadata and rederive the exact
`responses.data_json`, digest and error classification. For metadata-only
rows it checks the empty error projection without rehashing the omitted
entity. Review `originals_blockers` and rejection counts. Require scheduler
`MATCH` and unchanged sources. The rolling replay at close does not perform
this original-to-derived verification.

**Budget.** With a 300 s replay tail, the 1,327 s start guard is a floor.
It allows 510 s before sampling, 300 s for replay, 10 s for coverage, 251 s
for cleanup and reporting, and eight times 32 s of surplus. At runtime the
cleanup and reporting reserve in seconds is
`max(251, ceil(1.25 * (S * (1 + (A + R) / B) + (M + R) / 104857600)))`.
The stop sweep measures S seconds over B bytes. A counts additional cleanup
store bytes, R projects replay copies, and M estimates bytes to hash including
two journal reads. Hashing is priced at 100 MiB/s (`C:1588-1610`, `M:85-89`,
`V:38-52`). The sample gets one eighth of the positive time left after protecting
that reserve, replay and coverage. A slow sweep can consume time and raise
the reserve enough to leave no sample budget. Zero allocation or completion
at or beyond the allocation fails certification. See `minimum_timeout`,
`cleanup_reserve` and `_coherent_budget` in `campaign/close_certification_v1.py`.

**Launcher check.** The receipt cannot attest to the manager's own termination.
The manager writes its exit record before the process exits. On the launch
host, wait for the manager to exit and match `process/manager.json` to the
campaign ID, PID and creation time recorded at launch. Require
`exit.lifecycle_state == "CLOSED"`, `exit.exit_code == 0` and
`manager_termination.status == "TERMINATED"` from campaign `status`.
The latter uses `measure_manager_termination_v1` to check the original process
identity against the OS. Reject a missing or inconsistent record, a running
manager or unknown termination. A replay host cannot establish this by looking
up the PID locally. Also require the independent full replay in criterion 12.

**Liquidity coverage.** With `--liquidity-adjudication` and no independently
verified pool inventory, every originally `LIQUIDITY_LOSS_VERIFIED` loss
becomes `UNKNOWN` in adjudicated coverage. Scheduler v2 supplies indexed
observations only. Each such matured exit reduces the known-outcome numerator
by one and increases its unknown count by one. Economic coverage drops by one
covered exit only when the entry price was captured. Otherwise the economic
outcome was already unknown. Denominators, price coverage, measured return
pairs and original labels stay unchanged. See `_adjudicate` and
`coverage_metrics` in `campaign/reference_coverage_v1.py`.

The policy freezes `liquidity_follow_up_seconds` at 3,600 when adjudication
is enabled. Restore refuses flag-on contracts from `8b679be` because
they lack this key. No run started with that flag at that revision.
Each follow-up interval starts at the exit window's expiry and
ends just before the earlier of expiry plus one hour or the campaign cutoff.
A cutoff before the nominal end marks the interval truncated, including when
no follow-up time remains. The flag can overlap any of the three categories.
Only existing, digest-checked, in-window token-pools lookups qualify.
Scheduler v2 requests them only for points whose own mark was
`ZERO_LIQUIDITY`. If later points price normally, the earlier uncertain
exit has insufficient follow-up. The 60-minute exit is the last scheduled
point, so its follow-up is always insufficient.

1. A later observation of a funded same-mint pool with validated identity
   and creation strictly before expiry contradicts the original zero inference.
2. At least one usable later same-mint observation exists without such a pool.
3. There is insufficient follow-up. Errors, empty responses and ambiguous
   evidence alone cannot establish that the mint was checked successfully.

These categories describe the evidence available after expiry. They supply
no earlier reserve, price or executable quote. The existing adjudication
and its full later-discovery audit trail remain separate from this interval.

The closed dashboard reads the aggregate cells of `reference-coverage.json`.
Each chain, cohort and horizon splits by market state at first admission or
sample draw. Missing origin evidence stays in `unknown`. Each matured exit
counts once among priced, missing price, funded alternative, uncertain and
verified loss. Scheduler v2 displays **independent verification not available**
alongside its zero verified losses. The `original_losses_to_unknown` split
is a subset of `uncertain`. Both report entry availability and follow-up.
The `uncertain_with_valid_entry_total_loss_scenario` assigns a hypothetical
−100% to all uncertain exits with a captured entry, including previously
unresolved exits. With adjudication enabled, these points move out of
`assumed_total_loss_conservative_scenario`, so its counts are no longer
comparable with earlier flag-on output.
UNKNOWN can be a complete adjudication. Missing or inconsistent mandatory
coverage evidence blocks certification. By design, `complete()` rejects
every adjudicated `LIQUIDITY_LOSS_VERIFIED` until the scheduler supplies
an independent inventory and the validator is updated to check it.

## 8. Open questions

1. `stop --wait-seconds` defaults to 60 s while the finalization budget is 900 s
   and the market stop takes up to 45 s before it. `_wait_for_state` raises an
   uncaught `TimeoutError` (`C:2639-2646`), so `stop` can exit with a traceback
   while the manager is still finalizing. Intended? Operators must poll `status`.
2. `assert_resumable_v1` accepts a run in STOPPING (or a finalization with
   status RUNNING) whose manager is dead; `recover-finalization` exists for that
   case but nothing forces its use first. Also `resume` after finalization
   started has no code path that reuses completed phases. Behaviour not verified.
3. `CLAUDE.md` says offline replay takes "an empty dir" for `--work-dir`. The
   code calls `mkdir(exist_ok=False)` (`O:401,416`); an existing directory, even
   empty, raises `FileExistsError` (an `OSError`), which `main` reports as exit 2
   (`O:630-632`). Read from code, not executed. The `--help` text also says
   "empty target directory" (`O:613`).
4. `provider inflight 0` (criterion 5) is a literal in the drain report. No code
   read measures provider requests in flight at close. `checkpoints/latest.json`
   `provider_health` is the latest stored `status_json` per provider
   (`C:570-587`); its fields were not inspected.
5. `open_writers` and `orphan_processes` return `"UNKNOWN"` whenever the manager
   did not start the market supervisor itself (`C:1527-1530`, `C:1564-1567`), for
   example after `resume` while a supervisor from the prior manager is RUNNING
   (`C:1099-1101`). Such a close cannot satisfy criteria 8 and 9 from the report.
   The same early return also skips the forbidden-key sanitising (section 1).
6. Identity and temporal audits treat a missing or unreadable store as zero
   failures (`C:762-771`, `C:232-241`). The close relies on pending/duplicate
   checks and the integrity pass for those cases; whether any other gate would
   catch a deleted store was not traced.
7. `CLAUDE.md` lists "uncaught lock, cross-thread SQLite error, unexpected writer,
   runaway provider" among material failures. Within the modules read, only the
   cross-thread rule is structural (worker-owned handles, `C:1237-1353`); no
   detector for the other three was found. They may live in `storage/` or runtime
   modules not read for this document.
   The capture worker (section 4.5) is a second worker-owned-handle case:
   its capture and every SQLite handle it opens are created, used and closed
   only in its own thread (`W:72`). Abandon now cooperatively ends active work;
   if it cannot exit within the bounded wait, failure cleanup records its live
   status and skips that chain's capture databases entirely.
8. Rolling replay verifies at most 5000 entries per chain per checkpoint
   (`C:102`). If a checkpoint interval produces more, the unverified tail left for
   the close replay is unbounded by that constant but bounded by the 300 s replay
   budget. Not measured here.
9. `resume` does not compare the running checkout with `contract.code_head`
   (section 4.4), though the offline replay later requires it. Whether another
   guard exists outside `C` was not checked.
10. `classification.json` has no schema beyond the `classification` key and no
    producer in `src/` or `scripts/`; any further expected keys (reason,
    timestamp, operator) are undefined in code.
11. `campaign-readiness.json` lives in `readiness_root`, which is excluded from
    `data_roots()`; its sidecar and integrity state is not covered by the close
    cleanup (the file is JSON, so likely moot).
12. The `CLAUDE.md` rule "Every serious calibration campaign must have the
    dashboard started and verified" is procedural only; no campaign code checks
    for it.
## Optional decision signal validity and sample review

The normal `start` contract accepts `--signal-validity-seconds`. The equivalent
local Settings key is `campaign.signal_validity_seconds` in
`config/local/settings.json`. CLI values take precedence at start. Detached
workers and resume read the frozen contract. An omitted setting leaves expiry
disabled. See the runtime contract for the clock and replay rules.

For a sealed CLOSED input, the sampler reads SQLite in immutable read-only mode
and writes JSON to stdout.

```powershell
python -m m3m3.campaign.signal_expiry_sample_v1 --repository-root <sealed-root> --campaign-id <id> --seed <seed> --limit <per-chain-limit>
```

It keeps the lowest SHA-256 ranks of the canonical seed, chain, and evaluation
ID, with evaluation ID as the tie breaker. The report includes the input
contract and database hashes, validity, per-chain trigger, commit and expiry
counts, trigger provenance, and sampled expiration receipts. These inputs can
describe expiration rates, age distributions, trigger kinds, and token or time
concentration. They provide no counterfactual decisions, outcome labels, or
economic estimates for expired triggers. A real bias study needs a separately
approved design and corpus.
