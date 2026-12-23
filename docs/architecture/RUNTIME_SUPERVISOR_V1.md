# Runtime Supervisor V1

## Status

IMPLEMENTED. LIVE VALIDATED.

Runtime Supervisor V1 is the portable top-level lifecycle owner for the active
M3M3 research runtime.

It launches exactly three existing top-level entry points:

~~~text
Runtime Supervisor
├─ GMGN Shadow Supervisor
│  ├─ GMGN Trenches
│  ├─ GMGN Enrichment
│  └─ Fusion Materializer
├─ Wallet Intelligence
└─ Gecko Shadow
~~~

No business logic is moved into the supervisor.

## Goal

Replace multiple manually managed terminal windows with one canonical command:

~~~bash
python -m m3m3.runtime.supervisor run
~~~

The child processes remain normal Python modules and continue using their
existing databases, logs, provider policies and safety boundaries.

## Current prospective profile

The default V1 profile reproduces the active validated research configuration.

GMGN Shadow:

~~~text
trenches interval         60s
enrichment interval      300s
fusion interval           30s
tokens per chain           5
max source age           120s
~~~

Wallet Intelligence:

~~~text
registry chain             solana:mainnet
quote assets               USDC + native SOL
commitment                 confirmed
market provider            gmgn-token-info
fusion mode                external
discovery limit            100
discovery pages            10
RPC min interval           1.5s
poll interval              10s
market cadence             60s
market duration            2100s
max active watches         60
max attempts/cycle         10
provider min interval      2.0s
prewatch                   shadow-recent
prewatch limit             1
prewatch lookback          300s
prewatch duration          300s
~~~

Gecko Shadow:

~~~text
continuous interval        30s
request spacing            12.5s
limit/view                 20
NEW                        every cycle
TOP/TRENDING               rotating context
~~~

## Duplicate-start protection

Startup is fail-closed.

Before launching any child, the supervisor uses Runtime Control process
discovery. If any other known M3M3 runtime process already exists, startup is
rejected.

This prevents a command such as:

~~~bash
python -m m3m3.runtime.supervisor run
~~~

from accidentally creating a second GMGN collector, Wallet Intelligence writer
or Gecko collector while the current manually launched runtime is still alive.

The safe diagnostic command is:

~~~bash
python -m m3m3.runtime.supervisor preflight
~~~

During the current legacy runtime this command is expected to reject startup
and list the active blockers.

## Cooperative shutdown

Runtime Supervisor V1 does not force-kill services.

Each child has a stop-file contract:

~~~text
GMGN Shadow Supervisor  -> cohort_gmgn_v1/shadow.stop
Wallet Intelligence     -> cohort_gmgn_v1/wallet_intelligence.stop
Gecko Shadow            -> gecko_shadow_v1.stop
~~~

The master supervisor also owns:

~~~text
data/runtime/m3m3_runtime.stop
~~~

On Ctrl+C or a stop request:

1. the master writes each child stop file;
2. children complete their current bounded operation;
3. SQLite connections close through their normal finally paths;
4. the master waits for all three top-level children;
5. no terminate/kill fallback is used in V1.

The command:

~~~bash
python -m m3m3.runtime.supervisor stop
~~~

only requests this cooperative shutdown.

## Logs

Child stdout/stderr is redirected to:

~~~text
data/runtime/gmgn-shadow-supervisor.log
data/runtime/wallet-intelligence.log
data/runtime/gecko-shadow.log
~~~

Existing application logs remain unchanged. In particular Gecko continues to
write its JSONL evidence log and GMGN workers retain their own campaign logs.

This keeps the single supervisor terminal readable.

## State and lock

Portable runtime files:

~~~text
data/runtime/m3m3_runtime.lock
data/runtime/m3m3_runtime.json
data/runtime/m3m3_runtime.stop
~~~

The lock uses atomic create-file semantics with stale-PID recovery.

The JSON state records:

- supervisor PID;
- start time;
- heartbeat;
- shutdown reason;
- each top-level child PID;
- exact child command;
- log path;
- stop-file path;
- last exit code/error;
- recent supervisor errors.

## Runtime Control integration

Runtime Control recognizes the optional top-level master process.

Two topologies are intentionally valid during migration.

Legacy manual topology:

~~~text
GMGN supervisor + 3 workers
Wallet Intelligence
Gecko
= 6 known processes
~~~

Managed topology:

~~~text
Runtime Supervisor
├─ GMGN supervisor + 3 workers
├─ Wallet Intelligence
└─ Gecko
= 7 known processes
~~~

When the master exists, Runtime Control additionally requires the three
top-level services to be children of that master. A manually launched duplicate
or unmanaged service therefore makes the topology unhealthy.

## Safety boundary

V1 does not:

- change trading/risk logic;
- alter provider cadences beyond the already validated profile;
- change database schemas;
- migrate databases;
- force-kill a process;
- retry unknown side effects;
- hide child failure.

If a top-level child exits unexpectedly, the master records the failure,
requests cooperative shutdown of the remaining children and exits failed.

## Linux migration

The supervisor is intentionally shell-neutral and useful during the Windows
development phase.

After Linux migration, systemd should become the OS-level lifecycle authority.
At that point there are two clean options:

1. systemd owns this single master supervisor; or
2. systemd owns the three top-level services individually.

No business logic depends on which option is chosen.


## Offline validation — 2026-09-20

Validation completed on the active development branch before live process
migration.

Results:

- Runtime Supervisor V1 targeted suite: 7 passed.
- Runtime Control V1 targeted suite: 8 passed.
- Gecko Shadow V1 targeted suite: 15 passed.
- Full repository suite: 1074 passed.
- duplicate-start preflight correctly rejected the currently running legacy
  six-process runtime and listed all six blockers.
- Runtime Control still reported the legacy topology as healthy:
  six known processes, healthy_topology=true, warnings=none.

This validates command construction, duplicate-start protection, cooperative
stop contracts, master-managed topology classification and regression safety.

The supervisor is not considered LIVE VALIDATED until the current legacy
processes are stopped cleanly, the master supervisor is started, and Runtime
Control confirms the seven-process managed topology with no warnings.


## Live validation — 2026-09-20

The active Windows development runtime was migrated successfully from the
legacy manually launched topology to the master-managed topology.

Observed live topology:

- Runtime Supervisor: 1;
- GMGN Shadow Supervisor: 1;
- Wallet Intelligence: 1;
- Gecko Shadow: 1;
- GMGN Trenches worker: 1, owned by GMGN Shadow Supervisor;
- GMGN Enrichment worker: 1, owned by GMGN Shadow Supervisor;
- GMGN Fusion worker: 1, owned by GMGN Shadow Supervisor;
- total known M3M3 Python processes: 7;
- runtime warnings: 0.

Runtime Control reported:

~~~text
healthy_topology=true
warnings=none
~~~

This confirms the master supervisor can own the live research runtime without
duplicate writers or orphan workers.

Runtime Supervisor V1 is therefore LIVE VALIDATED for the current Windows
development environment. Linux/systemd integration remains a later deployment
step.
