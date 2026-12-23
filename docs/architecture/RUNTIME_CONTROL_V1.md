# Runtime Control V1

## Status

IMPLEMENTED. VALIDATED.

Runtime Control V1 provides a portable, read-only view of the M3M3 process
topology. It exists because the project now runs several long-lived Python
services simultaneously and terminal windows are no longer a reliable source
of truth.

## Canonical command

```bash
python -m m3m3.runtime.control status
```

Machine-readable form:

```bash
python -m m3m3.runtime.control status --json
```

Health check:

```bash
python -m m3m3.runtime.control doctor
```

`doctor` exits with code 0 only when the expected topology is healthy.

## Expected topology

```text
GMGN Shadow Supervisor
├─ GMGN Trenches
├─ GMGN Enrichment
└─ Fusion Materializer

Wallet Intelligence

Gecko Shadow
```

Healthy V1 topology means:

- exactly one GMGN Shadow supervisor;
- exactly one supervisor-owned Trenches worker;
- exactly one supervisor-owned Enrichment worker;
- exactly one supervisor-owned Fusion worker;
- exactly one Wallet Intelligence process;
- exactly one Gecko Shadow process;
- no orphan GMGN workers;
- no duplicate top-level services.

This currently corresponds to six known Python processes.

## Discovery mechanism

V1 uses `psutil`, already an M3M3 project dependency.

It does not call:

- PowerShell;
- `wmic`;
- shell scripts;
- Linux `ps`;
- platform-specific process parsers.

Known M3M3 processes are identified by the Python `-m` module in the process
command line.

## Known services

```text
m3m3.campaign.shadow_v1
  -> gmgn-shadow-supervisor

m3m3.ingestion.gmgn.shadow_runner_v1
  -> gmgn-trenches

m3m3.ingestion.gmgn.shadow_enrichment_v1
  -> gmgn-enrichment

m3m3.fusion.materializer_v1
  -> gmgn-fusion

m3m3.campaign.wallet_intelligence_v1
  -> wallet-intelligence

m3m3.ingestion.gecko.shadow_v1
  -> gecko-shadow
```

## Diagnostics

Runtime Control V1 detects:

- duplicate top-level services;
- missing top-level services;
- GMGN workers not owned by the running supervisor;
- incomplete supervisor worker topology.

The report retains PID, parent PID, creation time, process status and command
line for diagnostics.

## Safety boundary

V1 is deliberately read-only.

It does not:

- terminate processes;
- restart processes;
- spawn services;
- modify SQLite databases;
- alter campaign state;
- send signals;
- create stop files.

Lifecycle control will only be added after the process topology and service
profiles are validated. This prevents a convenience command from accidentally
killing a legitimate writer.

## Linux migration

The same `python -m m3m3.runtime.control ...` interface is intended to work on
Windows now and Linux later.

After migration, systemd should own long-running process lifecycle. Runtime
Control can remain the M3M3-level diagnostic view while systemd supplies OS-level
service supervision.


## Live validation — 2026-09-20

Runtime Control V1 was validated against the active Windows development
runtime.

Observed healthy topology:

- GMGN Shadow supervisor: 1;
- GMGN Trenches worker: 1, owned by the supervisor;
- GMGN Enrichment worker: 1, owned by the supervisor;
- GMGN Fusion worker: 1, owned by the supervisor;
- Wallet Intelligence: 1;
- Gecko Shadow: 1;
- total known M3M3 Python processes: 6;
- duplicate top-level services: 0;
- orphan GMGN workers: 0;
- runtime warnings: 0.

Both `status` and `doctor` reported:

~~~text
healthy_topology=true
warnings=none
~~~

Runtime Control V1 is therefore VALIDATED for portable runtime census and
diagnostics. Process lifecycle remains out of scope for V1.


## Master-supervisor awareness

Runtime Control also recognizes `m3m3.runtime.supervisor`.

The previously validated six-process manual topology remains healthy while the
project is being migrated.

Once the master supervisor is present, the healthy managed topology becomes
seven known processes and Runtime Control additionally verifies that:

- GMGN Shadow Supervisor is a child of the master;
- Wallet Intelligence is a child of the master;
- Gecko Shadow is a child of the master;
- GMGN's three workers remain children of the GMGN Shadow Supervisor.

This permits a staged migration without making the current runtime appear
broken merely because the master has not been activated yet.


## Diagnostic subcommand census hardening

Live V2 activation exposed a diagnostic self-observation edge case:
`python -m m3m3.runtime.supervisor status --json` was temporarily counted as
a second runtime-supervisor process while that short-lived status command was
itself executing.

Runtime Control now distinguishes long-lived `run` invocations from
administrative/diagnostic subcommands for modules that use explicit runtime
subcommands. Status, stop, preflight and other short-lived invocations are not
part of the runtime census.

Regression validation for this hardening is complete.


### Validation of diagnostic-subcommand filtering

Validated after live V2 activation:

~~~text
tests/unit/test_runtime_control_v1.py
10 passed

full repository suite
1095 passed
~~~

A live `python -m m3m3.runtime.supervisor status --json` census then reported:

~~~text
runtime_supervisor.count = 1
process_count = 7
healthy_topology = true
warnings = []
~~~

The previous false duplicate caused by the short-lived `status --json`
process is therefore resolved and live validated.
