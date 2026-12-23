# Data Lifecycle and Retention

Status: canonical policy, prepared on 2026-10-25. The Clean Calibration Reset
is **not authorized until V6.8.13 has an explicit PASS acceptance report**.

## Storage classes

### Raw historical and evidence archive

Raw observations and selected forensic evidence are long-lived, append-only
where practical, and retain source identity, observation time, provenance and
integrity hashes. They support audit, research, re-training, backtesting,
wallet/developer reputation and comparison across market regimes.

Age alone is never a deletion rule. Old evidence can remain valuable without
being suitable as equal-weight input to current calibration. `data/raw/`,
`data/archive/`, versioned fixtures and schemas are outside the automated Clean
Calibration Reset deletion surface.

### Active training and calibration datasets

Active datasets are derived, versioned and reproducible products, not an
undifferentiated copy of all history. Every future production dataset manifest
must record:

- explicit source-period start and end;
- source archive/dataset identifiers and hashes where practical;
- code Git SHA;
- policy/schema version;
- build timestamp in UTC;
- declared exclusions and the target campaign or evaluation purpose.

Dataset builders should accept explicit temporal windows so later recency
weighting can be added without changing historical evidence. No recency weights
are introduced by this policy.

### Recency and regime policy

Recent data may better represent current conditions, while older data remains
important for robustness, drift detection, backtests and regime comparison.
Future policy may segment or weight data by volatility, liquidity, trend,
memecoin activity and launchpad/provider changes. Such rules require an
explicit versioned policy and validation; they must not be inferred or enabled
by the maintenance tool.

## Clean Calibration Reset gate

The first serious 24-hour campaign has this hard sequence:

```text
V6.8.13 PASS -> reviewed dry-run -> clean reset -> 24h -> 48h -> 7d -> 30d
```

Each campaign starts from a clean, declared operational root. Evidence from
invalid or incomplete runs must not silently seed the next campaign.

The reset tool is `scripts/maintenance/clean_calibration_reset.py`. It uses
explicit operational namespaces and contractual filenames. It does not delete
all JSON files, follow symlinks, delete tracked files, touch Git history, or
operate on `data/raw/`, `data/archive/`, fixtures, schemas, research, or
canonical evidence archive roots.

`data/trenches.db` is a persistent canonical acquisition source, not campaign
runtime state. Fresh installations create its empty current schema with
`python -m m3m3.bootstrap`. The database and its SQLite sidecars are protected
from Class C classification; reset planning and apply both fail closed if the
database is missing, structurally incompatible, unreadable with production
`mode=ro` semantics, or included in a destructive target set. Empty canonical
tables represent missing historical evidence and must not be interpreted as
positive or zero-risk observations.

Current operational namespaces include `data/runtime/`, generated state below
`data/prospective/`, campaign/runtime/dataset/readiness namespaces below
`data/shadow/`, `data/replay/`, and the explicit generated dataset/report roots
listed in the tool. `data/prospective/sources/`,
`data/shadow/prospective_sources/` and `data/shadow/continuous_evidence/` are
preserved.

Selected forensic JSON is copied first to:

```text
data/archive/v6_8_13_validation/<UTC timestamp>/
```

Selection includes `final-drain-forensic.json`,
`final-drain-comparison-20261025.json`, finalization/acceptance/replay reports,
and final smoke/endurance reports. The copy is hash-verified before any target
is deleted. A JSON manifest records source path, size, SHA-256 when reasonable,
Git SHA, action and result.

Apply fails closed when the V6.8.13 PASS report is missing or invalid, a target
is tracked, a managed path is a symlink, a live PID/open writer is detected, or
the archive copy cannot be verified. Unknown JSON is reported and preserved.

## Operator procedure (only after PASS)

Review the non-destructive plan:

```powershell
.venv\Scripts\python.exe scripts\maintenance\clean_calibration_reset.py
```

Optionally choose a different archive root during review:

```powershell
.venv\Scripts\python.exe scripts\maintenance\clean_calibration_reset.py --archive-root <archive-root>\v6_8_13_validation
```

Only after the reviewed plan matches the accepted V6.8.13 report:

```powershell
.venv\Scripts\python.exe scripts\maintenance\clean_calibration_reset.py --apply --confirm CLEAN_CALIBRATION_RESET --validated-pass-report data\shadow\calibration_campaign\v1\<accepted-run>\reports\acceptance.json
```

Stop all campaign/runtime processes first. Keep the generated manifest with the
archive, and record its path as part of the 24-hour campaign contract.
