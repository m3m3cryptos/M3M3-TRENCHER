# Temporal Integrity Audit V1

## Purpose

M3M3 must be able to prove that a historical feature or signal used only
information available at the decision cutoff.

Temporal Integrity Audit V1 is an offline, provider-free audit inspired by the
failure classes exposed by mature trading research systems such as Freqtrade
and Jesse.

It does not read or mutate the active prospective campaign.

## Audits

### 1. Look-ahead audit

The feature builder is run once over the complete historical sequence and then
again over historical prefixes.

For each cutoff:

```text
full-run feature at T
        vs
prefix-only feature at T
```

If the two differ, future rows influenced the historical value.

A causal feature must satisfy:

```text
feature(T | rows <= T)
==
feature(T | full replay)
```

within configured numeric tolerances.

A look-ahead mismatch is a **FAIL**.

### 2. Warm-up sensitivity audit

The same target cutoff is rebuilt with different amounts of prior history.

Example:

```text
T using last 5 rows
T using last 10 rows
T using last 20 rows
T using all history available at T
```

Differences are not automatically leakage, but they reveal a feature whose
value depends on startup history.

Warm-up drift is a **WARN** and should drive an explicit minimum startup
history contract.

## API

```python
from m3m3.temporal.audit_v1 import run_temporal_integrity_audit

report = run_temporal_integrity_audit(
    rows,
    build_features,
    fields=("feature_a", "feature_b"),
    warmup_windows=(5, 10, 20, 50, 100),
)
```

The builder contract is intentionally small:

```text
ordered historical rows
        ↓
deterministic builder
        ↓
one feature snapshot per input row
```

This keeps the audit reusable across Token Intelligence, Wallet Intelligence,
CME, Holder Intelligence, dataset generation and future strategy research.

## Status semantics

### Look-ahead

- `PASS`: no checked historical value changed after future rows were removed.
- `FAIL`: one or more historical values changed.
- `INSUFFICIENT`: not enough rows to test at least one historical cutoff.

### Warm-up

- `PASS`: requested history windows produced equivalent target features.
- `WARN`: one or more feature values changed with history length.
- `INSUFFICIENT`: no rows were supplied.

### Combined

- `FAIL` if look-ahead fails.
- `WARN` if look-ahead passes but warm-up sensitivity exists.
- `PASS` when both audits are clean.
- `INSUFFICIENT` when look-ahead cannot be tested.

## Important distinction

```text
LOOK-AHEAD
future data changed the past
        ↓
correctness failure

WARM-UP SENSITIVITY
amount of past data changed the current feature
        ↓
research/deployment contract warning
```

These must not be merged into one vague "temporal problem".

## Initial integration plan

Do not run this against the active campaign writer.

Use it first on:

1. deterministic fixtures;
2. exported/replay snapshots;
3. dataset feature builders;
4. CME/Wallet/Holder derived features;
5. future paper strategy feature pipelines.

Before a feature family becomes eligible for model training or autonomous
paper decisions, it should have a recorded temporal-integrity report.

## Next extension

After this generic boundary is validated, add adapters that audit concrete
M3M3 feature builders and produce persisted reports containing:

- component name;
- feature version;
- data cutoff;
- row count;
- look-ahead violations;
- warm-up sensitivity;
- minimum stable history;
- code/model version;
- fixture/replay identity.
