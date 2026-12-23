# Calibration Readiness Authority

Status: operating rule, effective 2026-10-31. Code is unchanged; this document
fixes which artifact is the scientific readiness verdict.

## Official verdict

The only official calibration-readiness verdict is the report produced by
`m3m3.campaign.calibration_readiness_reassessment_v2` (V6.8.12). It embeds the
V1 evaluator and applies `CalibrationReadinessPolicyV1` unchanged; it refuses to
run if the policy digest differs from the baseline (`acceptance policy mutation
detected`). Its audit command (`audit --report`) must return `VALID`.

## What the campaign writes is not a verdict

`prospective_calibration_campaign_v1` writes
`data/shadow/calibration_readiness/v6_8_13/<campaign_id>/campaign-readiness.json`
at each checkpoint. Its blockers are only: no prospective decisions, no matured
outcomes, temporal or identity violations, and zero `activity`/`security`
coverage. `READY_FOR_REASSESSMENT` therefore means "the inputs for a
reassessment exist". It is a progress indicator, never a readiness PASS, and must
not be reported as one.

Example: `calibration-endurance-20261029-223035` reported
`READY_FOR_REASSESSMENT` with zero blockers while `security` was MISSING in 554
of 571 evaluations.

## Expected result for short campaigns

`CalibrationReadinessPolicyV1` requires, among others, a 30-day temporal span,
4 weekly folds, 385 independent tokens per class and horizon, 1000 usable
evaluation clusters, and at least 95% coverage of the required components
(`activity`, `security`). Any 24h, 48h or 7d campaign is therefore `NOT_READY`
by construction. That is a valid result (see `CLAUDE.md`: technical PASS is not
calibration readiness). Short campaigns are reviewed for integrity, coverage and
provider health, not for readiness.

## Campaign-level reassessment

For a closed prospective calibration campaign run:

```bash
python -m m3m3.campaign.campaign_reassessment_v2 --campaign-id <campaign_id>
```

It refuses any campaign that is not CLOSED and never overwrites an existing
output. For each chain it builds a calibration dataset from that chain's ledger
and outcomes, runs the unchanged V2 reassessment against the campaign evidence
root, and writes
`data/shadow/calibration_readiness/v6_8_12/<campaign_id>/<chain>/readiness-report.json`.
The summary `readiness-report.json` uses the least-ready chain verdict and
labels each blocker with its chain; it is never more permissive than V2. The
dashboard shows this summary in preference to the in-campaign progress file.

## Building the V2 inputs for a campaign

V2 needs two read-only roots:

- a dataset root with `manifest.json`, `audit-report.json`, `dataset.jsonl`,
  built by `python -m m3m3.campaign.calibration_dataset_builder_v1` from the
  campaign's `--decision-root` and `--outcome-root`;
- an evidence root with `feature-evidence.sqlite3`, `source-history.sqlite3` and
  `report.json`, i.e. the campaign `feature_root`
  (`data/shadow/feature_evidence/v6_8_13/<campaign_id>`).

Both roots must survive any cleanup until the reassessment has been produced and
archived. The V2 CLI hashes its sources before and after and fails if they change.

## Forensic note

The 2026-10-30 reset applied in the previous operational checkout
(`reset-manifest.json` in replacement archive `20261030T145716Z`, the root named
by `data/archive/v6_8_13_validation/20261030T141601Z-reset-apply/INCOMPLETE_DO_NOT_USE_FOR_RESET.json`)
deleted
`data/shadow/feature_evidence/v6_8_13/calibration-endurance-20261029-223035/feature-evidence.sqlite3`
(23,367,680 bytes) as `authorized-class-c` with `archive_path: null`. Only its
`report.json` was archived. A V2 reassessment of the V6.8.13 technical PASS run
can no longer be rebuilt. The Class C treatment of a closed run's feature
evidence should be reviewed before the next sanctioned reset.
