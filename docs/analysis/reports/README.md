# Reports

Run reports (Codex tasks, laboratories, campaigns) copied verbatim into the repository so they survive outside the project PC. Each file starts with a short note on its source, date, commit and status. Large data files (CSV, SQLite) stay on the PC.

| Date | Report | Status |
| --- | --- | --- |
| 2026-12-02 | [Economic laboratory v0](2026-12-02-economic-lab-v0.md) | Exploration, approximate prices. Data coverage is the bottleneck. |
| 2026-12-02 | [V1 provenance performance](2026-12-02-v1-performance.md) | Local commit 8ed4608, pending review. Replay and disk targets not met. |
| 2026-12-02 | [Admission fields and outcome capture](2026-12-02-admission-fields.md) | Local commit ef07a48, pending review. Cohort A profile admitted 0 of 218 in the archive dry run. |
| 2026-12-02 | [Cohort A admission yield by profile variant](2026-12-02-cohort-a-yield.md) | Read-only analysis. Approved profile yields ~0/h; FDV band with lower minimums yields 18-32 admissions/h. |
| 2026-12-03 | [Close review of the 2h V1 campaign 225215](2026-12-03-close-2h-v1-225215.md) | Close and replay PASS. Circulating MC (0/5) and cohort A volume (2.5/h) FAIL. |
| 2026-12-03 | [PR #43 discard sample audit follow-up](2026-12-03-discard-sample-audit.md) | Sample-gated cleanup and flag-off compatibility. |
| 2026-12-04 | [Close review of the 8 h pilot 192319](2026-12-04-close-8h-pilot-192319.md) | Close and replay PASS. 759 admissions. Coverage FAIL (budget, scheduler v1 60/h). |
| 2026-12-07 | [Close review of the 2 h scheduler v2 pilot 202431](2026-12-07-close-2h-scheduler-v2-202431.md) | Close and replay PASS. Coverage 88-96%, no budget skips; gaps are market outcomes. |
| 2026-12-12 | [Close review of the 24 h Solana-only campaign 185901](2026-12-12-close-24h-solana-185901.md) | Close and replay PASS (566 s of 4,200 s). Internet outage 09:30-18:54Z: ~14.5 h usable; pre-outage admitted coverage 93.3-94.5%. Classification pending owner. |
| 2026-12-15 | [Close review of the 24 h Solana-only campaign 220149](2026-12-15-close-24h-solana-220149.md) | Close PASS (737 s). Known outcomes 99.7-99.9%, prices 93.1-95.2%. Offline replay chain MATCH but global ERROR (discard-sample proof incomplete). 1.10 not credited. |
| 2026-12-24 | [Close review of the 24 h Solana-only campaign 114707](2026-12-24-close-24h-solana-114707.md) | Certification PASS 17/17, offline replay global MATCH (7,828/7,828), READY_FOR_REASSESSMENT. Known outcomes 99.6-99.8%, prices 96.2% (5 min) and 92.3-93.9% (10-60 min); gaps are graduated curve tokens. 1.10 pending owner. |
