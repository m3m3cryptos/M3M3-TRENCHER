> Report copied verbatim from the Codex run 'V1 performance' (finished 2026-12-02 07:06 Europe/Madrid, local commit 8ed4608 on feat/v1-close-blockers, not yet reviewed or merged). Targets not met: cold offline replay of a 24 h campaign under 30 min (projected 2.6-3.0 h) and disk at most 1.5x legacy (measured 1.66x). Cycle latency reference for comparison: legacy 24 h of 2026-11-30, p50 16 s, p95 31 s; criterion for the V1 24 h: p95 <= 45 s.

---

**MEASURED** — On the one-hour a1 fixture, V1 cold replay fell from **653.641 s to 388.203 s**, a 40.6% reduction. Live disk growth fell from **0.8656 to 0.5994 GiB per campaign hour**, a 30.8% reduction. Replay returned **MATCH** for all 710 ledger entries. Both proposed targets remain above budget.

The working tree is clean on `feat/v1-close-blockers` at local commit `8ed4608c962fcfa8e06d685d766664be5c37b0c3`. The runs used archived arrival copies and fake providers inside this clone.

### MEASURED · One-hour a1 rerun

| Metric | Legacy `c7831bd` | V1 before `2ff00c4` | V1 after `8ed4608` |
|---|---:|---:|---:|
| Cycle p50 / p95 / max, s | 5.234 / 16.515 / 17.797 | 17.187 / 27.984 / 31.703 | 24.391 / 35.172 / 42.766 |
| Published checkpoint wall time, median / max, s | 11.0475 / 12.046 | 10.2035 / 11.047 | 10.8515 / 12.656 |
| Close time, s | 50.953 | 66.313 | 54.265 |
| Cold offline replay, s | 54.469 | 653.641 | 388.203 |
| Replay result, Solana + Robinhood entries | MATCH, 380 + 314 | MATCH, 396 + 314 | MATCH, 396 + 314 |
| Live disk growth, bytes per campaign hour | 387,872,532.0 | 929,441,913.6 | 643,557,009.6 |

The updated run recovered after the minute-30 kill, rejected resume from the wrong code head, published all six scheduled checkpoints, and accounted for all 45 close-tail arrivals. Cold replay rebuilt the proof with the warm proof parked, matched the sealed evidence heads, and verified the source files were unchanged. The legacy run used the same arrivals and ran continuously. The updated live run overlapped the test suite, so its cycle timings include that contention. The first one-hour attempt exhausted the fake supervisor’s 30-minute watchdog. The successful retry used a 90-minute fixture watchdog and normal Windows process priority. Run summary

### MEASURED · Where replay time went

| One-hour profiled phase | Before, s | After, s |
|---|---:|---:|
| File copies | 0.203 | 0.190 |
| Source hashing | 20.709 | 2.724 |
| Record proof rebuild, including record invariant checks | 54.633 | 44.815 |
| Graph invariant checks | 606.587 | 290.633 |
| Admission invariant checks | 22.816 | 18.444 |
| Ledger snapshot | 7.696 | 6.900 |
| Ledger replay | 24.502 | 23.892 |
| SQLite opens, included in phases above | 0.239 | 0.216 |
| Profiled wall time | 738.028 | 388.140 |

The 738.028 s baseline was a separate instrumented replay of the saved 653.641 s run. Both profiles opened SQLite 760 times, including 712 opens during ledger snapshots. Graph verification still accounts for roughly 75% of updated replay time. The 10-minute cProfile showed the largest costs in reconstructing, canonicalizing, and validating history and receipts. Baseline phases · Updated phases · Graph cProfile

### MEASURED · Disk by store

| Closed store or copy, bytes | Legacy | V1 before | V1 after |
|---|---:|---:|---:|
| Market SQLite | 79,994,880 | 79,994,880 | 79,994,880 |
| Feature evidence and feature history | 23,957,504 | 24,371,200 | 24,330,240 |
| Bridge state and intake history | 119,414,784 | 59,269,120 | 59,244,544 |
| Decision runtime and ledger | 69,562,368 | 89,354,240 | 89,341,952 |
| Capture and outcomes | 19,525,632 | 19,959,808 | 20,045,824 |
| Market provenance journal | 0 | 219,160,576 | 106,397,696 |
| Feature provenance journal | 0 | 15,532,032 | 7,667,712 |
| Solana bridge provenance journal | 0 | 172,433,408 | 82,984,960 |
| Robinhood bridge provenance journal | 0 | 148,680,704 | 75,988,992 |
| Retained rolling and final replay copies | 138,323,644 | 177,809,044 | 177,809,052 |
| Separate offline replay workspace | 261,840,541 | 241,325,255 | 241,284,370 |

`ep_v1_entry` used **514,228,224 → 232,095,744 bytes** across the four journals. Its indexes used **41,545,728 → 40,812,544 bytes**, led by the `(kind, record_id)` unique index at **20,119,552 → 19,660,800 bytes**. At the minute-60 live checkpoint, SQLite sidecars used 56,306,120 bytes in updated V1 and 56,042,440 bytes in legacy. Both had zero residual sidecars at close. Before dbstat · After dbstat · Legacy dbstat

### INFERENCE · 24 hours and 7 days

The **10 / 20 / 30 minute** cold profiles were **105.189 / 223.418 / 334.907 s** before and **70.427 / 144.527 / 222.144 s** after. All six matched. Linear fits gave **11.486 → 7.586 seconds per campaign minute**, with R² of 0.99971 and 0.99982. Power-law exponents of 1.058 and 1.045 leave room for mild superlinearity beyond the measured range.

| Projection | 24 h before → after | 7 d before → after |
|---|---:|---:|
| Replay from 10–30 minute linear fit | 4.592 → 3.033 h | 32.158 → 21.239 h |
| Replay at the measured one-hour rate | 4.358 → 2.588 h | 30.503 → 18.116 h |
| Live disk at the measured growth rate | 20.775 → 14.385 GiB | 145.423 → 100.692 GiB |

The 30-minute target allows **75 s of replay per campaign hour**. The updated graph audit alone took **290.633 s** for one hour. Disk is **1.659× legacy**, or **61,748,211.6 bytes per campaign hour** above the 1.5× target. The remaining disk cost is concentrated in journal bodies. Recompressing the 10-minute sample at zlib level 9 saved only another 470,027 bytes of packed payload. At the measured workspace rate, offline scratch would add about **5.39 GiB at 24 h** or **37.75 GiB at 7 d**.

### MEASURED · Regression and suite results

The commit reuses producer validation within pinned read transactions, checks each bridge receipt against its producer, validates dependency content once per resolution, and packs strict journal bodies while verifying their original canonical digests and indexed fields. All **three new regressions failed before and passed after**. The frozen legacy codec and history-hash test passed.

- **Focused:** 207 passed, 1 skipped, 1 SQLite writer-lock timeout. The failing test passed separately on both revisions. Focused log
- **Full suite, two workers:** 3,796 passed, 8 skipped, 1 timing failure in 3,598.22 s. The cycle profiler measured 10.649 ms against a 10 ms limit during the overlapping runs. That test passed separately on both revisions. Full suite log