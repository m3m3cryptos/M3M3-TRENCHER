# Step 6 verification

New shadow campaigns can opt in through `--evidence-provenance-version m3m3-evidence-provenance/v1`. The contract freezes the protocol and runtime policy fingerprint. Resume requires the recorded Git head. Each usable acquisition final binds its exact decision history row, and the decision ledger carries the trigger's history cut and materialization selections. A checkpoint advances the campaign record prefixes and evidence journals by indexed pages. The final report seals their heads after drain, and offline replay independently rebuilds the proof and reproduces the decision ledger using the campaign's saved inputs.

## Closed legacy campaigns

**MEASURED.** The recorded package was `1135d568d16c7f132685aff3fd7f1b835a3784c4` for both campaigns. Both recorded exit files reported exit code 0. The detached package reported global and per-chain `MATCH`, `code_head_match=true`, and `sources_unchanged=true` for each replay. Every ledger head matched the corresponding final report's `capture` block.

| Campaign | Chain | Expected and replayed rows | Sealed head SHA-256 | Replay seconds |
| --- | --- | ---: | --- | ---: |
| `calibration-8h-20261124-171752` | Solana | 4057 | `f796819bd0bc6cc1ea53cebb37dc40a14ce07d6f888c6c68661a7f2f1de42531` | 222.062 |
| `calibration-8h-20261124-171752` | Robinhood | 2059 | `9e446469ede25a1a6123022b8417e5e44fc80ee7aed24d695925b729e6e7c858` | 131.891 |
| `calibration-8h-20261125-020854` | Solana | 3901 | `2944fede17c0d279f6ed8ed3de06148b9c334a96964672b2a7f67d89b7ed224f` | 217.547 |
| `calibration-8h-20261125-020854` | Robinhood | 2203 | `4e428eecfbbf3502e10adce627859d3c37a921df42790d316dfda3a94f2e17f2` | 138.672 |

The historical CLI's first attempt rejected the copies with `INVALID_ADMISSION_CAMPAIGN_CONTRACT`. Its comparison included absolute campaign roots. A scratch-only Python adapter regenerated the expected contract with the recorded root strings, checked equality including the digest, and invoked the detached package's offline replay entry point with `--repository-root` set to the scratch repository. The adapter mapped paths lexically. Windows read-only attributes copied from the supplied snapshots were cleared on the scratch files so the legacy tool could open its runtime copies. The original files and detached code were preserved.

## Faults and restart

| Check | Injected condition | Expected result |
| --- | --- | --- |
| I1 | Persisted market input arrives beyond the publication boundary | `MARKET_SOURCE_TIME` |
| I2 | Market field parent is removed, raw source bytes are rewritten, or an encoded history payload is rewritten | `MARKET_SOURCE_MISSING`, `MARKET_SOURCE_RAW_DIGEST`, or `EVIDENCE_HISTORY_PAYLOAD` |
| I3 | Fused price field digest differs from its originating field | `MARKET_SOURCE_FIELD_DIGEST` |
| I4 | A second accepted version has equal adjacent state content | `SOURCE_CONTINUITY` |
| I5 | Head rollback, warm head rewrite, or unrecognized runtime state | `EVIDENCE_HEAD_ROLLBACK`, `EVIDENCE_HEAD_MISMATCH`, or `EVIDENCE_RUNTIME_STATE` |
| I5 | The next row in a partial page is waiting for its terminal state | `PENDING`, then `MATCH` on continuation |
| I6 | A closed ledger's manifest is rewritten to name a different history cut | `EVIDENCE_LEDGER_BYTES` and offline rejection |
| Ordinary unavailable input | A materializer returns a missing component in the V1 fixture | Preserved as a selection status, with campaign and replay `MATCH` |

The campaign fault fixture requires a failing record ID and rejects the affected offline input. The warm-head fixture exercises the actual finalization gate. The independent audit test detects older payload corruption outside the certified prefix's anchors.

**MEASURED.** A V1 fixture closed and replayed from a relocated `data/shadow` tree, with six Solana ledger entries and three Robinhood entries. Both replayed chains returned `MATCH`, including the saved selections for missing components. A separate fixture drained the final outcomes across multiple one-row proof pages. The legacy ordered fixture produced byte-identical traces on Step 5 `d2077a6` and the Step 6 working tree. Both returned checkpoint and offline `MATCH`, with trace SHA-256 `a7e8b8ab509f305183903a58f3585b7dd1805dd6877e5c5f56481f06043f0052`. The frozen three-row legacy control also verified the original and replayed ledger byte hashes.

## C1 record verification

**MEASURED.** Median milliseconds over nine repetitions. Each scale has a synthetic warm database range, one validated anchor and identical real, checked history deltas. The timer covers indexed record verification and head sealing in the close cell. It excludes data generation, SQLite integrity checks, producer work, capture, and replay. The benchmark measures newly validated rows and performs a fixed anchor lookup in addition. [Benchmark](../../scripts/analysis/c1_evidence_prefix_bench.py)

| Chain | Old rows | Steady, 8 rows | Drain, 32 rows | Close, 5 rows | Restart partial, 8 rows | Restart warm, 0 rows | Restart wrong head, 0 rows |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Solana | 10,000 | 0.398 | 1.286 | 0.309 | 0.362 | 0.063 | 0.060 |
| Solana | 100,000 | 0.387 | 1.566 | 0.324 | 0.490 | 0.075 | 0.074 |
| Solana | 1,000,000 | 1.756 | 2.690 | 1.319 | 1.622 | 0.081 | 0.296 |
| Robinhood | 10,000 | 0.460 | 1.448 | 0.292 | 0.345 | 0.063 | 0.057 |
| Robinhood | 100,000 | 0.460 | 1.325 | 0.298 | 0.469 | 0.060 | 0.067 |
| Robinhood | 1,000,000 | 1.666 | 3.240 | 0.814 | 1.674 | 0.288 | 0.178 |

**INFERENCE.** Fixed page sizes and indexed parent lookups bound incremental proof work with campaign age. These curves characterize the record verifier. End-to-end close latency and journal growth at million-row scale remain follow-up measurements. The optional legacy comparison journals retain their existing cap. Mandatory V1 proof journals are included in campaign storage and integrity accounting.

## Focused tests

**MEASURED.** The provenance contracts, publication and prefix proof tests, offline replay tests, and all five characterizations passed in a 98-test focused run. The legacy capture worker tests exercised pinned bridge views through their test doubles. The repeated GMGN price test asserted the original field clock across four polls and missing horizon prices.

**MEASURED.** A 13-test post-commit run passed the V1 close, replay and restart cases, the frozen legacy byte control, and the updated legacy capture and market checks. The expanded focused run reported 950 passes, one skip, and 18 failures. Four close-recovery cases hit Windows temporary path length limits and all four passed when rerun from a shorter temporary root. The other 14 failures reproduced on `d2077a6` and remain open. They cover ten late-outcome tolerance cases, the historical SQL inventory, a fixture with a missing source-history schema, and two fixtures that lack the pinned bridge API.

## Close and proof follow-up

**MEASURED.** The close regression seals an interleaved unadmitted market row and a producer tail row under `NOT_ADMITTED_AT_CUT`. The focused fixture reached `CLOSED` using the C5 stop seal in 3.89 s, including 1.23 s of drain. Offline replay returned `MATCH` with six ledger entries per chain. The same workload on `c7831bd` failed with `FINAL_DRAIN_NO_PROGRESS`.

**MEASURED.** A second Solana snapshot on `c7831bd` failed with `EVIDENCE_FINAL_HISTORY_ID`. With V1 history references, the fixture preserves the original record and clock for cached RPC holder, security and developer evidence with and without admission profiles. It also checks reused GMGN holder and lineage and reused local activity, migration and wallet evidence.

**MEASURED.** Across three cycles with 36 snapshots over 18 simulated seconds, the sum of remaining graph intake and verification rows was 1,056, 2,112 and 3,168 on `c7831bd` and zero at each checkpoint after the change. A shortened checkpoint left 1,032 operations that the next pass cleared. The frozen three-row legacy byte control passed. Archive-scale calibration, fresh archived replay and the full suite are deferred.
