# PR #43 discard sample audit follow-up

**MEASURED.** At `e6c03d7`, final SQLite cleanup used the campaign root for database discovery, sidecar scanning, and manager handle counting for every campaign. The previous revision, `89b3b9e`, used the data roots and the replay root. The wider scope includes the candidate register, reference outcome database, and shared GeckoTerminal budget database.

**INFERENCE.** The wider audit belongs to the sample opt-in because it verifies stores used by the sample proof and adds inputs to the close integrity verdict. The fix gates the wider scan and the reference-writer check on `--discard-sample`, including when its sample-only budget is zero. Campaigns that omit the flag use the pre-feature cleanup scope and reference close behavior.

**MEASURED.** Two fixture campaigns used the candidate register, discovery subprocesses, and a reference worker thread, with fixture provider responses. The discovery supervisor exited while the reference worker was alive. Both campaigns reached `CLOSED` and finalization `COMPLETE` with zero residual WAL/SHM sidecars, zero `STORE_WRITER_STILL_ACTIVE` rows, and offline replay `MATCH`. The register, reference, and budget databases passed SQLite checks under the sample opt-in and were outside the cleanup report scope when the flag was omitted.

**MEASURED.** SHA-256 of the fixed-input contract file and of both raw admission receipts matched the `89b3b9e` goldens. The contract and policy digests also matched in both flag-off configurations, with and without the candidate register and reference outcomes.

**MEASURED.** The sample cap counts sample-only requests. Sample pools carried on a primary request use spare batch slots without charging the sample cap. The close evidence counts `seen` and `drawn` before applying admission, decision, and trigger publication exclusions.

**INFERENCE.** Applying the stored inverse-probability weights to the retained mints assumes post-draw exclusion is independent of the draw within each stratum. Price coverage is reported separately because the draw weights alone do not account for missing marks.
