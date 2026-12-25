# Current state

Updated on 2026-12-24. This page summarizes the state for readers of the public repository. For details see the [campaign reports](analysis/reports/README.md).

## Phase

Phase 1 of the [roadmap](VISION_AND_ROADMAP.md) is shadow observation and calibration. The system records simulated decisions. It does not sign, trade or use real funds. **Profitability has not been demonstrated.**

Work is focused on Solana. The Robinhood/EVM code, tests and past data are kept, but that line is paused.

## Latest 24-hour campaign

`calibration-24h-20261223-114707`, Solana only. [Full report](analysis/reports/2026-12-24-close-24h-solana-114707.md).

- **It is the first 24-hour campaign certified end to end.** The closing certificate passed all 17 of its checks.
- An independent offline replay reproduced all 7,828 Solana decisions. The sources were unchanged since the close and it ran the same code.
- The campaign is ready for reassessment. That is not calibration readiness, which by design needs campaigns of 30 days.
- Admitted tokens had a known outcome in 99.6% to 99.8% of cases.
- Usable prices were 96.2% at 5 minutes and 92.3% to 93.9% at 10, 30 and 60 minutes.
- Every token already trading on a DEX got an exit price. The missing prices are launch-curve tokens that moved to a new pool, which is not priced yet.
- Under the strict rule there were no verified liquidity losses. A loss counts only when a migration or another pool has been ruled out.
- The original price responses were stored complete for later economic analysis. None was rejected.

Before this run, the 24-hour campaign `calibration-24h-20261214-220149` closed cleanly but was not certified. One required closing check did not finish. That check was fixed and validated with a certified 2-hour run, `calibration-2h-20261223-063318`.

## Next

- An independent review of the 24-hour result. The owner then decides whether the ladder step is credited.
- Pricing launch-curve tokens on the new pool they move to. The rule will be fixed before the campaign that uses it, without changing how coverage is measured.
- A review of the external research on exit strategies, wallets and market regime, to set priorities. No implementation yet.
- Later: the wallet and lineage evidence producer, and longer campaigns (7 days, then 30 days).

## Known limits

- Calibration readiness is `NOT_READY`. Campaigns shorter than 30 days cannot be ready by design.
- Price coverage is still short of the 95% target at 10, 30 and 60 minutes.
- Wallet, lineage and migration evidence is mostly missing.
- Execution costs, slippage and real fills are not modelled yet.
- Between fixed horizons, the price path of admitted tokens is not captured.
