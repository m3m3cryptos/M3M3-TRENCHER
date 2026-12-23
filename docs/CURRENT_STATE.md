# Current state

Updated on 2026-12-22. This page summarizes the state for readers of the public repository. For details see the [campaign reports](analysis/reports/README.md).

## Phase

Phase 1 of the [roadmap](VISION_AND_ROADMAP.md): shadow observation and calibration. The system records simulated decisions. It does not sign, trade or use real funds. **Profitability has not been demonstrated.**

Work is focused on Solana. Robinhood/EVM code, tests and past data are kept, but that line is paused.

## Latest 24-hour campaign

`calibration-24h-20261214-220149`, Solana only. [Full report](analysis/reports/2026-12-15-close-24h-solana-220149.md).

- The campaign closed cleanly from an operational point of view.
- Offline replay reproduced all 11,546 Solana decisions.
- Known outcomes for admitted tokens were between 99.7% and 99.9%. Usable prices were between 93.1% and 95.2%, depending on the horizon.
- **It was not certified.** One required closing check did not finish, so the overall replay status was ERROR.

## In progress

- A stricter closing certificate that can never report PASS with an incomplete check.
- Complete capture of the price responses already received, for later economic analysis.
- A new 2-hour validation and then a new 24-hour campaign.

## Known limits

- Calibration readiness is `NOT_READY`. Campaigns shorter than 30 days cannot be ready by design.
- Price coverage is still short of the 95% target at 10, 30 and 60 minutes.
- Wallet, lineage and migration evidence is mostly missing.
- Execution costs, slippage and real fills are not modelled yet.
