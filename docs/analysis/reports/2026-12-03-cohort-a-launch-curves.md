# Cohort A launch-curve admission

`chains.solana.launch_curve_policy` accepts `exclude` and `include`. Omitting the setting uses the existing exclusion logic and preserves the profile digest and historical receipt serialization. An explicit setting is stored and hashed with the profile. Its snapshot admission receipt records the policy, observed venue class, venue ID and anchoring observation ID. The dashboard shows the venue of the displayed admission receipt.

## Point-in-time measurement

With `include`, the bridge identifies the venue from a retained GeckoTerminal observation contributing to fused price, with volume and swaps as secondary anchors. For a curve anchor, it selects the latest fresh observation of that same mint and curve address within the snapshot source prefix and evaluation time. A pool observation that reports completion or migration yields missing curve facts until admission can use DEX evidence. The DEX path keeps the highest fresh observed DEX reserve and the existing evaluation rules. The mint and chain still identify the token across both venues.

| Field | Launch-curve basis |
| --- | --- |
| Liquidity | GeckoTerminal `reserve_in_usd` for the curve address. This is the provider's USD curve reserve figure. Its composition, the real quote balance and executable depth are unverified in this feed. DEX liquidity uses the USD reserve of a DEX pool. |
| FDV | Positive GeckoTerminal `fdv_usd` on the curve. If missing, use the product of GMGN trenches `price` and `total_supply` for a fresh row with the same mint and curve address and pre-graduation status. GMGN must identify the launchpad as `Pump.fun` or `pump` and the launch platform as `Pump.fun`. Other or missing platform metadata leaves FDV `MISSING` with detail `GMGN_LAUNCH_PLATFORM_UNSUPPORTED`. |
| Pool age | Evaluation time minus the curve's `pool_created_at`. After graduation the DEX evaluation uses the selected DEX pool's age. |
| Volume | GeckoTerminal `volume_usd.h1` for the curve. |
| Swaps | GeckoTerminal `transactions.h24.buys` plus `sells` for the curve. Both counts must be present. |
| Circulating market cap | Positive GeckoTerminal `market_cap_usd` on the curve when available. |

Each value carries its basis, raw evidence hash, source path, observation ID and observation, capture and ingest times. The GMGN FDV calculation also records its two operands and the Gecko observation binding it to the curve. An unavailable field remains `MISSING`, and the frozen rule applies its configured missing policy. For cohort A, missing volume can be pending for 300 seconds, and missing swaps retain the owner's pass policy. The liquidity, FDV and age rules reject missing values.

With `--curve-supply-valuation`, the outstanding mint supply fallback can populate `fdv_usd` when the two sources in the table yield no valuation. It uses the anchored GeckoTerminal curve price and confirmed Solana mint supply available at evaluation. Price freshness uses the profile TTL. Supply freshness uses the shorter of that TTL and 120 seconds. With the 120-second profile TTL used here, the observations can be up to 120 seconds apart in either order. The receipt records the two observation times and the supply slot.

**MEASURED.** The closed `225215` market copy contains GeckoTerminal `pump-fun` observations with curve address, creation time, USD reserve, hour volume and 24-hour buys and sells. For example, observation of curve `CUGSfEtCdA7Moem7imj6ranPT614k531LTo8RQxY8LKm` with reserve $10,346.3688 contains $572.9625606499 of hourly volume, 39 buys, 37 sells and null FDV. Campaign GMGN trenches rows include their curve addresses, price, reported total supply and launch status. CoinGecko documents the curve-address and migration semantics, and Pump documents separate real and virtual reserves. [CoinGecko launchpad observations](https://www.coingecko.com/learn/get-bonding-curve-data-from-memecoin-launchpads-using-python) · [Pump program reserves](https://github.com/pump-fun/pump-public-docs/blob/main/docs/PUMP_PROGRAM_README.md)

## Closed campaign dry run

**MEASURED.** Re-evaluating the 3,532 recorded Solana fused receipts in sequence, with their original clocks and source boundaries, reproduced the historical verdicts under the omitted-policy profile. The include evaluation applied the successor fixture to those same receipts and recomputed missing-rule history. Counts are by mint within each campaign hour beginning at `2026-12-02T22:52:17.430191Z`. A mint qualifies for the hour if any evaluated receipt admits it.

| Mints | Hour 1 | Hour 2 | Two-hour union |
| --- | ---: | ---: | ---: |
| Evaluated | 870 | 920 | 1,760 |
| Admitted | 2 | 4 | 5 |
| First admission in window | 2 | 3 | 5 |
| Admitted on a curve | 0 | 0 | 0 |
| Observed on a curve | 752 | 789 | 1,541 |
| Curve liquidity ≥ $5,000 | 45 | 28 | 73 |
| Curve liquidity ≥ $6,000 | 34 | 20 | 54 |
| Curve liquidity ≥ $10,000 | 26 | 14 | 40 |

**MEASURED.** A rule counts as a blocker here if the mint had no admission in the window and every evaluated receipt for that mint in the window failed or was pending on that rule. A mint can count against more than one rule. The curve-only column uses only curve receipts across both hours. The $5,000 and $6,000 figures are informational and use any observed curve receipt in the window.

| Rule | Hour 1 | Hour 2 | Two-hour union | Curve-only union |
| --- | ---: | ---: | ---: | ---: |
| Liquidity | 789 | 843 | 1,623 | 1,501 |
| 1 h volume | 611 | 632 | 1,234 | 1,116 |
| 24 h swaps | 612 | 677 | 1,288 | 1,191 |
| FDV | 867 | 914 | 1,752 | 1,540 |
| Age | 48 | 58 | 92 | 92 |

**MEASURED.** Of the 1,501 curve mints blocked by liquidity, 1,373 had an available reserve and never reached $10,000, and 128 had no available reserve at a curve receipt. The original close funnel counted 1,485 mints whose sole recorded exclusion reason across all receipts was the launch-curve override. The 1,541 curve observations in this table are unique mints with at least one curve-class receipt, including mints with other dispositions later. The fixture profile digest is `f607d73b7fabf81c9b1dcb6ed7bcb6c6113d94a9b4bba017ed456930d2727355`.

**MEASURED.** The regular Pump.fun GMGN fallback supplied curve FDV for 131 unique mints, with 45 in hour 1 and 86 in hour 2. The previous platform check supplied curve FDV for 150 unique mints. One Mayhem mint would have cleared all numeric rules at the price times GMGN's reported supply. Its GeckoTerminal FDV was missing. A different Mayhem mint in the same campaign was measured with 2 billion outstanding units from Solana RPC and 1 billion total units in its GMGN row. The dry run kept Mayhem FDV missing when the GeckoTerminal field was absent.
