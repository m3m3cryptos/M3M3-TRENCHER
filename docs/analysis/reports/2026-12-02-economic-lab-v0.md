> Report copied verbatim from the Codex run of the economic laboratory v0 (generated 2026-12-02 01:20 Europe/Madrid, local branch feat/lab-v0 at d607644, outputs in <workdir>\lab-data\out\ on the project PC; CSVs not included). Exploration only, approximate reference prices, shadow mode.

---

# Economic laboratory v0

**EXPLORATION · APPROX-PRICE.** Reference prices and fixed cost scenarios rank hypotheses. All economic denominators are unique chain/contract tokens and the campaign universe is provider-observed.

## 1. What data we have

- **Solana** has n=57008 observed identities, n=34 seen in multiple campaigns, and n=393 with a ledger decision, including n=21 decided in multiple campaigns. The first-decision sample contains n=378 classified DEX pools and n=15 classified launch curves.
- **Robinhood** has n=3764 observed identities, n=27 seen in multiple campaigns, and n=503 with a ledger decision, including n=20 decided in multiple campaigns. The first-decision sample contains n=493 classified DEX pools and n=0 classified launch curves.

Coverage uses the earliest evaluated ledger decision across the copied campaigns, before checking prices or rule eligibility. The first-seen timestamp in tokens.csv is the earliest durable market observation or intake/ledger event in the campaign. Later observations remain in the copies. For return timing, T is the later of ledger evaluation and ledger creation. Features are frozen at evaluation.

| Field and source | Resolution | Available at T | Solana | Robinhood |
| --- | --- | --- | --- | --- |
| 5m saved campaign target price (fused/watch, includes incomplete outcomes) | one target window | After T | partial 24.4% (n=96/393) | partial 59.6% (n=300/503) |
| 5m lab reference return pair (same pool and source) | entry and target windows | After T | partial 15.8% (n=62/393) | partial 54.3% (n=273/503) |
| 10m saved campaign target price (fused/watch, includes incomplete outcomes) | one target window | After T | partial 20.9% (n=82/393) | partial 35.8% (n=180/503) |
| 10m lab reference return pair (same pool and source) | entry and target windows | After T | partial 16.5% (n=65/393) | partial 26.6% (n=134/503) |
| 30m saved campaign target price (fused/watch, includes incomplete outcomes) | one target window | After T | partial 11.2% (n=44/393) | partial 7.2% (n=36/503) |
| 30m lab reference return pair (same pool and source) | entry and target windows | After T | partial 8.4% (n=33/393) | partial 5.6% (n=28/503) |
| 60m saved campaign target price (fused/watch, includes incomplete outcomes) | one target window | After T | partial 11.5% (n=45/393) | partial 6.6% (n=33/503) |
| 60m lab reference return pair (same pool and source) | entry and target windows | After T | partial 9.2% (n=36/393) | partial 5.0% (n=25/503) |
| Any saved watch USD price (CoinGecko admitted watch) | 60s schedule, irregular saved prices | Any time across campaigns | partial 26.7% (n=105/393) | partial 19.7% (n=99/503) |
| Watch USD price available by T+120s, observed from T+60s | standalone 60s window | After T | missing 0.0% (n=0/393) | missing 0.0% (n=0/503) |
| USD price (ledger market facts) | linked/eligible snapshot | Yes | present 100.0% (n=393/393) | present 100.0% (n=503/503) |
| Provider market-cap field, any basis (GeckoTerminal, GMGN, ledger) | linked/eligible snapshot | Yes | partial 12.7% (n=50/393) | partial 6.6% (n=33/503) |
| FDV (GeckoTerminal or GMGN total supply × price) | linked/eligible snapshot | Yes | partial 93.9% (n=369/393) | present 100.0% (n=503/503) |
| Liquidity (ledger or same-pool GeckoTerminal) | linked/eligible snapshot | Yes | present 100.0% (n=393/393) | present 100.0% (n=503/503) |
| 1h volume (ledger or same-pool GeckoTerminal) | linked/eligible snapshot | Yes | present 100.0% (n=393/393) | present 100.0% (n=503/503) |
| 24h volume (ledger or same-pool GeckoTerminal) | linked/eligible snapshot | Yes | present 100.0% (n=393/393) | present 100.0% (n=503/503) |
| 24h swaps (ledger or same-pool GeckoTerminal) | linked/eligible snapshot | Yes | present 100.0% (n=393/393) | present 100.0% (n=503/503) |
| Pool age (GeckoTerminal creation time) | linked/eligible snapshot | Yes | present 100.0% (n=393/393) | present 100.0% (n=503/503) |
| 5m change (same-pool GeckoTerminal) | linked/eligible snapshot | Yes | partial 99.5% (n=391/393) | present 100.0% (n=503/503) |
| Holder count (ledger market/holder facts) | linked/eligible snapshot | Yes | partial 7.1% (n=28/393) | partial 0.2% (n=1/503) |
| Circulating market cap (provider basis identified) | linked/eligible snapshot | Yes | partial 9.7% (n=38/393) | partial 6.4% (n=32/503) |
| Holder facts (feature-evidence snapshots) | per acquisition | Yes | partial 7.1% (n=28/393) | missing 0.0% (n=0/503) |
| Holder facts (feature-evidence snapshots across campaigns) | per acquisition | May arrive later | partial 16.8% (n=66/393) | missing 0.0% (n=0/503) |
| Holder facts (ledger component) | per evaluated decision | Yes | partial 7.1% (n=28/393) | partial 0.2% (n=1/503) |
| Security facts (feature-evidence snapshots) | per acquisition | Yes | partial 8.1% (n=32/393) | missing 0.0% (n=0/503) |
| Security facts (feature-evidence snapshots across campaigns) | per acquisition | May arrive later | partial 17.6% (n=69/393) | missing 0.0% (n=0/503) |
| Security facts (ledger component) | per evaluated decision | Yes | partial 6.1% (n=24/393) | missing 0.0% (n=0/503) |
| Developer facts (feature-evidence snapshots) | per acquisition | Yes | partial 6.9% (n=27/393) | missing 0.0% (n=0/503) |
| Developer facts (feature-evidence snapshots across campaigns) | per acquisition | May arrive later | partial 16.8% (n=66/393) | missing 0.0% (n=0/503) |
| Developer facts (ledger component) | per evaluated decision | Yes | partial 0.5% (n=2/393) | missing 0.0% (n=0/503) |
| Wallet facts (feature-evidence snapshots) | per acquisition | Yes | partial 7.1% (n=28/393) | missing 0.0% (n=0/503) |
| Wallet facts (feature-evidence snapshots across campaigns) | per acquisition | May arrive later | partial 16.8% (n=66/393) | missing 0.0% (n=0/503) |
| Wallet facts (ledger component) | per evaluated decision | Yes | partial 4.6% (n=18/393) | missing 0.0% (n=0/503) |
| Executable quote (risk audit) | per decision | Yes, if present | missing 0.0% (n=0/393) | missing 0.0% (n=0/503) |

## 2. What the gaps block

- Executable buy and sell quotes, demonstrated sell routes and trade-level costs are absent. SIM-EXEC, execution rates and economic conclusions need that data. Watch marks are token-level references.
- Circulating valuation and pool age are separate requirements for cohort A. FDV and unspecified provider valuations stay in their own fields. Only known circulating valuations enter cap bands. Cohort A uses classified DEX pools within the age and liquidity bands. Launch curves are outside v0.
- Developer and wallet fields may be provider summaries. Address-level wallet events, validated developer histories and pool migration/death confirmations are needed for corresponding causal or execution tests.
- An empty time window has no price evidence about that pool. Source silence, publication delay, pool changes and token failure cannot generally be distinguished. The downside scenario assigns a total loss only for an observed absence of price, explicit zero liquidity or verified death. Other gaps stay excluded. A failed watch request has no saved error that identifies a timeout.
- The watch's scheduled cadence does not establish a continuous path. Excursions are sampled values. Threshold times are interval-censored and a tie in the same one-minute bin is assigned loss first.
- Discovery covers the provider's recorded views and the intake filter. Returns of unseen launches and rejected unpriced opportunities cannot be inferred.

## 3. Which hypotheses to test next

The pre-price hypotheses were positive recent momentum, above-median activity and the liquidity threshold. Each asks whether its mean net reference return exceeds a same-frequency random draw from the same chain, age, liquidity and regime strata. The Solana primary screen uses 10-minute returns at 8% round-trip cost with Holm adjustment over the three rules. Other horizons, costs and splits are descriptive.

| Rank | Candidate hypothesis | Data needed | Solana expected n |
| --- | --- | --- | --- |
| 1 | Positive 5m momentum improves net returns | At-T same-pool 5m change and 10m reference pair | n=65 reference pairs before matching |
| 2 | Higher recent activity improves net returns | Prior stratum observations, at-T 24h swaps and 10m reference pair | n=65 reference pairs before rolling median and matching |
| 3 | The $50k liquidity threshold avoids weak returns and missing exits | At-T liquidity and same-pool marks on both sides | n=65 reference pairs before thresholding |
| 4 | Young, low-cap DEX pools differ from the frontier | Verified circulating supply, pool creation times and reference pairs | n=3 reference pairs across both cohorts |
| 5 | Reference-price rankings survive executable round-trip costs | New time-aligned executable buys, sells, fees and failed-route records | n=0 current executable observations at T |

## 4. Outcome coverage and engine audit

The CSV distinguishes final capture state, outcome scheduler state, append-only observation events, first-decision coverage and watch windows. Campaign tasks are ledger decision × horizon. A token can have multiple decisions, and a retried task can append more than one observation.

- **Solana 24h.** 6,311 final MISSING_INPUT tasks out of 25,552 tasks over the four campaign horizons (n=217 of n=218 unique decision tokens). The append-only log has 7,209 MISSING_INPUT events (campaign denominator n=218 unique decision tokens). Missing reference and missing target evidence are direct engine reasons. A waiting task can still have an open price window.

- **Robinhood 24h.** 10,833 final MISSING_INPUT tasks out of 25,224 tasks over the four campaign horizons (n=314 of n=315 unique decision tokens). The append-only log has 11,328 MISSING_INPUT events (campaign denominator n=315 unique decision tokens). Missing reference and missing target evidence are direct engine reasons. A waiting task can still have an open price window.

| First decision over all campaigns | Score median / max | Confidence median / max | Coverage median / max | Fixed-evidence confidence ceiling max | Final BLOCK / DEFER |
| --- | --- | --- | --- | --- | --- |
| Solana | 0.603 / 0.987 (n=393) | 0.216 / 0.398 (n=393) | 0.528 / 0.769 (n=393) | 0.402 (n=393) | n=279 / n=114 |
| Robinhood | 0.596 / 0.937 (n=503) | 0.217 / 0.389 (n=503) | 0.528 / 0.702 (n=503) | 0.402 (n=503) | n=444 / n=59 |

Score is a weighted mean over scored components, so its mathematical ceiling is 1 where at least one scores. Confidence retains the full enabled weight in the denominator. The fixed-evidence ceiling keeps actual reliable weight, coverage and freshness penalties and sets scored components to agree. The audit also gives the ideal confidence ceiling if the scored components reached full reliability and coverage.

- **Solana** scored component combinations are liquidity (n=1), liquidity+market (n=393). Across all decisions, BLOCK rules are LIQUIDITY_BELOW_FLOOR (n=288). The verified absolute floor is 50,000 USD (n=393). DEFER codes include COOLDOWN_INPUTS_UNKNOWN (n=116), FEE_UNKNOWN (n=116), KILL_SWITCH_UNKNOWN (n=116), PORTFOLIO_CONTEXT_UNKNOWN (n=116), POSITION_CONTEXT_UNKNOWN (n=116). QUOTE_MISSING appears on n=116 deferred identities and n=393 first decisions, including decisions with overriding block codes.

- **Robinhood** scored component combinations are liquidity (n=21), liquidity+market (n=503), market (n=3). Across all decisions, BLOCK rules are LIQUIDITY_BELOW_FLOOR (n=454), SOURCE_DECISION_REJECT (n=3). The verified absolute floor is 50,000 USD (n=503). DEFER codes include COOLDOWN_INPUTS_UNKNOWN (n=126), KILL_SWITCH_UNKNOWN (n=126), PORTFOLIO_CONTEXT_UNKNOWN (n=126), POSITION_CONTEXT_UNKNOWN (n=126), PRICE_IMPACT_UNKNOWN (n=126). QUOTE_MISSING appears on n=126 deferred identities and n=503 first decisions, including decisions with overriding block codes.

## 5. Reference-price baselines

Entry is the first positive USD mark observed from T+30s with a 120s tolerance. Exit is the first mark from T+h with the same tolerance. Both have to be available within their windows. The price source is GeckoTerminal pool observations or GMGN market/trenches observations with a recorded pool address. The provider and pool are fixed from at-T evidence. Net return is exit / entry × (1 − cost) − 1. Capital-hour return divides by sampled holding time. The 95% mean intervals resample complete UTC decision hours. Drawdown uses equal stakes and exit-ordered cumulative net marks. A random draw samples without replacement within each stratum and preserves the rule's trade count. The random interval describes the draw distribution. The random hour-block interval uses each token's draw inclusion weight. With liquidity in the matching strata, the ≥$50k rule can coincide exactly with the random draw. The activity median uses prior tokens only.

### Solana

| 10m, 8% cost | Return n | Mean | Median | 95% hour-block CI | Top 5% share of positive P&L |
| --- | --- | --- | --- | --- | --- |
| all tokens | n=65/378 | -7.93% | -7.75% | -8.94% to -6.59% | +100.00% |
| momentum positive | n=33/336 | -9.10% | -7.99% | -11.53% to -7.83% | +100.00% |
| activity above median | n=19/147 | -7.65% | -7.91% | -9.04% to -5.37% | unavailable |
| liquidity ge 50000 | n=54/112 | -7.65% | -7.70% | -8.37% to -5.99% | +100.00% |

- Momentum positive matched mean -9.10% (n=33/336 selected) versus random mean -8.02% (mean n=33.4 per draw), exploratory Holm p=1.000.

- Activity above median matched mean -7.65% (n=19/147 selected) versus random mean -7.57% (mean n=18.1 per draw), exploratory Holm p=1.000.

- Liquidity ge 50000 matched mean -7.65% (n=54/112 selected) versus random mean -7.65% (mean n=54.0 per draw), exploratory Holm p=1.000.

All-token 10m optimistic and pessimistic means are 3% cost, -2.93% (n=65) and -2.93% (n=65) · 8% cost, -7.93% (n=65) and -7.93% (n=65) · 15% cost, -14.93% (n=65) and -14.93% (n=65).

### Robinhood

| 10m, 8% cost | Return n | Mean | Median | 95% hour-block CI | Top 5% share of positive P&L |
| --- | --- | --- | --- | --- | --- |
| all tokens | n=126/493 | +18.87% | +8.40% | +5.96% to +35.03% | +41.92% |
| momentum positive | n=89/433 | +24.41% | +12.08% | +8.43% to +45.73% | +40.27% |
| activity above median | n=29/230 | -10.26% | -8.03% | -30.11% to +5.58% | +36.11% |
| liquidity ge 50000 | n=40/52 | -4.61% | -8.00% | -14.42% to +6.74% | +66.27% |

- Momentum positive matched mean +24.41% (n=89/433 selected) versus random mean +23.34% (mean n=95.7 per draw).

- Activity above median matched mean -10.26% (n=29/230 selected) versus random mean +20.81% (mean n=53.0 per draw).

- Liquidity ge 50000 matched mean -4.61% (n=40/52 selected) versus random mean -4.61% (mean n=40.0 per draw).

All-token 10m optimistic and pessimistic means are 3% cost, +25.33% (n=126) and -52.58% (n=333) · 8% cost, +18.87% (n=126) and -55.02% (n=333) · 15% cost, +9.83% (n=126) and -58.44% (n=333).

The CSV includes every horizon and cost, pessimistic assigned losses, missing fractions, net return per opportunity, observed profitable opportunities skipped by each rule, percentile and capital-time summaries, and sampled paths. No-trade return per opportunity is zero with n=0 trades.

## 6. Market context

Hourly regime rows are BEAR 15, BULL 9, SIDEWAYS 19. Unique decision-token coverage is Solana n=393/393 and Robinhood n=503/503. Volatility is the root sum of squared hourly log returns over 24h. Correlation uses the same hourly returns. New pool counts describe first observed GeckoTerminal new-pool records. Alternative.me documents a historical index date. The CSV retains that timestamp and leaves independent publication time and at-T use unavailable. [Binance public candles](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints) [Alternative.me Fear & Greed](https://alternative.me/crypto/fear-and-greed-index/#api) [CoinGecko valuation fields](https://coingecko-api-v3.readme.io/reference/pools-addresses)
