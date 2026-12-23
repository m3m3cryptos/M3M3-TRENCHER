> Report copied verbatim from the Codex read-only analysis 'cohort A admission yield' (finished 2026-12-02 11:49 Europe/Madrid, on feat/admission-mcap-age ef07a48, no code changes). Variants V0-V4 of the cohort A admission profile replayed on archived campaigns (Nov 24 and Nov 25 8 h, Nov 30 24 h) and on the lab observed universe; engine confidence thresholds and the 50,000 USD risk floor unchanged. Owner decision on the profile pending.

---

**MEASURED.** V2 is the first tested profile above 13 admissions/hour, at **17.83/hour**. It yielded **0.58 usable archived pairs/hour**, tied with V3 for the best cohort A result. V4 reached **1.63 pairs/hour**.

**INFERENCE.** V2 plus scheduled same-pool price capture is the smallest change worth piloting for the average-rate target. For a single two-hour check with a 26-pair target, V3 has more headroom. Even with perfect provider responses, the polling simulation reached 26 pairs in 15 of 20 windows for V2 and 20 of 20 for V3. At the latest campaign’s arrival rate, V2 would need 95% pair coverage and V3 would need 53%. Allow a 12-minute observation tail and keep circulating cap and `fdv_usd` separate. The branch evaluates enabled rules together, so the conditional FDV fallback requires implementation before a live run. Admission rule evaluation

### Yield and outcome coverage

**MEASURED.** Each cell gives **admissions/hour / usable pairs/hour**. The bridge replay uses each mint’s first passing receipt. The 40-hour union deduplicates across campaigns. The lab analysis uses the first raw observation for each of 57,008 Solana identities, with no later fields carried back. A pair requires positive price and reserve on the same GeckoTerminal pool in both the T+30–150s and T+600–720s windows. Engine confidence thresholds and the $50,000 risk floor were held fixed. These are admission counts. Replay results

| Variant | Nov 24 · 8h | Nov 25 · 8h | Nov 30 · 24h | 40h union | Lab first observation | Usable pairs, union / lab |
|---|---:|---:|---:|---:|---:|---:|
| V0 | 0.13 / 0.13 | 0.13 / 0.13 | 0 / 0 | 0.05 / 0.05 | 0 / 0 | 2 / 0 |
| V1 | 9.00 / 0.25 | 7.75 / 0.25 | 6.54 / 0.25 | 7.28 / 0.25 | 6.20 / 0.05 | 10 / 2 |
| V2 | 25.75 / 0.50 | 22.63 / 0.38 | 13.63 / 0.71 | 17.83 / 0.58 | 14.25 / 0.23 | 23 / 9 |
| V3 | 46.13 / 0.50 | 41.63 / 0.38 | 24.58 / 0.71 | 32.28 / 0.58 | 26.93 / 0.28 | 23 / 11 |
| V4 | 13.63 / 3.25 | 12.13 / 3.50 | 9.08 / 1.71 | 9.83 / 1.63 | 8.38 / 1.40 | 65 / 56 |

**MEASURED.** Pool-age split in admissions/hour, **bridge union / lab**. Every stratum under 15 minutes had zero usable archived pairs.

| Variant | 0–15m | 15–60m | 1–6h | 6–24h | 1–7d | >7d |
|---|---:|---:|---:|---:|---:|---:|
| V0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | .050 / 0 | 0 / 0 |
| V1 | 7.025 / 6.150 | 0 / 0 | .050 / .025 | .075 / .025 | .125 / 0 | 0 / 0 |
| V2 | 17.200 / 14.025 | 0 / 0 | .050 / .050 | .325 / .150 | .250 / .025 | 0 / 0 |
| V3 | 31.650 / 26.650 | 0 / 0 | .050 / .050 | .325 / .175 | .250 / .050 | 0 / 0 |
| V4 | 8.050 / 6.825 | 0 / 0 | .175 / .075 | .375 / .300 | .400 / .375 | .825 / .800 |

### Funnel and discovery

**MEASURED.** The funnel counts unique mints surviving each successive rule on the same observation. V0–V3 start with **35,365 → 4,265** bridge mints and **57,008 → 3,385** lab mints after requiring eligible DEX evidence. V4 starts at 35,365 and 57,008 respectively. The remaining order is liquidity → hourly volume → 24h swaps → valuation → age. V4 ends at swaps.

| Variant | Bridge survivors | Lab survivors |
|---|---|---|
| V0 | 1,090 → 648 → 379 → 3 → **2** | 1,035 → 589 → 333 → 1 → **0** |
| V1 | 1,090 → 648 → 379 → 292 → **291** | 1,035 → 589 → 333 → 249 → **248** |
| V2 | 2,300 → 1,250 → 849 → 714 → **713** | 1,986 → 1,088 → 694 → 571 → **570** |
| V3 | 2,300 → 1,726 → 1,472 → 1,292 → **1,291** | 1,986 → 1,500 → 1,247 → 1,078 → **1,077** |
| V4 | 1,496 → 702 → **393** | 1,424 → 598 → **335** |

**MEASURED.** DEX evidence removed the most mints overall in V0–V3. Liquidity removed the most among the profile rules. V0’s circulating-cap rule removed 376 of the 379 bridge mints remaining after swaps, and only 38 of those 379 had a verified cap. At the first observation with both valuations, FDV differed by more than 10% of circulating cap for **0/27 launchpad-labelled mints** and **8/24 others or unlabelled**. Using PumpSwap venue alone as additional birth evidence changes the split to 1/33 and 7/18. Replay results

**MEASURED.** GeckoTerminal surfaced 4,520 mints on non-curve pools before age 15 minutes. GMGN `new_creation` surfaced 42,848 distinct mints and supplied no hourly volume. Across all captured observations before the bridge, V2 and V3 reached 21.18 and 36.50 admissions/hour, respectively, but each had just 22 pairs. Even with every admission threshold removed, the discovery archive contained timely pairs for only 66 young DEX mints. **INFERENCE.** Keep current discovery for the first admission-yield check and add scheduled price capture. If the target also requires risk clearance, test broader graduated-pool discovery. Only 52 V2 mints had admission liquidity of at least $50,000, and risk uses its own inputs.

### Liquidity and request budget

**MEASURED.** The 30-mint sample reproduced **0.406× GeckoTerminal/GMGN**, with a 3.02s median capture gap and a 1.00013× median quote-USD price ratio. For 20 SOL-quoted Pump.fun captures, GMGN liquidity divided by twice the SOL/USD price exceeded its reported SOL reserve by a median **30.000 SOL**. Seven extreme rows had different GMGN main-pool IDs, matching nested pool IDs, zero reported base reserves, and about 0.001 SOL. The remaining 23 had a 0.370× median. **INFERENCE.** A one-sided versus two-sided convention can produce roughly 0.5× in a balanced pool. The measured Pump.fun offset points more specifically to GMGN valuing both sides using virtual quote reserves. Quote pricing explains little of the median gap. Different provider state and timing can still affect individual rows, and the Gecko discovery payload lacked side balances. Matched captures · [GeckoTerminal pool fields](https://docs.coingecko.com/reference/pool-address) · [GMGN pool fields](https://github.com/GMGNAI/gmgn-skills/blob/main/skills/gmgn-token/SKILL.md) · [Pump.fun reserve mechanics](https://github.com/pump-fun/pump-public-docs/blob/main/docs/PUMP_PROGRAM_README.md)

**INFERENCE.** Requests/hour below are based on the archived arrival schedule and the existing shared two-chain workers. GeckoTerminal includes ~205 discovery calls/hour plus simulated admission follow-up. The full collector can use up to 60 follow-up calls/hour, shared with first-decision marks.

| Variant | GeckoTerminal total, full watch | GeckoTerminal total, entry + 10m only | GMGN |
|---|---:|---:|---:|
| V0 | 208 | 205 | 284–592 |
| V1 | 262 | 217 | 284–592 |
| V2 | 265 | 229 | 284–592 |
| V3 | 265 | 240 | 284–592 |
| V4 | 264 | 219 | 284–592 |

**MEASURED.** GMGN’s range includes archived discovery, enrichment, and acquisition attempts. Acquisition runs before admission, and the fallback uses captured fields. GeckoTerminal publishes 30 calls/minute, while the repository budgets around an observed 5/minute. GMGN Free uses 5 weighted units/second with an API key. Trenches costs two units and token info or security costs one. [GeckoTerminal public limit](https://support.coingecko.com/articles/6867086195-does-geckoterminal-have-an-api) · [GMGN market weights](https://github.com/GMGNAI/gmgn-skills/blob/main/skills/gmgn-market/SKILL.md#rate-limit-handling) · [GMGN token weights](https://github.com/GMGNAI/gmgn-skills/blob/main/skills/gmgn-token/SKILL.md#rate-limit-handling)

**MEASURED.** The checkout remains at `ef07a48`. All generated files are under `.analysis`.