# GMGN vs Gecko Comparison V1

## Status

IMPLEMENTED. VALIDATED.

This component is a read-only research comparator. It reads the existing GMGN
shadow database and Gecko Shadow V1 database and emits a JSON report. It does
not mutate either source, promote candidates, alter risk, or affect execution.

## Goal

Answer four questions with evidence:

1. What does each collector see?
2. What do both collectors see during the same time window?
3. Which collector observed overlapping prospectively-new tokens first?
4. When both expose market data near the same time, how much do their values
   disagree?

Outcome attribution is intentionally a later layer.

## Default sources

GMGN:

```text
data/prospective/cohort_gmgn_v1/shadow.sqlite3
```

Gecko:

```text
data/prospective/gecko_shadow_v1.sqlite3
```

The databases are opened with SQLite `mode=ro` and `PRAGMA query_only=ON`.

## Fair-window rule

GMGN started collecting before Gecko. Comparing all historical first-seen
timestamps would therefore be biased.

V1 calculates:

```text
common_start = max(GMGN first observation, Gecko first observation)
common_end   = min(GMGN last observation, Gecko last observation)
```

Inventory and source-overlap statistics are reported inside that shared
observation window.

## Prospective lead cohort

A token is eligible for first-seen lead statistics only when:

- it appears in both collectors;
- GMGN's first-ever observation is inside the common window;
- Gecko's first-ever observation is inside the common window.

The metric is:

```text
gecko_minus_gmgn_seconds
```

Interpretation:

- positive: M3M3 observed it through GMGN first;
- negative: M3M3 observed it through Gecko first;
- within one second: tie.

This is a collector-observation metric. It depends on polling cadence and does
not claim to expose either provider's private/internal discovery timestamp.

## GMGN evidence used

Discovery inventory uses only:

```text
GMGN:market/trenches
```

This prevents later token/info enrichment from being mistaken for initial
discovery.

For market-value comparison, source priority is:

```text
GMGN:token/info
GMGN:market/trenches
```

The first source is preferred when a temporally valid pair exists.

## Gecko evidence used

Only persisted `FRESH` Gecko observations are eligible.

Views remain explicit:

- `new_pools`
- `trending_pools`
- `top_pools`

For market comparison, V1 selects the token's pool with the deepest observed
USD reserve inside the common comparison window. Missing values on that pool
remain missing. V1 does not switch to a weaker pool merely to fill a null field.

## Token identity

Comparison key:

```text
(chain, token address)
```

Solana addresses remain case-sensitive.

EVM addresses for Robinhood/Ethereum are normalized to lowercase before
matching.

Reports follow the M3M3 display convention and show abbreviated addresses.

## Inventory report

V1 emits:

- all-time unique token counts for each collector;
- all-time exact overlap;
- common-window GMGN tokens;
- common-window Gecko tokens;
- common-window overlap;
- GMGN-only tokens;
- Gecko-only tokens;
- Jaccard overlap;
- counts by chain;
- bounded source-only samples.

A source-only token means only that it was not observed by the other collector
inside the measured window. It is not automatically a provider miss.

## Gecko view report

For NEW / TRENDING / TOP separately:

- unique tokens;
- how many overlap GMGN;
- overlap ratio.

This lets us measure which Gecko lane contributes genuinely different
discovery coverage.

## Market disagreement

### Liquidity semantic guard

The first real comparison produced strong evidence that the two current
liquidity fields are not yet safe to treat as the same quantity.

GMGN currently exposes `liquidity_usd` from its normalized GMGN liquidity
field, while Gecko contributes pool `reserve_usd`. Until raw-provider evidence
proves equivalent unit and scope semantics, the comparator marks
`liquidity_usd` as:

~~~text
SEMANTICS_UNVERIFIED
usable_for_source_conclusions = false
~~~

The raw disagreement remains visible as a diagnostic. It must not be used to
rank providers, select a source, or build a fused liquidity feature.

The report also includes GMGN feature source-path counts to make the provenance
of each compared feature explicit.

## Market disagreement

Metrics:

- price USD;
- liquidity / reserve USD;
- market cap USD;
- volume 1h USD;
- volume 24h USD.

A GMGN/Gecko pair is eligible only when observations are within the configured
maximum time skew. Default:

```text
180 seconds
```

For each metric the report includes:

- paired token count;
- coverage of overlapping tokens;
- median absolute symmetric percentage difference;
- p95 absolute symmetric percentage difference;
- median observation skew;
- number above 10%, 25% and 50% disagreement;
- bounded largest-disagreement examples.

The symmetric percentage difference is:

```text
|A - B| / ((|A| + |B|) / 2) * 100
```

This avoids choosing one provider as the denominator/authority.

## Missing-data rule

The comparator preserves:

```text
MISSING != 0
```

If the dominant Gecko pool has no market cap, market cap remains unpaired for
that token. The comparator does not borrow market cap from another pool to make
coverage appear better.

## Command

Default databases:

```bash
python -m m3m3.evaluation.source_comparison_v1
```

Explicit databases:

```bash
python -m m3m3.evaluation.source_comparison_v1 \
  --gmgn-db data/prospective/cohort_gmgn_v1/shadow.sqlite3 \
  --gecko-db data/prospective/gecko_shadow_v1.sqlite3
```

Optional pairing tolerance:

```bash
python -m m3m3.evaluation.source_comparison_v1 \
  --max-pair-skew-seconds 120
```

## V1 non-goals

V1 does not:

- decide which provider is correct;
- fuse source values;
- rank GMGN vs Gecko;
- alter discovery/scoring;
- write source databases;
- infer missing values;
- compare outcomes yet.

## Next layer

After enough prospective overlap exists:

```text
GMGN / Gecko candidate
        ↓
candidate first-observed evidence
        ↓
targeted/fused market outcome
        ↓
300s / 600s / 1800s outcome
        ↓
source-conditioned hit / survival / coverage statistics
```

That becomes prospective candidate-outcome linkage rather than a retrospective
provider score.


## First real comparison notes — 2026-09-20

The first live report used a common window of roughly 25.8 minutes.

Observed discovery overlap:

- Gecko unique tokens in common window: 292.
- GMGN unique tokens in common window: 566.
- overlap: 55.
- Gecko-only: 237.
- GMGN-only: 511.
- Jaccard overlap: about 6.85%.

All 55 prospective-overlap tokens were observed through GMGN before Gecko, with
a median collector-observation delta of about 147 seconds. This result is
explicitly treated as cadence-biased because Gecko's then-current full-cycle
schedule revisited NEW much more slowly than GMGN Trenches.

The first report also showed:

- Gecko NEW: 230 tokens, 55 overlapping GMGN.
- Gecko TOP: 33 tokens, zero overlapping GMGN in that window.
- Gecko TRENDING: 37 tokens, zero overlapping GMGN in that window.

This evidence motivated the Gecko discovery-priority cadence: NEW every
continuous cycle, with TOP/TRENDING alternating as context lanes.

For temporally paired market values, price showed very close median agreement
despite a few large outliers. Liquidity showed severe systematic disagreement,
which triggered the semantic guard above. Volume agreement looked strong in the
median but remains subject to rolling-window and pool-scope caveats.


## Validation result — 2026-09-20

The corrected comparison suite passed after adding schema-compatible provenance
handling for historical/minimal SQLite fixtures.

Validated invariants:

- read-only source access;
- shared-window comparison;
- prospective first-seen cohort;
- EVM address canonicalization;
- stale Gecko exclusion;
- dominant-pool market pairing;
- missing != zero;
- semantic guard for liquidity;
- compatibility when source_path provenance is unavailable in older schemas.

GMGN vs Gecko Comparison V1 is now considered VALIDATED for research use.
