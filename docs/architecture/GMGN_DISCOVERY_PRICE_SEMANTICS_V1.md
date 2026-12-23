# GMGN Discovery Price Semantics V1

Status: IMPLEMENTED / TEST VALIDATION PENDING / LIVE VALIDATION PENDING

## Question

Can the price already present in a GMGN Trenches discovery observation provide
useful pretrade market evidence, reducing the need for an immediate second
`GMGN:token/info` request?

This must be measured before changing fusion or outcome semantics.

## Existing architecture finding

GMGN discovery normalization already maps a discovery token's market price to
the canonical `price_usd` feature.

Fusion V1 also selects the latest valid positive `price_usd` without limiting
that feature to token/info. Therefore an in-window Trenches price is already an
eligible feature source.

The current limitation is materialization timing: the Fusion V1 campaign and
continuous materializer use `GMGN:token/info` observations as snapshot anchors.
A Trenches observation does not independently create a fused snapshot.

## Diagnostic

The new read-only command is:

~~~text
python -m m3m3.evaluation.discovery_price_semantics_v1
~~~

For every ACCEPT/DEGRADED Trenches observation containing a positive USD price,
it finds the first positive token/info price for the same chain and token at or
after discovery and inside the configured match window.

It reports:

~~~text
discovery price observation count
unique discovery-price tokens
match rate
capture-time delta p50 / p95 / max
absolute price difference p50 / p95 / max
within 1%
within 5%
within 10%
worst bounded samples
per-chain summaries
~~~

## Interpretation boundary

This is retrospective source validation.

A close numerical match does not prove:

- identical provider semantics;
- executable price;
- liquidity at that price;
- that discovery evidence should immediately become canonical fusion output.

The diagnostic exists to decide whether a controlled future experiment is
justified.

## Possible next experiment

Only if the live comparison is sufficiently stable:

1. keep raw Trenches evidence unchanged;
2. materialize a discovery-anchored fused snapshot under a new explicit fusion
   policy/version;
3. preserve source provenance;
4. compare anchor coverage against the current token/info-anchored policy;
5. do not remove token/info monitoring until replay and outcome audits pass.

No such runtime/fusion change is part of V1.


## First live checkpoint — 2026-09-22 09:07 UTC

The first read-only live comparison used a 300-second forward match window.

### Robinhood

~~~text
Trenches price observations: 31,467
matched to later token/info:  4,719
observation match rate:       14.99%

absolute difference among matched observations:
  p50:                       0 bps
  p95:                     199 bps
  within 1%:              4,453 / 4,719 = 94.36%
  within 5%:              4,541 / 4,719 = 96.23%
  within 10%:             4,576 / 4,719 = 96.97%

capture delta:
  p50:                     126s
  p95:                     256s
~~~

This is a strong retrospective compatibility signal for Robinhood, but it does
not yet authorize Trenches as a canonical live anchor. The observation-level
match rate is affected by repeated discovery captures and must not be described
as unique-token coverage.

### Solana

~~~text
Trenches price observations: 61,223
matched to later token/info:  7,954
observation match rate:       12.99%

absolute difference among matched observations:
  p50:                       152 bps
  p95:                   105,747 bps
  within 1%:              3,773 / 7,954 = 47.44%
  within 5%:              4,695 / 7,954 = 59.03%
  within 10%:             5,153 / 7,954 = 64.79%
~~~

Solana is not eligible for a discovery-anchor experiment from this checkpoint.

The worst samples show discrepancies of several orders of magnitude, for
example a Trenches value around 1e-4 followed shortly by token/info values
around 1e-10 for the same address. This is too large to treat as ordinary
source drift without inspecting raw source semantics.

### Next diagnostic hardening

The diagnostic is extended to report:

- unique-token matching separately from repeated observation matching;
- discovery and token/info feature source paths;
- raw schema versions;
- bounded raw price context for worst discrepancies;
- comparison cohorts grouped by chain, raw schema, and source paths.

Until that provenance pass is complete:

- Robinhood: promising candidate only;
- Solana: blocked;
- no fusion/materialization behavior changes.


## Solana decimal-scale hypothesis

The provenance-hardened live report showed that the Solana discrepancies do not
come from mixed raw schemas or mixed source paths. All 7,954 matched Solana
pairs in the current cohort use:

~~~text
Trenches:
  raw schema: gmgn-discovery-flat/v1
  price path: $.price

token/info:
  raw schema: gmgn-token-info-direct/v1
  price path: $.price.price
~~~

The worst outliers repeatedly show:

~~~text
decimals:      6
total_supply:  1,000,000,000

Trenches price: approximately 1e-4
token/info:     approximately 1e-10
~~~

The discovery-side market cap is internally consistent with the Trenches price
and total supply in the inspected samples, while the token/info value differs by
roughly the token decimal scale.

A new read-only hypothesis field therefore compares the existing token/info
price with:

~~~text
token_info_price * 10^decimals
~~~

It also checks Trenches price against:

~~~text
discovery_market_cap / total_supply
~~~

This is a diagnostic hypothesis only. No GMGN normalizer, Fusion policy, stored
evidence, or live runtime behavior is changed.

A production normalization correction is not authorized unless the full live
cohort shows a substantial and systematic reduction in discrepancy after the
decimal-scale hypothesis.


## Global decimal scaling rejected — 2026-09-22

The full live cohort rejects a global `token_info_price * 10^decimals`
normalization rule.

For both Robinhood and Solana, the decimal-scaled comparison produced:

~~~text
p50 absolute difference: 10,000 bps
p95 absolute difference: 10,000 bps
within 10%: 0
~~~

while the existing raw interpretation remained materially better for the large
majority of observations.

Therefore:

- do not multiply all GMGN token/info prices by token decimals;
- do not modify the canonical normalizer from this hypothesis;
- preserve the current documented interpretation of `price.price` as the
  provider's current USD price.

At the same time, the discovery-side price is strongly internally consistent:
for the matched Solana cohort, `price` versus `market_cap / total_supply`
had p50=0 bps and p95=0 bps, with max 829 bps.

The several-orders-of-magnitude Solana outliers remain real source-consistency
anomalies. In the worst inspected cases, applying 10^decimals greatly reduces
the discrepancy, but it does not justify a global transform.

The diagnostic is extended again to classify conditional anomaly candidates:

- raw price better/equal;
- decimal-scaled price better;
- decimal-scaled rescue into 1%, 5%, or 10%;
- grouping by token decimals;
- grouping scaled-better cases by launchpad context.

This is intended to locate a provider-side conditional semantic/state issue,
not to silently repair evidence.


## Independent Gecko validation — 2026-09-22

A chain-split comparison of GMGN Trenches price against independent Gecko pool
price was completed using a maximum pair skew of 180 seconds.

### Robinhood

~~~text
paired tokens:                   147
coverage of overlap:           94.23%
median abs symmetric delta:     1.02%
p95 abs symmetric delta:       56.66%
median pair skew:              18.16s
over 10%:                      32
over 25%:                      20
over 50%:                       9
~~~

The center of the distribution is encouraging, but the tail is too wide to
authorize unconditional discovery-anchored fusion.

### Solana

~~~text
paired tokens:                12,549
coverage of overlap:           77.20%
median abs symmetric delta:     0.58%
p95 abs symmetric delta:      120.91%
over 10%:                    3,944
over 25%:                    2,806
over 50%:                    1,743
~~~

Solana remains unsuitable for an unconditional Trenches price anchor.

## Decision

Discovery price remains research evidence, not a canonical live anchor.

No Fusion policy change is authorized from V1.

A future experiment may reconsider Trenches only behind an explicit quality gate
or corroboration rule. Such a gate must be evaluated separately and must not be
combined with scheduler V4 activation.
