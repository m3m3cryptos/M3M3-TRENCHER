# V6.7.2 fast decision gate

The fast decision gate is a deterministic analytical boundary. It consumes one
validated `SignalFusionResultV1`, one `DecisionPolicyV1`, and an explicit UTC
evaluation time. It does not query stores, recalculate adapters, call a network,
or create an order, position, signer request, transaction, swap, or execution
intent. `ENTER` means only that the signal may proceed to a later risk stage.

## Decision contract

`DecisionV1` contains the chain/network/token/evaluation identity, evaluation
time, `ENTER`/`WATCH`/`REJECT`, policy probability, effective confidence,
coverage, aggregate score, typed reasons and risks, missing required and optional
components, source fusion digest, policy version/digest, and decision digest.
Decision latency is observability only and is excluded from the semantic digest.

The probability is a calibratable policy score, not a real-world probability of
success. No historical outcome labels or PnL are used in V6.7.2.

## Default policy

| Field | Default | Rationale |
|---|---:|---|
| `enter_score_threshold` | 0.72 | Conservative, explicit initial eligibility threshold |
| `reject_score_threshold` | 0.30 | Clearly negative fused evidence is rejected |
| `minimum_enter_confidence` | 0.70 | A high score cannot substitute for evidence confidence |
| `minimum_enter_coverage` | 0.75 | A high score with thin evidence cannot enter |
| `minimum_watch_confidence` | 0.25 | Lower confidence is explicitly marked ambiguous |
| `required_components` | activity, liquidity, market, security | Available V1 evidence needed for `ENTER`; migration and lineage are not universal |
| partial penalties | wallet 0.03, security 0.02, holder 0.03, developer 0.03 | Known partial integrations reduce confidence without being treated as missing |
| missing/invalid/stale required | `WATCH` | Incomplete evidence is not neutral and cannot enter |
| unknown hard negative | `WATCH` | Blocks entry without inventing critical meaning; policy may choose `REJECT` |
| hard-positive handling | bonus 0.02 | Bounded probability contribution; never bypasses safety requirements |
| critical-negative factor | 0.25 | Keeps probability consistent with a forced rejection |
| unknown-negative factor | 0.50 | Conservative degradation for a real but unmapped flag |

Critical V1 mappings are authority/security hazard, known developer rug history,
synchronized-wallet evidence, and liquidity below the hard floor. Only flags
present in the fusion result can trigger them. Other flags remain visible as the
typed `UNMAPPED_HARD_NEGATIVE` risk.

## Formulas

Let `P` be the sum of configured partial-source penalties:

```text
effective_confidence = clamp(
    aggregate_confidence
    * coverage_ratio
    * (1 - stale_ratio)
    * max(0, 1 - P)
)

probability = clamp(aggregate_score * effective_confidence)
```

A critical negative multiplies probability by `0.25`; otherwise an unmapped
negative multiplies it by `0.50`. A hard positive, when no critical negative is
present, adds at most `0.02 * effective_confidence`. These modifiers cannot
change required-component, coverage, confidence, or hard-negative eligibility.

## Exact decision priority

1. Invalid identity, digest, or evaluation-time relationship: fail closed to
   `REJECT` with typed integrity risk.
2. Critical hard negative: `REJECT`.
3. A policy-configured rejecting unmapped negative: `REJECT`.
4. Missing, invalid, or stale required component: default `WATCH` (configurable
   to `REJECT`, never `ENTER`).
5. Aggregate score at or below the reject threshold: `REJECT`.
6. Score at or above the enter threshold, sufficient coverage and confidence,
   and no hard negative: `ENTER`.
7. Everything else: `WATCH`.

Threshold equality is inclusive. `NOT_APPLICABLE` is not missing, so Robinhood
lineage does not block entry. Migration/CME is optional and remains visibly
missing without blocking entry. Missing values are never imputed as neutral.

## Replay and limitations

`replay_decision_v1` rebuilds the typed fusion result and policy from serialized
payloads and runs the same pure gate. Canonical sorting makes reason, risk,
component, and policy mapping order irrelevant; latency and implicit wall clock
do not enter the digest.

V6.7.2 is not calibrated against outcomes, does not model transaction costs or
execution risk, and does not enforce exposure, position, loss, gas, slippage, or
duplicate-position limits. Those belong to the later reflex/risk gate. The
partial-source penalties are explicit conservative defaults and require later
calibration rather than silent tuning.
