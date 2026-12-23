# Sealed shadow tranche series V1

Status: design and artifact types. The campaign CLI and runtime have no series integration. A series is a sequence of prospectively declared shadow tranches of at most 24 hours. Every tranche has its own campaign ID, contract, close budget, lifecycle, and independent offline replay. Series assembly cannot advance the calibration ladder or issue readiness.

## Manifest and seals

The immutable series manifest commits to the series ID, campaign policy, per-chain admission profile digests, code head, store and evidence schemas, source configuration, and predeclared evaluation criteria. Commit to non-secret source identities, clocks, request budgets, strata, expected hours and regimes, and planned tranche boundaries. A material change, including a change to the gap criteria, starts a new series. Record the change and its effective observation time in both series inventories.

The append-only index assigns each slot an ordinal, a new campaign ID, and an authoritative half-open observation interval. A tranche seal commits to that declaration, the series digest, and the previous tranche seal digest. It also commits to the exact stop cut and source frontiers, close seal, final report, cleanup evidence, and offline replay report through an evidence manifest. The offline result must carry global and per-chain MATCH, unchanged sources, and the recorded code head. Publish a valid seal only after the original lifecycle is CLOSED, finalization is COMPLETE, and the evidence passes the current campaign checks.

A failed or rejected tranche remains in the index with its campaign ID, interval, available evidence, status FAILED and reason. A successor links to that entry. A failed slot contributes its planned interval and coverage deficit to reporting. Allocate new ordinals to future runs. Protect the current index digest and expected slot count in an independently retained record so truncation or replacement is detectable. Tranche and annex digests use SHA-256 over versioned canonical JSON.

## Capture handoff

The capture plan must survive a close that takes 48 to 70 minutes. Assign a single producer and a single owner per source partition at each durable cut. Record its causal frontier as source identity, generation, durable offset or row identity, point-in-time clock, and digest. Timestamp equality does not imply equal cuts. A handoff journal commits the prior owner, successor owner, last acknowledged position, first allowed successor position, and open-horizon plan digest.

Two implementations are candidates for a controlled comparison.

| Handoff | Required evidence |
| --- | --- |
| Budget-isolated spool or tail collector | The collector writes a separate append-only store and reserves disk capacity, CPU, I/O and provider quota. It persists discovery events and due window observations with original source and available-at timestamps. The successor checks the contiguous offset range and idempotently imports under its own campaign ID. Exhaustion, throttling or provider loss is recorded at occurrence. |
| Atomic causal handoff | A durable transaction or compare-and-swap transfers ownership at a specific source frontier. A fenced generation excludes stale writers. The successor resumes from the exclusive next position, with idempotent acknowledgement and restart recovery for partial transfer. Any transport overlap is deduplicated against the frontier. |

Measure the actual discovery and capture gap per provider, partition and chain. Record the last confirmed observable instant and the first confirmed observable instant using cursor acknowledgements or coverage heartbeats. Keep onset, recovery, uncertainty and cause. An interval with no events can represent confirmed idle coverage only when the producer demonstrates liveness and position. Track discovery gaps, outcome collection gaps and time uncertainty independently. Close wall time is an operational metric. A later provider query cannot fill an unobserved historical window.

Gap limits are configurable and recorded with the manifest, along with their approval artifact when one exists. The advisor proposed a target of 60 seconds per transition, a maximum of 10 minutes per transition, and a cumulative maximum of 60 minutes in 168 hours. These values require owner approval. The target guides tuning. Missing approval, missing coverage proof or a breached maximum yields a non-continuous series with measured gaps preserved. Sum unioned gap intervals for elapsed coverage and report separate per-source totals. Validate CPU, I/O, RSS, spool pressure and provider quota under concurrent capture and close before claiming continuity.

## Horizons across cuts

Use a stable horizon ID derived from canonical chain, network, case-sensitive mint, decision or anchor ID, and horizon definition. Freeze a plan before transfer containing the ID, origin campaign and causal cut, original window bounds, source and pool constraints, due time, policy, budget and next owner. The origin may still be closing when the successor starts capture. Commit the plan digest first and link it to the origin seal once available. The capture owner must collect within the original window and preserve source timestamp, availability timestamp and any pool migration evidence. Condition evidence on the frozen policy and identity.

A fenced owner writes one idempotent terminal resolution keyed by horizon ID. Retries with the same digest return the recorded result. Conflicting terminal records fail the series verification. A still-open horizon is pending. A due horizon without qualifying data resolves UNKNOWN with a reason such as provider loss, missed window, or conflicting migration evidence. Keep it in every original eligibility denominator. Store cross-cut capture and resolution in sealed annexes keyed by the origin seal and plan digest and linked by the successor or series manifest. A seal for a tranche's close and the later seal for a resolution each retain their own evidence. The origin's sealed data stay immutable.

## Accounting and validation

Use chain, network and case-sensitive mint for series-wide token identity. Deduplicate tokens across tranches when computing unique-token denominators. Preserve the decisions and observed source events for each tranche, and count each stable horizon ID once in the appropriate cohort. Retain the origin tranche, capture tranche and terminal status. Report planned and observed interval, eligible decisions, unique tokens, terminal and unknown horizons, provider requests and missingness by tranche, stratum, UTC hour and market regime. Compare pre-cut and post-cut rates, conditional coverage and concentration of missingness. Run sensitivity estimates excluding cut-adjacent windows and bounding outcomes for missed observations. Short gaps concentrated in high activity can still bias the corpus.

| Scenario | Required test |
| --- | --- |
| High activity at cut | Establish exact causal handoff, capture gap, resource isolation, and deduplication at peak load. |
| Provider outage or throttling | Record coverage gap and cause and preserve the original horizon denominator through UNKNOWN. |
| Restart on either side of ownership commit | Recover the durable plan, fence the prior owner and resolve each ID once. |
| Pool migration | Resolve using the pinned migration and source evidence in the original window, or record UNKNOWN. |
| Transport overlap and equal timestamps | Preserve distinct causal positions, deduplicate repeats, and enforce disjoint authoritative windows. |
| Expiry or spool exhaustion | Persist a terminal cause for overdue work and retain gap evidence through series finalization. |
| Failed tranche, changed manifest, altered annex | Retain failed slots, start a new series for material changes, and reject contradictory hashes or missing annexes. |

The initial artifact types validate the hash chain, tranche duration, unique campaign IDs, and explicit failure entries. Handoff, annex writing, offline evidence validation, and statistical reporting require follow-on implementation and a reviewed shadow trial.
