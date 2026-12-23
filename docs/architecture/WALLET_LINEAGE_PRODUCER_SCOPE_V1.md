# Wallet/lineage producer scope V1 (Solana)

Status: scope decisions approved by the owner on 2026-12-15, after an independent advisor review. This document closes roadmap deliverable 1.8 (producer scope). It changes no code. The producer itself (deliverable 1.9) is opt-in and not implemented yet.

Shadow only. Nothing here enables execution, signing, keys or live funds. Engine thresholds (ENTER confidence 0.70, 50K risk floor) are unchanged.

## Current state (verified at `2e7b6d7`)

- The only input seam to the decision engine is the campaign's `source-history.sqlite3`, written only by `LiveFeatureEvidenceAcquirerV1` (`campaign/live_feature_evidence_acquisition_v1.py`) and read by `materialize_signal_sources_v1`.
- `wallet`: payload only from GMGN `token/info` `wallet_tags_stat.smart_wallets`.
- `holder`: public RPC (`getTokenLargestAccounts`) plus GMGN `holder_count`, with fusion fallback.
- `lineage`: payload only from GMGN `dev.fund_from` with `fund_from_ts`, one relation.
- `migration` (capital migration between tokens, CME): MISSING by construction. Nothing writes per-wallet events or `capital_migrations` during a campaign.
- GMGN `token/info` already returns `wallet_tags_stat` and `stat` fields (fresh, bundler, sniper, rat trader, top-10 rate, creator hold rate and others). They are stored as evidence without payload and never reach the engine.
- GMGN creator history fields (`creator_open_count`, `creator_created_count`, `creator_ath_*`) describe the provider's present view, not the view at T. They are marked `POST_T_UNSAFE`.
- The campaign GMGN provider requests only `token_info` and `token_security` (`READ_ONLY_CAPABILITIES`). `wallet_intelligence/holders.py` (`holder_metrics`) and `dev_reputation` are not wired to campaigns.

## Decisions

1. **Write destination.**
   - Producer output enters only through the campaign acquirer: component payloads in the campaign's `source-history.sqlite3`, raw responses in the campaign evidence stores with provenance V1.
   - Never `data/trenches.db` or any other shared database. Nothing writes to the engine directly.
2. **Launchpad migration is separate from `migration`.**
   - The GMGN launchpad graduation fields (`launchpad_status`, `migrated_pool`, `migrated_timestamp`, `migration_market_cap`) describe a bonding curve moving to a DEX pool. They are recorded as separate evidence (`launchpad_migration`).
   - The `migration` component means capital migration between tokens (CME) and stays declared MISSING until a per-wallet event source exists.
3. **Availability rule at T.** T is the decision cutoff. A value may feed a payload only if all of the following hold:
   - It was received, validated and persisted (`available_at`) at or before T, within an explicit clock tolerance. A field whose own timestamp is at or before T does not qualify if the response arrived after T. Nothing is back-dated.
   - Its raw response is kept with its hash, endpoint, schema, mint/pool identity, parser version, TTL and MISSING reasons. `observed_at` or `source_event_at`, `fetched_at` and `available_at` are kept distinct.
   - Replay reads exactly the frozen payload and never queries GMGN again.
   - Provider responses fetched later for a historical T are never features (no backfill).
4. **Provider labels are opaque features.**
   - GMGN wallet labels (smart, rat trader, bundler, sniper, fresh) observed and frozen live before T may be used as black-box features, marked experimental, with documented semantics and version where known.
   - They are not claims about intent or about the true history at T. A label is not a probability of success.
   - If the provider returns future timestamps or cannot guarantee availability, the field stays out of the payload.
5. **Creator history stays out of the payload.** `creator_created_count`, `creator_ath_*` and similar aggregates remain evidence without payload, even when captured live before T, until their definition, window and inclusion of the current token are known.
6. **Unchanged from the earlier scope work.**
   - Solana only.
   - GMGN at 10 to 12 requests per minute, with an atomic per-token package.
   - `synchronized_count` and same-source relations stay evidence only: same-source can be a shared exchange or service, and synchronization does not prove common control. No identity or culpability is inferred.
   - GMGN remains optional enrichment. A failure leaves the component MISSING and the deterministic verdict stands.
   - MISSING is never zero.

## Producer phases (deliverable 1.9)

All phases are opt-in, frozen in the campaign contract, and must reproduce the previous decisions exactly with the flag off.

- **F1, no new requests.**
  - Promote `token/info` fields that satisfy the availability rule: `wallet_tags_stat` to `wallet`, and `stat` (top-10 rate, fresh, bundler, sniper, rat trader, creator hold rate) to `holder`.
  - Keep the source of every field.
  - Check units and denominators: total versus circulating supply; pool, escrow, curve, burn and program accounts; creator identity versus linked wallets; observed versus inferred percentages.
  - Avoid double counting correlated signals across components.
  - Measure, per field, valid coverage and freshness, latency, error rate, value distributions, contribution to score and confidence, and paired old/new decision divergences on the same causal inputs. Break these down by life phase and regime, including sampled discards.
- **F2, one extra request per selected token, pilot only.**
  - GMGN `token holders` (top 100) through `holder_metrics`.
  - Run first on a deterministic, stratified subsample with a known inclusion probability, its own quota and an atomic per-token package.
  - Back off on `RATE_LIMIT_BANNED`, with zero requests during a ban, and never take budget from price capture.
  - Compare F1 with F1+F2 on the same tokens and the same data available before T. Do not generalize if the marginal value is not shown. The top 100 is a censored view of the holder population.
- **F3, separate design.**
  - Developer reputation from our own observations only: an append-only ledger with `event_at` and `available_at`, source, hash and version.
  - An immutable memory snapshot taken at the start of each series, with a cutoff before the series starts.
  - Queries use only data available before T. The current token is excluded, and so are immature outcomes and late observations.
  - A creator with no history is MISSING and is not penalized.
  - Offline replay uses the exact snapshot.
  - Adversarial tests and a creator-disjoint evaluation are required.
  - Data from FAILED campaigns never feeds operational memory.

## Policy versioning

- Filling these components changes engine decisions even though no threshold changes, so the producer is a **new policy version**. Its ID and hash cover flags, field mapping, sources, normalization, TTL, MISSING handling, budget and rules.
- Deliverable 1.10 is credited only to the policy that ran its 24h campaign.
- The new policy needs its own 1h/2h and 24h validation before tranche readiness.
- A tranche series uses one material policy version, or declares separate series before and after the change.
- Older campaigns are not invalidated retroactively and are not mixed with the new policy as homogeneous confirmation.

Smoke and 2h runs check technical behavior only. They do not establish edge.
