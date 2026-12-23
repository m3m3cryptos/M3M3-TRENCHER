# Developer Memory V1

Status: implemented in the prospective calibration campaign.

## Purpose

A clean start imports no historical rows, so `dev_entities`/`dev_tokens` in
`data/trenches.db` stay empty and the `developer` component reported
`token_count=0` for every candidate. Developer Memory V1 lets creator history
accumulate prospectively from T0 inside each campaign, without importing history
and without adding a writer to the canonical database.

## Contract

- Store: `m3m3.dev_reputation.memory_store_v1.DeveloperMemoryStoreV1`.
- Path: `data/shadow/feature_evidence/v6_8_13/<campaign_id>/developer-memory.sqlite3`
  (`CampaignPathsV1.developer_memory_db`). It refuses the name `trenches.db` and
  any database containing tables it does not own.
- Scope: per campaign. It starts empty; a new campaign-id starts a new memory.
- Writer: the campaign manager main thread only. Any other thread or process
  fails with `developer memory SQLite owner mismatch`.
- Journal: rollback (`DELETE`), so it leaves no WAL/SHM sidecars. Reads (worker
  threads, `mode=ro`) finish before a batch is persisted, so readers and the
  writer never overlap.
- Schema: `tokens`, `dev_entities`, `dev_tokens` column-compatible with the
  canonical tables, plus `developer_memory_v1_metadata`.

## What is recorded

After a candidate's evidence is persisted, the acquirer links the token to its
creator only when the Solana RPC metadata at T reports a verified creator
(`creator_identity_type = metadata_verified_creator`). It never records:

- the metadata update authority, which is often a launchpad-wide key;
- GMGN provider-reported creators or creator history (`POST_T_UNSAFE`);
- outcome labels. `record_outcome` has no producer, so `labeled_count`,
  `rug_rate`, `failure_rate` and `success_rate` stay empty/`None`.

## What is read

`_developer_history` reads this memory with `reputation(...,
evaluated_at=<RPC observation time>, exclude_token_address=<candidate>)`:

- point-in-time: links whose `first_seen` is after the cutoff are invisible;
- self-exclusion: the evaluated token never counts toward its own creator,
  including when the same token is re-evaluated in a later cycle;
- tokens acquired in the same batch do not see each other.

## Decision impact

`token_count` becomes the `developer.historical_token_count` fact. No decision
policy, score or hard gate consumes it; `historical_success_rate` and
`known_developer_rug_history` require labels that are not produced. Decision
verdicts are unchanged. The fact is evidence for later calibration only.

## Lifecycle and audit

The file lives under `feature_root`, which is one of `CampaignPathsV1.data_roots()`,
so final cleanup checkpoints it and runs `quick_check`/`integrity_check`. The
checkpoint `sqlite_integrity` block includes it, and the feature `report.json`
reports its row counts. `data/trenches.db` remains a read-only input for the
wallet, relation and migration components.

## Out of scope

Memory across campaigns, developer outcome labelling, GMGN creator identities,
canonical wallet events and CME.
