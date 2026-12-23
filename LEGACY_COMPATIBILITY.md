# Legacy and Compatibility Surfaces

`src/m3m3/` is the canonical implementation. The versioned root entry points and `scanner/` remain to protect historical commands, imports, regression tests, and possible external automation while migration continues.

Compatibility does not mean disposable. Removal requires a repository-wide reference search, relevant parity tests, confirmation that external automation has migrated, and a full validation pass.


## Root entry points

| Path | Classification | Why retained |
|---|---|---|
| `orchestrator_v3_2.py` | Compatibility wrapper | Delegates to V3.3 and may still be used by historical operator commands. |
| `orchestrator_v3_3.py` | Legacy operational implementation | Still contains the historical eight-stage scheduler and is covered by regression tests. It is not the current shadow/calibration orchestrator. |
| `outcome_validator_v1_9.py` | Compatibility facade | Re-exports the canonical `m3m3.evaluation.validator` CLI/API. |
| `run_gmgn_batch.py` | Compatibility facade | Delegates to canonical GMGN batch ingestion. |
| `run_training_pipeline_v3.py` | Compatibility facade | Delegates to canonical ML training. |

## `scanner/` reality

Mostly thin facades/adapters:

- `capital_migration.py`
- `config.py`
- `dataset_builder.py`
- `dev_reputation.py`
- `gmgn_scanner.py`
- `ingest_gmgn_snapshots.py`
- `label_builder.py`
- `ml_predictor_v3.py`
- `run_ml_batch_v3.py`
- `storage.py`
- `wallet_events.py`

Compatibility modules with non-trivial translation or persistence behavior:

- `database.py`
- `storage.py`
- `gmgn_scanner.py`

Residual legacy implementations:

- `analyze_token.py` is a substantial standalone GMGN analysis implementation with active regression coverage.
- `wallet_graph.py` contains legacy relation construction/persistence behavior. No current in-repository caller was found during the V6.8.14 audit, but it was retained because it is real behavior and external callers have not been disproved.

## Rules for new work

- Add new domain behavior under `src/m3m3/`.
- Do not add new business logic to a compatibility module.
- Import canonical modules from new code.
- Keep legacy APIs only as narrow adapters.
- Mark deprecation before removal and document the replacement command/import.
- Never move or delete a compatibility file solely because its name looks old.

