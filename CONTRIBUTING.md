# Contributing to M3M3 Trencher

Keep changes reproducible and ready for independent review.

## License

Submit original code under [AGPL-3.0-only](LICENSE). Only contribute material you have the right to share. Identify third-party code and preserve its license and attribution notices.

## Architecture rule

`src/m3m3/` is canonical and is the source of truth.

`scanner/` is a compatibility namespace with residual legacy behavior. Most modules delegate to canonical code, but some still contain real implementation. Do not add new business logic there. When replacing a legacy implementation, first establish behavioral coverage, move the implementation into `src/m3m3/`, migrate callers, and remove the obsolete implementation only after repository and external automation references are checked. See `LEGACY_COMPATIBILITY.md`.

## Data integrity

- Do not commit runtime data, databases, raw provider payloads, model binaries, credentials or private keys.
- Preserve raw provider evidence when it is required for reproducibility.
- Keep source timestamps and provenance intact.
- Never introduce look-ahead leakage into features, labels, training or evaluation.
- Do not infer wallet-level events from aggregate statistics unless the inference is explicitly modeled and labeled as such.

## New code

Prefer small, explicit modules with narrow responsibilities.

- Domain contracts belong under `src/m3m3/`.
- Provider-specific acquisition belongs under `src/m3m3/ingestion/`.
- Persistence belongs under `src/m3m3/storage/`.
- Deterministic scoring/risk logic belongs in its canonical domain package.
- Manual utilities belong under `scripts/`.
- Architecture and research notes belong under `docs/`.
- Tests belong under `tests/` and should test canonical behavior rather than compatibility internals.

## Dependencies

Add a dependency to `pyproject.toml` only when it is required by canonical runtime code. Avoid hidden dependencies that happen to exist on a development machine or CI image.

## Testing

Before considering a change complete:

```bash
python -m unittest discover -s tests/unit -p 'test_*.py'
python -m unittest discover -s tests/integration -p 'test_*.py'
```

Changes affecting ingestion, normalization, storage, labels, training or ranking should include regression coverage where behavior matters.

## Commits

Use concise imperative commit messages with a clear area prefix when useful:

- `feat:` new capability
- `fix:` behavior correction
- `refactor:` architecture/internal restructuring
- `test:` test-only changes
- `docs:` documentation
- `build:` dependencies/tooling
- `chore:` maintenance

Keep commits logically scoped. Do not mix unrelated cleanup with behavioral changes unless the cleanup is required for the same migration.

## Pull requests

A change should explain:

1. what changed,
2. why it changed,
3. which architectural boundary is affected,
4. how it was tested,
5. whether historical behavior or data semantics changed.

For ML changes, explicitly state the feature/label time boundary and validation methodology.

For schema changes, document migration and backward-compatibility implications.

## Security

Never place secrets in source, issues, logs, fixtures or documentation. See `SECURITY.md` for reporting guidance.
