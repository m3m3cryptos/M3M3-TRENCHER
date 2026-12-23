# Tests

Regression and integrity tests for M3M3 Trencher.

## Organization

- `test_*.py` contains automated regression, feature-contract, ML and temporal-integrity tests.
- `fixtures/` contains small deterministic inputs used by tests.

Versioned test names are retained when they document a specific historical regression or architectural invariant. New tests should use stable descriptive names rather than version numbers where practical.
