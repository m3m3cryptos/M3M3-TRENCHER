"""Canonical dataset construction boundary.

The package initializer stays lightweight so ``python -m`` execution does not
pre-import executable submodules and trigger runpy warnings.
"""
from __future__ import annotations

from importlib import import_module

_EXPORTS = {
    "DERIVED_FEATURES", "FEATURES", "MIN_MARKET_CAP", "MIN_SNAPSHOTS", "WINDOWS",
    "build_dataset", "build_token_dataset", "calculate_derived_features",
    "create_dataset_row", "dataset_statistics", "find_first_snapshot_at_or_after",
    "prepare_snapshots", "save_dataset_csv", "save_dataset_json",
    "strip_future_columns", "validate_dataset_rows",
}


def __getattr__(name: str):
    if name in _EXPORTS:
        return getattr(import_module(".builder", __name__), name)
    raise AttributeError(name)


__all__ = sorted(_EXPORTS)
