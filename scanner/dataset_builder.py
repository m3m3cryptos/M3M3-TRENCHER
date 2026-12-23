"""Compatibility facade for the canonical dataset builder.

The implementation now lives under ``m3m3.ml.dataset``. This module keeps
historical imports and the ``python scanner/dataset_builder.py`` entrypoint
working while the migration is completed.
"""
from __future__ import annotations

from m3m3.ml.dataset.builder import *  # noqa: F401,F403
from m3m3.ml.dataset.builder import main

__all__ = [name for name in globals() if not name.startswith("_")]


if __name__ == "__main__":
    main()
