#!/usr/bin/env python3
"""Compatibility facade for the canonical M3M3 Trencher batch ranker."""
from __future__ import annotations

from m3m3.ml.inference.runner import main, rank_directory, short
from m3m3.signals import decision_for


def _decision_for(obj):
    """Historical compatibility alias."""
    return decision_for(obj)


if __name__ == "__main__":
    raise SystemExit(main())
