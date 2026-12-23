#!/usr/bin/env python3
"""Compatibility facade for the canonical V1.9 outcome validator CLI.

The implementation now lives under ``m3m3.evaluation.validator``. This
historical entrypoint remains so existing commands and automation keep working.
"""
from __future__ import annotations

from m3m3.evaluation.validator import *  # noqa: F401,F403
from m3m3.evaluation.validator import main

__all__ = [name for name in globals() if not name.startswith("_")]


if __name__ == "__main__":
    raise SystemExit(main())
