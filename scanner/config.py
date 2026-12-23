"""Compatibility facade for the canonical runtime configuration.

New code should import from ``m3m3.core.config``. This module remains so
historical scanner scripts and user entrypoints do not break during migration.
"""
from __future__ import annotations

from m3m3.core.config import *  # noqa: F401,F403
from m3m3.core.config import PROJECT_DIR

__all__ = [name for name in globals() if not name.startswith("_")]
