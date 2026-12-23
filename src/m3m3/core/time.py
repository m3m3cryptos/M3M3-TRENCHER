"""Temporal utilities for observation and event pipelines.

M3M3 stores canonical timestamps as UTC-naive ISO-8601 strings for SQLite
compatibility. Input timestamps may be epoch seconds or timezone-aware ISO.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def parse_timestamp(value: Any) -> datetime:
    """Parse epoch seconds or ISO-8601 into a UTC-naive datetime."""
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc).replace(tzinfo=None)
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def canonical_timestamp(value: Any) -> str:
    """Return the canonical UTC-naive ISO representation."""
    return parse_timestamp(value).isoformat()


def utc_now() -> datetime:
    """Return current UTC as a timezone-aware datetime."""
    return datetime.now(timezone.utc)
