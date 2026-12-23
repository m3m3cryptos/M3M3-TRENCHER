"""Canonical training entrypoint."""
from __future__ import annotations

from .engine import main


def train(*args: str) -> int:
    """Run the canonical research trainer."""
    return main(list(args))
