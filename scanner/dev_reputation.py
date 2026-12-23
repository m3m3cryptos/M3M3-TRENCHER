"""Compatibility facade for the canonical Dev Reputation / Wallet Graph layer.

New code should import from ``m3m3.dev_reputation`` and ``m3m3.wallet_graph``.
This module preserves the historical ``capture_dev_observation`` entrypoint
for callers that have not migrated yet.
"""
from __future__ import annotations

from typing import Any

from m3m3.dev_reputation import (
    DEV_OUTCOMES,
    capture_observation,
    ensure_schema,
)
from m3m3.storage.sqlite import connect
from m3m3.core.config import DB_PATH

OUTCOMES = tuple(sorted(DEV_OUTCOMES))


def init_reputation_schema() -> None:
    """Compatibility entrypoint for creating the canonical schema."""
    connection = connect(DB_PATH)
    try:
        ensure_schema(connection)
        connection.commit()
    finally:
        connection.close()


def capture_dev_observation(
    *,
    token: dict[str, Any],
    token_id: int,
    creator: dict[str, Any] | None,
    holders_payload: Any,
    timestamp: str,
) -> dict[str, int]:
    """Persist an observation through the canonical repository boundary."""
    connection = connect(DB_PATH)
    try:
        counts = capture_observation(
            connection,
            token=token,
            token_id=token_id,
            creator=creator,
            holders_payload=holders_payload,
            timestamp=timestamp,
        )
        connection.commit()
        return counts
    finally:
        connection.close()


__all__ = ["OUTCOMES", "capture_dev_observation", "init_reputation_schema"]
