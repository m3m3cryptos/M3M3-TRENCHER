"""Compatibility wrapper for the canonical wallet-event contract.

New code should import ``m3m3.events.WalletEvent``. This module remains so
existing scanner scripts do not break during the V1.3 migration.
"""
from __future__ import annotations

from m3m3.events.models import EVENT_TYPES, WalletEvent

from .storage import connection_with_schema, save_wallet_event


def persist_event(event: WalletEvent) -> int | None:
    """Persist one validated event using the canonical repository."""
    conn = connection_with_schema()
    try:
        event_id = save_wallet_event(conn, event.to_dict())
        conn.commit()
        return event_id
    finally:
        conn.close()


__all__ = ["EVENT_TYPES", "WalletEvent", "persist_event"]
