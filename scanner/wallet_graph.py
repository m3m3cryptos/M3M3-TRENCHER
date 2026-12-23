"""Wallet Graph V1 facade.

Relations are evidence-backed. The module never turns a generic holder into a
relationship and never infers identity from a single weak signal.
"""
from __future__ import annotations

from typing import Any

from .storage import connection_with_schema, save_wallet_relation

RELATION_TYPES = {
    "dev", "creator", "dev_team", "bundler", "same_source", "synchronized", "related",
}


def record_relation(relation: dict[str, Any]) -> int | None:
    relation = dict(relation)
    relation_type = str(relation.get("relation_type", "")).lower()
    if relation_type not in RELATION_TYPES:
        raise ValueError(f"Unsupported relation type: {relation_type}")
    relation["relation_type"] = relation_type
    conn = connection_with_schema()
    try:
        relation.setdefault("source", "m3m3")
        event = save_wallet_relation(conn, relation)
        conn.commit()
        return event
    finally:
        conn.close()


def relation_from_gmgn_tag(
    *, chain: str, source_wallet: str, target_wallet: str, relation_type: str,
    observed_at: str, token: str | None = None, confidence: float | None = None,
    raw_tag: str | None = None,
) -> dict[str, Any] | None:
    """Convert an explicit source tag into graph evidence.

    Unknown/generic tags are rejected instead of being promoted to a graph edge.
    """
    relation_type = relation_type.lower()
    if relation_type not in RELATION_TYPES:
        return None
    return {
        "chain": chain,
        "source_wallet": source_wallet,
        "target_wallet": target_wallet,
        "relation_type": relation_type,
        "token": token,
        "evidence": {"provider": "gmgn", "raw_tag": raw_tag},
        "confidence": confidence,
        "first_seen": observed_at,
        "last_seen": observed_at,
        "source": "gmgn",
    }
