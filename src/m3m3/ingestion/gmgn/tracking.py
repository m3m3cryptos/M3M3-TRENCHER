"""Canonical market-cap tracking policy for discovered GMGN tokens.

This module owns tracking eligibility and lifecycle transitions. It deliberately
contains no provider transport, normalization, scoring, or trading logic.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from m3m3.core.config import (
    MAX_TRENCHER_MARKET_CAP,
    MIN_TRACKING_MARKET_CAP,
    TRACKING_HOURS,
)
from m3m3.storage.repositories import upsert_token


@dataclass(frozen=True)
class TrackingResult:
    """Outcome of applying the historical tracking policy to one token."""

    token_id: int | None
    eligible: bool
    tracked: bool
    status: str
    reason: str


def market_cap_value(token: dict[str, Any]) -> float | None:
    """Parse market cap without turning missing/invalid values into zero."""
    value = token.get("market_cap")
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def classify_market_cap(value: float | None) -> str:
    """Return the historical low/in-zone/high classification."""
    if value is None or value < MIN_TRACKING_MARKET_CAP:
        return "LOW"
    if value > MAX_TRENCHER_MARKET_CAP:
        return "HIGH"
    return "ELIGIBLE"


def register_tracked_token(
    connection: sqlite3.Connection,
    token: dict[str, Any],
    *,
    now: datetime | None = None,
) -> TrackingResult:
    """Apply the historical tracking lifecycle to a normalized token.

    Important compatibility semantics are preserved:
    * below the minimum market cap is low;
    * above the maximum is high;
    * both bounds are inclusive for tracking;
    * an unknown market cap on an existing tracked token falls through to the
      historical low status;
    * an unknown market cap is counted as low by callers using this classifier.
    """
    address = token.get("address")
    chain = token.get("chain")
    if not address or not chain:
        return TrackingResult(None, False, False, "INVALID", "missing_address_or_chain")

    token_id = upsert_token(connection, token)
    value = market_cap_value(token)
    classification = classify_market_cap(value)
    current_time = now or datetime.now()

    existing = connection.execute(
        "SELECT id, status FROM tracked_tokens WHERE token_id = ?", (token_id,)
    ).fetchone()

    if existing:
        status = existing["status"] or ""
        if classification != "ELIGIBLE":
            if status == "TRACKING":
                new_status = "FILTERED_HIGH_MC" if classification == "HIGH" else "FILTERED_LOW_MC"
                connection.execute(
                    "UPDATE tracked_tokens SET status = ? WHERE id = ?",
                    (new_status, existing["id"]),
                )
                connection.commit()
                return TrackingResult(token_id, False, False, new_status, "market_cap_outside_tracking_zone")
            return TrackingResult(token_id, False, False, status, "market_cap_outside_tracking_zone")

        if status in ("FILTERED_LOW_MC", "FILTERED_HIGH_MC"):
            connection.execute(
                """UPDATE tracked_tokens
                   SET tracking_until = ?, status = 'TRACKING'
                   WHERE id = ?""",
                ((current_time + timedelta(hours=TRACKING_HOURS)).isoformat(), existing["id"]),
            )
            connection.commit()
            return TrackingResult(token_id, True, True, "TRACKING", "reactivated")
        return TrackingResult(token_id, True, False, status, "already_tracked")

    if classification != "ELIGIBLE":
        return TrackingResult(token_id, False, False, f"FILTERED_{classification}_MC", "market_cap_outside_tracking_zone")

    connection.execute(
        """INSERT INTO tracked_tokens
           (token_id, first_seen, last_seen, tracking_until, initial_market_cap,
            initial_liquidity, initial_score, initial_risk, status)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'TRACKING')""",
        (
            token_id,
            current_time.isoformat(),
            current_time.isoformat(),
            (current_time + timedelta(hours=TRACKING_HOURS)).isoformat(),
            value,
            token.get("liquidity"),
            None,
            None,
        ),
    )
    connection.commit()
    return TrackingResult(token_id, True, True, "TRACKING", "new_tracking")


__all__ = [
    "TrackingResult",
    "classify_market_cap",
    "market_cap_value",
    "register_tracked_token",
]
