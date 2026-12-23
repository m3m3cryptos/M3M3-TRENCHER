"""Runtime decision bridge for canonical opportunity scoring."""
from __future__ import annotations

from typing import Any

from .engine import assess_opportunity


def decision_for(observation: dict[str, Any]) -> dict[str, Any]:
    """Use persisted decisions when present, otherwise score canonically."""
    decision = observation.get("decision")
    if isinstance(decision, dict) and decision:
        return decision
    return assess_opportunity(observation)


__all__ = ["decision_for"]
