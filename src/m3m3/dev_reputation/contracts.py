"""Stable vocabulary for historical developer outcomes."""
from __future__ import annotations

from dataclasses import dataclass

DEV_OUTCOMES = frozenset({"RUG", "DEAD", "FAILED", "SURVIVED", "SUCCESS", "UNKNOWN"})


@dataclass(frozen=True)
class DevTokenOutcome:
    """Historical outcome attached to one developer/token relationship."""

    outcome: str = "UNKNOWN"
    confidence: float | None = None
    reason: str | None = None
    source: str | None = None
    labeled_at: str | None = None

    def validate(self) -> None:
        value = self.outcome.upper()
        if value not in DEV_OUTCOMES:
            raise ValueError(f"Unsupported developer outcome: {self.outcome}")
        if self.confidence is not None and not 0 <= self.confidence <= 1:
            raise ValueError("confidence must be between 0 and 1")

    def normalized(self) -> "DevTokenOutcome":
        self.validate()
        return DevTokenOutcome(
            outcome=self.outcome.upper(),
            confidence=self.confidence,
            reason=self.reason,
            source=self.source,
            labeled_at=self.labeled_at,
        )
