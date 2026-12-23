"""Stable contracts for deterministic risk assessment results."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RiskAssessment:
    """Version-neutral representation of a risk/decision assessment.

    The legacy GMGN engine may expose richer dictionaries. This contract gives
    downstream signal, ML, and orchestration code a stable minimum surface
    without forcing the legacy scoring implementation to move all at once.
    """

    status: str
    hard_reject: bool
    risk_score: float | None = None
    quality_score: float | None = None
    candidate_score: float | None = None
    confidence: str | None = None
    positive_factors: tuple[str, ...] = field(default_factory=tuple)
    negative_factors: tuple[str, ...] = field(default_factory=tuple)
    reject_reasons: tuple[str, ...] = field(default_factory=tuple)
    components: dict[str, float] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_legacy(cls, value: dict[str, Any]) -> "RiskAssessment":
        """Convert the current adapter decision dictionary into the contract."""
        return cls(
            status=str(value.get("status") or "WATCH"),
            hard_reject=bool(value.get("hard_reject")),
            risk_score=_float_or_none(value.get("risk_score")),
            quality_score=_float_or_none(value.get("quality_score")),
            candidate_score=_float_or_none(value.get("candidate_score")),
            confidence=(str(value["confidence"]) if value.get("confidence") is not None else None),
            positive_factors=tuple(str(x) for x in (value.get("positive_factors") or [])),
            negative_factors=tuple(str(x) for x in (value.get("negative_factors") or [])),
            reject_reasons=tuple(str(x) for x in (value.get("reject_reasons") or [])),
            components={
                str(k): float(v)
                for k, v in (value.get("component_scores") or {}).items()
                if _float_or_none(v) is not None
            },
            metadata={
                k: v
                for k, v in value.items()
                if k not in {
                    "status", "hard_reject", "risk_score", "quality_score",
                    "candidate_score", "confidence", "positive_factors",
                    "negative_factors", "reject_reasons", "component_scores",
                }
            },
        )


def _float_or_none(value: Any) -> float | None:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None
