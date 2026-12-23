"""Canonical risk and decision boundaries for M3M3 Trencher."""

from .contracts import RiskAssessment
from .engine import assess

__all__ = ["RiskAssessment", "assess"]
