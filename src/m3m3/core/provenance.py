"""Helpers for evidence and provenance carried through the pipeline."""
from __future__ import annotations

from dataclasses import asdict
from typing import Any

from .models import Provenance


def make_provenance(
    source: str,
    observed_at: str,
    *,
    source_id: str | None = None,
    raw_ref: str | None = None,
    confidence: float | None = None,
    **extra: Any,
) -> Provenance:
    """Build and validate a provenance record at an ingestion boundary."""
    provenance = Provenance(
        source=source,
        observed_at=observed_at,
        source_id=source_id,
        raw_ref=raw_ref,
        confidence=confidence,
        extra=extra,
    )
    provenance.validate()
    return provenance


def provenance_dict(value: Provenance | None) -> dict[str, Any] | None:
    """Serialize provenance without losing optional evidence fields."""
    return asdict(value) if value is not None else None
