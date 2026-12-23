"""Compatibility facade for the canonical GMGN batch validator."""
from __future__ import annotations

from m3m3.ingestion.gmgn.batch import (
    CSV_FIELDS,
    clean_ca,
    load_cas,
    main,
    validate_one,
    write_outputs,
    write_raw_observation,
)

__all__ = [
    "CSV_FIELDS", "clean_ca", "load_cas", "validate_one",
    "write_raw_observation", "write_outputs", "main",
]

if __name__ == "__main__":
    raise SystemExit(main())
