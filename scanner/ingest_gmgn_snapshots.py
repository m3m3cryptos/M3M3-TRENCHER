#!/usr/bin/env python3
"""Compatibility facade for the canonical GMGN snapshot ingestor."""
from __future__ import annotations

from m3m3.ingestion.gmgn.ingest import flatten, ingest_file, main, num, parse_ts, integer

__all__ = ["flatten", "ingest_file", "main", "num", "parse_ts", "integer"]


if __name__ == "__main__":
    raise SystemExit(main())
