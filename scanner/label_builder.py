#!/usr/bin/env python3
"""Compatibility facade for the canonical future-label engine and CLI."""
from __future__ import annotations

from m3m3.ml.labels.builder import (
    FUTURE_WINDOWS,
    MIN_MARKET_CAP,
    TARGETS,
    build_labels as _build_labels,
    build_labels_from_db,
    build_snapshot_index,
    calculate_statistics,
    create_label,
    future_stats,
    load_dataset,
    main as _canonical_main,
    parse_timestamp,
    safe_float,
    save_outputs,
)


def build_labels(conn, dataset):
    """Historical DB-bound facade retained for compatibility tests/callers."""
    rows = conn.execute(
        "SELECT id, token_id, timestamp, market_cap FROM snapshots "
        "WHERE market_cap IS NOT NULL AND market_cap > ? "
        "ORDER BY token_id ASC, timestamp ASC, id ASC",
        (MIN_MARKET_CAP,),
    ).fetchall()
    return _build_labels(dataset, rows)


def main(argv=None) -> int:
    return _canonical_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
