"""Read-only coverage report for the normalized-observation V1 shadow campaign."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3

from m3m3.storage.shadow_v1 import summarize_shadow_campaign


def open_read_only(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError(f"Shadow database not found: {path}")
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Summarize M3M3 normalized-observation V1 shadow coverage")
    parser.add_argument("--db", required=True, help="SQLite file containing shadow_v1_* tables")
    parser.add_argument("--json", action="store_true", help="Emit the complete summary as JSON")
    args = parser.parse_args(argv)
    try:
        connection = open_read_only(Path(args.db))
    except (OSError, sqlite3.Error) as exc:
        print(f"ERROR: {exc}")
        return 2
    try:
        summary = summarize_shadow_campaign(connection)
    except sqlite3.Error as exc:
        print(f"ERROR: shadow V1 tables are unavailable: {exc}")
        return 2
    finally:
        connection.close()
    if args.json:
        print(json.dumps(summary, indent=2, sort_keys=True))
        return 0
    print("M3M3 NORMALIZED OBSERVATION V1 — SHADOW COVERAGE")
    print(f"Total observations: {summary['total_observations']}")
    print("Quality:", ", ".join(f"{state}={count}" for state, count in summary["quality_state_counts"].items()))
    print("Tokens:", summary["unique_tokens"], "| Captured:", summary["captured_at_range"])
    print("Observations/token:", summary["observations_per_token"])
    for name, values in summary["feature_coverage"].items():
        print(f"{name:28} coverage={values['coverage_ratio']:.2%} unknown={values['unknown_count']} invalid={values['invalid_count']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
