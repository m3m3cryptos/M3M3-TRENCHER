"""Read-only operational status for the canonical shadow + fusion V1 campaign."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3
from typing import Any

from m3m3.storage.fused_v1 import summarize_fused_campaign


def open_read_only(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError(f"Shadow database not found: {path}")
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def summarize_campaign_status(connection: sqlite3.Connection) -> dict[str, Any]:
    """Return source and fused campaign progress without writing to SQLite."""
    source_counts = {
        str(row["source_identifier"]): int(row["count"])
        for row in connection.execute(
            "SELECT source_identifier, COUNT(*) AS count FROM shadow_v1_observations GROUP BY source_identifier"
        )
    }
    return {
        "source": {
            "trenches_observations": source_counts.get("GMGN:market/trenches", 0),
            "token_info_observations": source_counts.get("GMGN:token/info", 0),
            "total_observations": sum(source_counts.values()),
        },
        "fused": summarize_fused_campaign(connection),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only M3M3 canonical V1 campaign status")
    parser.add_argument("--db", required=True, help="SQLite file containing shadow_v1_* and fused_v1_* tables")
    parser.add_argument("--json", action="store_true", help="Emit full JSON including feature/source/age detail")
    args = parser.parse_args(argv)
    try:
        connection = open_read_only(Path(args.db))
        try:
            report = summarize_campaign_status(connection)
        finally:
            connection.close()
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(f"ERROR: {exc}")
        return 2
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    source = report["source"]
    fused = report["fused"]
    print("M3M3 CANONICAL V1 CAMPAIGN STATUS (READ ONLY)")
    print(
        "source:", f"trenches={source['trenches_observations']}",
        f"token_info={source['token_info_observations']}", f"total={source['total_observations']}",
    )
    quality = fused["quality_state_counts"]
    print(
        "fused:", f"snapshots={fused['total_snapshots']}",
        f"ACCEPT={quality['ACCEPT']}", f"DEGRADED={quality['DEGRADED']}", f"REJECT={quality['REJECT']}",
        f"unique_tokens={fused['unique_tokens']}", f"liquidity_recoveries={fused['liquidity_recoveries']}",
    )
    print("snapshots/token:", fused["snapshots_per_token"], "tokens_at_depth:", fused["tokens_with_at_least_snapshots"])
    print("temporal_depth:", fused["temporal_depth"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
