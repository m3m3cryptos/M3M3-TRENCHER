"""Future-only label generation for model training and evaluation."""
from __future__ import annotations

import csv
import json
import math
import sqlite3
from bisect import bisect_right
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from m3m3.core.config import DATASET_DIR, DB_PATH
from m3m3.core.time import parse_timestamp as parse_canonical_timestamp

FUTURE_WINDOWS = [30, 60, 300, 600, 1800, 3600]
TARGETS = {"20pct": 1.20, "50pct": 1.50, "2x": 2.0, "3x": 3.0, "5x": 5.0, "10x": 10.0}
MIN_MARKET_CAP = 0.01
DATASET_PATH = DATASET_DIR / "latest_dataset.json"
OUTPUT_DIR = DATASET_DIR


def safe_float(value: Any) -> float | None:
    try:
        if value is None:
            return None
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def parse_timestamp(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return parse_canonical_timestamp(value)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def build_snapshot_index(rows: list[Any]) -> dict[int, dict[str, list[Any]]]:
    """Build a temporal index from snapshot rows supplied by storage."""
    index: dict[int, list[tuple[datetime, int, float]]] = defaultdict(list)
    for row in rows:
        # Storage rows may be sqlite3.Row objects or plain mappings.  The
        # canonical DB connection returns sqlite3.Row, while older callers and
        # unit tests may provide dictionaries.  Do not assume tuple rows.
        item = dict(row) if isinstance(row, (sqlite3.Row, dict)) else {
            "id": row[0],
            "token_id": row[1],
            "timestamp": row[2],
            "market_cap": row[3],
        }
        dt = parse_timestamp(item.get("timestamp"))
        mc = safe_float(item.get("market_cap"))
        token_id = item.get("token_id")
        sid = item.get("id")
        if dt is None or mc is None or mc <= MIN_MARKET_CAP or token_id is None or sid is None:
            continue
        index[int(token_id)].append((dt, int(sid), mc))
    # Callers commonly use the canonical SQLite query, which is ordered, but
    # this public function also accepts arbitrary mappings in tests and tools.
    # `future_stats` uses bisect, so ordering here is a correctness invariant,
    # not merely an optimization.
    for items in index.values():
        items.sort(key=lambda item: (item[0], item[1]))
    return {k: {"items": v, "times": [x[0] for x in v]} for k, v in index.items()}


def future_stats(bucket: dict[str, list[Any]], entry_time: datetime, entry_mc: float, window_seconds: int) -> dict[str, Any] | None:
    end = entry_time + timedelta(seconds=window_seconds)
    items = bucket["items"]
    times = bucket["times"]
    start = bisect_right(times, entry_time)
    stop = bisect_right(times, end)
    future = items[start:stop]
    if not future:
        return None
    max_item = max(future, key=lambda x: x[2])
    min_item = min(future, key=lambda x: x[2])
    max_mc, min_mc = max_item[2], min_item[2]
    out = {
        "available": 1,
        "snapshot_count": len(future),
        "max_mc": max_mc,
        "max_multiple": max_mc / entry_mc if entry_mc > 0 else None,
        "max_change_pct": ((max_mc - entry_mc) / entry_mc) * 100.0,
        "min_mc": min_mc,
        "min_multiple": min_mc / entry_mc if entry_mc > 0 else None,
        "drawdown_pct": ((min_mc - entry_mc) / entry_mc) * 100.0,
    }
    for name, multiple in TARGETS.items():
        target = entry_mc * multiple
        hit = next((item for item in future if item[2] >= target), None)
        out[f"hit_{name}"] = int(hit is not None)
        out[f"time_{name}"] = (hit[0] - entry_time).total_seconds() if hit else None
    return out


def create_label(row: dict[str, Any], bucket: dict[str, list[Any]], pos: int, entry: tuple[datetime, int, float]) -> dict[str, Any]:
    entry_time, sid, entry_mc = entry
    label = {k: row.get(k) for k in ("chain", "address", "symbol", "name")}
    label.update({"snapshot_id": sid, "token_id": int(row["token_id"]), "entry_timestamp": entry_time.isoformat(), "entry_market_cap": entry_mc})
    for window in FUTURE_WINDOWS:
        stats = future_stats(bucket, entry_time, entry_mc, window)
        prefix = f"future_{window}s"
        if stats is None:
            label[f"{prefix}_available"] = 0
            label[f"{prefix}_snapshot_count"] = 0
            for field in ("max_mc", "max_multiple", "max_change_pct", "min_mc", "min_multiple", "drawdown_pct"):
                label[f"{prefix}_{field}"] = None
            for name in TARGETS:
                label[f"{prefix}_hit_{name}"] = 0
                label[f"{prefix}_time_{name}"] = None
            continue
        for key, value in stats.items():
            label[f"{prefix}_{key}"] = value
    return label


def build_labels(dataset: list[dict[str, Any]], snapshot_rows: list[Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    index = build_snapshot_index(snapshot_rows)
    labels = []
    unmatched = 0
    by_chain: dict[str, dict[str, Any]] = defaultdict(lambda: {"rows": 0, "tokens": set()})
    for row in dataset:
        try:
            token_id = int(row["token_id"])
        except (KeyError, TypeError, ValueError):
            unmatched += 1
            continue
        bucket = index.get(token_id)
        if not bucket:
            unmatched += 1
            continue
        sid = row.get("snapshot_id")
        entry = next((x for x in bucket["items"] if sid is not None and x[1] == int(sid)), None) if sid is not None else None
        if entry is None:
            dt = parse_timestamp(row.get("timestamp"))
            if dt is not None:
                pos = bisect_right(bucket["times"], dt) - 1
                if pos >= 0 and bucket["times"][pos] == dt:
                    entry = bucket["items"][pos]
        if entry is None:
            unmatched += 1
            continue
        labels.append(create_label(row, bucket, 0, entry))
        chain = row.get("chain") or "unknown"
        by_chain[chain]["rows"] += 1
        by_chain[chain]["tokens"].add(token_id)
    stats = {"dataset_rows": len(dataset), "matched_rows": len(labels), "unmatched_rows": unmatched,
             "by_chain": {k: {"rows": v["rows"], "tokens": len(v["tokens"])} for k, v in by_chain.items()}}
    return labels, stats


def calculate_statistics(labels: list[dict[str, Any]]) -> dict[str, dict[str, int]]:
    stats = {str(w): {"rows_available": 0, "rows_without_future": 0, **{k: 0 for k in TARGETS}} for w in FUTURE_WINDOWS}
    for row in labels:
        for window in FUTURE_WINDOWS:
            prefix = f"future_{window}s"
            if row.get(f"{prefix}_available"):
                stats[str(window)]["rows_available"] += 1
                for target in TARGETS:
                    stats[str(window)][target] += int(row.get(f"{prefix}_hit_{target}") or 0)
            else:
                stats[str(window)]["rows_without_future"] += 1
    return stats


def load_dataset(path: Path = DATASET_PATH) -> list[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    rows = data.get("rows", []) if isinstance(data, dict) else data
    if not isinstance(rows, list):
        raise ValueError(f"{path.name} no contiene una lista de rows")
    return rows


def build_labels_from_db(dataset: list[dict[str, Any]], db_path: Path = DB_PATH):
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT id, token_id, timestamp, market_cap FROM snapshots "
            "WHERE market_cap IS NOT NULL AND market_cap > ? "
            "ORDER BY token_id ASC, timestamp ASC, id ASC",
            (MIN_MARKET_CAP,),
        ).fetchall()
    return build_labels(dataset, rows)


def save_outputs(labels: list[dict[str, Any]], stats: dict[str, Any], build_stats: dict[str, Any]):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.now().isoformat(),
        "database": str(DB_PATH),
        "source_dataset": str(DATASET_PATH),
        "configuration": {"future_windows": FUTURE_WINDOWS, "targets": TARGETS, "min_market_cap": MIN_MARKET_CAP},
        "build_statistics": build_stats,
        "statistics": stats,
        "rows": labels,
    }
    out_json = OUTPUT_DIR / "latest_labels.json"
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    out_csv = OUTPUT_DIR / "latest_labels.csv"
    if labels:
        with out_csv.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(labels[0].keys()))
            writer.writeheader()
            writer.writerows(labels)
    return out_json, out_csv


def main(argv=None) -> int:
    """Canonical CLI for building future-only labels from the latest dataset."""
    print("=" * 110)
    print("M3M3 TRENCHER - LABEL BUILDER V3")
    print("=" * 110)
    print(f"Database: {DB_PATH}")
    print(f"Dataset:  {DATASET_PATH}")
    dataset = load_dataset()
    print(f"Dataset rows: {len(dataset)}")
    labels, build_stats = build_labels_from_db(dataset)
    stats = calculate_statistics(labels)
    out_json, out_csv = save_outputs(labels, stats, build_stats)
    print(f"Matched: {len(labels)} | Unmatched: {build_stats['unmatched_rows']}")
    for w in FUTURE_WINDOWS:
        s = stats[str(w)]
        print(f"{w:4}s available={s['rows_available']:>7}  20%={s['20pct']:>5}  2x={s['2x']:>5}  10x={s['10x']:>4}")
    print(f"JSON: {out_json}")
    print(f"CSV : {out_csv}")
    return 0


__all__ = [
    "FUTURE_WINDOWS", "TARGETS", "MIN_MARKET_CAP", "safe_float", "parse_timestamp",
    "build_snapshot_index", "future_stats", "create_label", "build_labels",
    "calculate_statistics", "load_dataset", "build_labels_from_db", "save_outputs", "main",
]
