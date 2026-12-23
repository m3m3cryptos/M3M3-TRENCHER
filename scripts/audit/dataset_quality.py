#!/usr/bin/env python3
"""Audit dataset quality, labels, and ML split generalization without mutation."""
from __future__ import annotations

import argparse
import json
import math
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

from m3m3.core.time import parse_timestamp as parse_canonical_timestamp
from m3m3.ml.dataset.builder import DERIVED_FEATURES, FEATURES

ROOT = Path(__file__).resolve().parents[2]
DATASET = ROOT / "data" / "dataset" / "latest_dataset.json"
LABELS = ROOT / "data" / "dataset" / "latest_labels.json"
REPORT = ROOT / "data" / "dataset" / "dataset_quality_report.json"
IDENTITY_FIELDS = {"token_id", "snapshot_id", "chain", "address", "symbol", "name", "timestamp"}
AUDITED_FEATURES = tuple(FEATURES) + tuple(DERIVED_FEATURES)
HORIZONS = (300, 600, 1800)
EMBARGO_SECONDS = 1800


def load_json(path: Path):
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def numeric(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def parse_timestamp(value):
    if not value:
        return None
    try:
        return parse_canonical_timestamp(value)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def feature_stats(values: list[object]) -> dict:
    missing = sum(v is None for v in values)
    numeric_values = [v for v in (numeric(x) for x in values) if v is not None]
    unique = len({repr(v) for v in values if v is not None})
    most_common_pct = None
    if numeric_values:
        counts = Counter(numeric_values)
        most_common_pct = round(max(counts.values()) / len(numeric_values) * 100, 3)
    return {
        "missing": missing,
        "missing_pct": round(missing / len(values) * 100, 3) if values else 0,
        "non_null": len(values) - missing,
        "numeric_non_null": len(numeric_values),
        "unique_non_null": unique,
        "constant": unique <= 1,
        "near_constant_pct": most_common_pct,
    }


def audit_rows(rows: list[dict]) -> dict:
    identity_counts = Counter((r.get("token_id"), r.get("snapshot_id")) for r in rows)
    token_rows = defaultdict(int)
    token_timestamps = defaultdict(list)
    chain_rows = Counter()
    chain_tokens = defaultdict(set)
    for row in rows:
        token = row.get("token_id")
        token_rows[token] += 1
        chain = str(row.get("chain") or "unknown").lower()
        chain_rows[chain] += 1
        chain_tokens[chain].add(token)
        ts = row.get("timestamp")
        if ts:
            token_timestamps[token].append(ts)

    feature_quality = {name: feature_stats([r.get(name) for r in rows]) for name in AUDITED_FEATURES}
    extra_fields = sorted(set().union(*(row.keys() for row in rows)) - IDENTITY_FIELDS - set(AUDITED_FEATURES))
    chain_feature_quality = {}
    for chain in sorted(chain_rows):
        chain_rows_list = [r for r in rows if str(r.get("chain") or "unknown").lower() == chain]
        chain_feature_quality[chain] = {
            name: feature_stats([r.get(name) for r in chain_rows_list]) for name in AUDITED_FEATURES
        }

    timestamp_order_violations = sum(timestamps != sorted(timestamps) for timestamps in token_timestamps.values())
    row_counts = sorted(token_rows.values())
    return {
        "rows": len(rows),
        "unique_tokens": len({r.get("token_id") for r in rows}),
        "chains": {chain: {"rows": chain_rows[chain], "tokens": len(chain_tokens[chain])} for chain in sorted(chain_rows)},
        "duplicate_identity_rows": sum(c - 1 for c in identity_counts.values() if c > 1),
        "missing_identity_rows": sum(r.get("token_id") is None or r.get("snapshot_id") is None for r in rows),
        "missing_timestamps": sum(not r.get("timestamp") for r in rows),
        "timestamp_order_violations": timestamp_order_violations,
        "rows_per_token": {
            "min": min(row_counts) if row_counts else 0,
            "median": row_counts[len(row_counts) // 2] if row_counts else 0,
            "max": max(row_counts) if row_counts else 0,
        },
        "feature_quality": feature_quality,
        "chain_feature_quality": chain_feature_quality,
        "extra_dataset_fields": extra_fields,
    }


def _label_columns(rows: list[dict], horizon: int) -> dict[str, str | None]:
    prefix = f"future_{horizon}s_"
    columns = set().union(*(row.keys() for row in rows)) if rows else set()
    available = f"{prefix}available"
    target = f"{prefix}hit_20pct"
    return {
        "available": available if available in columns else None,
        "target_20pct": target if target in columns else None,
    }


def audit_labels(labels: dict) -> dict:
    rows = labels.get("rows", labels if isinstance(labels, list) else [])
    if not isinstance(rows, list):
        return {"available": False}
    result = {"available": True, "rows": len(rows), "horizons": {}}
    for horizon in HORIZONS:
        columns = _label_columns(rows, horizon)
        available_col = columns["available"]
        target_col = columns["target_20pct"]
        available = sum(bool(r.get(available_col)) for r in rows) if available_col else 0
        positive = sum(numeric(r.get(target_col)) == 1 for r in rows) if target_col else 0
        result["horizons"][str(horizon)] = {
            "columns": {k: v for k, v in columns.items() if v},
            "rows_with_future": available,
            "rows_without_future": len(rows) - available,
            "positive_rows": positive,
            "positive_rate_pct": round(positive / available * 100, 3) if available else None,
        }
    result["statistics"] = labels.get("statistics", {}) if isinstance(labels, dict) else {}
    result["build_statistics"] = labels.get("build_statistics", {}) if isinstance(labels, dict) else {}
    return result


def _split_rows(rows: list[dict], embargo_seconds: int = EMBARGO_SECONDS):
    """Replicate the trainer's chronological split at the audit level."""
    parsed = [(parse_timestamp(r.get("timestamp")), r) for r in rows]
    parsed = [(ts, r) for ts, r in parsed if ts is not None]
    parsed.sort(key=lambda item: (item[0], r_sort_id(item[1])))
    if not parsed:
        return [], [], []
    timestamps = sorted(ts for ts, _ in parsed)
    q1 = percentile(timestamps, 0.70)
    q2 = percentile(timestamps, 0.85)
    from datetime import timedelta
    tr = [r for ts, r in parsed if ts <= q1 - timedelta(seconds=embargo_seconds)]
    va = [r for ts, r in parsed if ts > q1 + timedelta(seconds=embargo_seconds) and ts <= q2 - timedelta(seconds=embargo_seconds)]
    te = [r for ts, r in parsed if ts > q2 + timedelta(seconds=embargo_seconds)]
    return tr, va, te


def r_sort_id(row):
    value = numeric(row.get("snapshot_id"))
    return value if value is not None else 0


def percentile(values, q):
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    position = (len(values) - 1) * q
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    fraction = position - lower
    return values[lower] + (values[upper] - values[lower]) * fraction


def split_summary(groups: list[list[dict]]) -> dict:
    token_sets = [set(r.get("token_id") for r in group) for group in groups]
    summary = {}
    names = ("train", "validation", "test")
    for name, group, tokens in zip(names, groups, token_sets):
        summary[name] = {"rows": len(group), "tokens": len(tokens)}
    summary["overlap"] = {
        "train_validation": len(token_sets[0] & token_sets[1]),
        "train_test": len(token_sets[0] & token_sets[2]),
        "validation_test": len(token_sets[1] & token_sets[2]),
        "all_three": len(token_sets[0] & token_sets[1] & token_sets[2]),
    }
    return summary


def cold_start_split(rows: list[dict]) -> list[list[dict]]:
    """Create a deterministic token-disjoint split ordered by first observation."""
    first_seen = {}
    for row in rows:
        token = row.get("token_id")
        ts = parse_timestamp(row.get("timestamp"))
        if token is None or ts is None:
            continue
        if token not in first_seen or ts < first_seen[token]:
            first_seen[token] = ts
    tokens = sorted(first_seen, key=lambda token: (first_seen[token], str(token)))
    n = len(tokens)
    cut1 = int(n * 0.70)
    cut2 = int(n * 0.85)
    buckets = [set(tokens[:cut1]), set(tokens[cut1:cut2]), set(tokens[cut2:])]
    return [[r for r in rows if r.get("token_id") in bucket] for bucket in buckets]


def audit_generalization(rows: list[dict], labels: dict) -> dict:
    chrono = list(_split_rows(rows))
    cold = cold_start_split(rows)
    by_chain = {}
    label_rows = labels.get("rows", []) if isinstance(labels, dict) else []
    label_by_snapshot = {r.get("snapshot_id"): r for r in label_rows}
    for horizon in HORIZONS:
        target = f"future_{horizon}s_hit_20pct"
        available = f"future_{horizon}s_available"
        chain_stats = {}
        for chain in sorted({str(r.get("chain") or "unknown").lower() for r in rows}):
            chain_row_ids = {r.get("snapshot_id") for r in rows if str(r.get("chain") or "unknown").lower() == chain}
            chain_labels = [label_by_snapshot.get(sid) for sid in chain_row_ids]
            chain_labels = [r for r in chain_labels if r]
            av = sum(bool(r.get(available)) for r in chain_labels)
            pos = sum(numeric(r.get(target)) == 1 for r in chain_labels)
            chain_stats[chain] = {
                "label_rows": len(chain_labels),
                "future_rows": av,
                "positive_rows": pos,
                "positive_rate_pct": round(pos / av * 100, 3) if av else None,
            }
        by_chain[str(horizon)] = chain_stats
    return {
        "chronological": split_summary(chrono),
        "cold_start": split_summary(cold),
        "method": {
            "chronological": "trainer-compatible 70/15/15 timestamp split with 1800s embargo",
            "cold_start": "tokens ordered by first observation, 70/15/15 token-disjoint",
        },
        "label_distribution_by_chain": by_chain,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=DATASET)
    parser.add_argument("--labels", type=Path, default=LABELS)
    parser.add_argument("--json", type=Path, default=REPORT, help="Optional report path")
    args = parser.parse_args(argv)

    if not args.dataset.exists():
        print(f"ERROR: dataset not found: {args.dataset}")
        return 1
    payload = load_json(args.dataset)
    rows = payload.get("rows", []) if isinstance(payload, dict) else payload
    if not isinstance(rows, list) or not rows:
        print("ERROR: dataset has no rows")
        return 1
    labels = load_json(args.labels) if args.labels.exists() else {"available": False}
    report = {
        "generated_at": datetime.now().isoformat(),
        "dataset": str(args.dataset),
        "source_statistics": payload.get("statistics", {}) if isinstance(payload, dict) else {},
        "audit": audit_rows(rows),
        "labels": audit_labels(labels),
        "generalization": audit_generalization(rows, labels) if labels.get("available", True) is not False else {},
    }
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str), encoding="utf-8")

    audit = report["audit"]
    print("M3M3 TRENCHER - DATASET QUALITY AUDIT")
    print("=" * 72)
    print(f"Rows              : {audit['rows']}")
    print(f"Unique tokens     : {audit['unique_tokens']}")
    for chain, data in audit["chains"].items():
        print(f"{chain.upper():18}: {data['tokens']} tokens / {data['rows']} rows")
    print(f"Duplicate rows    : {audit['duplicate_identity_rows']}")
    print(f"Missing identity  : {audit['missing_identity_rows']}")
    print(f"Missing timestamps: {audit['missing_timestamps']}")
    print(f"Timestamp ordering: {audit['timestamp_order_violations']} token streams affected")
    print("\nML FEATURES")
    print("-" * 72)
    for name, quality in audit["feature_quality"].items():
        if quality["constant"] or quality["missing_pct"] >= 25 or (quality["near_constant_pct"] is not None and quality["near_constant_pct"] >= 99):
            print(f"{name:32} missing={quality['missing_pct']:6.2f}% unique={quality['unique_non_null']:5} near_const={quality['near_constant_pct']}")
    print("\nLABEL COVERAGE")
    print("-" * 72)
    for horizon, quality in report["labels"].get("horizons", {}).items():
        print(f"{horizon:>4}s: future={quality['rows_with_future']} positive={quality['positive_rows']} positive_rate={quality['positive_rate_pct']}%")
    generalization = report["generalization"]
    if generalization:
        print("\nGENERALIZATION / TOKEN OVERLAP")
        print("-" * 72)
        for mode in ("chronological", "cold_start"):
            data = generalization[mode]
            print(f"{mode.replace('_', ' ').title()}: train={data['train']['tokens']} val={data['validation']['tokens']} test={data['test']['tokens']} | overlaps train/val={data['overlap']['train_validation']} train/test={data['overlap']['train_test']} val/test={data['overlap']['validation_test']} all={data['overlap']['all_three']}")
        print("\nLABELS BY CHAIN")
        for horizon, chains in generalization["label_distribution_by_chain"].items():
            print(f"{horizon}s:")
            for chain, data in chains.items():
                print(f"  {chain.upper():12} future={data['future_rows']} positive={data['positive_rows']} rate={data['positive_rate_pct']}%")
    print(f"\nReport: {args.json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
