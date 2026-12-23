#!/usr/bin/env python3
"""Audit feature availability stability across time, chain, and split.

This is a diagnostic only. It never changes datasets or production models.
It identifies features whose missingness pattern changes materially between
train/validation/test or differs strongly by chain, helping distinguish real
market signals from provider/source availability artifacts.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import pandas as pd

from m3m3.core.config import PROJECT_DIR
from m3m3.ml.dataset.builder import DERIVED_FEATURES, FEATURES

DATASET = PROJECT_DIR / "data" / "dataset" / "latest_dataset.json"
REPORT = PROJECT_DIR / "data" / "training" / "model_reports" / "ml_feature_availability_audit.json"
ID_COLUMNS = {"snapshot_id", "token_id", "chain", "address", "symbol", "name", "timestamp"}
AUDITED_FEATURES = tuple(FEATURES) + tuple(DERIVED_FEATURES)
HORIZONS = (300, 600, 1800)
EMBARGO_SECONDS = 1800


def load():
    payload = json.loads(DATASET.read_text(encoding="utf-8"))
    df = pd.DataFrame(payload.get("rows", payload))
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", format="mixed")
    return df[df.timestamp.notna()].sort_values(["timestamp", "snapshot_id"]).reset_index(drop=True)


def chrono_split(df):
    q1 = df.timestamp.quantile(0.70)
    q2 = df.timestamp.quantile(0.85)
    train = df[df.timestamp <= q1 - pd.Timedelta(seconds=EMBARGO_SECONDS)]
    val = df[(df.timestamp > q1 + pd.Timedelta(seconds=EMBARGO_SECONDS)) & (df.timestamp <= q2 - pd.Timedelta(seconds=EMBARGO_SECONDS))]
    test = df[df.timestamp > q2 + pd.Timedelta(seconds=EMBARGO_SECONDS)]
    return train, val, test


def cold_split(df):
    first_seen = df.groupby("token_id")["timestamp"].min().sort_values(kind="stable")
    tokens = first_seen.index.tolist()
    cut1, cut2 = int(len(tokens) * 0.70), int(len(tokens) * 0.85)
    buckets = [set(tokens[:cut1]), set(tokens[cut1:cut2]), set(tokens[cut2:])]
    return tuple(df[df.token_id.isin(bucket)] for bucket in buckets)


def missing_pct(frame, feature):
    if len(frame) == 0:
        return None
    return float(frame[feature].isna().mean() * 100)


def stability(rows):
    result = {}
    for name, frame in rows.items():
        result[name] = len(frame)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--top", type=int, default=25)
    parser.add_argument("--report", type=Path, default=REPORT)
    args = parser.parse_args(argv)
    if args.top < 1:
        raise SystemExit("--top must be >= 1")

    df = load()
    chrono = chrono_split(df)
    cold = cold_split(df)
    report = {"generated_at": datetime.now().isoformat(), "features": {}, "splits": {}}

    for mode, splits in (("chronological", chrono), ("cold_start", cold)):
        tr, va, te = splits
        report["splits"][mode] = stability({"train": tr, "validation": va, "test": te})
        rows = []
        for feature in AUDITED_FEATURES:
            values = {name: missing_pct(frame, feature) for name, frame in zip(("train", "validation", "test"), splits)}
            available = [v for v in values.values() if v is not None]
            drift = max(available) - min(available) if available else None
            rows.append({"feature": feature, "missing_pct": values, "split_missingness_range_pct_points": drift})
        report["features"][mode] = sorted(rows, key=lambda x: x["split_missingness_range_pct_points"] or -1, reverse=True)

    chain_rows = []
    for chain, frame in df.groupby(df["chain"].astype(str).str.lower()):
        for feature in AUDITED_FEATURES:
            chain_rows.append({"chain": chain, "feature": feature, "rows": len(frame), "missing_pct": missing_pct(frame, feature)})
    report["by_chain"] = chain_rows

    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    print("M3M3 TRENCHER - FEATURE AVAILABILITY STABILITY AUDIT")
    print("=" * 72)
    for mode in ("chronological", "cold_start"):
        print(f"\n{mode.replace('_', ' ').title()}")
        print("FEATURE                             TRAIN%    VAL%    TEST%   RANGE")
        print("-" * 68)
        for row in report["features"][mode][:args.top]:
            m = row["missing_pct"]
            print(f"{row['feature']:32} {m['train']:8.2f} {m['validation']:8.2f} {m['test']:8.2f} {row['split_missingness_range_pct_points']:7.2f}")

    print("\nCHAIN AVAILABILITY")
    print("-" * 72)
    for chain in sorted({r["chain"] for r in chain_rows}):
        print(f"\n{chain.upper()}")
        items = [r for r in chain_rows if r["chain"] == chain]
        items.sort(key=lambda r: r["missing_pct"], reverse=True)
        for row in items[:args.top]:
            print(f"  {row['feature']:30} missing={row['missing_pct']:6.2f}%")

    print(f"\nREPORT: {args.report}")
    print("Production model bundles were not modified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
