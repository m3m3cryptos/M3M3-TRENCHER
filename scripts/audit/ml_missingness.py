#!/usr/bin/env python3
"""Audit missingness as a possible hidden ML signal.

For each current ML feature, compare target rates for missing vs present values
and measure the predictive power of the missingness indicator on the test split.
This is diagnostic only and never modifies production models.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, roc_auc_score

from m3m3.core.config import PROJECT_DIR
from m3m3.ml.dataset.builder import DERIVED_FEATURES, FEATURES

DATASET = PROJECT_DIR / "data" / "dataset" / "latest_dataset.json"
LABELS = PROJECT_DIR / "data" / "dataset" / "latest_labels.json"
REPORT = PROJECT_DIR / "data" / "training" / "model_reports" / "ml_missingness_audit.json"
ID_COLUMNS = {"snapshot_id", "token_id", "chain", "address", "symbol", "name", "timestamp"}
AUDITED_FEATURES = tuple(FEATURES) + tuple(DERIVED_FEATURES)
HORIZONS = (300, 600, 1800)
EMBARGO_SECONDS = 1800


def load(horizon: int):
    dataset = json.loads(DATASET.read_text(encoding="utf-8"))
    labels = json.loads(LABELS.read_text(encoding="utf-8"))
    df = pd.DataFrame(dataset.get("rows", dataset))
    lab = pd.DataFrame(labels.get("rows", labels))
    target = f"future_{horizon}s_hit_20pct"
    avail = f"future_{horizon}s_available"
    df = df.merge(lab[["snapshot_id", target, avail]], on="snapshot_id", how="inner")
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", format="mixed")
    df[target] = pd.to_numeric(df[target], errors="coerce")
    df[avail] = pd.to_numeric(df[avail], errors="coerce").fillna(0)
    return df[(df.timestamp.notna()) & (df[avail] == 1) & df[target].notna()].sort_values(["timestamp", "snapshot_id"]).reset_index(drop=True), target


def splits(df: pd.DataFrame, embargo: int):
    q1 = df.timestamp.quantile(0.70)
    q2 = df.timestamp.quantile(0.85)
    chronological = (
        df[df.timestamp <= q1 - pd.Timedelta(seconds=embargo)],
        df[(df.timestamp > q1 + pd.Timedelta(seconds=embargo)) & (df.timestamp <= q2 - pd.Timedelta(seconds=embargo))],
        df[df.timestamp > q2 + pd.Timedelta(seconds=embargo)],
    )
    first_seen = df.groupby("token_id")["timestamp"].min().sort_values(kind="stable")
    tokens = first_seen.index.tolist()
    c1, c2 = int(len(tokens) * 0.70), int(len(tokens) * 0.85)
    buckets = (set(tokens[:c1]), set(tokens[c1:c2]), set(tokens[c2:]))
    cold = tuple(df[df.token_id.isin(bucket)] for bucket in buckets)
    return chronological, cold


def indicator_metrics(test: pd.DataFrame, target: str, feature: str):
    missing = test[feature].isna().astype(int).to_numpy()
    y = test[target].astype(int).to_numpy()
    n_missing = int(missing.sum())
    n_present = int(len(missing) - n_missing)
    missing_positive = int(y[missing == 1].sum()) if n_missing else 0
    present_positive = int(y[missing == 0].sum()) if n_present else 0
    result = {
        "missing": n_missing,
        "present": n_present,
        "missing_rate": float(n_missing / len(y)) if len(y) else None,
        "positive_rate_when_missing": float(missing_positive / n_missing) if n_missing else None,
        "positive_rate_when_present": float(present_positive / n_present) if n_present else None,
        "positive_rate_ratio_missing_vs_present": (
            float((missing_positive / n_missing) / (present_positive / n_present))
            if n_missing and n_present and present_positive else None
        ),
    }
    if len(np.unique(y)) > 1 and len(np.unique(missing)) > 1:
        result["roc_auc_missing_indicator"] = float(roc_auc_score(y, missing))
        result["pr_auc_missing_indicator"] = float(average_precision_score(y, missing))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--horizons", default="300,600,1800")
    parser.add_argument("--embargo", type=int, default=EMBARGO_SECONDS)
    parser.add_argument("--top", type=int, default=15)
    parser.add_argument("--report", type=Path, default=REPORT)
    args = parser.parse_args(argv)
    report = {"generated_at": datetime.now().isoformat(), "embargo_seconds": args.embargo, "models": {}}
    print("M3M3 TRENCHER - ML MISSINGNESS AUDIT")
    print("=" * 72)
    for horizon in tuple(int(x) for x in args.horizons.split(",")):
        df, target = load(horizon)
        chrono, cold = splits(df, args.embargo)
        for mode, groups in (("chronological", chrono), ("cold_start", cold)):
            train, _, test = groups
            features = [f for f in AUDITED_FEATURES if f in test.columns]
            rows = []
            for feature in features:
                item = indicator_metrics(test, target, feature)
                item["feature"] = feature
                rows.append(item)
            frame = pd.DataFrame(rows)
            ranked = frame.sort_values(["pr_auc_missing_indicator", "missing_rate"], ascending=False, na_position="last").head(args.top)
            key = f"{horizon}s_{mode}"
            report["models"][key] = {
                "rows": len(test),
                "positives": int(test[target].sum()),
                "features": ranked.to_dict("records"),
            }
            print(f"\n{horizon}s | {mode.replace('_', ' ').title()} | test={len(test)} positives={int(test[target].sum())}")
            print(f"{'FEATURE':32} {'MISS%':>8} {'POS|MISS':>10} {'POS|DATA':>10} {'RATIO':>9} {'AP':>9} {'AUC':>9}")
            print("-" * 92)
            for row in ranked.itertuples(index=False):
                print(f"{row.feature:32} {row.missing_rate:8.2%} {row.positive_rate_when_missing if row.positive_rate_when_missing is not None else float('nan'):10.3%} {row.positive_rate_when_present if row.positive_rate_when_present is not None else float('nan'):10.3%} {row.positive_rate_ratio_missing_vs_present if row.positive_rate_ratio_missing_vs_present is not None else float('nan'):9.2f} {row.pr_auc_missing_indicator if hasattr(row, 'pr_auc_missing_indicator') and not pd.isna(row.pr_auc_missing_indicator) else float('nan'):9.4f} {row.roc_auc_missing_indicator if hasattr(row, 'roc_auc_missing_indicator') and not pd.isna(row.roc_auc_missing_indicator) else float('nan'):9.4f}")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"\nREPORT: {args.report}")
    print("Production model bundles were not modified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
