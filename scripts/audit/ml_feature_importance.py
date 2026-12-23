#!/usr/bin/env python3
"""Audit which features drive current ML generalization.

Trains temporary LightGBM models with the same feature policy and hyperparameters
as the current trainer, but never writes production model bundles. Reports native
gain/split importance plus test-set permutation importance for chronological and
cold-start splits. Permutation importance is computed with average precision,
which is more informative than accuracy for the highly imbalanced targets.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
from lightgbm import LGBMClassifier, early_stopping, log_evaluation
from sklearn.inspection import permutation_importance

from m3m3.core.config import PROJECT_DIR

DATASET = PROJECT_DIR / "data" / "dataset" / "latest_dataset.json"
LABELS = PROJECT_DIR / "data" / "dataset" / "latest_labels.json"
REPORT = PROJECT_DIR / "data" / "training" / "model_reports" / "ml_feature_importance_audit.json"
ID_COLUMNS = {"snapshot_id", "token_id", "chain", "address", "symbol", "name", "timestamp"}
HORIZONS = (300, 600, 1800)
EMBARGO_SECONDS = 1800
PERMUTATION_REPEATS = 5


def load_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def load(horizon: int):
    dataset = load_json(DATASET)
    labels = load_json(LABELS)
    df = pd.DataFrame(dataset.get("rows", dataset))
    lab = pd.DataFrame(labels.get("rows", labels))
    target = f"future_{horizon}s_hit_20pct"
    avail = f"future_{horizon}s_available"
    required = ["snapshot_id", target, avail]
    missing = [c for c in required if c not in lab.columns]
    if missing:
        raise RuntimeError(f"Missing label columns for {horizon}s: {missing}")
    df = df.merge(lab[required], on="snapshot_id", how="inner")
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", format="mixed")
    df[target] = pd.to_numeric(df[target], errors="coerce")
    df[avail] = pd.to_numeric(df[avail], errors="coerce").fillna(0)
    df = df[(df.timestamp.notna()) & (df[avail] == 1) & df[target].notna()]
    return df.sort_values(["timestamp", "snapshot_id"]).reset_index(drop=True), target


def chronological_split(df: pd.DataFrame, embargo: int):
    q1 = df.timestamp.quantile(0.70)
    q2 = df.timestamp.quantile(0.85)
    tr = df[df.timestamp <= q1 - pd.Timedelta(seconds=embargo)].copy()
    va = df[(df.timestamp > q1 + pd.Timedelta(seconds=embargo)) & (df.timestamp <= q2 - pd.Timedelta(seconds=embargo))].copy()
    te = df[df.timestamp > q2 + pd.Timedelta(seconds=embargo)].copy()
    return tr, va, te


def cold_start_split(df: pd.DataFrame):
    first_seen = df.groupby("token_id")["timestamp"].min().sort_values(kind="stable")
    tokens = first_seen.index.tolist()
    n = len(tokens)
    cut1, cut2 = int(n * 0.70), int(n * 0.85)
    buckets = [set(tokens[:cut1]), set(tokens[cut1:cut2]), set(tokens[cut2:])]
    return tuple(df[df.token_id.isin(bucket)].copy() for bucket in buckets)


def feature_columns(df: pd.DataFrame, train: pd.DataFrame, target: str, horizon: int):
    candidates = [
        c for c in df.columns
        if c not in ID_COLUMNS
        and c not in {target, f"future_{horizon}s_available"}
        and pd.api.types.is_numeric_dtype(df[c])
    ]
    features, dropped = [], {}
    for c in candidates:
        s = pd.to_numeric(train[c], errors="coerce")
        if s.notna().sum() == 0:
            dropped[c] = "all_missing_in_train"
        elif s.nunique(dropna=True) <= 1:
            dropped[c] = "constant_in_train"
        else:
            features.append(c)
    return features, dropped


def train_model(train, val, target, horizon, features, jobs):
    y = train[target].astype(int)
    pos = max(int(y.sum()), 1)
    scale = max(1.0, (len(y) - pos) / pos)
    model = LGBMClassifier(
        objective="binary", n_estimators=1200, learning_rate=0.025,
        num_leaves=31, min_child_samples=100, subsample=0.85,
        colsample_bytree=0.85, reg_alpha=0.75, reg_lambda=3,
        random_state=42 + horizon, n_jobs=jobs, verbosity=-1,
        scale_pos_weight=scale,
    )
    model.fit(
        train[features], y,
        eval_X=val[features], eval_y=val[target].astype(int),
        eval_metric="average_precision",
        callbacks=[early_stopping(100, verbose=False), log_evaluation(0)],
    )
    return model


def native_importance(model, features):
    gain = model.booster_.feature_importance(importance_type="gain")
    split = model.booster_.feature_importance(importance_type="split")
    frame = pd.DataFrame({"feature": features, "gain": gain, "split": split})
    frame["gain_pct"] = frame["gain"] / max(frame["gain"].sum(), 1e-12) * 100
    frame["split_pct"] = frame["split"] / max(frame["split"].sum(), 1e-12) * 100
    return frame.sort_values(["gain", "split"], ascending=False).reset_index(drop=True)


def permutation(model, test, target, features, repeats, jobs, seed):
    y = test[target].astype(int)
    if y.nunique() < 2:
        return pd.DataFrame(columns=["feature", "permutation_mean", "permutation_std"])
    result = permutation_importance(
        model, test[features], y,
        scoring="average_precision", n_repeats=repeats,
        random_state=seed, n_jobs=jobs,
    )
    frame = pd.DataFrame({
        "feature": features,
        "permutation_mean": result.importances_mean,
        "permutation_std": result.importances_std,
    })
    return frame.sort_values("permutation_mean", ascending=False).reset_index(drop=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--horizons", default="300,600,1800")
    parser.add_argument("--embargo", type=int, default=EMBARGO_SECONDS)
    parser.add_argument("--repeats", type=int, default=PERMUTATION_REPEATS)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--top", type=int, default=20)
    parser.add_argument("--report", type=Path, default=REPORT)
    args = parser.parse_args(argv)
    if args.jobs < 1 or args.repeats < 1 or args.top < 1:
        raise SystemExit("--jobs, --repeats and --top must be >= 1")

    report = {
        "generated_at": datetime.now().isoformat(),
        "purpose": "identify current model drivers without modifying production bundles",
        "embargo_seconds": args.embargo,
        "permutation_repeats": args.repeats,
        "jobs": args.jobs,
        "models": {},
    }
    print("M3M3 TRENCHER - ML FEATURE IMPORTANCE AUDIT")
    print("=" * 72)

    for horizon in tuple(int(x) for x in args.horizons.split(",")):
        df, target = load(horizon)
        for mode, splits in (("chronological", chronological_split(df, args.embargo)), ("cold_start", cold_start_split(df))):
            train, val, test = splits
            features, dropped = feature_columns(df, train, target, horizon)
            if train[target].nunique() < 2 or val[target].nunique() < 2 or test[target].nunique() < 2:
                print(f"\n{horizon}s | {mode}: SKIPPED, split lacks both classes")
                continue
            model = train_model(train, val, target, horizon, features, args.jobs)
            native = native_importance(model, features)
            perm = permutation(model, test, target, features, args.repeats, args.jobs, 1000 + horizon)
            merged = native.merge(perm, on="feature", how="left")
            merged["importance_rank_gain"] = merged["gain"].rank(method="min", ascending=False).astype(int)
            merged["importance_rank_permutation"] = merged["permutation_mean"].rank(method="min", ascending=False).astype(int)
            top = merged.sort_values(["permutation_mean", "gain"], ascending=False).head(args.top)
            key = f"{horizon}s_{mode}"
            report["models"][key] = {
                "rows": {"train": len(train), "validation": len(val), "test": len(test)},
                "positives": {"train": int(train[target].sum()), "validation": int(val[target].sum()), "test": int(test[target].sum())},
                "best_iteration": int(getattr(model, "best_iteration_", 1200)),
                "feature_count": len(features),
                "dropped_features": dropped,
                "top_features": top.to_dict("records"),
            }
            print(f"\n{horizon}s | {mode.replace('_', ' ').title()} | features={len(features)} | best_iter={getattr(model, 'best_iteration_', 1200)}")
            print(f"{'FEATURE':32} {'GAIN%':>8} {'PERM-AP':>10} {'STD':>10}")
            print("-" * 68)
            for row in top.itertuples(index=False):
                print(f"{row.feature:32} {row.gain_pct:8.2f} {row.permutation_mean:10.5f} {row.permutation_std:10.5f}")

    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"\nREPORT: {args.report}")
    print("Production model bundles were not modified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
