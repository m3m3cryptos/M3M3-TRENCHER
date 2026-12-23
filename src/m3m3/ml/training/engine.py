#!/usr/bin/env python3
"""M3M3 Trencher multi-horizon ML research trainer.

Leakage-aware LightGBM training for +20% future market-cap targets at 5m,
10m and 30m. Chronological splits use an embargo around boundaries and
calibration is fitted on validation predictions only.
"""
from __future__ import annotations

import argparse
import datetime as dtmod
import json
import math
import os
import shutil
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from lightgbm import LGBMClassifier, early_stopping, log_evaluation
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    log_loss,
    roc_auc_score,
)

from m3m3.core.config import PROJECT_DIR, TRAINING_DIR

DATASET = PROJECT_DIR / "data" / "dataset" / "latest_dataset.json"
LABELS = PROJECT_DIR / "data" / "dataset" / "latest_labels.json"
MODEL_DIR = TRAINING_DIR / "models"
REPORT_DIR = TRAINING_DIR / "model_reports"
ID_COLUMNS = {"snapshot_id", "token_id", "chain", "address", "symbol", "name", "timestamp"}
HORIZONS = (300, 600, 1800)
MODEL_VERSION = "V3.3.6"


def ml_n_jobs() -> int:
    """Return the ML worker count, capped by a conservative default."""
    raw = os.getenv("M3M3_ML_N_JOBS")
    if raw is None or not raw.strip():
        return min(4, os.cpu_count() or 1)
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError("M3M3_ML_N_JOBS must be a positive integer") from exc
    if value < 1:
        raise ValueError("M3M3_ML_N_JOBS must be a positive integer")
    return value


def load(h: int):
    d = json.loads(DATASET.read_text(encoding="utf-8"))
    l = json.loads(LABELS.read_text(encoding="utf-8"))
    df = pd.DataFrame(d.get("rows", d))
    lab = pd.DataFrame(l.get("rows", l))
    target = f"future_{h}s_hit_20pct"
    avail = f"future_{h}s_available"
    df = df.merge(lab[["snapshot_id", target, avail]], on="snapshot_id", how="inner")
    df.timestamp = pd.to_datetime(df.timestamp, errors="coerce", format="mixed")
    df[target] = pd.to_numeric(df[target], errors="coerce")
    df[avail] = pd.to_numeric(df[avail], errors="coerce").fillna(0)
    return (
        df[(df.timestamp.notna()) & (df[avail] == 1) & df[target].notna()]
        .sort_values(["timestamp", "snapshot_id"])
        .reset_index(drop=True),
        target,
    )


def split(df: pd.DataFrame, embargo: int):
    q1 = df.timestamp.quantile(0.70)
    q2 = df.timestamp.quantile(0.85)
    tr = df[df.timestamp <= q1].copy()
    va = df[(df.timestamp > q1 + pd.Timedelta(seconds=embargo)) & (df.timestamp <= q2)].copy()
    te = df[df.timestamp > q2 + pd.Timedelta(seconds=embargo)].copy()
    tr = tr[tr.timestamp <= q1 - pd.Timedelta(seconds=embargo)].copy()
    va = va[va.timestamp <= q2 - pd.Timedelta(seconds=embargo)].copy()
    return tr, va, te, {
        "train_end": str(tr.timestamp.max()),
        "val_start": str(va.timestamp.min()),
        "val_end": str(va.timestamp.max()),
        "test_start": str(te.timestamp.min()),
        "raw_boundary_1": str(q1),
        "raw_boundary_2": str(q2),
        "embargo_seconds": embargo,
    }


def calfit(y, p):
    z = np.log(np.clip(p, 1e-6, 1 - 1e-6) / np.clip(1 - p, 1e-6, 1 - 1e-6)).reshape(-1, 1)
    c = LogisticRegression(C=1e6, solver="lbfgs")
    c.fit(z, y)
    return c


def calapply(c, p):
    z = np.log(np.clip(p, 1e-6, 1 - 1e-6) / np.clip(1 - p, 1e-6, 1 - 1e-6)).reshape(-1, 1)
    return c.predict_proba(z)[:, 1]


def metrics(y, p):
    y = np.asarray(y)
    p = np.asarray(p)
    base = max(float(y.mean()), 1e-12)
    out = {"n": len(y), "positives": int(y.sum()), "rate": float(y.mean())}
    if len(np.unique(y)) > 1:
        out.update(
            roc_auc=float(roc_auc_score(y, p)),
            pr_auc=float(average_precision_score(y, p)),
            brier=float(brier_score_loss(y, p)),
            log_loss=float(log_loss(y, np.clip(p, 1e-7, 1 - 1e-7))),
        )
    for q in (0.01, 0.02, 0.05, 0.10):
        n = max(1, int(math.ceil(len(y) * q)))
        hit = float(y[np.argsort(-p)[:n]].mean())
        out[f"top{int(q * 100)}_precision"] = hit
        out[f"top{int(q * 100)}_lift"] = hit / base
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--horizons", default="300,600,1800")
    ap.add_argument("--embargo", type=int, default=1800)
    args = ap.parse_args(argv)
    hs = tuple(int(x) for x in args.horizons.split(","))
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    jobs = ml_n_jobs()
    report = {
        "version": MODEL_VERSION,
        "architecture": "independent multi-horizon LightGBM + validation-only calibration",
        "embargo_seconds": args.embargo,
        "ml_n_jobs": jobs,
        "models": {},
    }
    print(f"ML workers: {jobs} (override with M3M3_ML_N_JOBS)")
    for h in hs:
        df, target = load(h)
        tr, va, te, sp = split(df, args.embargo)
        candidate_features = [
            c for c in df.columns
            if c not in ID_COLUMNS
            and c not in {target, f"future_{h}s_available"}
            and pd.api.types.is_numeric_dtype(df[c])
        ]
        dropped_features = {}
        features = []
        for c in candidate_features:
            series = pd.to_numeric(tr[c], errors="coerce")
            if series.notna().sum() == 0:
                dropped_features[c] = "all_missing_in_train"
            elif series.nunique(dropna=True) <= 1:
                dropped_features[c] = "constant_in_train"
            else:
                features.append(c)
        Xtr, Xv, Xt = tr[features], va[features], te[features]
        ytr, yv, yt = tr[target].astype(int), va[target].astype(int), te[target].astype(int)
        if min(ytr.nunique(), yv.nunique(), yt.nunique()) < 2:
            raise RuntimeError(f"{h}s lacks both classes: {ytr.nunique()}/{yv.nunique()}/{yt.nunique()}")
        pos = max(int(ytr.sum()), 1)
        scale = (len(ytr) - pos) / pos
        model = LGBMClassifier(
            objective="binary", n_estimators=1200, learning_rate=0.025,
            num_leaves=31, min_child_samples=100, subsample=0.85,
            colsample_bytree=0.85, reg_alpha=0.75, reg_lambda=3,
            random_state=42 + h, n_jobs=jobs, verbosity=-1,
            scale_pos_weight=max(1, scale),
        )
        model.fit(
            Xtr, ytr, eval_X=Xv, eval_y=yv, eval_metric="average_precision",
            callbacks=[early_stopping(100, verbose=False), log_evaluation(0)],
        )
        ptr = model.predict_proba(Xtr)[:, 1]
        pv = model.predict_proba(Xv)[:, 1]
        pt = model.predict_proba(Xt)[:, 1]
        calibrator = calfit(yv, pv)
        cptr = calapply(calibrator, ptr)
        cpv = calapply(calibrator, pv)
        cpt = calapply(calibrator, pt)
        bundle = {
            "version": MODEL_VERSION, "horizon_seconds": h, "target": target,
            "model": model, "calibrator": calibrator, "features": features,
            "embargo_seconds": args.embargo, "ml_n_jobs": jobs,
        }
        path = MODEL_DIR / f"trencher_model_v3_{h}s.joblib"
        joblib.dump(bundle, path)
        history_dir = MODEL_DIR / "history" / dtmod.datetime.now().strftime("%Y%m%d_%H%M%S")
        history_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, history_dir / path.name)
        imp = pd.DataFrame({
            "feature": features,
            "gain": model.booster_.feature_importance(importance_type="gain"),
            "split": model.booster_.feature_importance(importance_type="split"),
        }).sort_values("gain", ascending=False)
        imp.to_csv(REPORT_DIR / f"feature_importance_v3_{h}s.csv", index=False)
        raw_train = metrics(ytr, ptr)
        raw_val = metrics(yv, pv)
        raw_test = metrics(yt, pt)
        cal_val = metrics(yv, cpv)
        cal_test = metrics(yt, cpt)
        token_sets = {
            name: set(zip(x["chain"].astype(str), x["address"].astype(str)))
            for name, x in [("train", tr), ("validation", va), ("test", te)]
            if "chain" in x.columns and "address" in x.columns
        }
        overlap = {
            f"token_overlap_{a}_{b}": len(token_sets.get(a, set()) & token_sets.get(b, set()))
            for a, b in [("train", "validation"), ("train", "test"), ("validation", "test")]
        }
        missing = {f: float(pd.to_numeric(df[f], errors="coerce").isna().mean()) for f in features}
        raw_test["unique_prediction_values"] = len(set(np.round(pt, 12)))
        raw_test["prediction_repeat_ratio"] = 1.0 - (raw_test["unique_prediction_values"] / max(len(pt), 1))
        report["models"][str(h)] = {
            "rows": {"train": len(tr), "validation": len(va), "test": len(te)},
            "split": sp, "features": features, "dropped_features": dropped_features,
            "feature_missing_rate": missing,
            "best_iteration": int(getattr(model, "best_iteration_", 1200)),
            "raw": {"train": raw_train, "validation": raw_val, "test": raw_test},
            "calibrated": {"validation": cal_val, "test": cal_test},
            "model_path": str(path), "top_features": imp.head(20).to_dict("records"),
            **overlap,
        }
        print(f"\n=== {h}s (+20% MC) ===")
        print(f"rows {len(tr)}/{len(va)}/{len(te)} | pos {int(ytr.sum())}/{int(yv.sum())}/{int(yt.sum())} | best_iter {getattr(model, 'best_iteration_', 1200)}")
        for kind in ("raw", "calibrated"):
            for split_name in (("test",) if kind == "raw" else ("validation", "test")):
                mm = report["models"][str(h)][kind][split_name]
                print(
                    f"{kind:10} {split_name:10} PR-AUC={mm.get('pr_auc', float('nan')):.4f} "
                    f"ROC-AUC={mm.get('roc_auc', float('nan')):.4f} "
                    f"top5={mm.get('top5_precision', float('nan')):.2%} "
                    f"lift={mm.get('top5_lift', float('nan')):.2f}x"
                )
    report["meta_ranker"] = {
        "formula": "0.50*p300 + 0.30*p600 + 0.20*p1800",
        "interpretation": "ranking score, not a calibrated probability",
    }
    out = REPORT_DIR / "latest_model_report_v3.json"
    out.write_text(json.dumps(report, indent=2, default=str))
    print("\nREPORT:", out)
    print("MODELS:", MODEL_DIR)
    print("VERSION:", MODEL_VERSION)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
