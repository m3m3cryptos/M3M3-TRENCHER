#!/usr/bin/env python3
"""Evaluate ML generalization with explicit registry feature policies."""
from __future__ import annotations

import argparse
import json
import math
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
from lightgbm import LGBMClassifier, early_stopping, log_evaluation
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score

from m3m3.core.config import PROJECT_DIR
from m3m3.ml.features import DERIVED_FEATURES, FEATURE_REGISTRY, FEATURES

DATASET = PROJECT_DIR / "data" / "dataset" / "latest_dataset.json"
LABELS = PROJECT_DIR / "data" / "dataset" / "latest_labels.json"
REPORT = PROJECT_DIR / "data" / "training" / "model_reports" / "ml_generalization_feature_ablation.json"
ID_COLUMNS = {"snapshot_id", "token_id", "chain", "address", "symbol", "name", "timestamp"}
HORIZONS = (300, 600, 1800)
EMBARGO_SECONDS = 1800
POLICIES = ("full", "universal", "no_provider", "no_chain")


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
    return (
        df[(df.timestamp.notna()) & (df[avail] == 1) & df[target].notna()]
        .sort_values(["timestamp", "snapshot_id"])
        .reset_index(drop=True),
        target,
    )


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


def known_features() -> set[str]:
    return set(FEATURES) | set(DERIVED_FEATURES)


def policy_features(policy: str) -> tuple[set[str], dict[str, str]]:
    if policy not in POLICIES:
        raise ValueError(f"Unsupported feature policy: {policy}")
    selected: set[str] = set()
    excluded: dict[str, str] = {}
    for name in known_features():
        availability = FEATURE_REGISTRY[name].availability
        if policy == "full":
            selected.add(name)
        elif policy == "universal":
            if availability == "universal":
                selected.add(name)
            else:
                excluded[name] = f"registry_{availability}"
        elif policy == "no_provider":
            if availability == "provider_dependent":
                excluded[name] = "registry_provider_dependent"
            else:
                selected.add(name)
        elif policy == "no_chain":
            if availability == "chain_dependent":
                excluded[name] = "registry_chain_dependent"
            else:
                selected.add(name)
    return selected, excluded


def feature_columns(df: pd.DataFrame, train: pd.DataFrame, target: str, horizon: int, policy: str):
    selected, dropped = policy_features(policy)
    features: list[str] = []
    for name in sorted(selected):
        if name not in df.columns:
            dropped[name] = "not_present_in_dataset"
            continue
        if not pd.api.types.is_numeric_dtype(df[name]):
            dropped[name] = "non_numeric_dataset_column"
            continue
        s = pd.to_numeric(train[name], errors="coerce")
        if s.notna().sum() == 0:
            dropped[name] = "all_missing_in_train"
        elif s.nunique(dropna=True) <= 1:
            dropped[name] = "constant_in_train"
        else:
            features.append(name)
    for name in sorted(
        c for c in df.columns
        if c not in ID_COLUMNS
        and c not in {target, f"future_{horizon}s_available"}
        and pd.api.types.is_numeric_dtype(df[c])
        and c not in known_features()
    ):
        dropped[name] = "dataset_numeric_not_in_registry"
    return features, dropped


def calibrate(y, p):
    z = np.log(np.clip(p, 1e-6, 1 - 1e-6) / np.clip(1 - p, 1e-6, 1 - 1e-6)).reshape(-1, 1)
    model = LogisticRegression(C=1e6, solver="lbfgs")
    model.fit(z, y)
    return model


def apply_cal(model, p):
    z = np.log(np.clip(p, 1e-6, 1 - 1e-6) / np.clip(1 - p, 1e-6, 1 - 1e-6)).reshape(-1, 1)
    return model.predict_proba(z)[:, 1]


def ranking_metrics(y, p):
    y = np.asarray(y, dtype=int)
    p = np.asarray(p, dtype=float)
    result = {"n": int(len(y)), "positives": int(y.sum()), "positive_rate": float(y.mean()) if len(y) else None}
    if len(y) and len(np.unique(y)) > 1:
        result["roc_auc"] = float(roc_auc_score(y, p))
        result["pr_auc"] = float(average_precision_score(y, p))
    base = max(float(y.mean()), 1e-12) if len(y) else 1e-12
    for pct in (0.01, 0.02, 0.05, 0.10):
        n = max(1, int(math.ceil(len(y) * pct)))
        precision = float(y[np.argsort(-p)[:n]].mean())
        key = int(pct * 100)
        result[f"top{key}_precision"] = precision
        result[f"top{key}_lift"] = precision / base
    result["unique_prediction_values"] = int(len(np.unique(np.round(p, 12)))) if len(p) else 0
    result["prediction_repeat_ratio"] = 1.0 - result["unique_prediction_values"] / max(len(p), 1)
    return result


def baseline_score(train: pd.DataFrame, test: pd.DataFrame, target: str):
    global_rate = float(train[target].mean())
    chain_rates = train.assign(chain=train["chain"].astype(str).str.lower()).groupby("chain")[target].mean().to_dict()
    scores = test["chain"].astype(str).str.lower().map(chain_rates).fillna(global_rate).to_numpy(dtype=float)
    return ranking_metrics(test[target].to_numpy(dtype=int), scores), {"global_rate": global_rate, "chain_rates": chain_rates}


def train_and_score(train: pd.DataFrame, val: pd.DataFrame, test: pd.DataFrame, target: str, horizon: int, jobs: int, policy: str):
    features, dropped = feature_columns(pd.concat([train, val, test], ignore_index=True), train, target, horizon, policy)
    if not features:
        raise RuntimeError(f"{horizon}s/{policy}: no usable features")
    Xtr, Xv, Xt = train[features], val[features], test[features]
    ytr, yv, yt = train[target].astype(int), val[target].astype(int), test[target].astype(int)
    if min(ytr.nunique(), yv.nunique(), yt.nunique()) < 2:
        raise RuntimeError(f"{horizon}s/{policy} split lacks both classes: {ytr.nunique()}/{yv.nunique()}/{yt.nunique()}")
    pos = max(int(ytr.sum()), 1)
    scale = max(1.0, (len(ytr) - pos) / pos)
    model = LGBMClassifier(objective="binary", n_estimators=1200, learning_rate=0.025, num_leaves=31, min_child_samples=100, subsample=0.85, colsample_bytree=0.85, reg_alpha=0.75, reg_lambda=3, random_state=42 + horizon, n_jobs=jobs, verbosity=-1, scale_pos_weight=scale)
    model.fit(Xtr, ytr, eval_X=Xv, eval_y=yv, eval_metric="average_precision", callbacks=[early_stopping(100, verbose=False), log_evaluation(0)])
    pv = model.predict_proba(Xv)[:, 1]
    pt = model.predict_proba(Xt)[:, 1]
    calibrator = calibrate(yv, pv)
    cpt = apply_cal(calibrator, pt)
    return model, features, {
        "rows": {"train": len(train), "validation": len(val), "test": len(test)},
        "positives": {"train": int(ytr.sum()), "validation": int(yv.sum()), "test": int(yt.sum())},
        "features": features,
        "feature_count": len(features),
        "dropped_features": dropped,
        "best_iteration": int(getattr(model, "best_iteration_", 1200)),
        "raw_test": ranking_metrics(yt, pt),
        "calibrated_test": ranking_metrics(yt, cpt),
    }


def overlap(train: pd.DataFrame, val: pd.DataFrame, test: pd.DataFrame):
    sets = [set(train.token_id), set(val.token_id), set(test.token_id)]
    return {"train_validation": len(sets[0] & sets[1]), "train_test": len(sets[0] & sets[2]), "validation_test": len(sets[1] & sets[2]), "all_three": len(sets[0] & sets[1] & sets[2])}


def evaluate_chain(test: pd.DataFrame, target: str, predictions: np.ndarray):
    out = {}
    tmp = test[["chain", target]].copy()
    tmp["prediction"] = predictions
    tmp["chain"] = tmp["chain"].astype(str).str.lower()
    for chain, part in tmp.groupby("chain"):
        out[chain] = ranking_metrics(part[target].to_numpy(dtype=int), part["prediction"].to_numpy(dtype=float))
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--horizons", default="300,600,1800")
    parser.add_argument("--embargo", type=int, default=EMBARGO_SECONDS)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--policies", default=",".join(POLICIES), help="Comma-separated feature policies")
    parser.add_argument("--report", type=Path, default=REPORT)
    args = parser.parse_args(argv)
    if args.jobs < 1:
        raise SystemExit("--jobs must be >= 1")
    policies = tuple(x.strip() for x in args.policies.split(",") if x.strip())
    invalid = [x for x in policies if x not in POLICIES]
    if invalid:
        raise SystemExit(f"Unsupported policies: {invalid}. Valid: {POLICIES}")
    horizons = tuple(int(x) for x in args.horizons.split(","))
    report = {
        "generated_at": datetime.now().isoformat(),
        "purpose": "compare registry-defined feature policies under chronological and token-disjoint cold-start generalization",
        "embargo_seconds": args.embargo,
        "jobs": args.jobs,
        "policies": policies,
        "registry_feature_count": len(FEATURE_REGISTRY),
        "registry_categories": {
            "universal": sum(1 for s in FEATURE_REGISTRY.values() if s.availability == "universal"),
            "chain_dependent": sum(1 for s in FEATURE_REGISTRY.values() if s.availability == "chain_dependent"),
            "provider_dependent": sum(1 for s in FEATURE_REGISTRY.values() if s.availability == "provider_dependent"),
        },
        "models": {},
    }
    print("M3M3 TRENCHER - ML FEATURE ABLATION AUDIT")
    print("=" * 80)
    print(f"Registry features: {len(FEATURE_REGISTRY)} | policies: {', '.join(policies)}")
    for h in horizons:
        df, target = load(h)
        chrono = chronological_split(df, args.embargo)
        cold = cold_start_split(df)
        report["models"][str(h)] = {}
        for mode, split in (("chronological", chrono), ("cold_start", cold)):
            tr, va, te = split
            report["models"][str(h)][mode] = {}
            for policy in policies:
                model, features, result = train_and_score(tr, va, te, target, h, args.jobs, policy)
                baseline, baseline_meta = baseline_score(tr, te, target)
                result["baseline_chain_prior"] = baseline
                result["baseline_parameters"] = baseline_meta
                result["token_overlap"] = overlap(tr, va, te)
                result["chain_test_model"] = evaluate_chain(te, target, model.predict_proba(te[features])[:, 1])
                result["registry_policy"] = policy
                report["models"][str(h)][mode][policy] = result
                m = result["raw_test"]
                print(f"\n{h}s | {mode.replace('_', ' ').title()} | {policy.upper()}")
                print(f"features={result['feature_count']} | rows {len(tr)}/{len(va)}/{len(te)} | positives {int(tr[target].sum())}/{int(va[target].sum())}/{int(te[target].sum())} | best_iter {result['best_iteration']}")
                print(f"model     PR-AUC={m.get('pr_auc', float('nan')):.4f} ROC-AUC={m.get('roc_auc', float('nan')):.4f} top5={m.get('top5_precision', float('nan')):.2%} lift={m.get('top5_lift', float('nan')):.2f}x")
                print(f"baseline  PR-AUC={baseline.get('pr_auc', float('nan')):.4f} ROC-AUC={baseline.get('roc_auc', float('nan')):.4f} top5={baseline.get('top5_precision', float('nan')):.2%} lift={baseline.get('top5_lift', float('nan')):.2f}x")
                print(f"overlap   train/val={result['token_overlap']['train_validation']} train/test={result['token_overlap']['train_test']} val/test={result['token_overlap']['validation_test']}")
                for chain, cm in result["chain_test_model"].items():
                    print(f"  {chain.upper():10} n={cm['n']} pos={cm['positives']} rate={cm['positive_rate']:.3%} PR-AUC={cm.get('pr_auc', float('nan')):.4f} ROC-AUC={cm.get('roc_auc', float('nan')):.4f} top5={cm['top5_precision']:.2%} lift={cm['top5_lift']:.2f}x")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"\nREPORT: {args.report}")
    print("Production model bundles were not modified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
