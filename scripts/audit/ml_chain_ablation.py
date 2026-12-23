#!/usr/bin/env python3
"""Evaluate registry feature policies separately per blockchain."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from m3m3.core.config import PROJECT_DIR
from scripts.audit.ml_generalization import (
    POLICIES,
    baseline_score,
    chronological_split,
    cold_start_split,
    evaluate_chain,
    load,
    overlap,
    train_and_score,
)

REPORT = PROJECT_DIR / "data" / "training" / "model_reports" / "ml_chain_feature_ablation.json"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--horizons", default="300,600,1800")
    parser.add_argument("--chains", default="sol,robinhood", help="Comma-separated chains to evaluate separately")
    parser.add_argument("--policies", default=",".join(POLICIES))
    parser.add_argument("--embargo", type=int, default=1800)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--report", type=Path, default=REPORT)
    args = parser.parse_args(argv)

    chains = tuple(x.strip().lower() for x in args.chains.split(",") if x.strip())
    policies = tuple(x.strip() for x in args.policies.split(",") if x.strip())
    horizons = tuple(int(x) for x in args.horizons.split(","))
    invalid = [x for x in policies if x not in POLICIES]
    if invalid:
        raise SystemExit(f"Unsupported policies: {invalid}. Valid: {POLICIES}")
    if args.jobs < 1:
        raise SystemExit("--jobs must be >= 1")

    report = {
        "generated_at": datetime.now().isoformat(),
        "purpose": "separate-chain registry feature ablation under chronological and token-disjoint cold-start generalization",
        "chains": chains,
        "policies": policies,
        "horizons": horizons,
        "embargo_seconds": args.embargo,
        "models": {},
    }

    print("M3M3 TRENCHER - ML CHAIN FEATURE ABLATION")
    print("=" * 80)

    for chain in chains:
        report["models"][chain] = {}
        for horizon in horizons:
            df, target = load(horizon)
            df["chain"] = df["chain"].astype(str).str.lower()
            df = df[df["chain"] == chain].copy().reset_index(drop=True)
            if df.empty:
                print(f"\n{chain.upper()} | {horizon}s | no rows")
                continue

            report["models"][chain][str(horizon)] = {}
            splits = {
                "chronological": chronological_split(df, args.embargo),
                "cold_start": cold_start_split(df),
            }
            for mode, (tr, va, te) in splits.items():
                report["models"][chain][str(horizon)][mode] = {}
                for policy in policies:
                    try:
                        model, features, result = train_and_score(
                            tr, va, te, target, horizon, args.jobs, policy
                        )
                    except RuntimeError as exc:
                        result = {"error": str(exc), "feature_policy": policy}
                        report["models"][chain][str(horizon)][mode][policy] = result
                        print(f"\n{chain.upper()} | {horizon}s | {mode} | {policy.upper()} | SKIP: {exc}")
                        continue

                    baseline, baseline_meta = baseline_score(tr, te, target)
                    result["baseline_chain_prior"] = baseline
                    result["baseline_parameters"] = baseline_meta
                    result["token_overlap"] = overlap(tr, va, te)
                    result["chain_test_model"] = evaluate_chain(
                        te, target, model.predict_proba(te[features])[:, 1]
                    )
                    result["registry_policy"] = policy
                    result["chain_filter"] = chain
                    report["models"][chain][str(horizon)][mode][policy] = result

                    m = result["raw_test"]
                    print(f"\n{chain.upper()} | {horizon}s | {mode.replace('_', ' ').title()} | {policy.upper()}")
                    print(
                        f"features={result['feature_count']} | rows {len(tr)}/{len(va)}/{len(te)} | "
                        f"positives {int(tr[target].sum())}/{int(va[target].sum())}/{int(te[target].sum())} | "
                        f"best_iter {result['best_iteration']}"
                    )
                    print(
                        f"model     PR-AUC={m.get('pr_auc', float('nan')):.4f} "
                        f"ROC-AUC={m.get('roc_auc', float('nan')):.4f} "
                        f"top5={m.get('top5_precision', float('nan')):.2%} "
                        f"lift={m.get('top5_lift', float('nan')):.2f}x"
                    )
                    print(
                        f"baseline  PR-AUC={baseline.get('pr_auc', float('nan')):.4f} "
                        f"ROC-AUC={baseline.get('roc_auc', float('nan')):.4f} "
                        f"top5={baseline.get('top5_precision', float('nan')):.2%} "
                        f"lift={baseline.get('top5_lift', float('nan')):.2f}x"
                    )
                    print(
                        f"overlap   train/val={result['token_overlap']['train_validation']} "
                        f"train/test={result['token_overlap']['train_test']} "
                        f"val/test={result['token_overlap']['validation_test']}"
                    )

    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"\nREPORT: {args.report}")
    print("Production model bundles were not modified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
