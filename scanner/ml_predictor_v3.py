#!/usr/bin/env python3
"""Compatibility facade for the canonical multi-horizon inference engine."""
from __future__ import annotations

from m3m3.ml.inference.predictor import *  # noqa: F401,F403
from m3m3.ml.inference.predictor import _prediction, predict


# Historical name retained for callers that imported pred_one directly.
def pred_one(obj, horizon):
    """Predict one horizon using the canonical engine's feature contract."""
    from m3m3.core.config import TRAINING_DIR
    import joblib
    from m3m3.ml.features import adapter_to_features

    bundle = joblib.load(TRAINING_DIR / "models" / f"trencher_model_v3_{horizon}s.joblib")
    probability, raw, present, total = _prediction(bundle, adapter_to_features(obj))
    return probability, raw, present, total, {key: adapter_to_features(obj).get(key) for key in bundle["features"]}


if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path

    parser = argparse.ArgumentParser()
    parser.add_argument("json")
    args = parser.parse_args()
    print(json.dumps(predict(json.loads(Path(args.json).read_text(encoding="utf-8"))), indent=2))
