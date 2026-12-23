"""Multi-horizon model inference without trading side effects."""
from __future__ import annotations

import math
from functools import lru_cache
from pathlib import Path
from typing import Any

import joblib
import pandas as pd

from m3m3.core.config import TRAINING_DIR
from m3m3.ml.features import adapter_to_features

HORIZONS = (300, 600, 1800)
MODEL_VERSION = "V3.3.6"


def frame_for_bundle(bundle: dict[str, Any], values: dict[str, Any]) -> pd.DataFrame:
    """Build the exact feature frame expected by a persisted model bundle."""
    features = bundle["features"]
    frame = pd.DataFrame([{key: values.get(key) for key in features}])
    for column in features:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


@lru_cache(maxsize=len(HORIZONS))
def load_model_bundle(horizon: int) -> dict[str, Any]:
    """Load and cache one persisted horizon bundle for the current process."""
    return joblib.load(TRAINING_DIR / "models" / f"trencher_model_v3_{horizon}s.joblib")


def _prediction(bundle: dict[str, Any], values: dict[str, Any]):
    features = bundle["features"]
    frame = frame_for_bundle(bundle, values)
    missing = int(frame.iloc[0].isna().sum())
    raw = float(bundle["model"].predict_proba(frame)[:, 1][0])
    calibrator = bundle.get("calibrator")
    if calibrator is not None:
        z = math.log(max(min(raw, 1 - 1e-6), 1e-6) / max(min(1 - raw, 1 - 1e-6), 1e-6))
        probability = float(calibrator.predict_proba([[z]])[:, 1][0])
    else:
        probability = raw
    return probability, raw, len(features) - missing, len(features)


def predict(obj: dict[str, Any]) -> dict[str, Any]:
    values = adapter_to_features(obj)
    results = {}
    for horizon in HORIZONS:
        results[horizon] = _prediction(load_model_bundle(horizon), values)
    probabilities = {h: results[h][0] for h in HORIZONS}
    present = min(results[h][2] for h in HORIZONS)
    total = results[300][3]
    return {
        "model_version": MODEL_VERSION,
        "probability_5m": probabilities[300], "probability_10m": probabilities[600], "probability_30m": probabilities[1800],
        "meta_rank_score": 0.50 * probabilities[300] + 0.30 * probabilities[600] + 0.20 * probabilities[1800],
        "features_present": present, "features_total": total,
        "inference_diagnostics": {
            "feature_presence_by_horizon": {h: results[h][2] for h in HORIZONS},
            "feature_missing_by_horizon": {h: results[h][3] - results[h][2] for h in HORIZONS},
            "all_required_features_present": present == total,
            "prediction_finite": all(math.isfinite(probabilities[h]) for h in HORIZONS),
        },
    }


# Compatibility aliases for historical scanner tooling.
def _load_model(horizon: int):
    return load_model_bundle(horizon)


def _frame(bundle: dict[str, Any], values: dict[str, Any]) -> pd.DataFrame:
    return frame_for_bundle(bundle, values)
