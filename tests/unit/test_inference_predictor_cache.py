from __future__ import annotations

import m3m3.ml.inference.predictor as predictor


class _FakeModel:
    def predict_proba(self, frame):
        return [[0.8, 0.2]]


class _FakeCalibrator:
    def predict_proba(self, values):
        return [[0.7, 0.3]]


def test_load_model_bundle_is_cached(monkeypatch, tmp_path):
    predictor.load_model_bundle.cache_clear()
    calls = []

    def fake_load(path):
        calls.append(path)
        return {"features": ["market_cap"], "model": _FakeModel(), "calibrator": _FakeCalibrator()}

    monkeypatch.setattr(predictor.joblib, "load", fake_load)
    monkeypatch.setattr(predictor, "TRAINING_DIR", tmp_path)

    first = predictor.load_model_bundle(300)
    second = predictor.load_model_bundle(300)
    other = predictor.load_model_bundle(600)

    assert first is second
    assert first is not other
    assert len(calls) == 2
    assert predictor.load_model_bundle.cache_info().hits == 1

    predictor.load_model_bundle.cache_clear()
