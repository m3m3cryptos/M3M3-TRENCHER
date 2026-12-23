"""Temporal-integrity contracts for the canonical training boundary."""
import json

import pandas as pd

from m3m3.ml.training import engine


def test_training_loader_retains_mixed_historical_timestamps(tmp_path, monkeypatch):
    dataset_path = tmp_path / "dataset.json"
    labels_path = tmp_path / "labels.json"
    rows = [
        {"snapshot_id": 3, "timestamp": "2026-09-13T06:23:17.882600", "market_cap": 300.0},
        {"snapshot_id": 1, "timestamp": "2026-09-13T03:52:49.527051", "market_cap": 100.0},
        {"snapshot_id": 4, "timestamp": "2026-09-13 06:58:10.347607", "market_cap": 400.0},
        {"snapshot_id": 2, "timestamp": "2026-09-13 04:34:20.200000", "market_cap": 200.0},
    ]
    labels = [
        {"snapshot_id": row["snapshot_id"], "future_300s_available": 1, "future_300s_hit_20pct": 0}
        for row in rows
    ]
    dataset_path.write_text(json.dumps({"rows": rows}), encoding="utf-8")
    labels_path.write_text(json.dumps({"rows": labels}), encoding="utf-8")
    monkeypatch.setattr(engine, "DATASET", dataset_path)
    monkeypatch.setattr(engine, "LABELS", labels_path)

    loaded, target = engine.load(300)

    assert target == "future_300s_hit_20pct"
    assert len(loaded) == 4
    assert loaded["timestamp"].is_monotonic_increasing
    assert loaded["snapshot_id"].tolist() == [1, 2, 3, 4]


def test_training_split_enforces_embargo_between_chronological_partitions():
    timestamps = pd.date_range("2026-01-01", periods=40, freq="h")
    frame = pd.DataFrame({"snapshot_id": range(40), "timestamp": timestamps})
    embargo_seconds = 1_800

    train, validation, test, summary = engine.split(frame, embargo_seconds)

    first_boundary = pd.Timestamp(summary["raw_boundary_1"])
    second_boundary = pd.Timestamp(summary["raw_boundary_2"])
    embargo = pd.Timedelta(seconds=embargo_seconds)
    assert train["timestamp"].max() <= first_boundary - embargo
    assert validation["timestamp"].min() > first_boundary + embargo
    assert validation["timestamp"].max() <= second_boundary - embargo
    assert test["timestamp"].min() > second_boundary + embargo
    split_ids = [set(part["snapshot_id"]) for part in (train, validation, test)]
    assert not (split_ids[0] & split_ids[1])
    assert not (split_ids[0] & split_ids[2])
    assert not (split_ids[1] & split_ids[2])
