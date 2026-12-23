"""Compatibility boundary for the historical training entrypoint."""
from m3m3.ml.training import train as canonical_train
from run_training_pipeline_v3 import train


def test_training_entrypoint_delegates_to_canonical_trainer():
    assert train is canonical_train
