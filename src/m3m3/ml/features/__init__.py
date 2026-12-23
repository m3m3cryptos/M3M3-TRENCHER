"""Canonical feature extraction and ML feature contracts."""

from .adapter import adapter_to_features
from .registry import (
    DERIVED_FEATURES,
    FEATURE_REGISTRY,
    FEATURES,
    FeatureSpec,
    availability_for,
    feature_metadata,
)

__all__ = [
    "adapter_to_features",
    "DERIVED_FEATURES",
    "FEATURE_REGISTRY",
    "FEATURES",
    "FeatureSpec",
    "availability_for",
    "feature_metadata",
]
