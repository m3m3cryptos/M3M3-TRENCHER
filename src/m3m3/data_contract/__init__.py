"""Foundational V1 contracts for future M3M3 collection and ML rebuilding."""
from .features import (
    CORE_FEATURE_NAMES,
    FEATURE_CONTRACT_HASH,
    FEATURE_CONTRACT_ID,
    FEATURE_REGISTRY,
    FeatureDefinition,
    FeatureRole,
    contract_hash,
    contract_manifest,
)
from .normalized import (
    NORMALIZATION_SCHEMA_VERSION,
    NormalizedObservationV1,
    ObservationIdentity,
    ObservationProvenance,
    ObservationTimes,
)
from .observation import Availability, ObservationValue, derive_core_features
from .quality import QualityState, QualityThresholds, evaluate_data_quality

__all__ = [
    "Availability", "CORE_FEATURE_NAMES", "FEATURE_CONTRACT_HASH", "FEATURE_CONTRACT_ID",
    "FEATURE_REGISTRY", "FeatureDefinition", "FeatureRole", "NORMALIZATION_SCHEMA_VERSION",
    "NormalizedObservationV1", "ObservationIdentity", "ObservationProvenance", "ObservationTimes",
    "ObservationValue", "QualityState", "QualityThresholds", "contract_hash", "contract_manifest",
    "derive_core_features", "evaluate_data_quality",
]
