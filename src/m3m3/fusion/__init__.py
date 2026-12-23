"""Versioned, source-aware fusion contracts for shadow observations."""

from .v1 import (
    FUSION_POLICY_VERSION,
    FUSION_VERSION,
    FUSION_ANCHOR_SOURCE_IDENTIFIERS,
    GECKO_POOL_SOURCE_IDENTIFIER,
    CanonicalFusedSnapshotV1,
    FusedFeatureValue,
    FusedIdentity,
    FusedProvenance,
    FusedSnapshotCandidate,
    FusedTime,
    FusionPolicyV1,
    SourceObservation,
    SOURCE_PRIORITY,
    fuse_campaign,
    fuse_observations,
)

__all__ = [
    "FUSION_ANCHOR_SOURCE_IDENTIFIERS", "FUSION_POLICY_VERSION", "FUSION_VERSION",
    "GECKO_POOL_SOURCE_IDENTIFIER", "CanonicalFusedSnapshotV1",
    "FusedFeatureValue", "FusedIdentity", "FusedProvenance", "FusedSnapshotCandidate",
    "FusedTime", "FusionPolicyV1", "SOURCE_PRIORITY", "SourceObservation",
    "fuse_campaign", "fuse_observations",
]
