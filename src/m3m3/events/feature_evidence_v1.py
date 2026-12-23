"""Point-in-time contracts for live feature evidence acquisition.

The contracts are descriptive.  They do not score, calibrate, gate a trading
decision, or turn unavailable evidence into a numeric zero.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from types import MappingProxyType
from typing import Any, Mapping

from m3m3.events.wallet_v1 import utc_timestamp


SCHEMA_VERSION = "m3m3-feature-evidence-snapshot/v1"
POLICY_VERSION = "m3m3-live-evidence-acquisition-policy/v1"
COMPONENTS = frozenset({
    "wallet", "holder", "developer", "lineage", "migration", "activity", "security",
})
AVAILABILITY = frozenset({"PENDING", "AVAILABLE", "PARTIAL", "MISSING", "DEGRADED"})
CACHE_OBSERVATION_REUSED = "CACHE_OBSERVATION_REUSED"
LEGACY_HISTORY_REFERENCE = "source-history:"
RPC_HISTORY_REFERENCE = "rpc-history:"


def acquired_decision_values_v1(source: str, values: Mapping[str, Any]) -> dict[str, Any]:
    diagnostics = {"gmgn_provenance", "gmgn_provider_fields", "gmgn_wallet_tags", "gmgn_security",
                   "provider_disagreements", "provider_reported_history", "gmgn_funding_relation"}
    if source.startswith("solana_rpc_"):
        diagnostics.update(("observed_at_utc", "evidence_source", "evidence_freshness", "cache_age_seconds"))
    return {key: value for key, value in values.items() if key not in diagnostics}


def canonical_json(value: Any) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        allow_nan=False,
    )


def digest(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class FeatureEvidenceSnapshotV1:
    component_name: str
    chain: str
    network: str
    token_address: str
    evaluated_at_utc: str
    observed_at_utc: str
    materialized_at_utc: str
    source_cutoff_utc: str
    source: str
    provider: str
    source_identity: str
    availability: str
    quality: float
    normalized_feature_values: Mapping[str, Any] = field(default_factory=dict)
    raw_evidence_references: tuple[str, ...] = ()
    reason_codes: tuple[str, ...] = ()
    acquisition_id: str = ""
    policy_version: str = POLICY_VERSION
    schema_version: str = SCHEMA_VERSION
    snapshot_id: str = ""

    def __post_init__(self) -> None:
        if self.component_name not in COMPONENTS:
            raise ValueError("unsupported feature evidence component")
        if self.availability not in AVAILABILITY:
            raise ValueError("unsupported feature evidence availability")
        for name in (
            "chain", "network", "token_address", "source", "provider",
            "source_identity", "acquisition_id", "policy_version",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or value != value.strip():
                raise ValueError(f"{name} must be a nonempty trimmed string")
        if isinstance(self.quality, bool) or not isinstance(self.quality, (int, float)):
            raise ValueError("quality must be numeric")
        quality = float(self.quality)
        if not 0 <= quality <= 1:
            raise ValueError("quality must be between zero and one")
        object.__setattr__(self, "quality", quality)
        for name in (
            "evaluated_at_utc", "observed_at_utc", "materialized_at_utc",
            "source_cutoff_utc",
        ):
            object.__setattr__(self, name, utc_timestamp(getattr(self, name)))
        if self.observed_at_utc > self.evaluated_at_utc:
            raise ValueError("future evidence observed after evaluation")
        if self.source_cutoff_utc > self.evaluated_at_utc:
            raise ValueError("future source cutoff after evaluation")
        if self.materialized_at_utc < self.observed_at_utc:
            raise ValueError("materialization precedes observation")
        values = dict(self.normalized_feature_values)
        canonical_json(values)
        object.__setattr__(self, "normalized_feature_values", MappingProxyType(values))
        references = tuple(sorted(set(self.raw_evidence_references)))
        reasons = tuple(sorted(set(self.reason_codes)))
        if any(not isinstance(value, str) or not value.strip() for value in (*references, *reasons)):
            raise ValueError("evidence references and reasons must be nonempty strings")
        object.__setattr__(self, "raw_evidence_references", references)
        object.__setattr__(self, "reason_codes", reasons)
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported feature evidence schema")
        expected = digest(self.semantic_dict())
        if self.snapshot_id and self.snapshot_id != expected:
            raise ValueError("feature evidence snapshot digest mismatch")
        object.__setattr__(self, "snapshot_id", expected)

    def semantic_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "policy_version": self.policy_version,
            "component_name": self.component_name,
            "chain": self.chain,
            "network": self.network,
            "token_address": self.token_address,
            "evaluated_at_utc": self.evaluated_at_utc,
            "observed_at_utc": self.observed_at_utc,
            "materialized_at_utc": self.materialized_at_utc,
            "source_cutoff_utc": self.source_cutoff_utc,
            "source": self.source,
            "provider": self.provider,
            "source_identity": self.source_identity,
            "availability": self.availability,
            "quality": self.quality,
            "raw_evidence_references": list(self.raw_evidence_references),
            "normalized_feature_values": dict(self.normalized_feature_values),
            "reason_codes": list(self.reason_codes),
            "acquisition_id": self.acquisition_id,
        }

    def to_dict(self) -> dict[str, Any]:
        return {**self.semantic_dict(), "snapshot_id": self.snapshot_id}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "FeatureEvidenceSnapshotV1":
        fields = dict(value)
        fields["raw_evidence_references"] = tuple(fields.get("raw_evidence_references", ()))
        fields["reason_codes"] = tuple(fields.get("reason_codes", ()))
        return cls(**fields)


@dataclass(frozen=True)
class CandidateAcquisitionGateV1:
    """Outcome-independent acquisition gate for bounded expensive reads."""

    max_candidates_per_cycle: int = 4
    max_tokens_queued: int = 64
    max_evidence_age_seconds: int = 172800
    require_market_or_activity_evidence: bool = True
    applicable_chains: tuple[str, ...] = ("robinhood", "solana")
    policy_version: str = POLICY_VERSION

    def __post_init__(self) -> None:
        if type(self.max_candidates_per_cycle) is not int or not 1 <= self.max_candidates_per_cycle <= 32:
            raise ValueError("candidate acquisition budget must be 1..32")
        if type(self.max_tokens_queued) is not int or not 1 <= self.max_tokens_queued <= 1024:
            raise ValueError("candidate queue budget must be 1..1024")
        if self.max_tokens_queued < self.max_candidates_per_cycle:
            raise ValueError("candidate queue cannot be smaller than the cycle budget")
        if (type(self.max_evidence_age_seconds) is not int
                or not 60 <= self.max_evidence_age_seconds <= 604800):
            raise ValueError("max evidence age must be 60..604800 seconds")
        chains = tuple(sorted(set(self.applicable_chains)))
        if not chains or any(value not in {"robinhood", "solana"} for value in chains):
            raise ValueError("candidate acquisition chain set is invalid")
        object.__setattr__(self, "applicable_chains", chains)

    @property
    def policy_digest(self) -> str:
        return digest({
            "policy_version": self.policy_version,
            "max_candidates_per_cycle": self.max_candidates_per_cycle,
            "max_tokens_queued": self.max_tokens_queued,
            "max_evidence_age_seconds": self.max_evidence_age_seconds,
            "require_market_or_activity_evidence": self.require_market_or_activity_evidence,
            "applicable_chains": list(self.applicable_chains),
        })


__all__ = [
    "AVAILABILITY", "CACHE_OBSERVATION_REUSED", "COMPONENTS", "POLICY_VERSION", "SCHEMA_VERSION",
    "CandidateAcquisitionGateV1", "FeatureEvidenceSnapshotV1", "canonical_json", "digest",
]
