"""Leakage-safe, descriptive V1 calibration dataset contracts.

The word *calibration* names the future consumer.  This module only preserves
durable facts.  It does not create labels, fit models, or change a policy.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import json
import math
import re
from types import MappingProxyType
from typing import Any, Mapping

from .outcome_observation_contract_v1 import OutcomeObservationStatusV1
from .signal_contract_v1 import canonical_digest, canonical_utc
from .signal_policy_v1 import COMPONENT_NAMES


CALIBRATION_DATASET_ROW_SCHEMA_V1 = "m3m3-calibration-dataset-row/v1"
CALIBRATION_DATASET_BUILD_POLICY_V1 = "m3m3-calibration-dataset-build-policy/v1"
CALIBRATION_DATASET_AUDIT_SCHEMA_V1 = "m3m3-calibration-dataset-audit/v1"
DEFAULT_CALIBRATION_HORIZONS_V1 = (300, 600, 1800, 3600, 21600, 86400)
CALIBRATION_ORDERING_V1 = (
    "evaluated_at_utc", "chain", "network", "token_address",
    "ledger_entry_id", "horizon_seconds",
)


class CalibrationDatasetContradictionCodeV1(str, Enum):
    ROW_ID_PAYLOAD_MISMATCH = "ROW_ID_PAYLOAD_MISMATCH"
    JOIN_IDENTITY_MISMATCH = "JOIN_IDENTITY_MISMATCH"
    JOIN_DIGEST_MISMATCH = "JOIN_DIGEST_MISMATCH"
    LEDGER_INVALID = "LEDGER_INVALID"
    POLICY_METADATA_MISMATCH = "POLICY_METADATA_MISMATCH"
    SUPERSEDES_CHAIN_INVALID = "SUPERSEDES_CHAIN_INVALID"
    SUPERSEDES_CHAIN_AMBIGUOUS = "SUPERSEDES_CHAIN_AMBIGUOUS"
    TEMPORAL_SEMANTICS_INVALID = "TEMPORAL_SEMANTICS_INVALID"
    SOURCE_CHANGED_DURING_BUILD = "SOURCE_CHANGED_DURING_BUILD"


class CalibrationDatasetContradictionV1(ValueError):
    def __init__(self, code: CalibrationDatasetContradictionCodeV1, identity: str):
        self.code = code
        self.identity = identity
        super().__init__(f"{code.value}:{identity}")


class CalibrationDatasetAuditStatusV1(str, Enum):
    VALID = "VALID"
    INVALID = "INVALID"


class CalibrationSourceStatusV1(str, Enum):
    AVAILABLE = "AVAILABLE"
    PARTIAL = "PARTIAL"
    MISSING = "MISSING"
    STALE = "STALE"
    INVALID = "INVALID"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    UNKNOWN = "UNKNOWN"


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


def _sha(value: Any, name: str, *, optional: bool = False) -> str | None:
    if optional and value is None:
        return None
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError(f"{name} must be lowercase SHA-256")
    return value


def _ratio(value: Any, name: str, *, optional: bool = False) -> float | None:
    if optional and value is None:
        return None
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(float(value)) or not 0 <= float(value) <= 1):
        raise ValueError(f"{name} must be finite and between zero and one")
    return float(value)


def _freeze(value: Mapping[str, Any]) -> Mapping[str, Any]:
    # Nested values remain JSON-compatible.  The outer mapping cannot be replaced.
    return MappingProxyType(dict(value))


def _canonical_json(value: Mapping[str, Any]) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        allow_nan=False,
    )


@dataclass(frozen=True)
class CalibrationDatasetBuildPolicyV1:
    included_horizons: tuple[int, ...] = DEFAULT_CALIBRATION_HORIZONS_V1
    accepted_outcome_statuses: tuple[str, ...] = tuple(
        status.value for status in OutcomeObservationStatusV1
    )
    chain_scopes: tuple[str, ...] = ()
    network_scopes: tuple[str, ...] = ()
    minimum_coverage_ratio: float | None = None
    include_missing_outcomes: bool = True
    ordering: tuple[str, ...] = CALIBRATION_ORDERING_V1
    row_schema_version: str = CALIBRATION_DATASET_ROW_SCHEMA_V1
    policy_version: str = CALIBRATION_DATASET_BUILD_POLICY_V1

    def __post_init__(self) -> None:
        horizons = tuple(self.included_horizons)
        if not horizons or horizons != tuple(sorted(set(horizons))) or any(
            type(value) is not int or value <= 0 for value in horizons
        ):
            raise ValueError("included horizons must be sorted unique positive integers")
        object.__setattr__(self, "included_horizons", horizons)
        statuses = tuple(sorted(set(self.accepted_outcome_statuses)))
        allowed = {status.value for status in OutcomeObservationStatusV1}
        if not statuses or set(statuses) - allowed:
            raise ValueError("accepted outcome statuses must be supported and nonempty")
        object.__setattr__(self, "accepted_outcome_statuses", statuses)
        for name in ("chain_scopes", "network_scopes"):
            values = tuple(sorted(set(value.lower() for value in getattr(self, name))))
            if any(not value.strip() for value in values):
                raise ValueError(f"{name} values must be nonempty")
            object.__setattr__(self, name, values)
        object.__setattr__(self, "minimum_coverage_ratio", _ratio(
            self.minimum_coverage_ratio, "minimum_coverage_ratio", optional=True,
        ))
        if type(self.include_missing_outcomes) is not bool:
            raise ValueError("include_missing_outcomes must be boolean")
        if tuple(self.ordering) != CALIBRATION_ORDERING_V1:
            raise ValueError("V1 requires canonical dataset ordering")
        if self.row_schema_version != CALIBRATION_DATASET_ROW_SCHEMA_V1:
            raise ValueError("unsupported calibration row schema")
        if self.policy_version != CALIBRATION_DATASET_BUILD_POLICY_V1:
            raise ValueError("unsupported calibration build policy")

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "row_schema_version": self.row_schema_version,
            "included_horizons": list(self.included_horizons),
            "accepted_outcome_statuses": list(self.accepted_outcome_statuses),
            "chain_scopes": list(self.chain_scopes),
            "network_scopes": list(self.network_scopes),
            "minimum_coverage_ratio": self.minimum_coverage_ratio,
            "include_missing_outcomes": self.include_missing_outcomes,
            "ordering": list(self.ordering),
        }

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "CalibrationDatasetBuildPolicyV1":
        return cls(
            tuple(value["included_horizons"]),
            tuple(value["accepted_outcome_statuses"]),
            tuple(value.get("chain_scopes", ())),
            tuple(value.get("network_scopes", ())),
            value.get("minimum_coverage_ratio"),
            value.get("include_missing_outcomes", True),
            tuple(value.get("ordering", CALIBRATION_ORDERING_V1)),
            value.get("row_schema_version", CALIBRATION_DATASET_ROW_SCHEMA_V1),
            value.get("policy_version", CALIBRATION_DATASET_BUILD_POLICY_V1),
        )


@dataclass(frozen=True)
class CalibrationDatasetRowV1:
    dataset_row_id: str
    ledger_entry_id: str
    outcome_observation_id: str
    evaluation_id: str
    chain: str
    network: str
    token_address: str
    evaluated_at_utc: str
    horizon_seconds: int
    features_at_t: Mapping[str, Any]
    outcome_after_t: Mapping[str, Any]
    provenance: Mapping[str, Any]
    schema_version: str = CALIBRATION_DATASET_ROW_SCHEMA_V1
    row_hash: str = ""

    def __post_init__(self) -> None:
        for name in ("ledger_entry_id", "outcome_observation_id"):
            _sha(getattr(self, name), name)
        _text(self.evaluation_id, "evaluation_id")
        object.__setattr__(self, "chain", _text(self.chain, "chain").lower())
        object.__setattr__(self, "network", _text(self.network, "network").lower())
        _text(self.token_address, "token_address")
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))
        if type(self.horizon_seconds) is not int or self.horizon_seconds <= 0:
            raise ValueError("horizon_seconds must be positive")
        if self.schema_version != CALIBRATION_DATASET_ROW_SCHEMA_V1:
            raise ValueError("unsupported calibration dataset row schema")
        for name in ("features_at_t", "outcome_after_t", "provenance"):
            value = getattr(self, name)
            if not isinstance(value, Mapping):
                raise ValueError(f"{name} must be a mapping")
            # Round-trip now to reject non-JSON or NaN values before persistence.
            normalized = json.loads(_canonical_json(dict(value)))
            object.__setattr__(self, name, _freeze(normalized))
        policy_digest = self.provenance.get("dataset_build_policy_digest")
        _sha(policy_digest, "dataset_build_policy_digest")
        calculated_id = self.calculated_dataset_row_id
        if not self.dataset_row_id:
            object.__setattr__(self, "dataset_row_id", calculated_id)
        else:
            _sha(self.dataset_row_id, "dataset_row_id")
            if self.dataset_row_id != calculated_id:
                raise ValueError("dataset row identity mismatch")
        calculated_hash = canonical_digest(self.semantic_dict())
        if not self.row_hash:
            object.__setattr__(self, "row_hash", calculated_hash)
        else:
            _sha(self.row_hash, "row_hash")
            if self.row_hash != calculated_hash:
                raise ValueError("dataset row hash mismatch")

    @property
    def calculated_dataset_row_id(self) -> str:
        return canonical_digest({
            "ledger_entry_id": self.ledger_entry_id,
            "outcome_observation_id": self.outcome_observation_id,
            "dataset_build_policy_digest": self.provenance[
                "dataset_build_policy_digest"
            ],
        })

    @property
    def analytical_decision(self) -> str:
        return str(self.features_at_t["decision"]["analytical_decision"])

    @property
    def risk_decision(self) -> str:
        return str(self.features_at_t["decision"]["risk_decision"])

    @property
    def outcome_status(self) -> str:
        return str(self.outcome_after_t["outcome_status"])

    @property
    def coverage_ratio(self) -> float:
        return float(self.features_at_t["decision"]["coverage_ratio"])

    @property
    def decision_confidence(self) -> float:
        return float(self.features_at_t["decision"]["decision_confidence"])

    def semantic_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "identity": {
                "dataset_row_id": self.dataset_row_id,
                "ledger_entry_id": self.ledger_entry_id,
                "outcome_observation_id": self.outcome_observation_id,
                "evaluation_id": self.evaluation_id,
                "chain": self.chain,
                "network": self.network,
                "token_address": self.token_address,
                "evaluated_at_utc": self.evaluated_at_utc,
                "horizon_seconds": self.horizon_seconds,
            },
            "features_at_T": dict(self.features_at_t),
            "outcome_after_T": dict(self.outcome_after_t),
            "provenance": dict(self.provenance),
        }

    def to_dict(self) -> dict[str, Any]:
        return {**self.semantic_dict(), "integrity": {"row_hash": self.row_hash}}

    def to_json(self) -> str:
        return _canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "CalibrationDatasetRowV1":
        identity = value["identity"]
        return cls(
            identity["dataset_row_id"], identity["ledger_entry_id"],
            identity["outcome_observation_id"], identity["evaluation_id"],
            identity["chain"], identity["network"], identity["token_address"],
            identity["evaluated_at_utc"], identity["horizon_seconds"],
            value["features_at_T"], value["outcome_after_T"], value["provenance"],
            value.get("schema_version", CALIBRATION_DATASET_ROW_SCHEMA_V1),
            value.get("integrity", {}).get("row_hash", ""),
        )


def source_coverage_from_ledger_v1(
    *, missing_required: tuple[str, ...], optional_missing: tuple[str, ...],
    source_versions: Mapping[str, str],
) -> dict[str, str]:
    """Describe only coverage that was durably recorded at decision time."""
    missing = set(missing_required) | set(optional_missing)
    result: dict[str, str] = {}
    for component in COMPONENT_NAMES:
        has_source = any(
            key == f"source:{component}" or key.startswith(f"source:{component}:")
            for key in source_versions
        )
        if component in missing and has_source:
            result[component] = CalibrationSourceStatusV1.PARTIAL.value
        elif component in missing:
            result[component] = CalibrationSourceStatusV1.MISSING.value
        elif has_source:
            result[component] = CalibrationSourceStatusV1.AVAILABLE.value
        else:
            result[component] = CalibrationSourceStatusV1.UNKNOWN.value
    return result


__all__ = [
    "CALIBRATION_DATASET_AUDIT_SCHEMA_V1", "CALIBRATION_DATASET_BUILD_POLICY_V1",
    "CALIBRATION_DATASET_ROW_SCHEMA_V1", "CALIBRATION_ORDERING_V1",
    "DEFAULT_CALIBRATION_HORIZONS_V1", "CalibrationDatasetAuditStatusV1",
    "CalibrationDatasetBuildPolicyV1", "CalibrationDatasetContradictionCodeV1",
    "CalibrationDatasetContradictionV1", "CalibrationDatasetRowV1",
    "CalibrationSourceStatusV1", "source_coverage_from_ledger_v1",
]
