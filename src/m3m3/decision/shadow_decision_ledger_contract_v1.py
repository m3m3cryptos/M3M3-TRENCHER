"""Versioned, semantic contracts for the shadow decision ledger."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import json
import math
import re
from types import MappingProxyType
from typing import Any, Mapping

from .decision_contract_v1 import DecisionV1
from .materializers.signal_materialization_v1 import SignalMaterializationResultV1
from .risk_contract_v1 import RiskDecisionV1, RiskGateInputV1
from .signal_contract_v1 import SignalFusionInputV1, SignalFusionResultV1, canonical_digest, canonical_utc


SHADOW_DECISION_LEDGER_SCHEMA_V1 = "m3m3-shadow-decision-ledger-entry/v1"
SHADOW_DECISION_LEDGER_POLICY_V1 = "m3m3-shadow-decision-ledger-policy/v1"
GENESIS_HASH_V1 = "0" * 64


class ShadowDecisionLedgerContradictionCodeV1(str, Enum):
    LOGICAL_IDENTITY_PAYLOAD_MISMATCH = "LOGICAL_IDENTITY_PAYLOAD_MISMATCH"
    CAUSAL_PARENT_MISSING = "CAUSAL_PARENT_MISSING"


class ShadowDecisionLedgerContradictionV1(ValueError):
    def __init__(self, code: ShadowDecisionLedgerContradictionCodeV1, entry_id: str):
        self.code = code
        self.entry_id = entry_id
        super().__init__(f"{code.value}:{entry_id}")


class ShadowDecisionReplayStatusV1(str, Enum):
    MATCH = "MATCH"
    DIVERGED = "DIVERGED"
    MISSING_INPUT = "MISSING_INPUT"


class ShadowDecisionLedgerVerificationStatusV1(str, Enum):
    VALID = "VALID"
    INVALID = "INVALID"


class ShadowDecisionLedgerVerificationCodeV1(str, Enum):
    VALID = "VALID"
    SCHEMA_INVALID = "SCHEMA_INVALID"
    HEAD_MISSING = "HEAD_MISSING"
    HEAD_MISMATCH = "HEAD_MISMATCH"
    SEQUENCE_GAP = "SEQUENCE_GAP"
    PREVIOUS_HASH_MISMATCH = "PREVIOUS_HASH_MISMATCH"
    ENTRY_HASH_MISMATCH = "ENTRY_HASH_MISMATCH"
    DUPLICATE_ID = "DUPLICATE_ID"
    DUPLICATE_HASH = "DUPLICATE_HASH"
    ROW_PAYLOAD_MISMATCH = "ROW_PAYLOAD_MISMATCH"


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


def _sha(value: str, name: str) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError(f"{name} must be lowercase SHA-256")
    return value


def _strings(values: tuple[str, ...] | list[str], name: str) -> tuple[str, ...]:
    result = tuple(sorted(set(values)))
    if any(not isinstance(value, str) or not value.strip() for value in result):
        raise ValueError(f"{name} values must be nonempty strings")
    return result


def _versions(values: Mapping[str, str], name: str) -> Mapping[str, str]:
    result = dict(values)
    if any(not isinstance(key, str) or not key.strip() or not isinstance(value, str)
           or not value.strip() for key, value in result.items()):
        raise ValueError(f"{name} must map nonempty strings to nonempty strings")
    return MappingProxyType(dict(sorted(result.items())))


@dataclass(frozen=True)
class ShadowDecisionLedgerContentV1:
    ledger_entry_id: str
    chain: str
    network: str
    token_address: str
    evaluation_id: str
    evaluated_at_utc: str
    materialization_digest: str
    fusion_input_digest: str
    fusion_result_digest: str
    decision_digest: str
    risk_input_digest: str
    risk_policy_digest: str
    risk_decision_digest: str
    analytical_decision: str
    risk_decision: str
    aggregate_score: float | None
    decision_probability: float
    decision_confidence: float
    coverage_ratio: float
    risk_reflex_codes: tuple[str, ...]
    risk_blocking_codes: tuple[str, ...]
    risk_defer_codes: tuple[str, ...]
    decision_reason_codes: tuple[str, ...]
    risk_flags: tuple[str, ...]
    missing_required: tuple[str, ...]
    optional_missing: tuple[str, ...]
    materialization_policy_version: str
    fusion_policy_version: str
    decision_policy_version: str
    risk_policy_version: str
    source_versions: Mapping[str, str]
    adapter_versions: Mapping[str, str]
    causal_parent_ids: tuple[str, ...] = ()
    replayable: bool = True
    shadow_only: bool = True
    schema_version: str = SHADOW_DECISION_LEDGER_SCHEMA_V1
    risk_context_status: str = "COMPLETE_RISK_CONTEXT"
    risk_missing_fields: tuple[str, ...] = ()
    risk_context_id: str | None = None
    risk_context_available_at_utc: str | None = None
    risk_context_source_version: str | None = None
    probability_kind: str = "UNCALIBRATED_PROXY"
    component_scores: Mapping[str, float | None] = field(default_factory=dict)
    component_contributions: Mapping[str, float] = field(default_factory=dict)
    component_details: Mapping[str, Any] = field(default_factory=dict)
    effective_weight_sum: float = 0.0
    fusion_policy_digest: str | None = None
    evidence_manifest: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        _sha(self.ledger_entry_id, "ledger_entry_id")
        for name in (
            "chain", "network", "token_address", "evaluation_id",
            "analytical_decision", "risk_decision", "materialization_policy_version",
            "fusion_policy_version", "decision_policy_version", "risk_policy_version",
        ):
            _text(getattr(self, name), name)
        object.__setattr__(self, "chain", self.chain.lower())
        object.__setattr__(self, "network", self.network.lower())
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))
        for name in (
            "materialization_digest", "fusion_input_digest", "fusion_result_digest",
            "decision_digest", "risk_input_digest", "risk_policy_digest",
            "risk_decision_digest",
        ):
            _sha(getattr(self, name), name)
        for name in ("decision_probability", "decision_confidence", "coverage_ratio"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or not math.isfinite(float(value)) or not 0 <= float(value) <= 1:
                raise ValueError(f"{name} must be finite and between zero and one")
            object.__setattr__(self, name, float(value))
        if self.aggregate_score is not None:
            if isinstance(self.aggregate_score, bool) or not isinstance(
                self.aggregate_score, (int, float)
            ) or not math.isfinite(float(self.aggregate_score)):
                raise ValueError("aggregate_score must be finite or null")
            object.__setattr__(self, "aggregate_score", float(self.aggregate_score))
        for name in (
            "risk_reflex_codes", "risk_blocking_codes", "risk_defer_codes",
            "decision_reason_codes", "risk_flags", "missing_required",
            "optional_missing", "causal_parent_ids",
        ):
            object.__setattr__(self, name, _strings(getattr(self, name), name))
        for parent in self.causal_parent_ids:
            _sha(parent, "causal_parent_id")
        object.__setattr__(self, "source_versions", _versions(
            self.source_versions, "source_versions",
        ))
        object.__setattr__(self, "adapter_versions", _versions(
            self.adapter_versions, "adapter_versions",
        ))
        if type(self.replayable) is not bool or type(self.shadow_only) is not bool:
            raise ValueError("ledger booleans must be explicit")
        if not self.shadow_only:
            raise ValueError("V6.7.4 ledger entries must be shadow-only")
        if self.risk_context_status not in {
            "COMPLETE_RISK_CONTEXT", "INCOMPLETE_RISK_CONTEXT",
        }:
            raise ValueError("unsupported risk context status")
        object.__setattr__(self, "risk_missing_fields", _strings(
            self.risk_missing_fields, "risk_missing_fields",
        ))
        if self.risk_context_status == "COMPLETE_RISK_CONTEXT":
            if self.risk_missing_fields:
                raise ValueError("complete risk context cannot declare missing fields")
        else:
            if not self.risk_missing_fields or self.risk_context_id is None:
                raise ValueError("incomplete risk context requires missing fields and identity")
            _sha(self.risk_context_id, "risk_context_id")
            if self.risk_context_available_at_utc is None:
                raise ValueError("incomplete risk context availability required")
            object.__setattr__(self, "risk_context_available_at_utc", canonical_utc(
                self.risk_context_available_at_utc
            ))
            _text(self.risk_context_source_version, "risk_context_source_version")
        if self.schema_version != SHADOW_DECISION_LEDGER_SCHEMA_V1:
            raise ValueError("unsupported shadow decision ledger schema")
        if self.probability_kind != "UNCALIBRATED_PROXY":
            raise ValueError("unsupported probability kind")
        scores = dict(self.component_scores or {})
        contributions = dict(self.component_contributions or {})
        details = json.loads(json.dumps(
            dict(self.component_details or {}), sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        ))
        for name, value in scores.items():
            if value is not None and (isinstance(value, bool) or not isinstance(value, (int, float))
                                      or not math.isfinite(float(value))):
                raise ValueError(f"component score {name} must be finite or null")
            scores[name] = None if value is None else float(value)
        for name, value in contributions.items():
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
                raise ValueError(f"component contribution {name} must be finite")
            contributions[name] = float(value)
        if isinstance(self.effective_weight_sum, bool) or not isinstance(
            self.effective_weight_sum, (int, float)
        ) or not math.isfinite(float(self.effective_weight_sum)) or self.effective_weight_sum < 0:
            raise ValueError("effective_weight_sum must be finite and nonnegative")
        object.__setattr__(self, "component_scores", MappingProxyType(dict(sorted(scores.items()))))
        object.__setattr__(self, "component_contributions", MappingProxyType(dict(sorted(contributions.items()))))
        object.__setattr__(self, "component_details", MappingProxyType(dict(sorted(details.items()))))
        object.__setattr__(self, "effective_weight_sum", float(self.effective_weight_sum))
        if self.fusion_policy_digest is not None:
            _sha(self.fusion_policy_digest, "fusion_policy_digest")
        if self.evidence_manifest is not None:
            manifest = dict(self.evidence_manifest)
            if canonical_digest(manifest["materialization"]) != self.materialization_digest:
                raise ValueError("decision input manifest materialization mismatch")
            object.__setattr__(self, "evidence_manifest", MappingProxyType(manifest))
        if self.ledger_entry_id != self.calculated_ledger_entry_id:
            raise ValueError("ledger entry identity mismatch")

    @property
    def calculated_ledger_entry_id(self) -> str:
        return canonical_digest({
            "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
            "evaluation_id": self.evaluation_id,
            "identity": {
                "chain": self.chain, "network": self.network,
                "token_address": self.token_address,
            },
            "decision_digest": self.decision_digest,
            "risk_decision_digest": self.risk_decision_digest,
        })

    def to_dict(self) -> dict[str, Any]:
        result = {
            "schema_version": self.schema_version,
            "identity": {
                "ledger_entry_id": self.ledger_entry_id, "chain": self.chain,
                "network": self.network, "token_address": self.token_address,
                "evaluation_id": self.evaluation_id,
                "evaluated_at_utc": self.evaluated_at_utc,
            },
            "stage_digests": {
                "materialization_digest": self.materialization_digest,
                "fusion_input_digest": self.fusion_input_digest,
                "fusion_result_digest": self.fusion_result_digest,
                "decision_digest": self.decision_digest,
                "risk_input_digest": self.risk_input_digest,
                "risk_policy_digest": self.risk_policy_digest,
                "risk_decision_digest": self.risk_decision_digest,
            },
            "decisions": {
                "analytical_decision": self.analytical_decision,
                "risk_decision": self.risk_decision,
            },
            "meta": {
                "aggregate_score": self.aggregate_score,
                "decision_probability": self.decision_probability,
                "probability_kind": self.probability_kind,
                "decision_confidence": self.decision_confidence,
                "coverage_ratio": self.coverage_ratio,
                "risk_reflex_codes": list(self.risk_reflex_codes),
                "risk_blocking_codes": list(self.risk_blocking_codes),
                "risk_defer_codes": list(self.risk_defer_codes),
                "decision_reason_codes": list(self.decision_reason_codes),
                "risk_flags": list(self.risk_flags),
                "missing_required": list(self.missing_required),
                "optional_missing": list(self.optional_missing),
                "component_scores": dict(self.component_scores),
                "component_contributions": dict(self.component_contributions),
                "component_details": dict(self.component_details),
                "effective_weight_sum": self.effective_weight_sum,
            },
            "provenance": {
                "materialization_policy_version": self.materialization_policy_version,
                "fusion_policy_version": self.fusion_policy_version,
                "decision_policy_version": self.decision_policy_version,
                "risk_policy_version": self.risk_policy_version,
                "source_versions": dict(self.source_versions),
                "adapter_versions": dict(self.adapter_versions),
                "fusion_policy_digest": self.fusion_policy_digest,
            },
            "causal_parent_ids": list(self.causal_parent_ids),
            "replayable": self.replayable,
            "shadow_only": self.shadow_only,
        }
        if self.risk_context_status == "INCOMPLETE_RISK_CONTEXT":
            result["meta"]["risk_missing_fields"] = list(self.risk_missing_fields)
            result["provenance"]["risk_context"] = {
                "status": self.risk_context_status,
                "context_id": self.risk_context_id,
                "available_at_utc": self.risk_context_available_at_utc,
                "source_version": self.risk_context_source_version,
            }
        if self.evidence_manifest is not None:
            result["provenance"]["evidence_manifest"] = dict(self.evidence_manifest)
        return result

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "ShadowDecisionLedgerContentV1":
        identity = value["identity"]
        digests = value["stage_digests"]
        decisions = value["decisions"]
        meta = value["meta"]
        provenance = value["provenance"]
        risk_context = provenance.get("risk_context", {})
        return cls(
            identity["ledger_entry_id"], identity["chain"], identity["network"],
            identity["token_address"], identity["evaluation_id"],
            identity["evaluated_at_utc"], digests["materialization_digest"],
            digests["fusion_input_digest"], digests["fusion_result_digest"],
            digests["decision_digest"], digests["risk_input_digest"],
            digests["risk_policy_digest"], digests["risk_decision_digest"],
            decisions["analytical_decision"], decisions["risk_decision"],
            meta.get("aggregate_score"), meta["decision_probability"],
            meta["decision_confidence"], meta["coverage_ratio"],
            tuple(meta["risk_reflex_codes"]), tuple(meta["risk_blocking_codes"]),
            tuple(meta["risk_defer_codes"]), tuple(meta["decision_reason_codes"]),
            tuple(meta["risk_flags"]), tuple(meta["missing_required"]),
            tuple(meta["optional_missing"]), provenance["materialization_policy_version"],
            provenance["fusion_policy_version"], provenance["decision_policy_version"],
            provenance["risk_policy_version"], provenance.get("source_versions", {}),
            provenance.get("adapter_versions", {}), tuple(value.get("causal_parent_ids", ())),
            value.get("replayable", True), value.get("shadow_only", True),
            value.get("schema_version", SHADOW_DECISION_LEDGER_SCHEMA_V1),
            risk_context.get("status", "COMPLETE_RISK_CONTEXT"),
            tuple(meta.get("risk_missing_fields", ())),
            risk_context.get("context_id"), risk_context.get("available_at_utc"),
            risk_context.get("source_version"),
            meta.get("probability_kind", "UNCALIBRATED_PROXY"),
            meta.get("component_scores", {}), meta.get("component_contributions", {}),
            meta.get("component_details", {}), meta.get("effective_weight_sum", 0.0),
            provenance.get("fusion_policy_digest"),
            provenance.get("evidence_manifest"),
        )


@dataclass(frozen=True)
class ShadowDecisionLedgerEntryV1:
    content: ShadowDecisionLedgerContentV1
    sequence: int
    created_at_utc: str
    previous_entry_hash: str
    entry_hash: str

    def __post_init__(self) -> None:
        if not isinstance(self.content, ShadowDecisionLedgerContentV1):
            raise ValueError("validated ledger content required")
        if type(self.sequence) is not int or self.sequence < 1:
            raise ValueError("ledger sequence must be positive")
        object.__setattr__(self, "created_at_utc", canonical_utc(self.created_at_utc))
        _sha(self.previous_entry_hash, "previous_entry_hash")
        _sha(self.entry_hash, "entry_hash")
        if self.entry_hash != self.calculated_entry_hash:
            raise ValueError("ledger entry hash mismatch")

    @property
    def ledger_entry_id(self) -> str:
        return self.content.ledger_entry_id

    @property
    def calculated_entry_hash(self) -> str:
        return canonical_digest({
            "chain_scope": "GLOBAL_APPEND_ORDER_V1",
            "sequence": self.sequence,
            "previous_entry_hash": self.previous_entry_hash,
            "content": self.content.to_dict(),
        })

    @classmethod
    def seal(
        cls, content: ShadowDecisionLedgerContentV1, *, sequence: int,
        created_at_utc: str, previous_entry_hash: str,
    ) -> "ShadowDecisionLedgerEntryV1":
        provisional = cls.__new__(cls)
        object.__setattr__(provisional, "content", content)
        object.__setattr__(provisional, "sequence", sequence)
        object.__setattr__(provisional, "created_at_utc", canonical_utc(created_at_utc))
        object.__setattr__(provisional, "previous_entry_hash", previous_entry_hash)
        object.__setattr__(provisional, "entry_hash", "")
        return cls(content, sequence, created_at_utc, previous_entry_hash,
                   provisional.calculated_entry_hash)

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.content.to_dict(),
            "ledger": {
                "sequence": self.sequence, "created_at_utc": self.created_at_utc,
                "previous_entry_hash": self.previous_entry_hash,
                "entry_hash": self.entry_hash,
                "chain_scope": "GLOBAL_APPEND_ORDER_V1",
            },
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"),
                          ensure_ascii=True, allow_nan=False)

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "ShadowDecisionLedgerEntryV1":
        content = ShadowDecisionLedgerContentV1.from_dict(value)
        ledger = value["ledger"]
        if ledger.get("chain_scope") != "GLOBAL_APPEND_ORDER_V1":
            raise ValueError("unsupported ledger chain scope")
        return cls(content, ledger["sequence"], ledger["created_at_utc"],
                   ledger["previous_entry_hash"], ledger["entry_hash"])


def build_shadow_decision_ledger_content_v1(
    *, materialization: SignalMaterializationResultV1,
    fusion_input: SignalFusionInputV1, fusion_result: SignalFusionResultV1,
    decision: DecisionV1, risk_input: RiskGateInputV1,
    risk_decision: RiskDecisionV1, risk_policy_digest: str,
    causal_parent_ids: tuple[str, ...] = (),
    evidence_manifest: Mapping[str, Any] | None = None,
) -> ShadowDecisionLedgerContentV1:
    """Build the compact semantic payload without runtime observability fields."""
    identity = materialization.identity
    expected = (identity.chain, identity.network, identity.token_address)
    for observed in (
        (fusion_input.chain, fusion_input.network, fusion_input.token_address),
        (fusion_result.identity.chain, fusion_result.identity.network,
         fusion_result.identity.token_address),
        (decision.chain, decision.network, decision.token_address),
        (risk_decision.chain, risk_decision.network, risk_decision.token_address),
    ):
        if observed != expected:
            raise ValueError("ledger pipeline identity mismatch")
    if len({fusion_input.evaluation_id, fusion_result.identity.evaluation_id,
            decision.evaluation_id, risk_decision.evaluation_id}) != 1:
        raise ValueError("ledger evaluation identity mismatch")
    if len({materialization.evaluated_at_utc, fusion_input.observed_at_utc,
            fusion_result.identity.evaluated_at_utc, decision.evaluated_at_utc,
            risk_input.evaluated_at_utc, risk_decision.evaluated_at_utc}) != 1:
        raise ValueError("ledger evaluation timestamp mismatch")
    fusion_result.validate_digest()
    decision.validate_digest()
    risk_decision.validate_digest()
    if fusion_input.input_digest != fusion_result.provenance.input_digest:
        raise ValueError("ledger fusion input provenance mismatch")
    if fusion_result.provenance.result_digest != decision.source_fusion_digest:
        raise ValueError("ledger decision provenance mismatch")
    if decision.decision_digest != risk_decision.source_decision_digest:
        raise ValueError("ledger risk source decision mismatch")
    if risk_input.input_digest != risk_decision.input_digest:
        raise ValueError("ledger risk input provenance mismatch")
    if risk_policy_digest != risk_decision.policy_digest:
        raise ValueError("ledger risk policy provenance mismatch")
    source_versions = {
        key: value for key, value in materialization.source_versions.items()
        if key.startswith("source:")
    }
    adapter_versions = {
        key: value for key, value in fusion_input.source_versions.items()
        if key.startswith("adapter:") or key == "orchestrator"
    }
    entry_id = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": decision.evaluation_id,
        "identity": {"chain": decision.chain, "network": decision.network,
                     "token_address": decision.token_address},
        "decision_digest": decision.decision_digest,
        "risk_decision_digest": risk_decision.risk_decision_digest,
    })
    return ShadowDecisionLedgerContentV1(
        entry_id, decision.chain, decision.network, decision.token_address,
        decision.evaluation_id, decision.evaluated_at_utc,
        materialization.materialization_digest, fusion_input.input_digest,
        fusion_result.provenance.result_digest, decision.decision_digest,
        risk_input.input_digest, risk_policy_digest,
        risk_decision.risk_decision_digest, decision.decision.value,
        risk_decision.decision.value, decision.aggregate_score,
        decision.probability, decision.confidence, decision.coverage_ratio,
        tuple(code.value for code in risk_decision.reflex_codes),
        tuple(code.value for code in risk_decision.blocking_codes),
        tuple(code.value for code in risk_decision.defer_codes),
        tuple(code.value for code in decision.reason_codes),
        tuple(code.value for code in decision.risk_flags),
        decision.missing_required, decision.missing_optional,
        materialization.materialization_version,
        fusion_result.provenance.policy_version, decision.policy_version,
        risk_decision.policy_version, source_versions, adapter_versions,
        causal_parent_ids,
        risk_context_status=risk_input.context_status.value,
        risk_missing_fields=tuple(value.value for value in risk_input.missing_fields),
        risk_context_id=risk_input.context_id,
        risk_context_available_at_utc=risk_input.context_available_at_utc,
        risk_context_source_version=risk_input.context_source_version,
        probability_kind=decision.probability_kind,
        component_scores={name: result.score for name, result in fusion_result.components.items()},
        component_contributions=fusion_result.component_contributions,
        component_details={name: result.to_dict() for name, result in fusion_result.components.items()},
        effective_weight_sum=fusion_result.effective_weight_sum,
        fusion_policy_digest=fusion_result.provenance.policy_digest,
        evidence_manifest=evidence_manifest,
    )


@dataclass(frozen=True)
class ShadowDecisionReplayReportV1:
    status: ShadowDecisionReplayStatusV1
    ledger_entry_id: str
    expected_digests: Mapping[str, str]
    actual_digests: Mapping[str, str]
    divergent_stages: tuple[str, ...]
    missing_inputs: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "expected_digests", _versions(
            self.expected_digests, "expected_digests",
        ))
        object.__setattr__(self, "actual_digests", _versions(
            self.actual_digests, "actual_digests",
        ))
        object.__setattr__(self, "divergent_stages", _strings(
            self.divergent_stages, "divergent_stages",
        ))
        object.__setattr__(self, "missing_inputs", _strings(
            self.missing_inputs, "missing_inputs",
        ))


@dataclass(frozen=True)
class ShadowDecisionLedgerVerificationV1:
    status: ShadowDecisionLedgerVerificationStatusV1
    codes: tuple[ShadowDecisionLedgerVerificationCodeV1, ...]
    entries_verified: int
    head_sequence: int
    head_entry_hash: str
    verify_ms: float


__all__ = [
    "GENESIS_HASH_V1", "SHADOW_DECISION_LEDGER_POLICY_V1",
    "SHADOW_DECISION_LEDGER_SCHEMA_V1", "ShadowDecisionLedgerContentV1",
    "ShadowDecisionLedgerContradictionCodeV1", "ShadowDecisionLedgerContradictionV1",
    "ShadowDecisionLedgerEntryV1", "ShadowDecisionLedgerVerificationCodeV1",
    "ShadowDecisionLedgerVerificationStatusV1", "ShadowDecisionLedgerVerificationV1",
    "ShadowDecisionReplayReportV1", "ShadowDecisionReplayStatusV1",
    "build_shadow_decision_ledger_content_v1",
]
