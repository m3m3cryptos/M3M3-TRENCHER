"""Typed contracts for the V6.8.1 shadow decision runtime."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
import math
import re
from typing import Any

from .decision_contract_v1 import DecisionV1
from .signal_contract_v1 import canonical_digest, canonical_utc, parse_utc


SHADOW_DECISION_RUNTIME_SCHEMA_V1 = "m3m3-shadow-decision-runtime/v1"
SHADOW_DECISION_TRIGGER_SCHEMA_V1 = "m3m3-shadow-decision-trigger/v1"
SHADOW_DECISION_RUNTIME_POLICY_V1 = "m3m3-shadow-decision-runtime-policy/v1"
MAX_SIGNAL_VALIDITY_SECONDS = 30 * 24 * 60 * 60
# Signed 32-bit settings stay exact across JSON and SQLite.
MAX_RUNTIME_QUEUED_TRIGGERS = 2_147_483_647
SIGNAL_EXPIRATION_REASON_V1 = "SIGNAL_VALIDITY_EXCEEDED"


def validate_signal_validity_seconds_v1(value: int | None) -> None:
    if value is not None and (type(value) is not int or not 1 <= value <= MAX_SIGNAL_VALIDITY_SECONDS):
        raise ValueError(
            f"signal_validity_seconds must be a whole number between 1 and {MAX_SIGNAL_VALIDITY_SECONDS}"
        )


def validate_max_runtime_queued_triggers_v1(value: int | None) -> None:
    if value is not None and (type(value) is not int or not 1 <= value <= MAX_RUNTIME_QUEUED_TRIGGERS):
        raise ValueError(
            f"max_runtime_queued_triggers must be a whole number between 1 and {MAX_RUNTIME_QUEUED_TRIGGERS}"
        )


class ShadowDecisionTriggerKindV1(str, Enum):
    ACTIVITY = "ACTIVITY"
    CANONICAL_TRADE = "CANONICAL_TRADE"
    MARKET_WATCH_TRIGGER = "MARKET_WATCH_TRIGGER"
    LINEAGE_TRANSITION = "LINEAGE_TRANSITION"
    MARKET_SNAPSHOT = "MARKET_SNAPSHOT"
    LIQUIDITY_SNAPSHOT = "LIQUIDITY_SNAPSHOT"
    SOURCE_UPDATE = "SOURCE_UPDATE"
    PERIODIC_REFRESH = "PERIODIC_REFRESH"


class ShadowDecisionPipelineStateV1(str, Enum):
    PENDING = "PENDING"
    MATERIALIZED = "MATERIALIZED"
    FUSED = "FUSED"
    DECIDED = "DECIDED"
    RISK_EVALUATED = "RISK_EVALUATED"
    LEDGER_PENDING = "LEDGER_PENDING"
    LEDGER_COMMITTED = "LEDGER_COMMITTED"
    DEFERRED = "DEFERRED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"
    NOT_ADMITTED_LOAD = "NOT_ADMITTED_LOAD"


class ShadowDecisionFailureCodeV1(str, Enum):
    MISSING_SOURCE = "MISSING_SOURCE"
    STALE_SOURCE = "STALE_SOURCE"
    INVALID_SOURCE = "INVALID_SOURCE"
    IDENTITY_MISMATCH = "IDENTITY_MISMATCH"
    MATERIALIZATION_ERROR = "MATERIALIZATION_ERROR"
    FUSION_ERROR = "FUSION_ERROR"
    DECISION_ERROR = "DECISION_ERROR"
    RISK_ERROR = "RISK_ERROR"
    LEDGER_CONTRADICTION = "LEDGER_CONTRADICTION"
    LEDGER_ERROR = "LEDGER_ERROR"
    INTERNAL_INVARIANT = "INTERNAL_INVARIANT"


class ShadowDecisionHealthWarningCodeV1(str, Enum):
    DECISION_QUEUE_GROWING = "DECISION_QUEUE_GROWING"
    DECISION_NO_PROGRESS = "DECISION_NO_PROGRESS"
    DECISION_RETRY_STORM = "DECISION_RETRY_STORM"
    LEDGER_CONTRADICTION = "LEDGER_CONTRADICTION"
    LEDGER_VERIFY_FAILED = "LEDGER_VERIFY_FAILED"
    SOURCE_STALENESS_HIGH = "SOURCE_STALENESS_HIGH"
    EVALUATION_LATENCY_HIGH = "EVALUATION_LATENCY_HIGH"
    TOKEN_STARVATION = "TOKEN_STARVATION"
    FORBIDDEN_EXECUTION_CAPABILITY = "FORBIDDEN_EXECUTION_CAPABILITY"


class ShadowDecisionAdmissionStateV1(str, Enum):
    WAITING = "WAITING"
    ADMITTED = "ADMITTED"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"
    NOT_ADMITTED_LOAD = "NOT_ADMITTED_LOAD"


class ShadowDecisionRuntimeErrorV1(RuntimeError):
    def __init__(
        self, code: ShadowDecisionFailureCodeV1, *, transient: bool = False,
    ) -> None:
        self.code = ShadowDecisionFailureCodeV1(code)
        self.transient = bool(transient)
        super().__init__(self.code.value)


class ShadowDecisionRuntimeCrashV1(RuntimeError):
    """Test-only crash injection after a durable pipeline boundary."""


class ShadowDecisionRuntimeSafetyErrorV1(RuntimeError):
    """Preflight rejected a non-shadow configuration or capability."""


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


def _sha(value: str, name: str) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError(f"{name} must be lowercase SHA-256")
    return value


@dataclass(frozen=True)
class ShadowDecisionTriggerV1:
    trigger_id: str
    chain: str
    network: str
    token_address: str
    trigger_kind: ShadowDecisionTriggerKindV1
    trigger_identity: str
    evaluated_at_utc: str
    durable_order: int
    source_digest: str
    causal_trigger_ids: tuple[str, ...] = ()
    token_symbol: str | None = None
    schema_version: str = SHADOW_DECISION_TRIGGER_SCHEMA_V1
    history_cut: int | None = None
    market_snapshot_id: str | None = None

    def __post_init__(self) -> None:
        _sha(self.trigger_id, "trigger_id")
        for name in ("chain", "network", "token_address", "trigger_identity"):
            _text(getattr(self, name), name)
        object.__setattr__(self, "chain", self.chain.lower())
        object.__setattr__(self, "network", self.network.lower())
        if not isinstance(self.trigger_kind, ShadowDecisionTriggerKindV1):
            object.__setattr__(self, "trigger_kind", ShadowDecisionTriggerKindV1(
                self.trigger_kind
            ))
        object.__setattr__(self, "evaluated_at_utc", canonical_utc(self.evaluated_at_utc))
        if type(self.durable_order) is not int or self.durable_order < 0:
            raise ValueError("durable_order must be a nonnegative integer")
        _sha(self.source_digest, "source_digest")
        causal = tuple(sorted(set(self.causal_trigger_ids)))
        for value in causal:
            _sha(value, "causal_trigger_id")
        object.__setattr__(self, "causal_trigger_ids", causal)
        if self.token_symbol is not None:
            _text(self.token_symbol, "token_symbol")
        if self.schema_version != SHADOW_DECISION_TRIGGER_SCHEMA_V1:
            raise ValueError("unsupported shadow decision trigger schema")
        if self.history_cut is not None and (type(self.history_cut) is not int or self.history_cut < 0):
            raise ValueError("invalid trigger history cut")
        if self.market_snapshot_id is not None:
            _text(self.market_snapshot_id, "market_snapshot_id")
            if self.history_cut is None:
                raise ValueError("market snapshot requires a trigger history cut")
        if self.trigger_id != self.calculated_trigger_id:
            raise ValueError("shadow decision trigger identity mismatch")

    @property
    def calculated_trigger_id(self) -> str:
        return canonical_digest(self.semantic_payload())

    @property
    def history_selection(self) -> dict[str, int | str]:
        return {
            **({"history_cut": self.history_cut} if self.history_cut is not None else {}),
            **({"market_snapshot_id": self.market_snapshot_id} if self.market_snapshot_id is not None else {}),
        }

    def semantic_payload(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "identity": {
                "chain": self.chain, "network": self.network,
                "token_address": self.token_address,
            },
            "trigger_kind": self.trigger_kind.value,
            "trigger_identity": self.trigger_identity,
            "evaluated_at_utc": self.evaluated_at_utc,
            "durable_order": self.durable_order,
            "source_digest": self.source_digest,
            "causal_trigger_ids": list(self.causal_trigger_ids),
            "token_symbol": self.token_symbol,
            **self.history_selection,
        }

    def to_dict(self) -> dict[str, Any]:
        return {"trigger_id": self.trigger_id, **self.semantic_payload()}

    @classmethod
    def create(
        cls, *, chain: str, network: str, token_address: str,
        trigger_kind: ShadowDecisionTriggerKindV1, trigger_identity: str,
        evaluated_at_utc: str, durable_order: int, source_digest: str,
        causal_trigger_ids: tuple[str, ...] = (), token_symbol: str | None = None,
        history_cut: int | None = None,
        market_snapshot_id: str | None = None,
    ) -> "ShadowDecisionTriggerV1":
        provisional = {
            "schema_version": SHADOW_DECISION_TRIGGER_SCHEMA_V1,
            "identity": {"chain": chain.lower(), "network": network.lower(),
                         "token_address": token_address},
            "trigger_kind": ShadowDecisionTriggerKindV1(trigger_kind).value,
            "trigger_identity": trigger_identity,
            "evaluated_at_utc": canonical_utc(evaluated_at_utc),
            "durable_order": durable_order, "source_digest": source_digest,
            "causal_trigger_ids": list(sorted(set(causal_trigger_ids))),
            "token_symbol": token_symbol,
            **({"history_cut": history_cut} if history_cut is not None else {}),
            **({"market_snapshot_id": market_snapshot_id} if market_snapshot_id is not None else {}),
        }
        return cls(
            canonical_digest(provisional), chain, network, token_address,
            trigger_kind, trigger_identity, evaluated_at_utc, durable_order,
            source_digest, causal_trigger_ids, token_symbol, history_cut=history_cut,
            market_snapshot_id=market_snapshot_id,
        )

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ShadowDecisionTriggerV1":
        identity = value["identity"]
        return cls(
            value["trigger_id"], identity["chain"], identity["network"],
            identity["token_address"], ShadowDecisionTriggerKindV1(value["trigger_kind"]),
            value["trigger_identity"], value["evaluated_at_utc"],
            value["durable_order"], value["source_digest"],
            tuple(value.get("causal_trigger_ids", ())), value.get("token_symbol"),
            value.get("schema_version", SHADOW_DECISION_TRIGGER_SCHEMA_V1),
            value.get("history_cut"),
            value.get("market_snapshot_id"),
        )


@dataclass(frozen=True)
class ShadowDecisionRuntimePolicyV1:
    max_pending_global: int = 1_000
    max_pending_per_token: int = 25
    max_retries: int = 3
    max_evaluations_per_cycle: int = 50
    retry_backoff_seconds: float = 5.0
    warning_repeat_cycles: int = 3
    warning_cooldown_cycles: int = 30
    queue_growing_threshold: int = 3
    evaluation_latency_warning_ms: float = 1_000.0
    token_starvation_seconds: float = 300.0
    policy_version: str = SHADOW_DECISION_RUNTIME_POLICY_V1
    signal_validity_seconds: int | None = None
    max_runtime_queued_triggers: int | None = None

    def __post_init__(self) -> None:
        validate_signal_validity_seconds_v1(self.signal_validity_seconds)
        validate_max_runtime_queued_triggers_v1(self.max_runtime_queued_triggers)
        for name in (
            "max_pending_global", "max_pending_per_token", "max_retries",
            "max_evaluations_per_cycle", "warning_repeat_cycles",
            "warning_cooldown_cycles", "queue_growing_threshold",
        ):
            value = getattr(self, name)
            minimum = 0 if name == "max_retries" else 1
            if type(value) is not int or value < minimum:
                raise ValueError(f"{name} must be an integer >= {minimum}")
        if self.max_pending_per_token > self.max_pending_global:
            raise ValueError("per-token pending limit cannot exceed the global limit")
        for name in (
            "retry_backoff_seconds", "evaluation_latency_warning_ms",
            "token_starvation_seconds",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or not math.isfinite(float(value)) or float(value) < 0:
                raise ValueError(f"{name} must be finite and nonnegative")
            object.__setattr__(self, name, float(value))
        _text(self.policy_version, "policy_version")

    @property
    def verified_dispositions_enabled(self) -> bool:
        return self.signal_validity_seconds is not None or self.max_runtime_queued_triggers is not None

    def to_dict(self) -> dict[str, Any]:
        return {name: value for name, value in vars(self).items() if value is not None}

    @property
    def policy_digest(self) -> str:
        return canonical_digest(self.to_dict())


def shadow_decision_evaluation_id_v1(
    trigger: ShadowDecisionTriggerV1, *, policy_fingerprint: str,
) -> str:
    _sha(policy_fingerprint, "policy_fingerprint")
    return canonical_digest({
        "schema_version": SHADOW_DECISION_RUNTIME_SCHEMA_V1,
        "identity": {"chain": trigger.chain, "network": trigger.network,
                     "token_address": trigger.token_address},
        "trigger_id": trigger.trigger_id,
        "evaluated_at_utc": trigger.evaluated_at_utc,
        "policy_fingerprint": policy_fingerprint,
    })


def signal_age_v1(trigger: ShadowDecisionTriggerV1, boundary_utc: str) -> timedelta:
    return parse_utc(boundary_utc) - parse_utc(trigger.evaluated_at_utc)


def signal_expiration_receipt_v1(
    trigger: ShadowDecisionTriggerV1, *, policy_fingerprint: str,
    assessed_at_utc: str, validity_seconds: int,
) -> dict[str, Any]:
    """Build the canonical receipt only for an assessment strictly past validity."""
    assessed_at_utc = canonical_utc(assessed_at_utc)
    age = signal_age_v1(trigger, assessed_at_utc)
    if age <= timedelta(seconds=validity_seconds):
        raise ValueError("signal expiration requires age strictly greater than validity")
    return {
        "schema_version": "m3m3-shadow-decision-signal-expiration/v1",
        "trigger_id": trigger.trigger_id,
        "evaluation_id": shadow_decision_evaluation_id_v1(
            trigger, policy_fingerprint=policy_fingerprint,
        ),
        "chain": trigger.chain,
        "network": trigger.network,
        "source_digest": trigger.source_digest,
        "policy_fingerprint": policy_fingerprint,
        "evaluated_at_utc": trigger.evaluated_at_utc,
        "assessed_at_utc": assessed_at_utc,
        "age_microseconds": (age.days * 86400 + age.seconds) * 1000000 + age.microseconds,
        "signal_validity_seconds": validity_seconds,
        "reason": SIGNAL_EXPIRATION_REASON_V1,
    }


def load_rejection_receipt_v1(
    trigger: ShadowDecisionTriggerV1, *, policy_fingerprint: str,
    assessed_at_utc: str, limit: int | None, queued_at_admission: int, generation: int,
) -> dict[str, Any]:
    validate_max_runtime_queued_triggers_v1(limit)
    if limit is None or type(queued_at_admission) is not int or queued_at_admission != limit:
        raise ValueError("load rejection requires a known saturated queue")
    if type(generation) is not int or generation < 1:
        raise ValueError("load rejection requires an admission generation")
    return {
        "schema_version": "m3m3-shadow-decision-load-rejection/v1",
        "reason": "RUNTIME_QUEUE_LIMIT_REACHED",
        "trigger_id": trigger.trigger_id,
        "evaluation_id": shadow_decision_evaluation_id_v1(
            trigger, policy_fingerprint=policy_fingerprint,
        ),
        "chain": trigger.chain,
        "network": trigger.network,
        "source_digest": trigger.source_digest,
        "durable_order": trigger.durable_order,
        "policy_fingerprint": policy_fingerprint,
        "assessed_at_utc": canonical_utc(assessed_at_utc),
        "runtime_generation": generation,
        "max_runtime_queued_triggers": limit,
        "queued_at_admission": queued_at_admission,
    }


@dataclass(frozen=True)
class ShadowDecisionRuntimeItemV1:
    evaluation_id: str
    trigger: ShadowDecisionTriggerV1
    policy_fingerprint: str
    state: ShadowDecisionPipelineStateV1
    admission_state: ShadowDecisionAdmissionStateV1
    attempt_count: int
    last_error_code: ShadowDecisionFailureCodeV1 | None
    next_retry_at_utc: str | None
    materialization_digest: str | None
    fusion_digest: str | None
    decision_digest: str | None
    decision: DecisionV1 | None
    risk_digest: str | None
    ledger_entry_id: str | None
    expected_ledger_entry_id: str | None
    expected_content_digest: str | None
    advance_high_water: bool | None
    late_arrival: bool | None
    generation: int
    created_at_utc: str
    updated_at_utc: str

    def __post_init__(self) -> None:
        _sha(self.evaluation_id, "evaluation_id")
        _sha(self.policy_fingerprint, "policy_fingerprint")
        if not isinstance(self.trigger, ShadowDecisionTriggerV1):
            raise ValueError("validated trigger required")
        if not isinstance(self.state, ShadowDecisionPipelineStateV1):
            object.__setattr__(self, "state", ShadowDecisionPipelineStateV1(self.state))
        if not isinstance(self.admission_state, ShadowDecisionAdmissionStateV1):
            object.__setattr__(self, "admission_state", ShadowDecisionAdmissionStateV1(
                self.admission_state
            ))
        if self.last_error_code is not None and not isinstance(
            self.last_error_code, ShadowDecisionFailureCodeV1
        ):
            object.__setattr__(self, "last_error_code", ShadowDecisionFailureCodeV1(
                self.last_error_code
            ))
        if type(self.attempt_count) is not int or self.attempt_count < 0:
            raise ValueError("attempt_count must be nonnegative")
        if type(self.generation) is not int or self.generation < 1:
            raise ValueError("runtime generation must be positive")
        object.__setattr__(self, "created_at_utc", canonical_utc(self.created_at_utc))
        object.__setattr__(self, "updated_at_utc", canonical_utc(self.updated_at_utc))
        if self.next_retry_at_utc is not None:
            object.__setattr__(self, "next_retry_at_utc", canonical_utc(
                self.next_retry_at_utc
            ))
        for name in (
            "materialization_digest", "fusion_digest", "decision_digest",
            "risk_digest", "ledger_entry_id", "expected_ledger_entry_id",
            "expected_content_digest",
        ):
            value = getattr(self, name)
            if value is not None:
                _sha(value, name)
        for name in ("advance_high_water", "late_arrival"):
            value = getattr(self, name)
            if value is not None and type(value) is not bool:
                raise ValueError(f"{name} must be bool or null")
        if self.state is ShadowDecisionPipelineStateV1.LEDGER_PENDING and (
            self.expected_ledger_entry_id is None
            or self.expected_content_digest is None
            or self.advance_high_water is None
            or self.late_arrival is None
        ):
            raise ValueError("ledger state requires durable prepare metadata")
        if self.decision is not None:
            if not isinstance(self.decision, DecisionV1):
                raise ValueError("decision must be validated DecisionV1")
            self.decision.validate_digest()
            if self.decision_digest != self.decision.decision_digest:
                raise ValueError("durable decision payload/digest mismatch")


__all__ = [
    "SHADOW_DECISION_RUNTIME_POLICY_V1", "SHADOW_DECISION_RUNTIME_SCHEMA_V1",
    "SHADOW_DECISION_TRIGGER_SCHEMA_V1", "ShadowDecisionAdmissionStateV1",
    "ShadowDecisionFailureCodeV1", "ShadowDecisionHealthWarningCodeV1",
    "ShadowDecisionPipelineStateV1", "ShadowDecisionRuntimeCrashV1",
    "ShadowDecisionRuntimeErrorV1", "ShadowDecisionRuntimeItemV1",
    "ShadowDecisionRuntimePolicyV1", "ShadowDecisionRuntimeSafetyErrorV1",
    "ShadowDecisionTriggerKindV1", "ShadowDecisionTriggerV1",
    "shadow_decision_evaluation_id_v1",
]
