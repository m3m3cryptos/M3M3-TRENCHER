"""Shared point-in-time guards and outcomes for durable signal materializers."""
from __future__ import annotations

from dataclasses import dataclass
import math
from numbers import Real
from typing import Any

from m3m3.decision.adapters.common_v1 import (
    SignalEvaluationIdentityV1, SignalSourceBindingV1,
)
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc
from m3m3.storage.signal_source_history_v1 import (
    SignalSourceHistoryRecordV1, SignalSourceHistoryStoreV1,
)

from .codecs_v1 import (
    decode_signal_source_payload_v1, encode_signal_source_payload_v1,
)


MATERIALIZER_STATUSES_V1 = frozenset({
    "CONNECTED", "MISSING", "STALE", "INVALID", "NOT_APPLICABLE",
})


class FutureSignalSourceError(ValueError):
    """A selected source was not durably available at evaluation time."""


@dataclass(frozen=True)
class SignalMaterializerPolicyV1:
    materializer_version: str
    stale_after_seconds: float
    applicable_chains: frozenset[str] = frozenset({"solana", "robinhood"})

    def __post_init__(self) -> None:
        if not isinstance(self.materializer_version, str) or not self.materializer_version.strip():
            raise ValueError("materializer_version is required")
        if (isinstance(self.stale_after_seconds, bool)
                or not isinstance(self.stale_after_seconds, Real)
                or not math.isfinite(float(self.stale_after_seconds))
                or float(self.stale_after_seconds) < 0):
            raise ValueError("stale_after_seconds must be finite and nonnegative")
        object.__setattr__(self, "stale_after_seconds", float(self.stale_after_seconds))
        if not self.applicable_chains <= {"solana", "robinhood"}:
            raise ValueError("unsupported materializer chain")


@dataclass(frozen=True)
class MaterializedSourceV1:
    component: str
    status: str
    source: SignalSourceBindingV1 | None
    materializer_version: str
    point_in_time_rejections: int = 0
    reason: str | None = None
    source_persisted_at_utc: str | None = None
    source_record_id: str | None = None

    def __post_init__(self) -> None:
        if self.status not in MATERIALIZER_STATUSES_V1:
            raise ValueError("unsupported materializer status")
        if (type(self.point_in_time_rejections) is not int
                or self.point_in_time_rejections < 0):
            raise ValueError("point-in-time rejections must be a nonnegative integer")
        if self.source is not None and not isinstance(self.source, SignalSourceBindingV1):
            raise ValueError("validated source binding required")
        if self.source_persisted_at_utc is not None:
            object.__setattr__(
                self, "source_persisted_at_utc", canonical_utc(self.source_persisted_at_utc),
            )
        if (self.source_record_id is not None
                and (not isinstance(self.source_record_id, str)
                     or not self.source_record_id.strip())):
            raise ValueError("source record identity must be nonempty")


def append_signal_source_snapshot_v1(
    store: SignalSourceHistoryStoreV1, *, component: str,
    source: SignalSourceBindingV1, persisted_at_utc: str,
) -> str:
    if not isinstance(store, SignalSourceHistoryStoreV1):
        raise ValueError("signal source history store required")
    if not isinstance(source, SignalSourceBindingV1):
        raise ValueError("validated source binding required")
    payload = encode_signal_source_payload_v1(component, source.payload)
    if source.projection_references is not None:
        payload["fused_projection"] = dict(source.projection_references)
    return store.append(
        component=component, chain=source.chain, network=source.network,
        token_address=source.token_address, observed_at_utc=source.observed_at_utc,
        persisted_at_utc=persisted_at_utc, source_name=source.source_name,
        source_version=source.source_version, source_identity=source.source_identity,
        payload=payload,
    )


def guard_point_in_time_v1(
    *, observed_at_utc: str | None, persisted_at_utc: str | None,
    evaluated_at_utc: str,
) -> None:
    evaluated = parse_utc(evaluated_at_utc)
    if persisted_at_utc is not None and parse_utc(persisted_at_utc) > evaluated:
        raise FutureSignalSourceError("source persisted after evaluation time")
    if observed_at_utc is not None and parse_utc(observed_at_utc) > evaluated:
        raise FutureSignalSourceError("source observed after evaluation time")


def source_status_v1(
    observed_at_utc: str | None, *, evaluated_at_utc: str,
    stale_after_seconds: float,
) -> str:
    if observed_at_utc is None:
        return "INVALID"
    age = (parse_utc(evaluated_at_utc) - parse_utc(observed_at_utc)).total_seconds()
    if age < 0:
        return "INVALID"
    return "STALE" if age > stale_after_seconds else "CONNECTED"


def missing_outcome_v1(
    component: str, policy: SignalMaterializerPolicyV1, *,
    rejections: int = 0, reason: str | None = None,
) -> MaterializedSourceV1:
    return MaterializedSourceV1(
        component, "MISSING", None, policy.materializer_version, rejections, reason,
    )


def materialize_history_source_v1(
    *, component: str, history: Any,
    identity: SignalEvaluationIdentityV1, evaluated_at_utc: str,
    policy: SignalMaterializerPolicyV1, project_payload=None,
) -> MaterializedSourceV1:
    evaluated = canonical_utc(evaluated_at_utc)
    if identity.chain not in policy.applicable_chains:
        return MaterializedSourceV1(
            component, "NOT_APPLICABLE", None, policy.materializer_version,
            reason="SOURCE_NOT_APPLICABLE_TO_CHAIN",
        )
    if history is None:
        return missing_outcome_v1(component, policy, reason="SOURCE_HISTORY_UNAVAILABLE")
    try:
        rejections = 0
        record: SignalSourceHistoryRecordV1 | None = history.latest_at_or_before(
            component=component, chain=identity.chain, network=identity.network,
            token_address=identity.token_address, evaluated_at_utc=evaluated,
        )
    except Exception:
        return MaterializedSourceV1(
            component, "INVALID", None, policy.materializer_version,
            reason="SOURCE_HISTORY_QUERY_FAILED",
        )
    if record is None:
        return missing_outcome_v1(
            component, policy, rejections=rejections,
            reason="NO_SOURCE_AT_OR_BEFORE_EVALUATION",
        )
    try:
        if (record.chain, record.network, record.token_address) != (
                identity.chain, identity.network, identity.token_address):
            return MaterializedSourceV1(
                component, "INVALID", None, policy.materializer_version,
                rejections, "SOURCE_IDENTITY_MISMATCH",
                record.persisted_at_utc, record.record_id,
            )
        guard_point_in_time_v1(
            observed_at_utc=record.observed_at_utc,
            persisted_at_utc=record.persisted_at_utc,
            evaluated_at_utc=evaluated,
        )
        payload = decode_signal_source_payload_v1(component, record.payload)
        source_digest = record.source_digest
        if project_payload is not None:
            projected = project_payload(record, payload, evaluated)
            if projected is None:
                return missing_outcome_v1(component, policy, rejections=rejections, reason="SOURCE_WINDOW_EMPTY")
            payload, source_digest = projected
        source = SignalSourceBindingV1(
            record.chain, record.network, record.token_address,
            record.observed_at_utc, record.source_name, record.source_version,
            record.source_identity, payload, source_digest,
            projection_references=record.payload.get("fused_projection"),
        )
        status = source_status_v1(
            record.observed_at_utc, evaluated_at_utc=evaluated,
            stale_after_seconds=policy.stale_after_seconds,
        )
    except FutureSignalSourceError:
        return MaterializedSourceV1(
            component, "INVALID", None, policy.materializer_version,
            rejections + 1, "FUTURE_SOURCE_REJECTED",
            record.persisted_at_utc, record.record_id,
        )
    except Exception:
        return MaterializedSourceV1(
            component, "INVALID", None, policy.materializer_version,
            rejections, "SOURCE_PAYLOAD_INVALID",
            record.persisted_at_utc, record.record_id,
        )
    return MaterializedSourceV1(
        component, status, source, policy.materializer_version, rejections,
        None if status != "INVALID" else "SOURCE_TIMESTAMP_MISSING_OR_INVALID",
        record.persisted_at_utc, record.record_id,
    )


__all__ = [
    "FutureSignalSourceError", "MATERIALIZER_STATUSES_V1", "MaterializedSourceV1",
    "SignalMaterializerPolicyV1", "append_signal_source_snapshot_v1",
    "guard_point_in_time_v1", "materialize_history_source_v1",
    "missing_outcome_v1", "source_status_v1",
]
