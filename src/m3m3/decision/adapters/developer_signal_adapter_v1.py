"""Bind explicit developer-history repository metrics."""
from __future__ import annotations

from typing import Mapping

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, SignalSourceIdentityError, canonical_source_chain, finite_number,
    invalid_namespace, prepare_source, source_signal,
)


DEVELOPER_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-developer-signal-adapter/v1", stale_after_seconds=604800,
)


def adapt_developer_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = DEVELOPER_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="developer",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    payload = prepared.binding.payload
    required = {"chain", "address", "token_count", "labeled_count", "rug_rate", "failure_rate", "success_rate"}
    if not isinstance(payload, Mapping) or not required <= set(payload):
        return invalid_namespace("developer", source=prepared.source_reference)
    if canonical_source_chain(payload["chain"]) != identity.chain:
        raise SignalSourceIdentityError(
            "developer source chain does not match evaluation identity"
        )
    try:
        if not isinstance(payload["address"], str) or not payload["address"].strip():
            raise ValueError("developer address is required")
        token_count = payload["token_count"]
        labeled_count = payload["labeled_count"]
        if type(token_count) is not int or type(labeled_count) is not int:
            raise ValueError("developer counts must be exact integers")
        if token_count < 0 or labeled_count < 0 or labeled_count > token_count:
            raise ValueError("invalid developer counts")
        facts = {
            "historical_token_count": source_signal(prepared, value=token_count,
                                                    confidence=policy.direct_confidence,
                                                    quality=policy.partial_quality),
            "labeled_token_count": source_signal(prepared, value=labeled_count,
                                                 confidence=policy.direct_confidence,
                                                 quality=policy.partial_quality),
        }
        for name in ("rug_rate", "failure_rate", "success_rate"):
            raw = payload.get(name)
            if raw is None:
                facts[name] = SignalValueV1.missing()
            else:
                value = finite_number(raw, name)
                if not 0 <= value <= 1:
                    raise ValueError("developer rate outside 0..1")
                facts[name] = source_signal(prepared, value=value,
                                            confidence=policy.derived_confidence,
                                            quality=policy.partial_quality)
        quality = labeled_count / token_count if token_count else 0.0
        success = payload.get("success_rate")
        scores = {
            "historical_success_rate": (
                source_signal(prepared, normalized_score=finite_number(success, "success_rate"),
                              confidence=policy.derived_confidence, quality=quality)
                if success is not None and labeled_count else SignalValueV1.missing()
            )
        }
    except (TypeError, ValueError):
        return invalid_namespace("developer", source=prepared.source_reference)
    outcomes = payload.get("outcomes") or {}
    if not isinstance(outcomes, Mapping) or any(
            type(value) is not int or value < 0 for value in outcomes.values()):
        return invalid_namespace("developer", source=prepared.source_reference)
    hard_flags = ("known_developer_rug_history",) if outcomes.get("RUG", 0) > 0 else ()
    return SignalNamespaceV1(facts=facts, scores=scores, hard_negative_flags=hard_flags)


__all__ = ["DEVELOPER_ADAPTER_POLICY_V1", "adapt_developer_signals_v1"]
