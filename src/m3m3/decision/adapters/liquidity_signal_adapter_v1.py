"""Bind canonical fused liquidity features with explicit USD semantics."""
from __future__ import annotations

from m3m3.data_contract.observation import Availability
from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1, canonical_utc
from m3m3.fusion.v1 import CanonicalFusedSnapshotV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, invalid_namespace, prepare_source, source_signal,
    verify_nested_identity,
)


LIQUIDITY_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-liquidity-signal-adapter/v1", stale_after_seconds=300,
)


def _feature_signal(prepared, feature, policy):
    if feature is None or feature.availability in {Availability.UNKNOWN, Availability.NOT_APPLICABLE}:
        return SignalValueV1.missing() if feature is None or feature.availability is Availability.UNKNOWN \
            else SignalValueV1.not_applicable()
    if feature.availability is Availability.INVALID:
        return SignalValueV1.invalid(source=prepared.source_reference)
    return source_signal(
        prepared, value=float(feature.value), confidence=policy.direct_confidence,
        quality=policy.canonical_quality, observed_at_utc=feature.source_observed_at,
    )


def adapt_liquidity_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = LIQUIDITY_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="liquidity",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    snapshot = prepared.binding.payload
    if not isinstance(snapshot, CanonicalFusedSnapshotV1) or snapshot.validate():
        return invalid_namespace("liquidity", source=prepared.source_reference)
    verify_nested_identity(
        source_chain=snapshot.identity.chain, token_address=snapshot.identity.address, identity=identity,
    )
    liquidity = snapshot.features.get("liquidity_usd")
    market_cap = snapshot.features.get("market_cap_usd")
    facts = {"liquidity_usd": _feature_signal(prepared, liquidity, policy)}
    if (liquidity is not None and market_cap is not None
            and liquidity.availability is Availability.VALUE
            and market_cap.availability is Availability.VALUE
            and float(market_cap.value) > 0):
        facts["liquidity_to_market_cap_ratio"] = source_signal(
            prepared, value=float(liquidity.value) / float(market_cap.value),
            confidence=policy.derived_confidence, quality=policy.canonical_quality,
            observed_at_utc=min(
                canonical_utc(value) for value in (liquidity.source_observed_at, market_cap.source_observed_at)
                if value is not None
            ) if liquidity.source_observed_at or market_cap.source_observed_at else None,
        )
    else:
        facts["liquidity_to_market_cap_ratio"] = SignalValueV1.missing()
    return SignalNamespaceV1(facts=facts, scores={"liquidity_score": SignalValueV1.missing()})


__all__ = ["LIQUIDITY_ADAPTER_POLICY_V1", "adapt_liquidity_signals_v1"]
