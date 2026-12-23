"""Bind canonical fused market features without applying a trading gate."""
from __future__ import annotations

from m3m3.data_contract.observation import Availability
from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1
from m3m3.fusion.v1 import CanonicalFusedSnapshotV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, invalid_namespace, prepare_source, source_signal,
    verify_nested_identity,
)


MARKET_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-market-signal-adapter/v1", stale_after_seconds=300,
)
MARKET_FACTS = (
    "price_usd", "market_cap_usd", "volume_1h_usd", "volume_24h_usd",
    "holder_count", "buy_count_24h", "sell_count_24h", "swap_count_24h",
)


def _feature(prepared, feature, policy):
    if feature is None or feature.availability is Availability.UNKNOWN:
        return SignalValueV1.missing()
    if feature.availability is Availability.NOT_APPLICABLE:
        return SignalValueV1.not_applicable()
    if feature.availability is Availability.INVALID:
        return SignalValueV1.invalid(source=prepared.source_reference)
    return source_signal(
        prepared, value=feature.value, confidence=policy.direct_confidence,
        quality=policy.canonical_quality, observed_at_utc=feature.source_observed_at,
    )


def adapt_market_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = MARKET_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="market",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    snapshot = prepared.binding.payload
    if not isinstance(snapshot, CanonicalFusedSnapshotV1) or snapshot.validate():
        return invalid_namespace("market", source=prepared.source_reference)
    verify_nested_identity(
        source_chain=snapshot.identity.chain, token_address=snapshot.identity.address, identity=identity,
    )
    facts = {name: _feature(prepared, snapshot.features.get(name), policy) for name in MARKET_FACTS}
    pressure = snapshot.features.get("buy_tx_share_24h")
    pressure_ref = (source.projection_references or {}).get("buy_tx_share_24h", {})
    facts["buy_tx_share_24h"] = (
        source_signal(
            prepared, value=float(pressure.value),
            confidence=policy.derived_confidence, quality=policy.canonical_quality,
            observed_at_utc=pressure_ref.get("observed_at_utc", pressure.source_observed_at),
        )
        if pressure is not None and pressure.availability is Availability.VALUE
        else SignalValueV1.missing()
    )
    scores = {"market_score": SignalValueV1.missing()}
    return SignalNamespaceV1(facts=facts, scores=scores)


__all__ = ["MARKET_ADAPTER_POLICY_V1", "adapt_market_signals_v1"]
