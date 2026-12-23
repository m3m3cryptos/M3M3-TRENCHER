"""Bind existing holder metrics as partial, provenance-bearing facts."""
from __future__ import annotations

from typing import Mapping

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, finite_number, invalid_namespace, prepare_source, source_signal,
)


HOLDER_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-holder-signal-adapter/v1", stale_after_seconds=21600,
)
HOLDER_FIELDS = (
    "holder_count", "returned_holders", "top5_concentration", "top10_concentration", "top20_concentration",
    "fresh_wallet_rate", "bundler_rate", "sniper_rate", "avg_holding_days",
    "risk_wallet_rate", "smart_money_count", "kol_count", "whale_count",
    "same_source_rate", "synchronized_rate", "diamond_hands_rate",
)
OUTPUT_NAMES = {
    "top5_concentration": "top5_concentration_percent",
    "top10_concentration": "top10_concentration_percent",
    "top20_concentration": "top20_concentration_percent",
}
RATE_FIELDS = frozenset({
    "fresh_wallet_rate", "bundler_rate", "sniper_rate", "risk_wallet_rate",
    "same_source_rate", "synchronized_rate", "diamond_hands_rate",
})
PERCENT_FIELDS = frozenset({
    "top5_concentration", "top10_concentration", "top20_concentration",
})
COUNT_FIELDS = frozenset({
    "holder_count", "returned_holders", "smart_money_count", "kol_count", "whale_count",
})


def adapt_holder_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = HOLDER_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="holder",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    payload = prepared.binding.payload
    if not isinstance(payload, Mapping) or not any(name in payload for name in HOLDER_FIELDS):
        return invalid_namespace("holder", source=prepared.source_reference)
    facts = {}
    try:
        for name in HOLDER_FIELDS:
            output_name = OUTPUT_NAMES.get(name, name)
            if payload.get(name) is None:
                facts[output_name] = SignalValueV1.missing()
            else:
                raw = payload[name]
                value = finite_number(raw, name)
                if name in RATE_FIELDS and not 0 <= value <= 1:
                    raise ValueError(f"{name} must be between 0 and 1")
                if name in PERCENT_FIELDS and not 0 <= value <= 100:
                    raise ValueError(f"{name} must be a percentage between 0 and 100")
                if name in COUNT_FIELDS and (type(raw) is not int or raw < 0):
                    raise ValueError(f"{name} must be an exact nonnegative integer")
                if name == "avg_holding_days" and value < 0:
                    raise ValueError("avg_holding_days must be nonnegative")
                facts[output_name] = source_signal(
                    prepared, value=value,
                    confidence=policy.derived_confidence, quality=policy.partial_quality,
                )
    except ValueError:
        return invalid_namespace("holder", source=prepared.source_reference)
    hard_flags = ()
    synchronized_count = payload.get("synchronized_count", 0)
    if type(synchronized_count) is not int or synchronized_count < 0:
        return invalid_namespace("holder", source=prepared.source_reference)
    if synchronized_count > 0:
        hard_flags = ("synchronized_wallet_evidence",)
    return SignalNamespaceV1(
        facts=facts, scores={"holder_score": SignalValueV1.missing()},
        hard_negative_flags=hard_flags,
    )


__all__ = ["HOLDER_ADAPTER_POLICY_V1", "adapt_holder_signals_v1"]
