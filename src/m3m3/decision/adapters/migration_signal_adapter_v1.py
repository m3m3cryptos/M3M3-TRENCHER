"""Bind explicit Capital Migration Engine episodes, never inferred substitutes."""
from __future__ import annotations

from typing import Mapping

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, SignalSourceIdentityError, canonical_source_chain,
    finite_number, invalid_namespace, prepare_source, source_signal,
)


MIGRATION_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-migration-signal-adapter/v1", stale_after_seconds=3600,
)


def adapt_migration_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = MIGRATION_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="migration",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    payload = prepared.binding.payload
    rows = (payload,) if isinstance(payload, Mapping) else tuple(payload) if isinstance(payload, (list, tuple)) else ()
    required = {"chain", "source_token", "destination_token", "wallet_count", "capital_usd", "confidence"}
    if not rows or any(not isinstance(row, Mapping) or not required <= set(row) for row in rows):
        return invalid_namespace("migration", source=prepared.source_reference)
    rows = tuple(sorted(rows, key=lambda row: (
        str(row.get("window_start")), str(row["source_token"]), str(row["destination_token"])
    )))
    for row in rows:
        if (canonical_source_chain(row["chain"]) != identity.chain
                or str(row["destination_token"]) != identity.token_address):
            raise SignalSourceIdentityError(
                "migration source identity does not match evaluation identity"
            )
        if (not isinstance(row["source_token"], str) or not row["source_token"].strip()
                or row["source_token"] == row["destination_token"]):
            return invalid_namespace("migration", source=prepared.source_reference)
    try:
        if any(type(row["wallet_count"]) is not int or row["wallet_count"] < 0 for row in rows):
            raise ValueError("migration wallet_count must be an exact nonnegative integer")
        wallet_count = sum(row["wallet_count"] for row in rows)
        capital = sum(finite_number(row["capital_usd"], "capital_usd") for row in rows)
        if capital < 0:
            raise ValueError("negative CME metrics")
        weights = [max(1, row["wallet_count"]) for row in rows]
        confidences = [finite_number(row["confidence"], "confidence") for row in rows]
        if any(not 0 <= value <= 1 for value in confidences):
            raise ValueError("CME confidence outside 0..1")
        score = sum(value * weight for value, weight in zip(confidences, weights)) / sum(weights)
    except (TypeError, ValueError):
        return invalid_namespace("migration", source=prepared.source_reference)
    facts = {
        "migration_episode_count": source_signal(prepared, value=len(rows),
                                                 confidence=policy.direct_confidence,
                                                 quality=policy.partial_quality),
        "migrating_wallet_count": source_signal(prepared, value=wallet_count,
                                                confidence=policy.direct_confidence,
                                                quality=policy.partial_quality),
        "migration_capital_usd": source_signal(prepared, value=capital,
                                               confidence=policy.direct_confidence,
                                               quality=policy.partial_quality),
        "source_token_count": source_signal(prepared, value=len({str(row["source_token"]) for row in rows}),
                                            confidence=policy.direct_confidence,
                                            quality=policy.partial_quality),
    }
    scores = {"migration_confidence": source_signal(
        prepared, normalized_score=score, confidence=policy.derived_confidence,
        quality=policy.partial_quality,
    )}
    return SignalNamespaceV1(facts=facts, scores=scores)


__all__ = ["MIGRATION_ADAPTER_POLICY_V1", "adapt_migration_signals_v1"]
