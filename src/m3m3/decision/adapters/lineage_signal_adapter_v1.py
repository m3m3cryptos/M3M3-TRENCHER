"""Bind durable live-lineage watches without inventing a lineage score."""
from __future__ import annotations

from collections import Counter
from typing import Mapping

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1
from m3m3.events.live_downstream_lineage_v1 import LiveTokenLineageWatchV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, invalid_namespace, prepare_source, source_signal,
    verify_nested_identity,
)


LINEAGE_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-lineage-signal-adapter/v1", stale_after_seconds=3600,
    applicable_chains=frozenset({"solana"}),
)


def adapt_lineage_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = LINEAGE_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="lineage",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    rows = prepared.binding.payload
    if isinstance(rows, Mapping):
        allowed = (
            "relation_count", "related_wallet_count", "funding_path_count",
            "same_source_count", "synchronized_count",
        )
        if not any(rows.get(name) is not None for name in allowed):
            return invalid_namespace("lineage", source=prepared.source_reference)
        facts = {}
        try:
            for name in allowed:
                raw = rows.get(name)
                if raw is None:
                    facts[name] = SignalValueV1.missing()
                elif type(raw) is not int or raw < 0:
                    raise ValueError("lineage evidence counts must be nonnegative integers")
                else:
                    facts[name] = source_signal(
                        prepared, value=raw, confidence=policy.direct_confidence,
                        quality=policy.partial_quality,
                    )
        except (TypeError, ValueError):
            return invalid_namespace("lineage", source=prepared.source_reference)
        return SignalNamespaceV1(
            facts=facts, scores={"lineage_score": SignalValueV1.missing()},
        )
    rows = (rows,) if isinstance(rows, LiveTokenLineageWatchV1) else tuple(rows) if isinstance(rows, (list, tuple)) else ()
    if not rows or any(not isinstance(row, LiveTokenLineageWatchV1) for row in rows):
        return invalid_namespace("lineage", source=prepared.source_reference)
    rows = tuple(sorted(rows, key=lambda row: row.lineage_id))
    for row in rows:
        verify_nested_identity(
            source_chain=row.chain, token_address=row.asset.identifier or "", identity=identity,
        )
    states = Counter(row.state for row in rows)
    facts = {
        "lineage_count": source_signal(prepared, value=len(rows), confidence=policy.direct_confidence,
                                       quality=policy.canonical_quality),
        "active_lineage_count": source_signal(prepared, value=states["ACTIVE"],
                                              confidence=policy.direct_confidence,
                                              quality=policy.canonical_quality),
        "ambiguous_lineage_count": source_signal(prepared, value=states["AMBIGUOUS"],
                                                 confidence=policy.direct_confidence,
                                                 quality=policy.canonical_quality),
        "related_wallet_count": source_signal(prepared, value=sum(row.active_wallet_count for row in rows),
                                              confidence=policy.direct_confidence,
                                              quality=policy.canonical_quality),
        "max_observed_hop": source_signal(prepared, value=max(row.max_observed_hop for row in rows),
                                          confidence=policy.direct_confidence,
                                          quality=policy.canonical_quality),
    }
    return SignalNamespaceV1(facts=facts, scores={"lineage_score": SignalValueV1.missing()})


__all__ = ["LINEAGE_ADAPTER_POLICY_V1", "adapt_lineage_signals_v1"]
