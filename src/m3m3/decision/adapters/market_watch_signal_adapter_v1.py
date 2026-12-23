"""Bind targeted market-watch state as facts, never as automatic sentiment."""
from __future__ import annotations

from collections import Counter

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, invalid_namespace, prepare_source, source_signal,
    verify_nested_identity,
)


MARKET_WATCH_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-market-watch-signal-adapter/v1", stale_after_seconds=900,
)


def adapt_market_watch_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = MARKET_WATCH_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="market_watch",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    rows = prepared.binding.payload
    rows = (rows,) if isinstance(rows, TargetedMarketWatchV1) else tuple(rows) if isinstance(rows, (list, tuple)) else ()
    if not rows or any(not isinstance(row, TargetedMarketWatchV1) for row in rows):
        return invalid_namespace("market_watch", source=prepared.source_reference)
    rows = tuple(sorted(rows, key=lambda row: row.watch_id))
    for row in rows:
        verify_nested_identity(
            source_chain=row.chain, token_address=row.asset.identifier or "", identity=identity,
        )
    states = Counter(row.state for row in rows)
    triggers = Counter(row.trigger_type for row in rows)
    latest = max(rows, key=lambda row: (row.trigger_timestamp_utc, row.watch_id))
    facts = {
        "watch_count": source_signal(prepared, value=len(rows), confidence=policy.direct_confidence,
                                     quality=policy.canonical_quality),
        "active_watch_count": source_signal(prepared, value=states["ACTIVE"],
                                            confidence=policy.direct_confidence,
                                            quality=policy.canonical_quality),
        "canonical_trade_trigger_count": source_signal(prepared, value=triggers["CANONICAL_TRADE"],
                                                       confidence=policy.direct_confidence,
                                                       quality=policy.canonical_quality),
        "latest_trigger_type": source_signal(prepared, value=latest.trigger_type,
                                             confidence=policy.direct_confidence,
                                             quality=policy.canonical_quality,
                                             observed_at_utc=latest.trigger_timestamp_utc),
        "successful_observation_count": source_signal(
            prepared, value=sum(row.successful_observation_count for row in rows),
            confidence=policy.direct_confidence, quality=policy.canonical_quality,
        ),
        "failed_attempt_count": source_signal(
            prepared, value=sum(row.failed_attempt_count for row in rows),
            confidence=policy.direct_confidence, quality=policy.canonical_quality,
        ),
    }
    return SignalNamespaceV1(facts=facts, scores={"market_watch_score": SignalValueV1.missing()})


__all__ = ["MARKET_WATCH_ADAPTER_POLICY_V1", "adapt_market_watch_signals_v1"]
