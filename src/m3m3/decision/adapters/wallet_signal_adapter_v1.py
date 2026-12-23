"""Bind canonical wallet performance profiles to wallet signals."""
from __future__ import annotations

from typing import Mapping

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1
from m3m3.events.wallet_performance_profile_v1 import WalletPerformanceProfileV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, invalid_namespace, prepare_source, source_signal,
    verify_nested_identity,
)


WALLET_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-wallet-signal-adapter/v1", stale_after_seconds=86400,
)


def adapt_wallet_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = WALLET_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="wallet",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    rows = prepared.binding.payload
    if isinstance(rows, Mapping):
        count_fields = (
            "wallet_count", "known_quality_wallet_count", "recent_wallet_activity",
            "buy_count", "sell_count", "migration_participation_count",
            "unique_active_wallets", "recent_buyer_count", "recent_seller_count",
            "recurring_wallet_count",
        )
        direction_field = "wallet_cohort_direction"
        if not any(rows.get(name) is not None for name in (*count_fields, direction_field)):
            return invalid_namespace("wallet", source=prepared.source_reference)
        facts = {}
        try:
            for name in count_fields:
                raw = rows.get(name)
                if raw is None:
                    facts[name] = SignalValueV1.missing()
                elif type(raw) is not int or raw < 0:
                    raise ValueError("wallet evidence counts must be nonnegative integers")
                else:
                    facts[name] = source_signal(
                        prepared, value=raw, confidence=policy.direct_confidence,
                        quality=policy.partial_quality,
                    )
            direction = rows.get(direction_field)
            if direction is None:
                facts[direction_field] = SignalValueV1.missing()
            elif direction not in {"BUY_DOMINANT", "SELL_DOMINANT", "BALANCED"}:
                raise ValueError("invalid wallet cohort direction")
            else:
                facts[direction_field] = source_signal(
                    prepared, value=direction, confidence=policy.direct_confidence,
                    quality=policy.partial_quality,
                )
        except (TypeError, ValueError):
            return invalid_namespace("wallet", source=prepared.source_reference)
        return SignalNamespaceV1(
            facts=facts, scores={"wallet_score": SignalValueV1.missing()},
        )
    rows = (rows,) if isinstance(rows, WalletPerformanceProfileV1) else tuple(rows) if isinstance(rows, (list, tuple)) else ()
    if not rows or any(not isinstance(row, WalletPerformanceProfileV1) for row in rows):
        return invalid_namespace("wallet", source=prepared.source_reference)
    rows = tuple(sorted(rows, key=lambda row: (row.wallet_address, row.last_trade_at_utc)))
    for row in rows:
        verify_nested_identity(source_chain=row.chain, token_address=identity.token_address, identity=identity)
    latest_trade_at = max(row.last_trade_at_utc for row in rows)
    facts = {
        "wallet_count": source_signal(prepared, value=len(rows), confidence=policy.direct_confidence,
                                      quality=policy.partial_quality,
                                      observed_at_utc=latest_trade_at),
        "trade_count": source_signal(prepared, value=sum(row.trade_count for row in rows),
                                     confidence=policy.direct_confidence, quality=policy.partial_quality,
                                     observed_at_utc=latest_trade_at),
        "buy_count": source_signal(prepared, value=sum(row.buy_count for row in rows),
                                   confidence=policy.direct_confidence, quality=policy.partial_quality,
                                   observed_at_utc=latest_trade_at),
        "sell_count": source_signal(prepared, value=sum(row.sell_count for row in rows),
                                    confidence=policy.direct_confidence, quality=policy.partial_quality,
                                    observed_at_utc=latest_trade_at),
    }
    weighted: dict[int, list[tuple[int, int, int]]] = {}
    for row in rows:
        for horizon in row.horizons:
            if horizon.positive_directional_close_rate_bps is not None:
                weighted.setdefault(horizon.horizon_seconds, []).append((
                    horizon.positive_directional_close_rate_bps,
                    horizon.close_evaluable_count,
                    horizon.close_coverage_bps or 0,
                ))
    scores: dict[str, SignalValueV1] = {}
    for seconds, values in sorted(weighted.items()):
        denominator = sum(max(1, count) for _, count, _ in values)
        rate = sum(rate * max(1, count) for rate, count, _ in values) / denominator / 10000.0
        quality = sum(coverage for _, _, coverage in values) / len(values) / 10000.0
        scores[f"positive_directional_close_rate_{seconds}s"] = source_signal(
            prepared, normalized_score=rate, confidence=policy.derived_confidence,
            quality=min(policy.partial_quality, quality), observed_at_utc=latest_trade_at,
        )
    if not scores:
        scores["wallet_score"] = SignalValueV1.missing()
    return SignalNamespaceV1(facts=facts, scores=scores)


__all__ = ["WALLET_ADAPTER_POLICY_V1", "adapt_wallet_signals_v1"]
