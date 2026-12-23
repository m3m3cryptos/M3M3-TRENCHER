"""Bind canonical wallet activity to factual temporal activity signals."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import json
from typing import Mapping

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalStatus, SignalValueV1
from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.wallet_v1 import CanonicalWalletEventV1

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, invalid_namespace, prepare_source, source_signal,
    verify_nested_identity,
)


ACTIVITY_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-activity-signal-adapter/v1", stale_after_seconds=600,
)


def _decimal_sum(values: list[Decimal]) -> float:
    return float(sum(values, Decimal(0)))


def _volume_signal(prepared, rows, known_values, policy):
    if rows and len(known_values) != len(rows):
        return SignalValueV1.missing()
    return source_signal(
        prepared, value=_decimal_sum(known_values), confidence=policy.direct_confidence,
        quality=policy.canonical_quality,
        observed_at_utc=max(_observed_at(row) for row in rows) if rows else prepared.binding.observed_at_utc,
    )


def _event_type(row: CanonicalWalletEventV1 | CanonicalWalletTradeV1) -> str:
    return row.event_type if isinstance(row, CanonicalWalletEventV1) else row.trade_type


def _observed_at(row: CanonicalWalletEventV1 | CanonicalWalletTradeV1) -> str:
    return row.observed_at_utc if isinstance(row, CanonicalWalletEventV1) else row.block_timestamp_utc


def _token_address(row: CanonicalWalletEventV1 | CanonicalWalletTradeV1) -> str:
    if isinstance(row, CanonicalWalletEventV1):
        return row.token_address
    return row.target.asset.identifier or ""


def _known_usd(row: CanonicalWalletEventV1 | CanonicalWalletTradeV1) -> Decimal | None:
    return row.usd_value if isinstance(row, CanonicalWalletEventV1) else None


def _projected_signal(prepared, *, value, confidence, field_references, observed_at):
    reference = json.dumps(field_references, sort_keys=True, separators=(",", ":"))
    return source_signal(
        replace(prepared, status=SignalStatus.AVAILABLE,
                source_reference=f"{prepared.source_reference}|fields:{reference}"),
        value=value, confidence=confidence, quality=prepared.policy.canonical_quality,
        observed_at_utc=observed_at,
    )


def adapt_activity_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = ACTIVITY_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="activity",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    rows = prepared.binding.payload
    if isinstance(rows, Mapping):
        allowed = (
            "buy_count_24h", "sell_count_24h", "swap_count_24h",
            "volume_1h_usd", "volume_24h_usd",
            "event_count", "buy_count", "sell_count", "unique_active_wallets",
            "buy_volume_usd", "sell_volume_usd",
        )
        if not any(rows.get(name) is not None for name in allowed):
            return invalid_namespace("activity", source=prepared.source_reference)
        facts = {}
        references = prepared.binding.projection_references
        try:
            for name in allowed:
                raw = rows.get(name)
                if raw is None:
                    facts[name] = SignalValueV1.missing()
                    continue
                if "count" in name or name == "unique_active_wallets":
                    if type(raw) is not int or raw < 0:
                        raise ValueError("activity counts must be nonnegative integers")
                    value = raw
                else:
                    value = float(raw)
                    if value < 0:
                        raise ValueError("activity volumes must be nonnegative")
                if references is None:
                    facts[name] = source_signal(
                        prepared, value=value, confidence=policy.direct_confidence,
                        quality=policy.canonical_quality,
                    )
                else:
                    field = references[name]
                    facts[name] = _projected_signal(
                        prepared, value=value, confidence=policy.direct_confidence,
                        field_references={name: field}, observed_at=field["observed_at_utc"],
                    )
            share_name = "buyer_event_share_24h"
            operands = ("buy_count_24h", "sell_count_24h")
            if any(rows.get(name) is None for name in operands):
                operands = ("buy_count", "sell_count")
                share_name = "buyer_event_share"
            buys, sells = (facts[name] for name in operands)
            total = 0 if buys.value is None or sells.value is None else buys.value + sells.value
            facts[share_name] = SignalValueV1.missing()
            if total and references is None:
                facts[share_name] = source_signal(
                    prepared, value=buys.value / total, confidence=policy.derived_confidence,
                    quality=policy.canonical_quality,
                )
            elif total:
                facts[share_name] = _projected_signal(
                    prepared, value=buys.value / total, confidence=policy.derived_confidence,
                    field_references={name: references[name] for name in operands},
                    observed_at=min(buys.observed_at_utc, sells.observed_at_utc),
                )
        except (KeyError, TypeError, ValueError, OverflowError):
            return invalid_namespace("activity", source=prepared.source_reference)
        # These are direct activity facts.  A score remains absent until a
        # separately versioned, outcome-independent activity policy exists.
        return SignalNamespaceV1(
            facts=facts, scores={"activity_score": SignalValueV1.missing()},
        )
    accepted = (CanonicalWalletEventV1, CanonicalWalletTradeV1)
    rows = (rows,) if isinstance(rows, accepted) else tuple(rows) if isinstance(rows, (list, tuple)) else ()
    if not rows or any(not isinstance(row, accepted) for row in rows):
        return invalid_namespace("activity", source=prepared.source_reference)
    rows = tuple(sorted(rows, key=lambda row: (row.block_timestamp_utc, row.event_id)))
    for row in rows:
        verify_nested_identity(
            source_chain=row.chain, token_address=_token_address(row), identity=identity,
        )
    buys = tuple(row for row in rows if _event_type(row) == "BUY")
    sells = tuple(row for row in rows if _event_type(row) == "SELL")
    transfers = tuple(row for row in rows if _event_type(row).startswith("TRANSFER"))
    known_buy_usd = [value for row in buys if (value := _known_usd(row)) is not None]
    known_sell_usd = [value for row in sells if (value := _known_usd(row)) is not None]
    latest_observed_at = max(_observed_at(row) for row in rows)
    facts = {
        "event_count": source_signal(prepared, value=len(rows), confidence=policy.direct_confidence,
                                     quality=policy.canonical_quality,
                                     observed_at_utc=latest_observed_at),
        "buy_count": source_signal(prepared, value=len(buys), confidence=policy.direct_confidence,
                                   quality=policy.canonical_quality,
                                   observed_at_utc=latest_observed_at),
        "sell_count": source_signal(prepared, value=len(sells), confidence=policy.direct_confidence,
                                    quality=policy.canonical_quality,
                                    observed_at_utc=latest_observed_at),
        "transfer_count": source_signal(prepared, value=len(transfers), confidence=policy.direct_confidence,
                                        quality=policy.canonical_quality,
                                        observed_at_utc=latest_observed_at),
        "buy_volume_usd": _volume_signal(prepared, buys, known_buy_usd, policy),
        "sell_volume_usd": _volume_signal(prepared, sells, known_sell_usd, policy),
    }
    trade_count = len(buys) + len(sells)
    facts["buy_event_share"] = (
        source_signal(prepared, value=len(buys) / trade_count,
                      confidence=policy.derived_confidence, quality=policy.canonical_quality,
                      observed_at_utc=latest_observed_at)
        if trade_count else SignalValueV1.missing()
    )
    scores = {"activity_score": SignalValueV1.missing()}
    return SignalNamespaceV1(facts=facts, scores=scores)


__all__ = ["ACTIVITY_ADAPTER_POLICY_V1", "adapt_activity_signals_v1"]
