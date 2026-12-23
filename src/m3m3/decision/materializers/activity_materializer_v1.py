"""Read-only point-in-time materialization of canonical activity and trades."""
from __future__ import annotations

from datetime import timedelta
import hashlib

from m3m3.decision.adapters.common_v1 import (
    SignalSourceBindingV1, canonical_source_chain, canonical_source_digest,
)
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc
from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.wallet_v1 import CanonicalWalletEventV1

from .common_v1 import (
    MaterializedSourceV1, SignalMaterializerPolicyV1,
    guard_point_in_time_v1, materialize_history_source_v1,
    missing_outcome_v1, source_status_v1,
)
from .fused_metric_materializer_v1 import materialize_fused_metric_mapping_v1


ACTIVITY_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-activity-materializer/v1", 600,
)


def _availability_time(row) -> str:
    return row.observed_at_utc if isinstance(row, CanonicalWalletEventV1) else row.block_timestamp_utc


def _belongs(row, identity) -> bool:
    token = row.token_address if isinstance(row, CanonicalWalletEventV1) else row.target.asset.identifier
    return canonical_source_chain(row.chain) == identity.chain and token == identity.token_address


def materialize_activity_v1(
    *, history, event_store, trade_store, connection=None, identity, evaluated_at_utc,
    policy=ACTIVITY_MATERIALIZER_POLICY_V1,
):
    evaluated = canonical_utc(evaluated_at_utc)
    historical = materialize_history_source_v1(
        component="activity", history=history, identity=identity,
        evaluated_at_utc=evaluated, policy=policy,
    )
    if historical.status != "MISSING":
        return historical
    rejections = historical.point_in_time_rejections
    rows = []
    try:
        exclusive_end = (
            parse_utc(evaluated) + timedelta(microseconds=1)
        ).isoformat(timespec="microseconds").replace("+00:00", "Z")
        events = () if event_store is None else tuple(
            event_store.query(token=identity.token_address, end=exclusive_end)
        )
        trades = () if trade_store is None else tuple(trade_store.query(
            target_kind="TOKEN", target_identifier=identity.token_address,
            end=exclusive_end,
        ))
    except Exception:
        return MaterializedSourceV1(
            "activity", "INVALID", None, policy.materializer_version,
            rejections, "ACTIVITY_STORE_QUERY_FAILED",
        )
    evaluated_dt = parse_utc(evaluated)
    for row in (*events, *trades):
        if not isinstance(row, (CanonicalWalletEventV1, CanonicalWalletTradeV1)):
            return MaterializedSourceV1(
                "activity", "INVALID", None, policy.materializer_version,
                rejections, "ACTIVITY_STORE_RETURNED_INVALID_ROW",
            )
        if not _belongs(row, identity):
            continue
        event_time = parse_utc(row.block_timestamp_utc)
        available_time = parse_utc(_availability_time(row))
        if event_time > evaluated_dt or available_time > evaluated_dt:
            rejections += 1
            continue
        rows.append(row)
    if not rows:
        return materialize_fused_metric_mapping_v1(
            "activity", history=None, connection=connection, identity=identity,
            evaluated_at_utc=evaluated, policy=policy,
        )
    rows = tuple(sorted(
        rows, key=lambda row: (
            row.block_timestamp_utc, row.schema_version, row.event_id,
        ),
    ))
    observed = max(_availability_time(row) for row in rows)
    try:
        guard_point_in_time_v1(
            observed_at_utc=observed, persisted_at_utc=None,
            evaluated_at_utc=evaluated,
        )
        payload_digest = canonical_source_digest(rows)
        identity_digest = hashlib.sha256(
            "|".join(f"{row.schema_version}:{row.event_id}" for row in rows).encode("utf-8")
        ).hexdigest()
        source = SignalSourceBindingV1(
            identity.chain, identity.network, identity.token_address, observed,
            "m3m3:canonical-wallet-activity", "canonical-wallet-activity/v1",
            f"activity-set:{identity_digest}", rows, payload_digest,
        )
        status = source_status_v1(
            observed, evaluated_at_utc=evaluated,
            stale_after_seconds=policy.stale_after_seconds,
        )
    except Exception:
        return MaterializedSourceV1(
            "activity", "INVALID", None, policy.materializer_version,
            rejections, "ACTIVITY_SOURCE_INVALID",
        )
    return MaterializedSourceV1(
        "activity", status, source, policy.materializer_version, rejections,
    )


__all__ = ["ACTIVITY_MATERIALIZER_POLICY_V1", "materialize_activity_v1"]
