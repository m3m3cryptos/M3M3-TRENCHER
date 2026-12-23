"""Explicit-only point-in-time CME materialization; automatic runtime stays missing."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone

from m3m3.decision.adapters.common_v1 import SignalSourceBindingV1

from .common_v1 import (
    MaterializedSourceV1, SignalMaterializerPolicyV1,
    guard_point_in_time_v1, materialize_history_source_v1,
    missing_outcome_v1, source_status_v1,
)


MIGRATION_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-migration-materializer/v1", 3600,
)


def materialize_migration_v1(
    *, history=None, explicit_source=None, explicit_persisted_at_utc=None,
    identity, evaluated_at_utc,
    policy=MIGRATION_MATERIALIZER_POLICY_V1,
):
    historical = materialize_history_source_v1(
        component="migration", history=history, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )
    if (historical.status == "CONNECTED" and historical.source is not None
            and historical.source.source_name == "bounded_cme_wallet_events_at_t"):
        # The bounded reducer admits events strictly after T-900. A saved
        # episode ceases to be that window's result when its first event leaves.
        try:
            starts = [datetime.fromisoformat(row["window_start"]) for row in historical.source.payload]
            # CME emits UTC without a suffix.
            begins = min(when if when.tzinfo else when.replace(tzinfo=timezone.utc) for when in starts)
        except (KeyError, TypeError, ValueError):
            return replace(historical, status="INVALID", source=None, reason="CME_INPUT_WINDOW_INVALID")
        if datetime.fromisoformat(evaluated_at_utc) >= begins + timedelta(seconds=900):
            historical = replace(historical, status="STALE", reason="CME_INPUT_WINDOW_EXPIRED")
    if historical.status != "MISSING":
        return historical
    if explicit_source is None:
        return missing_outcome_v1(
            "migration", policy,
            rejections=historical.point_in_time_rejections,
            reason="CME_RUNTIME_SOURCE_UNAVAILABLE",
        )
    if not isinstance(explicit_source, SignalSourceBindingV1):
        return MaterializedSourceV1(
            "migration", "INVALID", None, policy.materializer_version,
            reason="EXPLICIT_CME_SOURCE_INVALID",
        )
    if (explicit_source.chain, explicit_source.network, explicit_source.token_address) != (
            identity.chain, identity.network, identity.token_address):
        return MaterializedSourceV1(
            "migration", "INVALID", None, policy.materializer_version,
            reason="EXPLICIT_CME_IDENTITY_MISMATCH",
        )
    try:
        explicit_source.digest
    except Exception:
        return MaterializedSourceV1(
            "migration", "INVALID", None, policy.materializer_version,
            reason="EXPLICIT_CME_PAYLOAD_INVALID",
        )
    if explicit_persisted_at_utc is None or explicit_source.observed_at_utc is None:
        return MaterializedSourceV1(
            "migration", "INVALID", None, policy.materializer_version,
            reason="EXPLICIT_CME_TIMESTAMP_REQUIRED",
        )
    try:
        guard_point_in_time_v1(
            observed_at_utc=explicit_source.observed_at_utc,
            persisted_at_utc=explicit_persisted_at_utc,
            evaluated_at_utc=evaluated_at_utc,
        )
    except Exception:
        return MaterializedSourceV1(
            "migration", "INVALID", None, policy.materializer_version, 1,
            "FUTURE_CME_SOURCE_REJECTED",
        )
    return MaterializedSourceV1(
        "migration", source_status_v1(
            explicit_source.observed_at_utc,
            evaluated_at_utc=evaluated_at_utc,
            stale_after_seconds=policy.stale_after_seconds,
        ), explicit_source, policy.materializer_version,
        source_persisted_at_utc=explicit_persisted_at_utc,
        source_record_id=explicit_source.source_identity,
    )


__all__ = ["MIGRATION_MATERIALIZER_POLICY_V1", "materialize_migration_v1"]
