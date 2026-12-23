"""Read-only at-T projection of real metrics from immutable fused snapshots."""
from __future__ import annotations

from m3m3.decision.adapters.common_v1 import (
    SignalSourceBindingV1, canonical_source_chain, canonical_source_digest,
)
from m3m3.decision.signal_contract_v1 import canonical_utc
from m3m3.fusion.projection_v1 import FUSED_PROJECTION_VERSION, project_fused_v1
from m3m3.storage.fused_v1 import read_fused_snapshot

from .common_v1 import (
    MaterializedSourceV1, guard_point_in_time_v1,
    materialize_history_source_v1, missing_outcome_v1, source_status_v1,
)
from .market_materializer_v1 import _select_fused_snapshot_row_v1


def materialize_fused_metric_mapping_v1(
    component, *, history, connection, identity, evaluated_at_utc, policy,
):
    """Project VALUE features without changing their durable temporal frontier."""
    evaluated = canonical_utc(evaluated_at_utc)
    historical = materialize_history_source_v1(
        component=component, history=history, identity=identity,
        evaluated_at_utc=evaluated, policy=policy,
    )
    if historical.status != "MISSING" or connection is None:
        return historical
    try:
        row = _select_fused_snapshot_row_v1(
            connection, identity=identity, evaluated_at_utc=evaluated, component=component,
        )
    except Exception:
        return MaterializedSourceV1(
            component, "INVALID", None, policy.materializer_version,
            reason="FUSED_STORE_QUERY_FAILED",
        )
    if row is None:
        return missing_outcome_v1(
            component, policy,
            reason="NO_FUSED_SNAPSHOT_AT_OR_BEFORE_EVALUATION",
        )
    snapshot_id, persisted = str(row[0]), str(row[1])
    try:
        candidate = read_fused_snapshot(connection, snapshot_id)
        if candidate is None:
            raise ValueError("selected fused snapshot disappeared")
        snapshot = candidate.snapshot
        if (canonical_source_chain(snapshot.identity.chain) != identity.chain
                or snapshot.identity.address != identity.token_address):
            raise ValueError("fused snapshot identity mismatch")
        projection = project_fused_v1(snapshot, component)
        if projection is None:
            return missing_outcome_v1(
                component, policy,
                reason="NO_REAL_FUSED_FEATURE_AT_OR_BEFORE_EVALUATION",
            )
        guard_point_in_time_v1(
            observed_at_utc=projection.observed_at_utc, persisted_at_utc=persisted,
            evaluated_at_utc=evaluated,
        )
        source = SignalSourceBindingV1(
            identity.chain, identity.network, identity.token_address,
            projection.observed_at_utc, f"canonical_fused_{component}_metrics",
            FUSED_PROJECTION_VERSION, projection.source_identity, projection.values,
            canonical_source_digest(projection.values), projection_references=projection.references,
        )
        status = source_status_v1(
            source.observed_at_utc, evaluated_at_utc=evaluated,
            stale_after_seconds=policy.stale_after_seconds,
        )
    except Exception:
        return MaterializedSourceV1(
            component, "INVALID", None, policy.materializer_version,
            reason="FUSED_SNAPSHOT_INVALID", source_persisted_at_utc=persisted,
            source_record_id=snapshot_id,
        )
    return MaterializedSourceV1(
        component, status, source, policy.materializer_version,
        source_persisted_at_utc=persisted, source_record_id=snapshot_id,
    )


__all__ = ["materialize_fused_metric_mapping_v1"]
