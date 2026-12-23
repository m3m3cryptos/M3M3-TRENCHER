"""Point-in-time lookup of immutable canonical fused market snapshots."""
from __future__ import annotations

from m3m3.decision.adapters.common_v1 import (
    SignalSourceBindingV1, canonical_source_chain, canonical_source_digest,
)
from m3m3.decision.signal_contract_v1 import canonical_utc, parse_utc
from m3m3.fusion.projection_v1 import COMPONENT_FIELDS, FUSED_PROJECTION_VERSION, project_fused_v1
from m3m3.storage.fused_v1 import FUSED_AVAILABLE_SQL, FUSED_PRICE_TIME_SQL, read_fused_snapshot

from .common_v1 import (
    MaterializedSourceV1, SignalMaterializerPolicyV1,
    guard_point_in_time_v1, materialize_history_source_v1,
    missing_outcome_v1, source_status_v1,
)


MARKET_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-market-materializer/v1", 300,
)
_SOLANA_NAMESPACES = ("SOL", "sol", "solana", "solana:mainnet")
_ROBINHOOD_NAMESPACES = ("ROBINHOOD", "robinhood", "robinhood:mainnet")


def _select_fused_snapshot_row_v1(connection, *, identity, evaluated_at_utc, component=None):
    """Select the immutable fused snapshot at the shared point-in-time cutoff."""
    namespaces = _SOLANA_NAMESPACES if identity.chain == "solana" else _ROBINHOOD_NAMESPACES
    placeholders = ",".join("?" for _ in namespaces)
    evaluated = canonical_utc(evaluated_at_utc)
    eligible = "1"
    ordering = FUSED_PRICE_TIME_SQL if component == "market" else "fused_at_utc"
    if component == "liquidity":
        eligible = "json_extract(snapshot_json,'$.features.liquidity_usd.availability')='VALUE'"
        ordering = "COALESCE(json_extract(snapshot_json,'$.features.liquidity_usd.source_observed_at'),fused_at_utc)"
    elif component in {"holder", "activity"}:
        eligible = " OR ".join(f"json_extract(snapshot_json,'$.features.{field}.availability')='VALUE'"
                               for field in COMPONENT_FIELDS[component])
    rows = connection.execute(
        f"""SELECT snapshot_id,{FUSED_AVAILABLE_SQL} FROM fused_v1_snapshots
             WHERE chain IN ({placeholders}) AND address=?
               AND julianday({FUSED_AVAILABLE_SQL})<=julianday(?)
               AND ({ordering}) IS NOT NULL AND ({eligible})
             ORDER BY julianday({ordering}) DESC,julianday(fused_at_utc) DESC,snapshot_id DESC""",
        (*namespaces, identity.token_address, evaluated),
    )
    return next((row for row in rows if parse_utc(row[1]) <= parse_utc(evaluated)), None)


def _materialize_fused_v1(
    component, *, history, connection, identity, evaluated_at_utc, policy,
):
    evaluated = canonical_utc(evaluated_at_utc)
    if connection is None:
        return materialize_history_source_v1(
            component=component, history=history, identity=identity,
            evaluated_at_utc=evaluated, policy=policy,
        )
    try:
        row = _select_fused_snapshot_row_v1(
            connection, identity=identity, evaluated_at_utc=evaluated, component=component,
        )
        rejections = 0
    except Exception:
        return MaterializedSourceV1(
            component, "INVALID", None, policy.materializer_version,
            reason="FUSED_STORE_QUERY_FAILED",
        )
    if row is None:
        return missing_outcome_v1(
            component, policy, rejections=rejections,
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
            return missing_outcome_v1(component, policy, reason="NO_REAL_FUSED_FEATURE_AT_OR_BEFORE_EVALUATION")
        observed = projection.observed_at_utc
        guard_point_in_time_v1(
            observed_at_utc=observed, persisted_at_utc=persisted,
            evaluated_at_utc=evaluated,
        )
        source = SignalSourceBindingV1(
            identity.chain, identity.network, identity.token_address, observed,
            "m3m3:fused-v1", FUSED_PROJECTION_VERSION,
            snapshot.identity.snapshot_id, snapshot,
            canonical_source_digest(snapshot), projection_references=projection.references,
        )
        status = source_status_v1(
            observed, evaluated_at_utc=evaluated,
            stale_after_seconds=policy.stale_after_seconds,
        )
    except Exception:
        return MaterializedSourceV1(
            component, "INVALID", None, policy.materializer_version,
            rejections, "FUSED_SNAPSHOT_INVALID",
        )
    return MaterializedSourceV1(
        component, status, source, policy.materializer_version, rejections,
        source_persisted_at_utc=persisted, source_record_id=snapshot_id,
    )


def materialize_market_v1(
    *, history, connection, identity, evaluated_at_utc,
    policy=MARKET_MATERIALIZER_POLICY_V1,
):
    return _materialize_fused_v1(
        "market", history=history, connection=connection, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )


__all__ = [
    "MARKET_MATERIALIZER_POLICY_V1", "_materialize_fused_v1",
    "materialize_market_v1",
]
