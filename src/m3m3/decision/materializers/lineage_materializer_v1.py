"""Point-in-time materialization of versioned lineage-state snapshots."""
from .common_v1 import SignalMaterializerPolicyV1, materialize_history_source_v1

LINEAGE_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-lineage-materializer/v1", 3600,
    applicable_chains=frozenset({"solana"}),
)


def materialize_lineage_v1(history, *, identity, evaluated_at_utc,
                           policy=LINEAGE_MATERIALIZER_POLICY_V1):
    return materialize_history_source_v1(
        component="lineage", history=history, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )


__all__ = ["LINEAGE_MATERIALIZER_POLICY_V1", "materialize_lineage_v1"]
