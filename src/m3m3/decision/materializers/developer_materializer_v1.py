"""Point-in-time materialization of persisted developer-reputation snapshots."""
from .common_v1 import SignalMaterializerPolicyV1, materialize_history_source_v1

DEVELOPER_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-developer-materializer/v1", 604800,
)


def materialize_developer_v1(history, *, identity, evaluated_at_utc,
                             policy=DEVELOPER_MATERIALIZER_POLICY_V1):
    return materialize_history_source_v1(
        component="developer", history=history, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )


__all__ = ["DEVELOPER_MATERIALIZER_POLICY_V1", "materialize_developer_v1"]
