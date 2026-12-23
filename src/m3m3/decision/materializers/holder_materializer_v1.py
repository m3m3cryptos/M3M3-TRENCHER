"""Point-in-time materialization of versioned holder-metric snapshots."""
from .common_v1 import SignalMaterializerPolicyV1, materialize_history_source_v1
from .fused_metric_materializer_v1 import materialize_fused_metric_mapping_v1

HOLDER_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-holder-materializer/v1", 21600,
)


def materialize_holder_v1(history, *, connection=None, identity, evaluated_at_utc,
                          policy=HOLDER_MATERIALIZER_POLICY_V1):
    historical = materialize_history_source_v1(
        component="holder", history=history, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )
    if historical.status != "MISSING":
        return historical
    return materialize_fused_metric_mapping_v1(
        "holder", history=None, connection=connection, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )


__all__ = ["HOLDER_MATERIALIZER_POLICY_V1", "materialize_holder_v1"]
