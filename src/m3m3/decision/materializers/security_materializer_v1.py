"""Point-in-time materialization of token-bound legacy RiskAssessment snapshots."""
from .common_v1 import SignalMaterializerPolicyV1, materialize_history_source_v1

SECURITY_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-security-materializer/v1", 3600,
)


def materialize_security_v1(history, *, identity, evaluated_at_utc,
                            policy=SECURITY_MATERIALIZER_POLICY_V1):
    return materialize_history_source_v1(
        component="security", history=history, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )


__all__ = ["SECURITY_MATERIALIZER_POLICY_V1", "materialize_security_v1"]
