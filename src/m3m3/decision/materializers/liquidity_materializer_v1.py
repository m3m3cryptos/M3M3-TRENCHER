"""Point-in-time liquidity view over the canonical fused snapshot store."""
from .common_v1 import SignalMaterializerPolicyV1
from .market_materializer_v1 import _materialize_fused_v1

LIQUIDITY_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-liquidity-materializer/v1", 300,
)


def materialize_liquidity_v1(
    *, history, connection, identity, evaluated_at_utc,
    policy=LIQUIDITY_MATERIALIZER_POLICY_V1,
):
    return _materialize_fused_v1(
        "liquidity", history=history, connection=connection, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )


__all__ = ["LIQUIDITY_MATERIALIZER_POLICY_V1", "materialize_liquidity_v1"]
