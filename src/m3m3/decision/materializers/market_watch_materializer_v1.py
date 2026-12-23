"""Point-in-time materialization of versioned targeted-market-watch state."""
from .common_v1 import SignalMaterializerPolicyV1, materialize_history_source_v1

MARKET_WATCH_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-market-watch-materializer/v1", 900,
)


def materialize_market_watch_v1(history, *, identity, evaluated_at_utc,
                                policy=MARKET_WATCH_MATERIALIZER_POLICY_V1):
    return materialize_history_source_v1(
        component="market_watch", history=history, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy,
    )


__all__ = ["MARKET_WATCH_MATERIALIZER_POLICY_V1", "materialize_market_watch_v1"]
