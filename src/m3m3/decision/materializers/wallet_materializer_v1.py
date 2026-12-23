"""Point-in-time materialization of explicitly token-bound wallet profiles."""
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.local_evidence_v1 import wallet_event_metrics, wallet_window_members

from .common_v1 import SignalMaterializerPolicyV1, materialize_history_source_v1

WALLET_MATERIALIZER_POLICY_V1 = SignalMaterializerPolicyV1(
    "m3m3-wallet-materializer/v1", 86400,
)


def _wallet_payload_at(record, payload, evaluated_at):
    members = record.payload.get("wallet_window")
    if members is None:
        # An older aggregate does not establish which members are still eligible.
        if record.source_name.split("+", 1)[0] == "canonical_wallet_events_at_t":
            return None
        return payload, record.source_digest
    active = wallet_window_members(members, evaluated_at)
    if not active:
        return None
    if active == members:
        return payload, record.source_digest
    wallet, _ = wallet_event_metrics(active)
    return {**payload, **wallet}, canonical_digest([record.source_digest, active])


def materialize_wallet_v1(history, *, identity, evaluated_at_utc,
                          policy=WALLET_MATERIALIZER_POLICY_V1):
    return materialize_history_source_v1(
        component="wallet", history=history, identity=identity,
        evaluated_at_utc=evaluated_at_utc, policy=policy, project_payload=_wallet_payload_at,
    )


__all__ = ["WALLET_MATERIALIZER_POLICY_V1", "materialize_wallet_v1"]
