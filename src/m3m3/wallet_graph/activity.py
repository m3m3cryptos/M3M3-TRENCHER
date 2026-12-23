"""Event evidence input for future graph engines; no inferred edges."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from m3m3.events import CanonicalWalletEventV1
from m3m3.events.downstream_token_flow_v1 import CanonicalWalletAssetTransferV1
from m3m3.wallet_intelligence.activity import activity_timeline

FUTURE_RELATION_TYPES_V1 = frozenset({
    "transfer_between_wallets", "same_source_funding", "synchronized_activity",
    "dev_team_relation", "bundler_relation", "repeated_co_movement",
})


@dataclass(frozen=True)
class GraphActivityEvidenceV1:
    """Preserves full event identity/provenance without asserting a relation."""
    event: CanonicalWalletEventV1


@dataclass(frozen=True)
class GraphAssetTransferEvidenceV1:
    """Descriptive transfer evidence; it makes no ownership relationship claim."""
    transfer: CanonicalWalletAssetTransferV1
    relation_type: str = "transfer_between_wallets"

    def __post_init__(self):
        if not isinstance(self.transfer, CanonicalWalletAssetTransferV1):
            raise ValueError("validated canonical transfer required")
        if self.relation_type != "transfer_between_wallets":
            raise ValueError("unsupported descriptive transfer relation")


def graph_activity(events: Iterable[CanonicalWalletEventV1]) -> tuple[GraphActivityEvidenceV1, ...]:
    return tuple(GraphActivityEvidenceV1(event) for event in activity_timeline(events))


def graph_transfer_evidence(transfers):
    """Bridge canonical transfers without producing WalletRelation or ownership."""
    unique = {}
    for transfer in transfers:
        evidence = GraphAssetTransferEvidenceV1(transfer)
        previous = unique.get(transfer.transfer_id)
        if previous is not None and previous != evidence:
            raise ValueError("conflicting duplicate transfer evidence")
        unique[transfer.transfer_id] = evidence
    return tuple(unique[key] for key in sorted(unique))
