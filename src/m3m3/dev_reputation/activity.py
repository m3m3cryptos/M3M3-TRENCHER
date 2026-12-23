"""Activity for an explicitly supplied developer identity; no role inference."""
from __future__ import annotations

from typing import Iterable

from m3m3.events import CanonicalWalletEventV1
from m3m3.wallet_intelligence.activity import WalletActivityV1, wallet_activity


def developer_activity(events: Iterable[CanonicalWalletEventV1], *, chain: str,
                       developer_address: str, token: str | None = None) -> WalletActivityV1:
    """Caller supplies a separately evidenced developer address.

    This read-only projection does not label outcomes or update reputation.
    """
    return wallet_activity(events, chain=chain, wallet=developer_address, token=token)
