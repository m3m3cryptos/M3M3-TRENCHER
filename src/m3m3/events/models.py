"""Canonical wallet event domain model."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

EVENT_TYPES = frozenset({
    "BUY", "SELL", "TRANSFER_IN", "TRANSFER_OUT", "FUNDING",
    "MINT", "BURN", "LP_ADD", "LP_REMOVE",
})


@dataclass(frozen=True)
class WalletEvent:
    chain: str
    timestamp: str
    wallet: str
    token: str
    event_type: str
    source: str
    counterparty: str | None = None
    amount: float | None = None
    amount_usd: float | None = None
    tx_hash: str | None = None
    block_number: int | None = None
    confidence: float | None = None
    evidence: dict[str, Any] | None = None

    def validate(self) -> None:
        if self.event_type.upper() not in EVENT_TYPES:
            raise ValueError(f"Unsupported event type: {self.event_type}")
        for field in ("chain", "timestamp", "wallet", "token", "source"):
            if not getattr(self, field):
                raise ValueError(f"WalletEvent.{field} is required")
        if self.confidence is not None and not 0 <= self.confidence <= 1:
            raise ValueError("confidence must be between 0 and 1")

    def to_dict(self) -> dict[str, Any]:
        self.validate()
        data = asdict(self)
        data["event_type"] = self.event_type.upper()
        return data
