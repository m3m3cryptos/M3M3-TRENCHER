"""Evidence-backed wallet graph contracts."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

RELATION_TYPES = frozenset({
    "dev", "creator", "dev_team", "bundler", "same_source",
    "synchronized", "related",
})


@dataclass(frozen=True)
class WalletRelation:
    chain: str
    source_wallet: str
    target_wallet: str
    relation_type: str
    first_seen: str
    last_seen: str
    source: str
    token: str | None = None
    confidence: float | None = None
    evidence: dict[str, Any] | None = None

    def validate(self) -> None:
        if not self.chain or not self.source_wallet or not self.target_wallet:
            raise ValueError("wallet relation identity is required")
        if self.source_wallet == self.target_wallet:
            raise ValueError("wallet relation cannot be self-referential")
        if self.relation_type not in RELATION_TYPES:
            raise ValueError(f"Unsupported wallet relation type: {self.relation_type}")
        if not self.first_seen or not self.last_seen or not self.source:
            raise ValueError("wallet relation temporal/source fields are required")
        if self.confidence is not None and not 0 <= self.confidence <= 1:
            raise ValueError("confidence must be between 0 and 1")
