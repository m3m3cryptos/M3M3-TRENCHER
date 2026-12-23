"""Canonical domain models.

These models deliberately contain observations and provenance, not trading
instructions. They form the stable contract that ingestion and downstream
intelligence layers can converge on.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .identity import abbreviate_address, canonical_chain, token_label


@dataclass(frozen=True)
class TokenIdentity:
    chain: str
    address: str
    symbol: str | None = None
    name: str | None = None

    def validate(self) -> None:
        if not self.chain:
            raise ValueError("chain is required")
        if not self.address:
            raise ValueError("address is required")

    def canonical(self) -> "TokenIdentity":
        self.validate()
        return TokenIdentity(
            chain=canonical_chain(self.chain),
            address=self.address.strip(),
            symbol=self.symbol,
            name=self.name,
        )

    def label(self) -> str:
        """Stable human-readable token label with abbreviated contract."""
        self.validate()
        return token_label(self.symbol, self.name, self.address)

    def short_address(self) -> str:
        self.validate()
        return abbreviate_address(self.address)


@dataclass(frozen=True)
class Provenance:
    source: str
    observed_at: str
    source_id: str | None = None
    raw_ref: str | None = None
    confidence: float | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def validate(self) -> None:
        if not self.source:
            raise ValueError("provenance source is required")
        if not self.observed_at:
            raise ValueError("provenance observed_at is required")
        if self.confidence is not None and not 0 <= self.confidence <= 1:
            raise ValueError("confidence must be between 0 and 1")


@dataclass(frozen=True)
class TokenSnapshot:
    identity: TokenIdentity
    observed_at: str
    market: dict[str, Any] = field(default_factory=dict)
    flow: dict[str, Any] = field(default_factory=dict)
    wallets: dict[str, Any] = field(default_factory=dict)
    creator: dict[str, Any] = field(default_factory=dict)
    security: dict[str, Any] = field(default_factory=dict)
    derived: dict[str, Any] = field(default_factory=dict)
    provenance: Provenance | None = None
    raw: dict[str, Any] | None = None

    def validate(self) -> None:
        self.identity.validate()
        if not self.observed_at:
            raise ValueError("observed_at is required")
        if self.provenance is not None:
            self.provenance.validate()
