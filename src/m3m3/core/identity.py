"""Canonical chain and token identity helpers.

Identity is infrastructure: downstream systems must not each invent their own
chain aliases or display formatting.
"""
from __future__ import annotations

_CHAIN_ALIASES = {
    "solana": "sol",
    "sol": "sol",
    "mainnet": "sol",
    "robinhood": "robinhood",
    "ethereum": "ethereum",
    "eth": "ethereum",
}


def canonical_chain(chain: str) -> str:
    value = str(chain or "").strip().lower()
    if not value:
        raise ValueError("chain is required")
    return _CHAIN_ALIASES.get(value, value)


def abbreviate_address(address: str, length: int = 4) -> str:
    value = str(address or "").strip()
    if not value:
        raise ValueError("address is required")
    if len(value) <= length * 2:
        return value
    return f"{value[:length]}...{value[-length:]}"


def token_label(symbol: str | None, name: str | None, address: str) -> str:
    display = str(symbol or name or "TOKEN").strip() or "TOKEN"
    return f"{display} {abbreviate_address(address)}"
