"""GMGN market discovery without persistence or tracking side effects."""
from __future__ import annotations

from typing import Any

from .client import GMGNClient

CHAINS = ("sol", "robinhood")


def extract_tokens(data: Any) -> list[dict[str, Any]]:
    """Flatten the supported trench categories and retain their source category."""
    if not isinstance(data, dict):
        return []
    tokens: list[dict[str, Any]] = []
    for category in ("new_creation", "near_completion", "completed"):
        items = data.get(category, [])
        if not isinstance(items, list):
            continue
        for token in items:
            if not isinstance(token, dict):
                continue
            item = dict(token)
            item["_gmgn_category"] = category
            tokens.append(item)
    return tokens


def discover_chain(chain: str, *, client: GMGNClient | None = None, limit: int = 20) -> tuple[Any, list[dict[str, Any]]]:
    """Acquire one market snapshot and return raw payload plus discovered tokens."""
    client = client or GMGNClient()
    response = client.run([
        "market", "trenches", "--chain", chain, "--type", "new_creation",
        "--limit", limit, "--raw",
    ])
    if response.returncode != 0:
        raise RuntimeError(f"GMGN error:\n{response.stderr}")
    return response.payload, extract_tokens(response.payload)


def discover_all(*, chains: tuple[str, ...] = CHAINS, client: GMGNClient | None = None, limit: int = 20) -> dict[str, tuple[Any, list[dict[str, Any]]]]:
    client = client or GMGNClient()
    return {chain: discover_chain(chain, client=client, limit=limit) for chain in chains}


__all__ = ["CHAINS", "discover_chain", "discover_all", "extract_tokens"]
