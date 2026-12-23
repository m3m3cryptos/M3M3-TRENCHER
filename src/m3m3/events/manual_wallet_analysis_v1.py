"""Immutable output contract for descriptive manual wallet analysis."""
from __future__ import annotations

from dataclasses import dataclass

from m3m3.events.wallet_v1 import utc_timestamp


SCHEMA_VERSION = "manual-wallet-analysis/v1"
_SECTIONS = ("identity", "coverage", "activity", "capital_flow", "outcomes",
             "downstream", "behavior", "graph")
_FORBIDDEN_KEYS = frozenset({
    "score", "quality_score", "smart_wallet_score", "rank", "ranking", "tier",
    "recommendation", "pnl", "profit", "confidence",
})


def _validate_tree(value):
    if isinstance(value, float):
        raise ValueError("manual wallet analysis cannot contain floats")
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str) or key.lower() in _FORBIDDEN_KEYS:
                raise ValueError("unsupported manual wallet analysis field")
            _validate_tree(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _validate_tree(item)


@dataclass(frozen=True)
class ManualWalletAnalysisV1:
    identity: dict
    coverage: dict
    activity: dict
    capital_flow: dict
    outcomes: dict
    downstream: dict
    behavior: dict
    graph: dict
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported manual wallet analysis schema")
        if any(type(getattr(self, name)) is not dict for name in _SECTIONS):
            raise ValueError("manual wallet analysis sections must be dictionaries")
        identity = self.identity
        if set(identity) != {"chain", "wallet", "analysis_start", "analysis_end", "as_of_utc"}:
            raise ValueError("invalid manual wallet analysis identity")
        if not isinstance(identity["chain"], str) or not identity["chain"]:
            raise ValueError("chain required")
        if not isinstance(identity["wallet"], str) or not identity["wallet"]:
            raise ValueError("wallet required")
        for name in ("analysis_start", "analysis_end"):
            if identity[name] is not None:
                utc_timestamp(identity[name])
        utc_timestamp(identity["as_of_utc"])
        _validate_tree(self.to_dict())

    def to_dict(self):
        return {name: getattr(self, name) for name in _SECTIONS} | {
            "schema_version": self.schema_version,
        }
