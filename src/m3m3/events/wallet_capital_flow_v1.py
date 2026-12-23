"""Chain-agnostic exact contracts for observed trade-derived capital flow."""
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetReferenceV1, _nonempty, _sha,
)
from m3m3.events.wallet_v1 import utc_timestamp

ASSET_FLOW_SCHEMA_VERSION = "canonical-asset-flow-delta/v1"
SEQUENCE_FLOW_SCHEMA_VERSION = "wallet-sequence-net-flow/v1"
OBSERVED_FLOW_SCHEMA_VERSION = "wallet-observed-capital-flow/v1"


def _integer(value, name, *, signed=False):
    if type(value) is not int or (not signed and value < 0):
        raise ValueError(f"{name} must be an exact {'signed' if signed else 'nonnegative'} integer")


def exact_signed_decimal(raw_delta, decimals):
    """Construct a signed base-10 Decimal without consulting its context."""
    _integer(raw_delta, "raw delta", signed=True)
    _integer(decimals, "decimals")
    absolute = abs(raw_delta)
    digits = tuple(int(char) for char in str(absolute))
    return Decimal((1 if raw_delta < 0 else 0, digits, -decimals))


def _event_ids(values, *, allow_empty=False):
    if (type(values) is not tuple or (not allow_empty and not values)
            or any(not isinstance(item, str) for item in values)
            or len(set(values)) != len(values)):
        raise ValueError("contributing event IDs must be an immutable unique tuple")
    for event_id in values:
        _sha(event_id, "event ID")


def _flow_collection(values):
    if (type(values) is not tuple
            or any(not isinstance(item, CanonicalAssetFlowDeltaV1) for item in values)):
        raise ValueError("asset net flows must be immutable validated values")
    keys = tuple(item.asset.identity for item in values)
    if keys != tuple(sorted(set(keys))) or any(item.raw_delta == 0 for item in values):
        raise ValueError("asset net flows must be unique, ordered, and nonzero")


@dataclass(frozen=True)
class CanonicalAssetFlowDeltaV1:
    asset: CanonicalAssetReferenceV1
    raw_delta: int
    decimals: int
    exact_delta: Decimal
    contributing_event_ids: tuple[str, ...]
    schema_version: str = ASSET_FLOW_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != ASSET_FLOW_SCHEMA_VERSION:
            raise ValueError("unsupported canonical asset flow schema")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        _integer(self.raw_delta, "raw delta", signed=True)
        _integer(self.decimals, "decimals")
        if (not isinstance(self.exact_delta, Decimal)
                or self.exact_delta != exact_signed_decimal(self.raw_delta, self.decimals)):
            raise ValueError("exact delta must match raw delta and decimals")
        _event_ids(self.contributing_event_ids)

    @classmethod
    def exact(cls, *, asset, raw_delta, decimals, contributing_event_ids):
        return cls(asset, raw_delta, decimals,
                   exact_signed_decimal(raw_delta, decimals),
                   tuple(contributing_event_ids))

    def to_dict(self):
        return {
            "asset": self.asset.to_dict(), "raw_delta": self.raw_delta,
            "decimals": self.decimals,
            "exact_delta": format(self.exact_delta, "f"),
            "contributing_event_ids": list(self.contributing_event_ids),
            "schema_version": self.schema_version,
        }


@dataclass(frozen=True)
class WalletSequenceNetFlowV1:
    sequence_id: str
    chain: str
    wallet_address: str
    start_timestamp_utc: str
    end_timestamp_utc: str
    event_ids: tuple[str, ...]
    asset_net_flows: tuple[CanonicalAssetFlowDeltaV1, ...]
    nonzero_asset_count: int
    schema_version: str = SEQUENCE_FLOW_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != SEQUENCE_FLOW_SCHEMA_VERSION:
            raise ValueError("unsupported sequence net flow schema")
        _sha(self.sequence_id, "sequence ID")
        _nonempty(self.chain, "chain")
        _nonempty(self.wallet_address, "wallet address")
        object.__setattr__(self, "start_timestamp_utc", utc_timestamp(self.start_timestamp_utc))
        object.__setattr__(self, "end_timestamp_utc", utc_timestamp(self.end_timestamp_utc))
        _event_ids(self.event_ids)
        _flow_collection(self.asset_net_flows)
        if (type(self.nonzero_asset_count) is not int
                or self.nonzero_asset_count != len(self.asset_net_flows)):
            raise ValueError("nonzero asset count contradicts net flows")

    @property
    def net_flow_id(self):
        identity = [self.schema_version, self.sequence_id, self.event_ids]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {
            "net_flow_id": self.net_flow_id, "sequence_id": self.sequence_id,
            "chain": self.chain, "wallet_address": self.wallet_address,
            "start_timestamp_utc": self.start_timestamp_utc,
            "end_timestamp_utc": self.end_timestamp_utc,
            "event_ids": list(self.event_ids),
            "asset_net_flows": [item.to_dict() for item in self.asset_net_flows],
            "nonzero_asset_count": self.nonzero_asset_count,
            "schema_version": self.schema_version,
        }


@dataclass(frozen=True)
class WalletObservedCapitalFlowV1:
    chain: str
    wallet_address: str
    start_timestamp_utc: str | None
    end_timestamp_utc: str | None
    event_ids: tuple[str, ...]
    asset_net_flows: tuple[CanonicalAssetFlowDeltaV1, ...]
    trade_count: int
    sequence_count: int | None = None
    schema_version: str = OBSERVED_FLOW_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != OBSERVED_FLOW_SCHEMA_VERSION:
            raise ValueError("unsupported observed capital flow schema")
        _nonempty(self.chain, "chain")
        _nonempty(self.wallet_address, "wallet address")
        if (self.start_timestamp_utc is None) != (self.end_timestamp_utc is None):
            raise ValueError("observed time bounds must both be present or absent")
        if self.start_timestamp_utc is not None:
            object.__setattr__(self, "start_timestamp_utc", utc_timestamp(self.start_timestamp_utc))
            object.__setattr__(self, "end_timestamp_utc", utc_timestamp(self.end_timestamp_utc))
        _event_ids(self.event_ids, allow_empty=True)
        _flow_collection(self.asset_net_flows)
        if type(self.trade_count) is not int or self.trade_count != len(self.event_ids):
            raise ValueError("trade count contradicts observed event IDs")
        if self.trade_count == 0 and self.start_timestamp_utc is not None:
            raise ValueError("empty observed flow cannot have inferred time bounds")
        if self.trade_count and self.start_timestamp_utc is None:
            raise ValueError("nonempty observed flow requires time bounds")
        if self.sequence_count is not None and (
                type(self.sequence_count) is not int or self.sequence_count < 0):
            raise ValueError("sequence count must be nonnegative or null")

    @property
    def observed_flow_id(self):
        identity = [self.schema_version, self.chain, self.wallet_address, self.event_ids]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {
            "observed_flow_id": self.observed_flow_id, "chain": self.chain,
            "wallet_address": self.wallet_address,
            "start_timestamp_utc": self.start_timestamp_utc,
            "end_timestamp_utc": self.end_timestamp_utc,
            "event_ids": list(self.event_ids),
            "asset_net_flows": [item.to_dict() for item in self.asset_net_flows],
            "trade_count": self.trade_count, "sequence_count": self.sequence_count,
            "schema_version": self.schema_version,
        }
