"""Chain-agnostic immutable contracts for canonical trade sequences."""
from dataclasses import dataclass
from decimal import Decimal
from datetime import datetime, timezone
import hashlib
import json

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetReferenceV1, exact_decimal, _nonempty, _sha,
)
from m3m3.events.wallet_v1 import utc_timestamp

FLOW_SCHEMA_VERSION = "canonical-trade-flow/v1"
LINK_SCHEMA_VERSION = "wallet-trade-sequence-link/v1"
SEQUENCE_SCHEMA_VERSION = "wallet-trade-sequence/v1"
AMOUNT_RELATIONS = frozenset({
    "EXACT", "NEXT_INPUT_LESS_THAN_PREVIOUS_OUTPUT",
    "NEXT_INPUT_GREATER_THAN_PREVIOUS_OUTPUT",
})
STRUCTURAL_ROLES = frozenset({"START", "INTERMEDIATE", "END", "STANDALONE"})


def _uint(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be an exact nonnegative integer")


def _exact_seconds(microseconds):
    return exact_decimal(microseconds, 6)


def _timestamp_microseconds(value):
    parsed = datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return ((delta.days * 86_400 + delta.seconds) * 1_000_000
            + delta.microseconds)


def _amount_text(value):
    return format(value, "f")


@dataclass(frozen=True)
class CanonicalTradeFlowV1:
    event_id: str
    chain: str
    wallet_address: str
    tx_hash: str
    timestamp_utc: str
    from_asset: CanonicalAssetReferenceV1
    from_raw_amount: int
    from_decimals: int
    from_exact_amount: Decimal
    to_asset: CanonicalAssetReferenceV1
    to_raw_amount: int
    to_decimals: int
    to_exact_amount: Decimal
    trade_type: str
    schema_version: str = FLOW_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != FLOW_SCHEMA_VERSION:
            raise ValueError("unsupported canonical trade flow schema")
        _sha(self.event_id, "event ID")
        for value, name in ((self.chain, "chain"), (self.wallet_address, "wallet"),
                            (self.tx_hash, "transaction hash")):
            _nonempty(value, name)
        object.__setattr__(self, "timestamp_utc", utc_timestamp(self.timestamp_utc))
        if (not isinstance(self.from_asset, CanonicalAssetReferenceV1)
                or not isinstance(self.to_asset, CanonicalAssetReferenceV1)
                or self.from_asset == self.to_asset):
            raise ValueError("flow requires two distinct canonical assets")
        for raw, decimals, amount, name in (
                (self.from_raw_amount, self.from_decimals,
                 self.from_exact_amount, "from"),
                (self.to_raw_amount, self.to_decimals,
                 self.to_exact_amount, "to")):
            _uint(raw, f"{name} raw amount")
            _uint(decimals, f"{name} decimals")
            if raw == 0 or not isinstance(amount, Decimal) or amount != exact_decimal(raw, decimals):
                raise ValueError(f"{name} amount must be positive and exact")
        if self.trade_type not in {"BUY", "SELL"}:
            raise ValueError("flow trade type must be BUY or SELL")

    def to_dict(self):
        return {
            "event_id": self.event_id, "chain": self.chain,
            "wallet_address": self.wallet_address, "tx_hash": self.tx_hash,
            "timestamp_utc": self.timestamp_utc,
            "from_asset": self.from_asset.to_dict(),
            "from_raw_amount": self.from_raw_amount,
            "from_decimals": self.from_decimals,
            "from_exact_amount": _amount_text(self.from_exact_amount),
            "to_asset": self.to_asset.to_dict(),
            "to_raw_amount": self.to_raw_amount,
            "to_decimals": self.to_decimals,
            "to_exact_amount": _amount_text(self.to_exact_amount),
            "trade_type": self.trade_type, "schema_version": self.schema_version,
        }


@dataclass(frozen=True)
class WalletTradeSequenceLinkV1:
    previous_event_id: str
    next_event_id: str
    intermediate_asset: CanonicalAssetReferenceV1
    time_gap_seconds: Decimal
    previous_output_raw: int
    previous_output_decimals: int
    next_input_raw: int
    next_input_decimals: int
    amount_relation: str
    schema_version: str = LINK_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != LINK_SCHEMA_VERSION:
            raise ValueError("unsupported trade sequence link schema")
        _sha(self.previous_event_id, "previous event ID")
        _sha(self.next_event_id, "next event ID")
        if self.previous_event_id == self.next_event_id:
            raise ValueError("link event IDs must differ")
        if not isinstance(self.intermediate_asset, CanonicalAssetReferenceV1):
            raise ValueError("validated intermediate asset required")
        if (not isinstance(self.time_gap_seconds, Decimal)
                or not self.time_gap_seconds.is_finite()
                or self.time_gap_seconds < 0):
            raise ValueError("time gap must be an exact nonnegative Decimal")
        for value, name in (
                (self.previous_output_raw, "previous output"),
                (self.next_input_raw, "next input"),
                (self.previous_output_decimals, "previous decimals"),
                (self.next_input_decimals, "next decimals")):
            _uint(value, name)
        if self.previous_output_raw == 0 or self.next_input_raw == 0:
            raise ValueError("link amounts must be positive")
        if self.previous_output_decimals != self.next_input_decimals:
            raise ValueError("same intermediate asset has contradictory decimals")
        expected = (
            "EXACT" if self.next_input_raw == self.previous_output_raw else
            "NEXT_INPUT_LESS_THAN_PREVIOUS_OUTPUT"
            if self.next_input_raw < self.previous_output_raw else
            "NEXT_INPUT_GREATER_THAN_PREVIOUS_OUTPUT"
        )
        if self.amount_relation != expected or self.amount_relation not in AMOUNT_RELATIONS:
            raise ValueError("amount relation contradicts exact raw amounts")

    @property
    def previous_output_exact(self):
        return exact_decimal(self.previous_output_raw, self.previous_output_decimals)

    @property
    def next_input_exact(self):
        return exact_decimal(self.next_input_raw, self.next_input_decimals)

    def to_dict(self):
        return {
            "previous_event_id": self.previous_event_id,
            "next_event_id": self.next_event_id,
            "intermediate_asset": self.intermediate_asset.to_dict(),
            "time_gap_seconds": _amount_text(self.time_gap_seconds),
            "previous_output_raw": self.previous_output_raw,
            "previous_output_decimals": self.previous_output_decimals,
            "previous_output_exact": _amount_text(self.previous_output_exact),
            "next_input_raw": self.next_input_raw,
            "next_input_decimals": self.next_input_decimals,
            "next_input_exact": _amount_text(self.next_input_exact),
            "amount_relation": self.amount_relation,
            "schema_version": self.schema_version,
        }


@dataclass(frozen=True)
class WalletTradeSequenceV1:
    chain: str
    wallet_address: str
    start_timestamp_utc: str
    end_timestamp_utc: str
    duration_seconds: Decimal
    event_ids: tuple[str, ...]
    trade_count: int
    asset_path: tuple[CanonicalAssetReferenceV1, ...]
    links: tuple[WalletTradeSequenceLinkV1, ...]
    structural_roles: tuple[str, ...]
    start_asset: CanonicalAssetReferenceV1
    end_asset: CanonicalAssetReferenceV1
    is_closed_asset_loop: bool
    schema_version: str = SEQUENCE_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != SEQUENCE_SCHEMA_VERSION:
            raise ValueError("unsupported wallet trade sequence schema")
        _nonempty(self.chain, "chain")
        _nonempty(self.wallet_address, "wallet address")
        object.__setattr__(self, "start_timestamp_utc", utc_timestamp(self.start_timestamp_utc))
        object.__setattr__(self, "end_timestamp_utc", utc_timestamp(self.end_timestamp_utc))
        expected_duration = _exact_seconds(
            _timestamp_microseconds(self.end_timestamp_utc)
            - _timestamp_microseconds(self.start_timestamp_utc))
        if (not isinstance(self.duration_seconds, Decimal)
                or self.duration_seconds != expected_duration
                or self.duration_seconds < 0):
            raise ValueError("sequence duration contradicts timestamps")
        if (type(self.event_ids) is not tuple or not self.event_ids
                or any(not isinstance(item, str) for item in self.event_ids)):
            raise ValueError("ordered sequence event IDs required")
        for event_id in self.event_ids:
            _sha(event_id, "event ID")
        if len(set(self.event_ids)) != len(self.event_ids):
            raise ValueError("sequence event IDs must be unique")
        if type(self.trade_count) is not int or self.trade_count != len(self.event_ids):
            raise ValueError("trade count contradicts event IDs")
        if (type(self.asset_path) is not tuple
                or len(self.asset_path) != self.trade_count + 1
                or any(not isinstance(item, CanonicalAssetReferenceV1)
                       for item in self.asset_path)):
            raise ValueError("asset path must contain one edge per trade")
        if (type(self.links) is not tuple or len(self.links) != self.trade_count - 1
                or any(not isinstance(item, WalletTradeSequenceLinkV1)
                       for item in self.links)):
            raise ValueError("sequence links must join every adjacent trade")
        expected_pairs = tuple(zip(self.event_ids, self.event_ids[1:]))
        if tuple((item.previous_event_id, item.next_event_id) for item in self.links) != expected_pairs:
            raise ValueError("links contradict ordered event IDs")
        if any(link.intermediate_asset != self.asset_path[index + 1]
               for index, link in enumerate(self.links)):
            raise ValueError("links contradict asset path")
        expected_roles = (("STANDALONE",) if self.trade_count == 1 else
                          ("START",) + ("INTERMEDIATE",) * (self.trade_count - 2) + ("END",))
        if (type(self.structural_roles) is not tuple
                or self.structural_roles != expected_roles
                or any(item not in STRUCTURAL_ROLES for item in self.structural_roles)):
            raise ValueError("structural roles contradict sequence positions")
        if (not isinstance(self.start_asset, CanonicalAssetReferenceV1)
                or not isinstance(self.end_asset, CanonicalAssetReferenceV1)
                or self.start_asset != self.asset_path[0]
                or self.end_asset != self.asset_path[-1]
                or type(self.is_closed_asset_loop) is not bool
                or self.is_closed_asset_loop != (self.start_asset == self.end_asset)):
            raise ValueError("sequence endpoints or closed-loop flag contradict asset path")

    @property
    def sequence_id(self):
        identity = [self.schema_version, self.chain, self.wallet_address, self.event_ids]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {
            "sequence_id": self.sequence_id, "chain": self.chain,
            "wallet_address": self.wallet_address,
            "start_timestamp_utc": self.start_timestamp_utc,
            "end_timestamp_utc": self.end_timestamp_utc,
            "duration_seconds": _amount_text(self.duration_seconds),
            "event_ids": list(self.event_ids), "trade_count": self.trade_count,
            "asset_path": [item.to_dict() for item in self.asset_path],
            "links": [item.to_dict() for item in self.links],
            "structural_roles": list(self.structural_roles),
            "start_asset": self.start_asset.to_dict(),
            "end_asset": self.end_asset.to_dict(),
            "is_closed_asset_loop": self.is_closed_asset_loop,
            "schema_version": self.schema_version,
        }
