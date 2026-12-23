"""Chain-agnostic canonical wallet trade with two exact asset amounts."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import re

from m3m3.events.wallet_v1 import utc_timestamp

SCHEMA_VERSION = "canonical-wallet-trade/v1"
ASSET_KINDS = frozenset({"NATIVE", "TOKEN"})
TRADE_TYPES = frozenset({"BUY", "SELL"})


def _sha(value, name):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"{name} must be lowercase SHA-256")


def _nonempty(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


def exact_decimal(raw_amount, decimals):
    """Construct an exact base-10 value without using the Decimal context."""
    if type(raw_amount) is not int or raw_amount < 0:
        raise ValueError("raw amount must be an exact nonnegative integer")
    if type(decimals) is not int or decimals < 0:
        raise ValueError("decimals must be an exact nonnegative integer")
    digits = tuple(int(char) for char in str(raw_amount))
    return Decimal((0, digits, -decimals))


@dataclass(frozen=True)
class CanonicalAssetReferenceV1:
    kind: str
    identifier: str | None

    def __post_init__(self):
        if self.kind not in ASSET_KINDS:
            raise ValueError("unsupported canonical asset kind")
        if self.kind == "NATIVE":
            if self.identifier is not None:
                raise ValueError("native asset identifier must be None")
        else:
            _nonempty(self.identifier, "token identifier")

    @classmethod
    def native(cls):
        return cls("NATIVE", None)

    @classmethod
    def token(cls, identifier):
        return cls("TOKEN", identifier)

    @property
    def identity(self):
        return "NATIVE" if self.kind == "NATIVE" else f"TOKEN:{self.identifier}"

    def to_dict(self):
        return {"kind": self.kind, "identifier": self.identifier}

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict) or set(data) != {"kind", "identifier"}:
            raise ValueError("canonical asset reference has invalid fields")
        return cls(**data)


@dataclass(frozen=True)
class CanonicalAssetAmountV1:
    asset: CanonicalAssetReferenceV1
    raw_amount: int
    decimals: int
    amount: Decimal

    def __post_init__(self):
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        expected = exact_decimal(self.raw_amount, self.decimals)
        if (not isinstance(self.amount, Decimal) or not self.amount.is_finite()
                or self.amount < 0 or self.amount != expected):
            raise ValueError("amount must exactly equal raw amount scaled by decimals")

    @classmethod
    def from_raw(cls, asset, raw_amount, decimals):
        return cls(asset, raw_amount, decimals, exact_decimal(raw_amount, decimals))

    def to_dict(self):
        return {
            "asset": self.asset.to_dict(), "raw_amount": self.raw_amount,
            "decimals": self.decimals, "amount": format(self.amount, "f"),
        }

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict) or set(data) != {
                "asset", "raw_amount", "decimals", "amount"}:
            raise ValueError("canonical asset amount has invalid fields")
        if not isinstance(data["amount"], str):
            raise ValueError("serialized canonical amount must be a decimal string")
        return cls(
            CanonicalAssetReferenceV1.from_dict(data["asset"]),
            data["raw_amount"], data["decimals"], Decimal(data["amount"]))


@dataclass(frozen=True)
class CanonicalWalletTradeV1:
    chain: str
    tx_hash: str
    wallet_address: str
    block_timestamp_utc: str
    trade_type: str
    target: CanonicalAssetAmountV1
    quote: CanonicalAssetAmountV1
    source_evidence_id: str
    source_classification_id: str
    source_identifier: str
    raw_evidence_hash: str
    evidence_coverage: str | None = None
    classification_reason_codes: tuple[str, ...] = ()
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        _nonempty(self.chain, "chain")
        if self.chain != self.chain.lower() or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain):
            raise ValueError("chain must use a canonical lowercase namespace")
        for name in ("tx_hash", "wallet_address", "source_identifier"):
            _nonempty(getattr(self, name), name)
        if self.trade_type not in TRADE_TYPES or self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported canonical trade type or schema")
        if not isinstance(self.target, CanonicalAssetAmountV1) or not isinstance(
                self.quote, CanonicalAssetAmountV1):
            raise ValueError("validated target and quote amounts required")
        if self.target.asset == self.quote.asset:
            raise ValueError("canonical target and quote assets must differ")
        if self.target.raw_amount == 0 or self.quote.raw_amount == 0:
            raise ValueError("canonical trade amounts must be positive")
        _sha(self.source_evidence_id, "source evidence ID")
        _sha(self.source_classification_id, "source classification ID")
        _sha(self.raw_evidence_hash, "raw evidence hash")
        if self.evidence_coverage is not None:
            _nonempty(self.evidence_coverage, "evidence coverage")
        if (type(self.classification_reason_codes) is not tuple
                or self.classification_reason_codes != tuple(
                    sorted(set(self.classification_reason_codes)))
                or any(not isinstance(item, str) or not item
                       for item in self.classification_reason_codes)):
            raise ValueError("classification reason codes must be sorted and unique")
        object.__setattr__(self, "block_timestamp_utc", utc_timestamp(self.block_timestamp_utc))

    @property
    def event_id(self):
        identity = [
            self.schema_version, self.chain, self.tx_hash, self.wallet_address,
            self.trade_type, self.target.asset.identity, self.quote.asset.identity,
            self.source_classification_id,
        ]
        return hashlib.sha256(json.dumps(
            identity, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()

    def to_dict(self):
        return {
            "chain": self.chain, "tx_hash": self.tx_hash,
            "wallet_address": self.wallet_address,
            "block_timestamp_utc": self.block_timestamp_utc,
            "trade_type": self.trade_type, "target": self.target.to_dict(),
            "quote": self.quote.to_dict(),
            "source_evidence_id": self.source_evidence_id,
            "source_classification_id": self.source_classification_id,
            "source_identifier": self.source_identifier,
            "raw_evidence_hash": self.raw_evidence_hash,
            "evidence_coverage": self.evidence_coverage,
            "classification_reason_codes": list(self.classification_reason_codes),
            "schema_version": self.schema_version, "event_id": self.event_id,
        }

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict):
            raise ValueError("canonical trade must be an object")
        values = dict(data)
        supplied_event_id = values.pop("event_id", None)
        values["target"] = CanonicalAssetAmountV1.from_dict(values["target"])
        values["quote"] = CanonicalAssetAmountV1.from_dict(values["quote"])
        reasons = values.get("classification_reason_codes")
        if not isinstance(reasons, list):
            raise ValueError("serialized reason codes must be a list")
        values["classification_reason_codes"] = tuple(reasons)
        result = cls(**values)
        if supplied_event_id is not None and supplied_event_id != result.event_id:
            raise ValueError("serialized canonical event ID mismatch")
        return result
