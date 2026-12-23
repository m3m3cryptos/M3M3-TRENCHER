"""Provider-independent, immutable wallet activity; no network or storage IO."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import re
from typing import Any, Iterable, Protocol

SCHEMA_VERSION = "canonical-wallet-event/v1"
EVENT_TYPES_V1 = frozenset({"BUY", "SELL", "TRANSFER_IN", "TRANSFER_OUT"})
AMOUNT_FIELDS = ("token_amount", "native_amount", "usd_value", "token_price_usd", "liquidity_usd")


def utc_timestamp(value: str) -> str:
    """Require an aware timestamp and normalize to fixed-width UTC."""
    if not isinstance(value, str):
        raise ValueError("timestamp must be an ISO-8601 string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def evidence_hash(raw: bytes) -> str:
    """Hash exact source bytes; serialization is the adapter's responsibility."""
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class CanonicalWalletEventV1:
    chain: str
    tx_hash: str
    event_index: int
    wallet_address: str
    token_address: str
    block_timestamp_utc: str
    observed_at_utc: str
    event_type: str
    token_amount: Decimal | None
    token_decimals: int | None
    source_identifier: str
    source_event_id: str
    raw_evidence_hash: str
    block_number: int | None = None
    native_amount: Decimal | None = None
    usd_value: Decimal | None = None
    counterparty_address: str | None = None
    token_price_usd: Decimal | None = None
    liquidity_usd: Decimal | None = None
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("chain", "tx_hash", "wallet_address", "token_address", "source_identifier", "source_event_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value or value != value.strip():
                raise ValueError(f"{name} must be a nonempty trimmed string")
        if self.chain != self.chain.lower():
            raise ValueError("chain must use a canonical lowercase namespace")
        if self.event_type not in EVENT_TYPES_V1 or self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported event type or schema version")
        for name in ("event_index", "block_number", "token_decimals"):
            value = getattr(self, name)
            if value is None and name != "event_index":
                continue
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        for name in AMOUNT_FIELDS:
            value = getattr(self, name)
            if value is not None and (not isinstance(value, Decimal) or not value.is_finite() or value < 0):
                raise ValueError(f"{name} must be a finite nonnegative Decimal or None")
        if self.counterparty_address is not None and (
            not isinstance(self.counterparty_address, str) or not self.counterparty_address
            or self.counterparty_address != self.counterparty_address.strip()
        ):
            raise ValueError("counterparty_address must be nonempty or None")
        if not isinstance(self.raw_evidence_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", self.raw_evidence_hash):
            raise ValueError("raw_evidence_hash must be lowercase SHA-256 hex")
        for name in ("block_timestamp_utc", "observed_at_utc"):
            object.__setattr__(self, name, utc_timestamp(getattr(self, name)))

    @property
    def event_id(self) -> str:
        """Identity excludes provider, observation time and enrichments."""
        identity = [self.schema_version, self.chain, self.tx_hash, self.event_index,
                    self.wallet_address, self.token_address, self.event_type]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for name in AMOUNT_FIELDS:
            value = data[name]
            data[name] = None if value is None else format(value, "f")
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CanonicalWalletEventV1:
        values = dict(data)
        for name in AMOUNT_FIELDS:
            if values.get(name) is not None:
                if not isinstance(values[name], str):
                    raise ValueError("serialized amounts must be decimal strings")
                values[name] = Decimal(values[name])
        return cls(**values)


class WalletEventAdapterV1(Protocol):
    """Adapters resolve chain identifiers, indexes, units and source semantics.

    A raw payload may produce several wallet/token legs. Missing identity or
    event time must be rejected, never filled with an ingestion-time guess.
    """

    def normalize(self, raw: bytes, *, observed_at_utc: str) -> Iterable[CanonicalWalletEventV1]: ...


class WalletEventConsumerV1(Protocol):
    """Future intelligence engines accept evidence-backed canonical activity."""

    def consume(self, events: Iterable[CanonicalWalletEventV1]) -> None: ...
