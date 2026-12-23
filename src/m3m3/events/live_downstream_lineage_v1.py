"""Persistent contracts for bounded live downstream lineage watches."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.wallet_v1 import utc_timestamp

LINEAGE_SCHEMA = "live-token-lineage-watch/v1"
WALLET_SCHEMA = "live-lineage-wallet-watch/v1"
LINEAGE_STATES = frozenset({"ACTIVE", "COMPLETED", "EXPIRED", "AMBIGUOUS", "LIMIT_REACHED"})
WALLET_STATES = frozenset({"ACTIVE", "AMBIGUOUS", "EXPIRED", "COMPLETED"})
OBSERVABLE_LINEAGE_STATES = frozenset({"ACTIVE", "AMBIGUOUS"})
OBSERVABLE_WALLET_STATES = frozenset({"ACTIVE", "AMBIGUOUS"})


def _text(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")


def _uint(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be an exact nonnegative integer")


def _reasons(value):
    if type(value) is not tuple or value != tuple(sorted(set(value))):
        raise ValueError("reason codes must be an immutable sorted unique tuple")


@dataclass(frozen=True)
class LiveLineagePollingPolicyV1:
    max_bootstrap_signatures_per_wallet: int = 100
    max_bootstrap_pages: int = 5
    discovery_limit: int = 100

    def __post_init__(self):
        for name in ("max_bootstrap_signatures_per_wallet", "max_bootstrap_pages",
                     "discovery_limit"):
            value = getattr(self, name)
            if type(value) is not int or value < 1 or value > 1000:
                raise ValueError("polling limits must be bounded positive integers")


@dataclass(frozen=True)
class LiveTokenLineageWatchV1:
    lineage_id: str
    chain: str
    root_buy_event_id: str
    root_wallet: str
    asset: CanonicalAssetReferenceV1
    root_raw_amount: int
    root_decimals: int
    root_timestamp_utc: str
    state: str
    created_at_utc: str
    expires_at_utc: str
    max_hops: int
    max_wallets: int
    active_wallet_count: int
    max_observed_hop: int
    reason_codes: tuple[str, ...] = ()
    schema_version: str = LINEAGE_SCHEMA

    def __post_init__(self):
        for name in ("lineage_id", "chain", "root_buy_event_id", "root_wallet"):
            _text(getattr(self, name), name)
        if self.chain != self.chain.lower():
            raise ValueError("chain must be canonical lowercase")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        for name in ("root_raw_amount", "root_decimals", "max_hops", "max_wallets",
                     "active_wallet_count", "max_observed_hop"):
            _uint(getattr(self, name), name)
        if self.root_raw_amount < 1 or self.max_hops < 1 or self.max_wallets < 1:
            raise ValueError("lineage amount and limits must be positive")
        if self.state not in LINEAGE_STATES or self.schema_version != LINEAGE_SCHEMA:
            raise ValueError("unsupported lineage watch state or schema")
        for name in ("root_timestamp_utc", "created_at_utc", "expires_at_utc"):
            object.__setattr__(self, name, utc_timestamp(getattr(self, name)))
        _reasons(self.reason_codes)

    def to_dict(self):
        return {**self.__dict__, "asset": self.asset.to_dict(),
                "reason_codes": list(self.reason_codes)}

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        fields["asset"] = CanonicalAssetReferenceV1.from_dict(fields["asset"])
        fields["reason_codes"] = tuple(fields.get("reason_codes", ()))
        return cls(**fields)


@dataclass(frozen=True)
class LiveLineageWalletWatchV1:
    lineage_id: str
    chain: str
    wallet_address: str
    asset: CanonicalAssetReferenceV1
    hop_depth: int
    discovered_from_wallet: str | None
    discovered_by_transfer_id: str | None
    watch_start_slot: int | None
    watch_start_timestamp_utc: str
    state: str = "ACTIVE"
    reason_codes: tuple[str, ...] = ()
    bootstrap_complete: bool = False
    schema_version: str = WALLET_SCHEMA

    def __post_init__(self):
        for name in ("lineage_id", "chain", "wallet_address"):
            _text(getattr(self, name), name)
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        _uint(self.hop_depth, "hop depth")
        if self.watch_start_slot is not None:
            _uint(self.watch_start_slot, "watch start slot")
        for value, name in ((self.discovered_from_wallet, "parent wallet"),
                            (self.discovered_by_transfer_id, "transfer ID")):
            if value is not None:
                _text(value, name)
        if self.hop_depth == 0 and any(value is not None for value in (
                self.discovered_from_wallet, self.discovered_by_transfer_id)):
            raise ValueError("root membership cannot have discovery parents")
        if self.state not in WALLET_STATES or self.schema_version != WALLET_SCHEMA:
            raise ValueError("unsupported wallet watch state or schema")
        if type(self.bootstrap_complete) is not bool:
            raise ValueError("bootstrap completion must be boolean")
        object.__setattr__(self, "watch_start_timestamp_utc",
                           utc_timestamp(self.watch_start_timestamp_utc))
        _reasons(self.reason_codes)

    def to_dict(self):
        return {**self.__dict__, "asset": self.asset.to_dict(),
                "reason_codes": list(self.reason_codes)}

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        fields["asset"] = CanonicalAssetReferenceV1.from_dict(fields["asset"])
        fields["reason_codes"] = tuple(fields.get("reason_codes", ()))
        return cls(**fields)


def expiry_from(timestamp, seconds):
    base = datetime.fromisoformat(utc_timestamp(timestamp).replace("Z", "+00:00"))
    return (base + timedelta(seconds=seconds)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")
