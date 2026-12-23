"""Provider-independent contracts for pre-trade candidate watch coordination."""
from __future__ import annotations

from dataclasses import dataclass

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.wallet_v1 import utc_timestamp

SOURCE_TYPES = frozenset({
    "MANUAL", "SHADOW_DISCOVERY", "SMART_MONEY", "CME", "PUMPFUN",
    "TOKEN_ANALYSIS",
})
IMPLEMENTED_SOURCE_TYPES = frozenset({"MANUAL", "SHADOW_DISCOVERY"})
REGISTRATION_STATUSES = frozenset({"REGISTERED", "RENEWED", "UNCHANGED", "CAPACITY_REACHED"})


def _text(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")


def _uint(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be an exact nonnegative integer")


@dataclass(frozen=True)
class PreTradeCandidateV1:
    chain: str
    asset: CanonicalAssetReferenceV1
    source_type: str
    source_id: str
    observed_at_utc: str
    source_observation_id: str | None = None
    schema_version: str = "pretrade-candidate/v1"

    def __post_init__(self):
        _text(self.chain, "chain")
        if self.chain != self.chain.lower():
            raise ValueError("chain must use a canonical lowercase namespace")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical token asset required")
        if self.asset.kind != "TOKEN":
            raise ValueError("pre-trade candidate must be a token asset")
        if self.source_type not in SOURCE_TYPES:
            raise ValueError("unsupported pre-trade source type")
        _text(self.source_id, "source ID")
        object.__setattr__(self, "observed_at_utc", utc_timestamp(self.observed_at_utc))
        if self.source_type == "SHADOW_DISCOVERY":
            _text(self.source_observation_id, "source observation ID")
            if self.source_id != self.source_observation_id:
                raise ValueError("discovery trigger ID must be its source observation ID")
        elif self.source_observation_id is not None:
            _text(self.source_observation_id, "source observation ID")
        if self.schema_version != "pretrade-candidate/v1":
            raise ValueError("unsupported pre-trade candidate schema")

    @property
    def trigger_type(self):
        if self.source_type not in IMPLEMENTED_SOURCE_TYPES:
            return None
        return "DISCOVERY" if self.source_type == "SHADOW_DISCOVERY" else "MANUAL"

    def to_dict(self):
        return {**self.__dict__, "asset": self.asset.to_dict(),
                "trigger_type": self.trigger_type}


@dataclass(frozen=True)
class PreTradeRegistrationV1:
    candidate: PreTradeCandidateV1
    status: str
    watch_id: str | None
    schema_version: str = "pretrade-registration/v1"

    def __post_init__(self):
        if not isinstance(self.candidate, PreTradeCandidateV1):
            raise ValueError("validated pre-trade candidate required")
        if self.status not in REGISTRATION_STATUSES:
            raise ValueError("unsupported pre-trade registration status")
        if self.status == "CAPACITY_REACHED":
            if self.watch_id is not None:
                raise ValueError("capacity rejection cannot identify a new watch")
        else:
            _text(self.watch_id, "watch ID")
        if self.schema_version != "pretrade-registration/v1":
            raise ValueError("unsupported pre-trade registration schema")

    def to_dict(self):
        return {"candidate": self.candidate.to_dict(), "status": self.status,
                "watch_id": self.watch_id, "schema_version": self.schema_version}


@dataclass(frozen=True)
class PreTradeCandidateSyncV1:
    candidates_seen: int
    registered: int
    renewed: int
    capacity_rejected: int
    active: int
    registrations: tuple[PreTradeRegistrationV1, ...]
    unchanged: int = 0
    schema_version: str = "pretrade-candidate-sync/v1"

    def __post_init__(self):
        for name in ("candidates_seen", "registered", "renewed",
                     "capacity_rejected", "active", "unchanged"):
            _uint(getattr(self, name), name)
        if (type(self.registrations) is not tuple
                or any(not isinstance(item, PreTradeRegistrationV1)
                       for item in self.registrations)):
            raise ValueError("immutable pre-trade registrations required")
        counts = {
            "REGISTERED": self.registered, "RENEWED": self.renewed,
            "UNCHANGED": self.unchanged,
            "CAPACITY_REACHED": self.capacity_rejected,
        }
        if self.candidates_seen != len(self.registrations) or any(
                sum(item.status == status for item in self.registrations) != count
                for status, count in counts.items()):
            raise ValueError("pre-trade sync counts contradict registrations")
        if self.schema_version != "pretrade-candidate-sync/v1":
            raise ValueError("unsupported pre-trade sync schema")

    def to_dict(self):
        return {
            "prewatch_candidates_seen": self.candidates_seen,
            "prewatch_registered": self.registered,
            "prewatch_renewed": self.renewed,
            "prewatch_unchanged": self.unchanged,
            "prewatch_capacity_rejected": self.capacity_rejected,
            "prewatch_active": self.active,
            "registrations": [item.to_dict() for item in self.registrations],
            "schema_version": self.schema_version,
        }
