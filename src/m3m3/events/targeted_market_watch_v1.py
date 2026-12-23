"""Provider-independent contracts for bounded targeted temporal market watches."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json

from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1
from m3m3.events.wallet_v1 import utc_timestamp

WATCH_SCHEMA = "targeted-market-watch/v1"
TRIGGER_SCHEMA = "targeted-market-watch-trigger/v1"
ATTEMPT_SCHEMA = "targeted-market-watch-attempt/v1"
WATCH_STATES = frozenset({"ACTIVE", "COMPLETED", "EXPIRED", "CANCELLED"})
TRIGGER_TYPES = frozenset({"CANONICAL_TRADE", "DISCOVERY", "CME", "SMART_MONEY", "MANUAL"})
ATTEMPT_STATUSES = frozenset({"SUCCESS", "FAILED", "RATE_LIMITED", "SKIPPED_EXPIRED"})


def _text(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")


def _uint(value, name, *, positive=False):
    if type(value) is not int or value < (1 if positive else 0):
        raise ValueError(f"{name} must be an exact {'positive' if positive else 'nonnegative'} integer")


@dataclass(frozen=True)
class TargetedMarketWatchPolicyV1:
    cadence_seconds: int = 60
    duration_seconds: int = 2100
    max_active_watches: int = 10
    max_attempts_per_cycle: int = 5

    def __post_init__(self):
        for name in ("cadence_seconds", "duration_seconds", "max_active_watches",
                     "max_attempts_per_cycle"):
            _uint(getattr(self, name), name, positive=True)


@dataclass(frozen=True)
class TargetedMarketWatchV1:
    chain: str
    asset: CanonicalAssetReferenceV1
    trigger_type: str
    trigger_id: str
    trigger_timestamp_utc: str
    created_at_utc: str
    expires_at_utc: str
    cadence_seconds: int
    state: str
    last_attempt_at_utc: str | None
    last_success_at_utc: str | None
    next_due_at_utc: str
    successful_observation_count: int
    failed_attempt_count: int
    schema_version: str = WATCH_SCHEMA

    def __post_init__(self):
        _text(self.chain, "chain")
        if self.chain != self.chain.lower():
            raise ValueError("chain must use a canonical lowercase namespace")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        if self.trigger_type not in TRIGGER_TYPES:
            raise ValueError("unsupported watch trigger type")
        _text(self.trigger_id, "trigger ID")
        for name in ("trigger_timestamp_utc", "created_at_utc", "expires_at_utc", "next_due_at_utc"):
            object.__setattr__(self, name, utc_timestamp(getattr(self, name)))
        for name in ("last_attempt_at_utc", "last_success_at_utc"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, utc_timestamp(value))
        _uint(self.cadence_seconds, "cadence", positive=True)
        _uint(self.successful_observation_count, "successful observation count")
        _uint(self.failed_attempt_count, "failed attempt count")
        if self.state not in WATCH_STATES or self.schema_version != WATCH_SCHEMA:
            raise ValueError("unsupported watch state or schema")
        if self.expires_at_utc <= self.created_at_utc:
            raise ValueError("watch expiry must be after creation")

    @property
    def watch_id(self):
        identity = [self.schema_version, self.chain, self.asset.identity]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {"watch_id": self.watch_id, "chain": self.chain,
                "asset": self.asset.to_dict(), "trigger_type": self.trigger_type,
                "trigger_id": self.trigger_id,
                "trigger_timestamp_utc": self.trigger_timestamp_utc,
                "created_at_utc": self.created_at_utc, "expires_at_utc": self.expires_at_utc,
                "cadence_seconds": self.cadence_seconds, "state": self.state,
                "last_attempt_at_utc": self.last_attempt_at_utc,
                "last_success_at_utc": self.last_success_at_utc,
                "next_due_at_utc": self.next_due_at_utc,
                "successful_observation_count": self.successful_observation_count,
                "failed_attempt_count": self.failed_attempt_count,
                "schema_version": self.schema_version}

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        expected = fields.pop("watch_id", None)
        fields["asset"] = CanonicalAssetReferenceV1.from_dict(fields["asset"])
        result = cls(**fields)
        if expected is not None and expected != result.watch_id:
            raise ValueError("serialized watch ID mismatch")
        return result


@dataclass(frozen=True)
class TargetedMarketWatchTriggerV1:
    watch_id: str
    trigger_type: str
    trigger_id: str
    trigger_timestamp_utc: str
    registered_at_utc: str
    schema_version: str = TRIGGER_SCHEMA

    def __post_init__(self):
        _text(self.watch_id, "watch ID")
        if self.trigger_type not in TRIGGER_TYPES:
            raise ValueError("unsupported trigger type")
        _text(self.trigger_id, "trigger ID")
        object.__setattr__(self, "trigger_timestamp_utc", utc_timestamp(self.trigger_timestamp_utc))
        object.__setattr__(self, "registered_at_utc", utc_timestamp(self.registered_at_utc))
        if self.schema_version != TRIGGER_SCHEMA:
            raise ValueError("unsupported watch trigger schema")

    @property
    def watch_trigger_id(self):
        value = [self.schema_version, self.watch_id, self.trigger_type, self.trigger_id]
        return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {**self.__dict__, "watch_trigger_id": self.watch_trigger_id}


@dataclass(frozen=True)
class TargetedMarketWatchAttemptV1:
    watch_id: str
    due_at_utc: str
    attempted_at_utc: str
    status: str
    resulting_shadow_observation_id: str | None
    reason_code: str | None
    schema_version: str = ATTEMPT_SCHEMA

    def __post_init__(self):
        _text(self.watch_id, "watch ID")
        object.__setattr__(self, "due_at_utc", utc_timestamp(self.due_at_utc))
        object.__setattr__(self, "attempted_at_utc", utc_timestamp(self.attempted_at_utc))
        if self.status not in ATTEMPT_STATUSES:
            raise ValueError("unsupported attempt status")
        if self.status == "SUCCESS":
            _text(self.resulting_shadow_observation_id, "resulting observation ID")
            if self.reason_code is not None:
                raise ValueError("successful attempt cannot have a reason code")
        else:
            if self.resulting_shadow_observation_id is not None:
                raise ValueError("unsuccessful attempt cannot create an observation")
            _text(self.reason_code, "attempt reason code")
        if self.schema_version != ATTEMPT_SCHEMA:
            raise ValueError("unsupported watch attempt schema")

    @property
    def attempt_id(self):
        value = [self.schema_version, self.watch_id, self.due_at_utc, self.attempted_at_utc]
        return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {**self.__dict__, "attempt_id": self.attempt_id}
