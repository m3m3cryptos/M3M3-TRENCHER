"""Chain-agnostic contracts for evidence-sourced wallet candidates."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re

from m3m3.events.wallet_v1 import utc_timestamp

SOURCE_SCHEMA = "wallet-candidate-source/v1"
CANDIDATE_SCHEMA = "wallet-candidate/v1"


def _text(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


def _chain(value):
    _text(value, "chain")
    if value != value.lower():
        raise ValueError("chain must be canonical lowercase")
    return value


def _source_type(value):
    _text(value, "source type")
    if not re.fullmatch(r"[A-Z0-9_:-]+", value):
        raise ValueError("source type must be canonical uppercase token text")
    return value


@dataclass(frozen=True)
class WalletCandidateSourceV1:
    chain: str
    wallet_address: str
    source_type: str
    source_id: str
    discovered_at_utc: str
    observation_reason: str
    schema_version: str = SOURCE_SCHEMA

    def __post_init__(self):
        _chain(self.chain)
        _text(self.wallet_address, "wallet address")
        _source_type(self.source_type)
        _text(self.source_id, "source id")
        _text(self.observation_reason, "observation reason")
        object.__setattr__(
            self, "discovered_at_utc", utc_timestamp(self.discovered_at_utc))
        if self.schema_version != SOURCE_SCHEMA:
            raise ValueError("unsupported wallet candidate source schema")

    @property
    def source_event_id(self):
        identity = (
            self.schema_version, self.chain, self.wallet_address,
            self.source_type, self.source_id, self.discovered_at_utc,
            self.observation_reason,
        )
        return hashlib.sha256(json.dumps(
            identity, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()

    def to_dict(self):
        return dict(self.__dict__, source_event_id=self.source_event_id)

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        fields.pop("source_event_id", None)
        return cls(**fields)


@dataclass(frozen=True)
class WalletCandidateV1:
    chain: str
    wallet_address: str
    enabled: bool
    first_seen_at_utc: str
    last_seen_at_utc: str
    source_count: int
    latest_source_type: str
    latest_source_id: str
    latest_observation_reason: str
    schema_version: str = CANDIDATE_SCHEMA

    def __post_init__(self):
        _chain(self.chain)
        _text(self.wallet_address, "wallet address")
        if type(self.enabled) is not bool:
            raise ValueError("enabled must be boolean")
        if type(self.source_count) is not int or self.source_count < 1:
            raise ValueError("source count must be a positive exact integer")
        _source_type(self.latest_source_type)
        _text(self.latest_source_id, "latest source id")
        _text(self.latest_observation_reason, "latest observation reason")
        for name in ("first_seen_at_utc", "last_seen_at_utc"):
            object.__setattr__(self, name, utc_timestamp(getattr(self, name)))
        if self.last_seen_at_utc < self.first_seen_at_utc:
            raise ValueError("last seen cannot precede first seen")
        if self.schema_version != CANDIDATE_SCHEMA:
            raise ValueError("unsupported wallet candidate schema")

    def to_dict(self):
        return self.__dict__.copy()

    @classmethod
    def from_dict(cls, value):
        return cls(**dict(value))
