"""Immutable, semantics-free Solana wallet activity observations."""
from dataclasses import asdict, dataclass
from decimal import Decimal
import hashlib
import json

from m3m3.events.solana_transaction_v1 import (
    CHAIN, _integer, _sha, solana_address, solana_signature,
)
from m3m3.events.wallet_v1 import utc_timestamp

SCHEMA_VERSION = "solana-wallet-activity-observation/v1"
CURSOR_SCHEMA_VERSION = "solana-wallet-activity-cursor/v1"
COMMITMENTS = frozenset({"confirmed", "finalized"})
LIFECYCLE_ORDER = ("PERSISTING", "ACCOUNT_APPEARED", "ACCOUNT_DISAPPEARED")


def _sorted_unique(values, name):
    if type(values) is not tuple or values != tuple(sorted(set(values))):
        raise ValueError(f"{name} must be an immutable sorted unique tuple")


def _exact_amount(raw_delta, decimals):
    _integer(raw_delta, "asset raw delta", signed=True)
    _integer(decimals, "asset decimals")
    absolute = abs(raw_delta)
    digits = tuple(int(char) for char in str(absolute))
    sign = 1 if raw_delta < 0 else 0
    return Decimal((sign, digits, -decimals))


def _amount_text(value):
    return format(value, "f")


@dataclass(frozen=True)
class SolanaWalletActivityAssetDeltaV1:
    kind: str
    identifier: str | None
    raw_delta: int
    decimals: int
    amount: Decimal
    contributing_token_accounts: tuple[str, ...]
    owner_evidence_status: str
    lifecycle_states: tuple[str, ...]

    def __post_init__(self):
        if self.kind not in {"NATIVE", "SPL"}:
            raise ValueError("asset kind must be NATIVE or SPL")
        if self.kind == "NATIVE":
            if self.identifier is not None or self.decimals != 9:
                raise ValueError("native SOL uses no identifier and 9 decimals")
            if self.contributing_token_accounts or self.lifecycle_states:
                raise ValueError("native SOL has no token-account metadata")
            if self.owner_evidence_status != "NOT_APPLICABLE":
                raise ValueError("native SOL owner evidence is not applicable")
        else:
            solana_address(self.identifier, "SPL mint")
            if self.owner_evidence_status not in {"SUFFICIENT", "MISSING", "CONFLICT"}:
                raise ValueError("SPL delta requires explicit owner evidence status")
        _integer(self.raw_delta, "asset raw delta", signed=True)
        _integer(self.decimals, "asset decimals")
        if self.decimals > 255:
            raise ValueError("asset decimals must fit uint8")
        if not isinstance(self.amount, Decimal) or self.amount != _exact_amount(
                self.raw_delta, self.decimals):
            raise ValueError("asset amount must exactly match raw delta and decimals")
        _sorted_unique(self.contributing_token_accounts, "contributing token accounts")
        for account in self.contributing_token_accounts:
            solana_address(account, "contributing token account")
        expected = tuple(item for item in LIFECYCLE_ORDER if item in self.lifecycle_states)
        if type(self.lifecycle_states) is not tuple or self.lifecycle_states != expected:
            raise ValueError("lifecycle states must be unique and canonically ordered")

    @classmethod
    def exact(cls, *, kind, identifier, raw_delta, decimals,
              contributing_token_accounts=(), owner_evidence_status,
              lifecycle_states=()):
        return cls(kind, identifier, raw_delta, decimals,
                   _exact_amount(raw_delta, decimals),
                   tuple(contributing_token_accounts), owner_evidence_status,
                   tuple(lifecycle_states))

    def to_dict(self):
        result = asdict(self)
        result["amount"] = _amount_text(self.amount)
        return result

    @classmethod
    def from_dict(cls, value):
        return cls(
            kind=value["kind"], identifier=value["identifier"],
            raw_delta=value["raw_delta"], decimals=value["decimals"],
            amount=Decimal(value["amount"]),
            contributing_token_accounts=tuple(value["contributing_token_accounts"]),
            owner_evidence_status=value["owner_evidence_status"],
            lifecycle_states=tuple(value["lifecycle_states"]),
        )


@dataclass(frozen=True)
class SolanaWalletActivityObservationV1:
    wallet_address: str
    signature: str
    slot: int
    block_timestamp_utc: str | None
    success: bool
    transaction_version: int | str
    commitment: str
    wallet_is_signer: bool
    wallet_is_fee_payer: bool
    evidence_id: str
    raw_evidence_hash: str
    native_raw_delta: int
    native_fee_adjusted_raw_delta: int | None
    asset_deltas: tuple[SolanaWalletActivityAssetDeltaV1, ...]
    observed_at_utc: str
    source_identifier: str
    chain: str = CHAIN
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if self.chain != CHAIN or self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported activity chain or schema")
        solana_address(self.wallet_address, "wallet address")
        solana_signature(self.signature)
        _integer(self.slot, "slot")
        if self.block_timestamp_utc is not None:
            utc_timestamp(self.block_timestamp_utc)
        if type(self.success) is not bool:
            raise ValueError("success must be boolean")
        if self.transaction_version not in {"legacy", 0, 1}:
            raise ValueError("only legacy, version 0, and version 1 transactions are supported")
        if self.commitment not in COMMITMENTS:
            raise ValueError("commitment must be confirmed or finalized")
        if type(self.wallet_is_signer) is not bool or type(self.wallet_is_fee_payer) is not bool:
            raise ValueError("wallet role flags must be boolean")
        _sha(self.evidence_id, "evidence ID")
        _sha(self.raw_evidence_hash, "raw evidence hash")
        _integer(self.native_raw_delta, "native raw delta", signed=True)
        if self.native_fee_adjusted_raw_delta is not None:
            _integer(self.native_fee_adjusted_raw_delta, "native fee-adjusted delta", signed=True)
        if type(self.asset_deltas) is not tuple or any(
                not isinstance(item, SolanaWalletActivityAssetDeltaV1)
                for item in self.asset_deltas):
            raise ValueError("activity asset deltas must be immutable validated values")
        keys = tuple((item.kind, item.identifier or "") for item in self.asset_deltas)
        if keys != tuple(sorted(set(keys))) or any(item.raw_delta == 0 for item in self.asset_deltas):
            raise ValueError("activity asset deltas must be ordered unique nonzero values")
        utc_timestamp(self.observed_at_utc)
        if not isinstance(self.source_identifier, str) or not self.source_identifier.strip():
            raise ValueError("source identifier required")

    @property
    def observation_id(self):
        identity = [self.schema_version, self.chain, self.wallet_address, self.signature]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        result = asdict(self)
        result["observation_id"] = self.observation_id
        result["asset_deltas"] = [item.to_dict() for item in self.asset_deltas]
        return result

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        expected_id = fields.pop("observation_id", None)
        fields["asset_deltas"] = tuple(
            SolanaWalletActivityAssetDeltaV1.from_dict(item)
            for item in fields["asset_deltas"])
        result = cls(**fields)
        if expected_id is not None and expected_id != result.observation_id:
            raise ValueError("observation ID contradicts payload")
        return result


@dataclass(frozen=True)
class SolanaWalletActivityCursorV1:
    wallet_address: str
    newest_seen_signature: str
    newest_seen_slot: int
    commitment: str
    updated_at_utc: str
    chain: str = CHAIN
    schema_version: str = CURSOR_SCHEMA_VERSION

    def __post_init__(self):
        if self.chain != CHAIN or self.schema_version != CURSOR_SCHEMA_VERSION:
            raise ValueError("unsupported cursor chain or schema")
        solana_address(self.wallet_address, "wallet address")
        solana_signature(self.newest_seen_signature)
        _integer(self.newest_seen_slot, "newest seen slot")
        if self.commitment not in COMMITMENTS:
            raise ValueError("commitment must be confirmed or finalized")
        utc_timestamp(self.updated_at_utc)

    def to_dict(self):
        return asdict(self)
