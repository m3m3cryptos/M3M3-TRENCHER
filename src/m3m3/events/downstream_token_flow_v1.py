"""Chain-agnostic exact contracts for wallet asset transfers and token lineage."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import re

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetReferenceV1, exact_decimal,
)
from m3m3.events.wallet_v1 import utc_timestamp

TRANSFER_SCHEMA = "canonical-wallet-asset-transfer/v1"
LINEAGE_SCHEMA = "wallet-token-lineage/v1"
EDGE_SCHEMA = "wallet-token-propagation-edge/v1"
BALANCE_SCHEMA = "wallet-asset-balance-evidence/v1"
NODE_SCHEMA = "wallet-token-lineage-node-status/v1"
STATUS_SCHEMA = "wallet-token-lineage-status/v1"


def _text(value, name):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{name} must be a nonempty trimmed string")


def _sha(value, name):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"{name} must be lowercase SHA-256")


def _uint(value, name, *, positive=False):
    if type(value) is not int or value < (1 if positive else 0):
        raise ValueError(f"{name} must be an exact {'positive' if positive else 'nonnegative'} integer")


def _reasons(value):
    if type(value) is not tuple or value != tuple(sorted(set(value))):
        raise ValueError("reason codes must be sorted and unique")


@dataclass(frozen=True)
class CanonicalWalletAssetTransferV1:
    chain: str
    tx_hash: str
    block_timestamp_utc: str
    asset: CanonicalAssetReferenceV1
    raw_amount: int
    decimals: int
    exact_amount: Decimal
    source_wallet: str
    destination_wallet: str
    source_asset_account: str
    destination_asset_account: str
    source_event_reference: str
    source_evidence_id: str
    raw_evidence_hash: str
    source_identifier: str
    evidence_coverage: str
    reason_codes: tuple[str, ...]
    schema_version: str = TRANSFER_SCHEMA

    def __post_init__(self):
        for name in ("chain", "tx_hash", "source_wallet", "destination_wallet",
                     "source_asset_account", "destination_asset_account",
                     "source_event_reference", "source_identifier"):
            _text(getattr(self, name), name)
        if self.source_wallet == self.destination_wallet:
            raise ValueError("transfer wallets must differ")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        _uint(self.raw_amount, "raw amount", positive=True)
        _uint(self.decimals, "decimals")
        if self.decimals > 255 or self.exact_amount != exact_decimal(self.raw_amount, self.decimals):
            raise ValueError("exact amount must match raw amount and decimals")
        if not isinstance(self.exact_amount, Decimal):
            raise ValueError("exact amount must be Decimal")
        _sha(self.source_evidence_id, "source evidence ID")
        _sha(self.raw_evidence_hash, "raw evidence hash")
        if self.evidence_coverage not in {"COMPLETE", "PARTIAL"}:
            raise ValueError("canonical transfer coverage must be COMPLETE or PARTIAL")
        _reasons(self.reason_codes)
        if self.schema_version != TRANSFER_SCHEMA:
            raise ValueError("unsupported transfer schema")
        object.__setattr__(self, "block_timestamp_utc", utc_timestamp(self.block_timestamp_utc))

    @classmethod
    def from_raw(cls, **values):
        values["exact_amount"] = exact_decimal(values["raw_amount"], values["decimals"])
        return cls(**values)

    @property
    def transfer_id(self):
        identity = [self.schema_version, self.chain, self.tx_hash,
                    self.source_event_reference, self.asset.identity,
                    self.source_wallet, self.destination_wallet,
                    self.source_asset_account, self.destination_asset_account,
                    self.raw_amount, self.decimals]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {
            "transfer_id": self.transfer_id, "chain": self.chain,
            "tx_hash": self.tx_hash, "block_timestamp_utc": self.block_timestamp_utc,
            "asset": self.asset.to_dict(), "raw_amount": self.raw_amount,
            "decimals": self.decimals, "exact_amount": format(self.exact_amount, "f"),
            "source_wallet": self.source_wallet,
            "destination_wallet": self.destination_wallet,
            "source_asset_account": self.source_asset_account,
            "destination_asset_account": self.destination_asset_account,
            "source_event_reference": self.source_event_reference,
            "source_evidence_id": self.source_evidence_id,
            "raw_evidence_hash": self.raw_evidence_hash,
            "source_identifier": self.source_identifier,
            "evidence_coverage": self.evidence_coverage,
            "reason_codes": list(self.reason_codes), "schema_version": self.schema_version,
        }

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        expected_id = fields.pop("transfer_id", None)
        fields["asset"] = CanonicalAssetReferenceV1.from_dict(fields["asset"])
        fields["exact_amount"] = Decimal(fields["exact_amount"])
        fields["reason_codes"] = tuple(fields["reason_codes"])
        result = cls(**fields)
        if expected_id is not None and expected_id != result.transfer_id:
            raise ValueError("serialized transfer ID mismatch")
        return result


@dataclass(frozen=True)
class WalletTokenLineageV1:
    chain: str
    root_buy_event_id: str
    root_wallet: str
    asset: CanonicalAssetReferenceV1
    root_raw_amount: int
    root_decimals: int
    root_timestamp_utc: str
    schema_version: str = LINEAGE_SCHEMA

    def __post_init__(self):
        _text(self.chain, "chain")
        _sha(self.root_buy_event_id, "root BUY event ID")
        _text(self.root_wallet, "root wallet")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        _uint(self.root_raw_amount, "root raw amount", positive=True)
        _uint(self.root_decimals, "root decimals")
        if self.schema_version != LINEAGE_SCHEMA:
            raise ValueError("unsupported lineage schema")
        object.__setattr__(self, "root_timestamp_utc", utc_timestamp(self.root_timestamp_utc))

    @property
    def lineage_id(self):
        identity = [self.schema_version, self.chain, self.root_buy_event_id]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return {"lineage_id": self.lineage_id, "chain": self.chain,
                "root_buy_event_id": self.root_buy_event_id, "root_wallet": self.root_wallet,
                "asset": self.asset.to_dict(), "root_raw_amount": self.root_raw_amount,
                "root_decimals": self.root_decimals,
                "root_timestamp_utc": self.root_timestamp_utc,
                "schema_version": self.schema_version}


@dataclass(frozen=True)
class WalletTokenPropagationEdgeV1:
    lineage_id: str
    transfer_id: str
    parent_wallet: str
    child_wallet: str
    asset: CanonicalAssetReferenceV1
    raw_amount: int
    decimals: int
    timestamp_utc: str
    hop_depth: int
    schema_version: str = EDGE_SCHEMA

    def __post_init__(self):
        _sha(self.lineage_id, "lineage ID")
        _sha(self.transfer_id, "transfer ID")
        _text(self.parent_wallet, "parent wallet")
        _text(self.child_wallet, "child wallet")
        if self.parent_wallet == self.child_wallet:
            raise ValueError("propagation edge cannot be self-referential")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        _uint(self.raw_amount, "edge raw amount", positive=True)
        _uint(self.decimals, "edge decimals")
        _uint(self.hop_depth, "hop depth", positive=True)
        if self.schema_version != EDGE_SCHEMA:
            raise ValueError("unsupported propagation edge schema")
        object.__setattr__(self, "timestamp_utc", utc_timestamp(self.timestamp_utc))

    def to_dict(self):
        return {**self.__dict__, "asset": self.asset.to_dict()}


@dataclass(frozen=True)
class WalletAssetBalanceEvidenceV1:
    chain: str
    wallet_address: str
    asset: CanonicalAssetReferenceV1
    observed_at_utc: str
    raw_balance: int
    decimals: int
    source_evidence_id: str
    source_identifier: str
    schema_version: str = BALANCE_SCHEMA

    def __post_init__(self):
        _text(self.chain, "chain")
        _text(self.wallet_address, "wallet")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        _uint(self.raw_balance, "raw balance")
        _uint(self.decimals, "decimals")
        _sha(self.source_evidence_id, "source evidence ID")
        _text(self.source_identifier, "source identifier")
        if self.schema_version != BALANCE_SCHEMA:
            raise ValueError("unsupported balance evidence schema")
        object.__setattr__(self, "observed_at_utc", utc_timestamp(self.observed_at_utc))

    def to_dict(self):
        return {**self.__dict__, "asset": self.asset.to_dict()}


@dataclass(frozen=True)
class WalletTokenLineageNodeStatusV1:
    lineage_id: str
    wallet_address: str
    hop_depth: int
    received_from_lineage_raw: int
    transferred_downstream_raw: int
    strong_attributed_sell_raw: int
    observed_canonical_sell_raw: int
    remaining_observed_raw: int | None
    inventory_status: str
    downstream_sell_attribution: str
    reason_codes: tuple[str, ...]
    schema_version: str = NODE_SCHEMA

    def __post_init__(self):
        _sha(self.lineage_id, "lineage ID")
        _text(self.wallet_address, "wallet")
        for name in ("hop_depth", "received_from_lineage_raw", "transferred_downstream_raw",
                     "strong_attributed_sell_raw", "observed_canonical_sell_raw"):
            _uint(getattr(self, name), name)
        if self.remaining_observed_raw is not None:
            _uint(self.remaining_observed_raw, "remaining observed raw")
        if self.inventory_status not in {"CLEAN", "MIXED", "UNKNOWN"}:
            raise ValueError("unsupported inventory status")
        if self.downstream_sell_attribution not in {"NONE", "STRONG", "AMBIGUOUS"}:
            raise ValueError("unsupported sell attribution")
        _reasons(self.reason_codes)
        if self.schema_version != NODE_SCHEMA:
            raise ValueError("unsupported lineage node schema")

    def to_dict(self):
        return dict(self.__dict__)


@dataclass(frozen=True)
class WalletTokenLineageStatusV1:
    lineage_id: str
    root_buy_event_id: str
    root_wallet: str
    asset: CanonicalAssetReferenceV1
    root_raw_amount: int
    propagated_raw_amount: int
    downstream_sold_raw_amount: int
    downstream_transferred_raw_amount: int
    observed_root_remaining_raw: int | None
    unique_recipient_count: int
    max_hop_depth: int
    strong_downstream_sell_count: int
    ambiguous_downstream_sell_count: int
    coverage_status: str
    reason_codes: tuple[str, ...]
    schema_version: str = STATUS_SCHEMA

    def __post_init__(self):
        _sha(self.lineage_id, "lineage ID")
        _sha(self.root_buy_event_id, "root BUY event ID")
        _text(self.root_wallet, "root wallet")
        if not isinstance(self.asset, CanonicalAssetReferenceV1):
            raise ValueError("validated canonical asset required")
        for name in ("root_raw_amount", "propagated_raw_amount", "downstream_sold_raw_amount",
                     "downstream_transferred_raw_amount", "unique_recipient_count",
                     "max_hop_depth", "strong_downstream_sell_count",
                     "ambiguous_downstream_sell_count"):
            _uint(getattr(self, name), name)
        if self.observed_root_remaining_raw is not None:
            _uint(self.observed_root_remaining_raw, "observed root remaining raw")
        if self.coverage_status not in {"COMPLETE", "PARTIAL", "INSUFFICIENT"}:
            raise ValueError("unsupported lineage coverage")
        _reasons(self.reason_codes)
        if self.schema_version != STATUS_SCHEMA:
            raise ValueError("unsupported lineage status schema")

    def to_dict(self):
        return {**self.__dict__, "asset": self.asset.to_dict()}


@dataclass(frozen=True)
class WalletTokenLineageEvaluationV1:
    lineage: WalletTokenLineageV1
    edges: tuple[WalletTokenPropagationEdgeV1, ...]
    nodes: tuple[WalletTokenLineageNodeStatusV1, ...]
    status: WalletTokenLineageStatusV1

    def to_dict(self):
        return {"lineage": self.lineage.to_dict(),
                "edges": [item.to_dict() for item in self.edges],
                "nodes": [item.to_dict() for item in self.nodes],
                "status": self.status.to_dict()}
