"""Immutable top-level EVM transaction envelope evidence."""
from dataclasses import asdict, dataclass
import hashlib
import json
import re

from .evm_swap_v1 import _integer

SCHEMA_VERSION = "evm-transaction-context/v1"


def _hex(value, size, name):
    if not isinstance(value, str) or not re.fullmatch(
            r"0x[0-9a-f]{" + str(size * 2) + "}", value):
        raise ValueError(f"{name} must be canonical lowercase hex")


@dataclass(frozen=True)
class EvmTransactionContextV1:
    chain: str
    tx_hash: str
    block_number: int
    transaction_index: int
    from_address: str
    to_address: str | None
    value_wei: int
    input_data: str
    input_selector: str | None
    raw_evidence_hash: str
    source_identifier: str
    transaction_type: int | None = None
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported transaction context schema")
        if not isinstance(self.chain, str) or not re.fullmatch(
                r"[a-z0-9][a-z0-9:_-]*", self.chain) or self.chain == "sol":
            raise ValueError("canonical EVM chain required")
        _hex(self.tx_hash, 32, "tx_hash")
        _hex(self.from_address, 20, "from_address")
        if self.to_address is not None:
            _hex(self.to_address, 20, "to_address")
        _integer(self.block_number, 256)
        _integer(self.transaction_index, 256)
        _integer(self.value_wei, 256)
        if self.transaction_type is not None:
            _integer(self.transaction_type, 256)
        if not isinstance(self.input_data, str) or not re.fullmatch(
                r"0x(?:[0-9a-f]{2})*", self.input_data):
            raise ValueError("input_data must be canonical even-length lowercase hex")
        expected_selector = self.input_data[:10] if len(self.input_data) >= 10 else None
        if self.input_selector != expected_selector:
            raise ValueError("input selector must be derived exactly from input data")
        if not isinstance(self.raw_evidence_hash, str) or not re.fullmatch(
                r"[0-9a-f]{64}", self.raw_evidence_hash):
            raise ValueError("raw evidence SHA-256 required")
        if not isinstance(self.source_identifier, str) or not self.source_identifier.strip():
            raise ValueError("source identifier required")

    @property
    def context_id(self):
        identity = [self.schema_version, self.chain, self.tx_hash,
                    self.raw_evidence_hash]
        return hashlib.sha256(json.dumps(
            identity, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()

    def envelope_identity(self):
        return (self.block_number, self.transaction_index, self.from_address,
                self.to_address, self.value_wei, self.input_data,
                self.transaction_type)

    def to_dict(self):
        result = asdict(self)
        result["value_wei"] = str(self.value_wei)
        return result | {"context_id": self.context_id}


@dataclass(frozen=True)
class ResolvedTransactionContextV1:
    chain: str
    tx_hash: str
    resolution_status: str
    context: EvmTransactionContextV1 | None
    context_ids: tuple[str, ...]
    reason: str
    schema_version: str = "resolved-evm-transaction-context/v1"

    def __post_init__(self):
        if self.schema_version != "resolved-evm-transaction-context/v1":
            raise ValueError("unsupported context resolution schema")
        if not isinstance(self.chain, str) or not re.fullmatch(
                r"[a-z0-9][a-z0-9:_-]*", self.chain) or self.chain == "sol":
            raise ValueError("canonical EVM chain required")
        _hex(self.tx_hash, 32, "tx_hash")
        if self.resolution_status not in {"FOUND", "MISSING", "CONFLICT"}:
            raise ValueError("unsupported context resolution status")
        if type(self.context_ids) is not tuple or self.context_ids != tuple(
                sorted(set(self.context_ids))):
            raise ValueError("context IDs must be immutable, sorted and unique")
        if self.resolution_status == "FOUND":
            if not isinstance(self.context, EvmTransactionContextV1) or len(self.context_ids) < 1:
                raise ValueError("found resolution requires context evidence")
            if self.context.chain != self.chain or self.context.tx_hash != self.tx_hash:
                raise ValueError("resolved context identity mismatch")
        elif self.context is not None:
            raise ValueError("missing or conflicting resolution cannot select context")
        if self.resolution_status == "MISSING" and self.context_ids:
            raise ValueError("missing resolution cannot have context evidence")
        if self.resolution_status == "CONFLICT" and len(self.context_ids) < 2:
            raise ValueError("conflict requires multiple context observations")
        if not isinstance(self.reason, str) or not self.reason:
            raise ValueError("context resolution reason required")

    def to_dict(self):
        result = asdict(self)
        result["context"] = None if self.context is None else self.context.to_dict()
        return result
