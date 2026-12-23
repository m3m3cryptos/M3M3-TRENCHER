"""Immutable ABI-compatible EVM swap evidence, independent of wallet activity."""
from dataclasses import asdict, dataclass, field
import hashlib
import json
import re

from .wallet_v1 import utc_timestamp

SCHEMA_VERSION = "evm-swap-evidence/v1"
V3_SWAP_TOPIC = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
V4_SWAP_TOPIC = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
SWAP_TOPICS = {"V3_STYLE": V3_SWAP_TOPIC, "V4_STYLE": V4_SWAP_TOPIC}


def _integer(value, bits, signed=False):
    lower, upper = (-(1 << (bits - 1)), 1 << (bits - 1)) if signed else (0, 1 << bits)
    if type(value) is not int or not lower <= value < upper:
        raise ValueError(f"value must be an exact {'signed' if signed else 'unsigned'} {bits}-bit integer")


@dataclass(frozen=True)
class EvmSwapEvidenceV1:
    chain: str
    tx_hash: str
    log_index: int
    emitter_address: str
    evidence_kind: str
    block_number: int
    sender: str
    amount0_raw: int
    amount1_raw: int
    sqrt_price_x96: int
    liquidity: int
    tick: int
    topic0: str
    raw_evidence_hash: str
    block_timestamp_utc: str | None = None
    recipient: str | None = None
    pool_id: str | None = None
    fee: int | None = None
    source_reference: str | None = None
    schema_version: str = SCHEMA_VERSION
    token0_address: None = field(default=None, init=False)
    token1_address: None = field(default=None, init=False)
    protocol: str = field(default="UNKNOWN", init=False)

    def __post_init__(self):
        if not isinstance(self.chain, str) or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain):
            raise ValueError("canonical lowercase chain required")
        if self.evidence_kind not in SWAP_TOPICS or self.topic0 != SWAP_TOPICS[self.evidence_kind]:
            raise ValueError("evidence kind/topic mismatch")
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported evidence schema")
        for name, size in (("tx_hash", 32), ("emitter_address", 20), ("sender", 20)):
            value = getattr(self, name)
            if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-f]{" + str(size * 2) + "}", value):
                raise ValueError(f"{name} must be normalized hex")
        if not isinstance(self.raw_evidence_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", self.raw_evidence_hash):
            raise ValueError("SHA-256 evidence hash required")
        if self.source_reference is not None and (not isinstance(self.source_reference, str) or not self.source_reference):
            raise ValueError("source reference must be nonempty or None")
        _integer(self.log_index, 256)
        _integer(self.block_number, 256)
        bits = 256 if self.evidence_kind == "V3_STYLE" else 128
        _integer(self.amount0_raw, bits, True)
        _integer(self.amount1_raw, bits, True)
        _integer(self.sqrt_price_x96, 160)
        _integer(self.liquidity, 128)
        _integer(self.tick, 24, True)
        if self.evidence_kind == "V3_STYLE":
            if not isinstance(self.recipient, str) or not re.fullmatch(r"0x[0-9a-f]{40}", self.recipient):
                raise ValueError("V3 recipient required")
            if self.pool_id is not None or self.fee is not None:
                raise ValueError("V4 fields cannot be set on V3 evidence")
        else:
            if not isinstance(self.pool_id, str) or not re.fullmatch(r"0x[0-9a-f]{64}", self.pool_id):
                raise ValueError("V4 pool id required")
            _integer(self.fee, 24)
            if self.recipient is not None:
                raise ValueError("V4 ABI has no recipient")
        if self.block_timestamp_utc is not None:
            object.__setattr__(self, "block_timestamp_utc", utc_timestamp(self.block_timestamp_utc))

    @property
    def evidence_id(self):
        identity = [self.schema_version, self.chain, self.tx_hash, self.log_index,
                    self.emitter_address, self.evidence_kind]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        result = asdict(self)
        # Avoid precision loss in JSON clients with IEEE-754 number semantics.
        for name in ("amount0_raw", "amount1_raw", "sqrt_price_x96", "liquidity"):
            result[name] = str(result[name])
        return result | {"evidence_id": self.evidence_id}
