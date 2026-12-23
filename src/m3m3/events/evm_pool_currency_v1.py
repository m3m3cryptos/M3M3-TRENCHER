"""Immutable observations of pool currencies; no trading or protocol identity."""
from dataclasses import asdict, dataclass
import hashlib
import json
import re

from .evm_swap_v1 import _integer
from .wallet_v1 import utc_timestamp

SCHEMA_VERSION = "evm-pool-currency-evidence/v1"
ZERO_ADDRESS = "0x" + "0" * 40


def _hex(value, size):
    if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-f]{" + str(size * 2) + "}", value):
        raise ValueError("canonical lowercase hex required")


@dataclass(frozen=True)
class CurrencyV1:
    currency_kind: str
    address: str | None

    def __post_init__(self):
        if self.currency_kind == "NATIVE":
            if self.address is not None:
                raise ValueError("native currency has no token address")
        elif self.currency_kind == "ERC20":
            _hex(self.address, 20)
            if self.address == ZERO_ADDRESS:
                raise ValueError("zero address is not an ERC20 token")
        else:
            raise ValueError("unsupported currency kind")


@dataclass(frozen=True)
class EvmPoolCurrencyEvidenceV1:
    chain: str
    pool_reference: str
    evidence_kind: str
    currency0: CurrencyV1
    currency1: CurrencyV1
    source_identifier: str
    raw_evidence_hash: str
    pool_manager_address: str | None = None
    tx_hash: str | None = None
    log_index: int | None = None
    block_number: int | None = None
    observed_at_utc: str | None = None
    fee: int | None = None
    tick_spacing: int | None = None
    hooks_address: str | None = None
    factory_address: str | None = None
    sqrt_price_x96: int | None = None
    tick: int | None = None
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if not isinstance(self.chain, str) or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain) or self.chain == "sol":
            raise ValueError("canonical EVM chain required")
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported evidence schema")
        if not isinstance(self.source_identifier, str) or not self.source_identifier.strip():
            raise ValueError("explicit source identifier required")
        if not isinstance(self.raw_evidence_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", self.raw_evidence_hash):
            raise ValueError("SHA-256 raw evidence hash required")
        if not isinstance(self.currency0, CurrencyV1) or not isinstance(self.currency1, CurrencyV1):
            raise ValueError("both validated currencies required")
        for value in (self.log_index, self.block_number):
            if value is not None:
                _integer(value, 256)
        if self.tx_hash is not None:
            _hex(self.tx_hash, 32)
        if self.evidence_kind in {"V3_STYLE_POOL_METADATA", "V3_STYLE_FACTORY_POOL_EVENT"}:
            _hex(self.pool_reference, 20)
            if self.currency0.currency_kind != "ERC20" or self.currency1.currency_kind != "ERC20":
                raise ValueError("V3 requires nonzero token addresses")
            if any(x is not None for x in (self.pool_manager_address, self.fee, self.tick_spacing,
                                          self.hooks_address, self.sqrt_price_x96, self.tick)):
                raise ValueError("V4 metadata on V3 evidence")
            if self.evidence_kind == "V3_STYLE_FACTORY_POOL_EVENT":
                _hex(self.factory_address, 20)
                if self.factory_address == ZERO_ADDRESS:
                    raise ValueError("factory event requires nonzero factory")
                if self.pool_reference == ZERO_ADDRESS:
                    raise ValueError("factory event requires nonzero pool")
                if self.tx_hash is None or self.log_index is None or self.block_number is None:
                    raise ValueError("factory event requires transaction and log position")
        elif self.evidence_kind == "V4_STYLE_INITIALIZE":
            _hex(self.pool_reference, 32)
            _hex(self.pool_manager_address, 20)
            _hex(self.hooks_address, 20)
            _integer(self.fee, 24)
            _integer(self.tick_spacing, 24, True)
            _integer(self.sqrt_price_x96, 160)
            _integer(self.tick, 24, True)
            if self.factory_address is not None:
                raise ValueError("Initialize does not evidence a factory")
        else:
            raise ValueError("unsupported pool evidence kind")
        if self.factory_address is not None:
            _hex(self.factory_address, 20)
        if self.observed_at_utc is not None:
            object.__setattr__(self, "observed_at_utc", utc_timestamp(self.observed_at_utc))

    @property
    def currency0_address(self):
        return self.currency0.address

    @property
    def currency1_address(self):
        return self.currency1.address

    @property
    def pool_key(self):
        if self.evidence_kind in {"V3_STYLE_POOL_METADATA", "V3_STYLE_FACTORY_POOL_EVENT"}:
            return (self.chain, self.pool_reference)
        return (self.chain, self.pool_manager_address, self.pool_reference)

    @property
    def evidence_id(self):
        # Observation identity includes contents and provenance, so contradictions
        # at the same pool or event identity cannot overwrite each other.
        raw = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
        return hashlib.sha256(raw).hexdigest()

    def to_dict(self):
        result = asdict(self)
        if self.sqrt_price_x96 is not None:
            result["sqrt_price_x96"] = str(self.sqrt_price_x96)
        return result | {"currency0_address": self.currency0_address,
                         "currency1_address": self.currency1_address, "evidence_id": self.evidence_id}


@dataclass(frozen=True)
class ResolvedSwapCurrenciesV1:
    swap_evidence_id: str
    resolution_status: str
    currency0: CurrencyV1 | None
    currency1: CurrencyV1 | None
    resolution_evidence_ids: tuple[str, ...]
    reason: str
    schema_version: str = "resolved-swap-currencies/v1"

    def __post_init__(self):
        if self.schema_version != "resolved-swap-currencies/v1":
            raise ValueError("unsupported resolution schema")
        if self.resolution_status not in {"RESOLVED", "PARTIAL", "UNRESOLVED", "CONFLICT"}:
            raise ValueError("unsupported resolution status")
        if type(self.resolution_evidence_ids) is not tuple or self.resolution_evidence_ids != tuple(sorted(set(self.resolution_evidence_ids))):
            raise ValueError("evidence IDs must be an immutable sorted unique tuple")
        for currency in (self.currency0, self.currency1):
            if currency is not None and not isinstance(currency, CurrencyV1):
                raise ValueError("invalid currency")
        present = sum(x is not None for x in (self.currency0, self.currency1))
        expected = {"RESOLVED": 2, "PARTIAL": 1, "UNRESOLVED": 0, "CONFLICT": 0}
        if present != expected[self.resolution_status]:
            raise ValueError("currencies contradict resolution status")
        if self.resolution_status != "UNRESOLVED" and not self.resolution_evidence_ids:
            raise ValueError("resolution requires evidence")

    def to_dict(self):
        return asdict(self)
