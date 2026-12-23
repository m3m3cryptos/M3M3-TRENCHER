"""Immutable pool-delta legs and descriptive same-receipt Transfer candidates."""
from dataclasses import asdict, dataclass
import hashlib
import json
import re

from .evm_swap_v1 import _integer

LEG_SCHEMA_VERSION = "evm-swap-leg/v1"
ATTRIBUTION_SCHEMA_VERSION = "evm-swap-leg-attribution/v1"
CORRELATION_STATUSES = frozenset({
    "NO_TRANSFER_EVIDENCE",
    "ONE_EXACT_AMOUNT_CANDIDATE",
    "MULTIPLE_EXACT_AMOUNT_CANDIDATES",
    "NON_EXACT_CANDIDATES_ONLY",
    "NATIVE_NO_ERC20_TRANSFER",
    "TRANSFER_EVIDENCE_REJECTED",
})
ADDRESS_TOUCHES = ("EMITTER", "POOL", "SENDER", "RECIPIENT", "OTHER")


def _hex(value, size, name):
    if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-f]{" + str(size * 2) + "}", value):
        raise ValueError(f"{name} must be canonical lowercase hex")


@dataclass(frozen=True)
class EvmTransferCandidateV1:
    transfer_log_index: int
    token_emitter: str
    from_address: str
    to_address: str
    raw_amount: int
    relative_position: str
    exact_amount_match: bool
    address_touch: tuple[str, ...]

    def __post_init__(self):
        _integer(self.transfer_log_index, 256)
        _integer(self.raw_amount, 256)
        for name in ("token_emitter", "from_address", "to_address"):
            _hex(getattr(self, name), 20, name)
        if self.relative_position not in {"BEFORE_SWAP", "AFTER_SWAP"}:
            raise ValueError("relative position must be before or after the swap")
        if type(self.exact_amount_match) is not bool:
            raise ValueError("exact amount match must be boolean")
        if type(self.address_touch) is not tuple or not self.address_touch:
            raise ValueError("address touch must be a nonempty tuple")
        expected = tuple(label for label in ADDRESS_TOUCHES if label in self.address_touch)
        if self.address_touch != expected or len(set(self.address_touch)) != len(self.address_touch):
            raise ValueError("address touches must be unique and canonically ordered")
        if any(label not in ADDRESS_TOUCHES for label in self.address_touch):
            raise ValueError("unsupported address touch")
        if "OTHER" in self.address_touch and len(self.address_touch) != 1:
            raise ValueError("OTHER cannot accompany a known address touch")

    def to_dict(self):
        result = asdict(self)
        result["raw_amount"] = str(self.raw_amount)
        return result


@dataclass(frozen=True)
class EvmSwapLegV1:
    swap_evidence_id: str
    chain: str
    tx_hash: str
    swap_log_index: int
    leg_index: int
    currency_kind: str
    currency_address: str | None
    amount_raw: int
    absolute_amount_raw: int
    pool_delta: str
    evidence_kind: str
    pool_reference: str
    sender: str
    recipient: str | None
    pool_id: str | None
    resolution_evidence_ids: tuple[str, ...]
    swap_raw_evidence_hash: str
    correlation_status: str
    transfer_candidates: tuple[EvmTransferCandidateV1, ...]
    transaction_context_id: str | None = None
    swap_fee: int | None = None
    initialization_fee: int | None = None
    hooks_address: str | None = None
    schema_version: str = LEG_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != LEG_SCHEMA_VERSION:
            raise ValueError("unsupported leg schema")
        if not isinstance(self.chain, str) or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain):
            raise ValueError("canonical chain required")
        _hex(self.tx_hash, 32, "tx_hash")
        _hex(self.pool_reference, 20, "pool_reference")
        _hex(self.sender, 20, "sender")
        _integer(self.swap_log_index, 256)
        if self.leg_index not in (0, 1):
            raise ValueError("leg index must be 0 or 1")
        bits = 256 if self.evidence_kind == "V3_STYLE" else 128
        _integer(self.amount_raw, bits, True)
        _integer(self.absolute_amount_raw, bits)
        if self.absolute_amount_raw != abs(self.amount_raw):
            raise ValueError("absolute amount must exactly match signed amount")
        expected_delta = "INCREASE" if self.amount_raw > 0 else "DECREASE" if self.amount_raw < 0 else "ZERO"
        if self.pool_delta != expected_delta:
            raise ValueError("pool delta contradicts signed amount")
        if self.currency_kind == "NATIVE":
            if self.currency_address is not None or self.correlation_status != "NATIVE_NO_ERC20_TRANSFER":
                raise ValueError("native leg has no token address or ERC20 correlation")
            if self.transfer_candidates:
                raise ValueError("native leg cannot have ERC20 Transfer candidates")
        elif self.currency_kind == "ERC20":
            _hex(self.currency_address, 20, "currency_address")
            if self.correlation_status == "NATIVE_NO_ERC20_TRANSFER":
                raise ValueError("ERC20 leg cannot use native correlation status")
        else:
            raise ValueError("unsupported currency kind")
        if self.correlation_status not in CORRELATION_STATUSES:
            raise ValueError("unsupported correlation status")
        if type(self.transfer_candidates) is not tuple:
            raise ValueError("transfer candidates must be immutable")
        if any(not isinstance(candidate, EvmTransferCandidateV1) for candidate in self.transfer_candidates):
            raise ValueError("invalid Transfer candidate")
        if self.currency_kind == "ERC20" and any(
                candidate.token_emitter != self.currency_address
                or candidate.exact_amount_match != (candidate.raw_amount == self.absolute_amount_raw)
                for candidate in self.transfer_candidates):
            raise ValueError("Transfer candidate contradicts leg currency or amount")
        exact_count = sum(candidate.exact_amount_match for candidate in self.transfer_candidates)
        if self.currency_kind == "ERC20" and self.correlation_status != "TRANSFER_EVIDENCE_REJECTED":
            expected_status = (
                "MULTIPLE_EXACT_AMOUNT_CANDIDATES" if exact_count > 1 else
                "ONE_EXACT_AMOUNT_CANDIDATE" if exact_count == 1 else
                "NON_EXACT_CANDIDATES_ONLY" if self.transfer_candidates else
                "NO_TRANSFER_EVIDENCE"
            )
            if self.correlation_status != expected_status:
                raise ValueError("correlation status contradicts Transfer candidates")
        if not isinstance(self.swap_evidence_id, str) or not re.fullmatch(r"[0-9a-f]{64}", self.swap_evidence_id):
            raise ValueError("swap evidence ID required")
        if (type(self.resolution_evidence_ids) is not tuple or not self.resolution_evidence_ids
                or self.resolution_evidence_ids != tuple(sorted(set(self.resolution_evidence_ids)))
                or any(not re.fullmatch(r"[0-9a-f]{64}", item) for item in self.resolution_evidence_ids)):
            raise ValueError("sorted resolution evidence IDs required")
        if not isinstance(self.swap_raw_evidence_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", self.swap_raw_evidence_hash):
            raise ValueError("swap raw evidence hash required")
        if self.transaction_context_id is not None and not re.fullmatch(
                r"[0-9a-f]{64}", self.transaction_context_id):
            raise ValueError("transaction context ID must be SHA-256 hex or None")
        if self.evidence_kind == "V3_STYLE":
            _hex(self.recipient, 20, "recipient")
            if self.pool_id is not None or any(value is not None for value in (
                    self.swap_fee, self.initialization_fee, self.hooks_address)):
                raise ValueError("V4 context cannot appear on V3 leg")
        elif self.evidence_kind == "V4_STYLE":
            if self.recipient is not None:
                raise ValueError("V4 leg has no recipient")
            _hex(self.pool_id, 32, "pool_id")
            _integer(self.swap_fee, 24)
            if self.initialization_fee is not None:
                _integer(self.initialization_fee, 24)
            if self.hooks_address is not None:
                _hex(self.hooks_address, 20, "hooks_address")
        else:
            raise ValueError("unsupported swap evidence kind")

    @property
    def leg_id(self):
        identity = [self.schema_version, self.swap_evidence_id, self.leg_index,
                    self.currency_kind, self.currency_address, self.amount_raw]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        result = asdict(self)
        result["amount_raw"] = str(self.amount_raw)
        result["absolute_amount_raw"] = str(self.absolute_amount_raw)
        result["transfer_candidates"] = [candidate.to_dict() for candidate in self.transfer_candidates]
        result["leg_id"] = self.leg_id
        return result


@dataclass(frozen=True)
class EvmSwapLegAttributionV1:
    swap_evidence_id: str
    resolution_status: str
    legs: tuple[EvmSwapLegV1, ...]
    diagnostic: str
    transaction_native_value_wei: int | None = None
    transfer_evidence_rejected: bool = False
    transaction_context_id: str | None = None
    schema_version: str = ATTRIBUTION_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != ATTRIBUTION_SCHEMA_VERSION:
            raise ValueError("unsupported attribution schema")
        if not isinstance(self.swap_evidence_id, str) or not re.fullmatch(r"[0-9a-f]{64}", self.swap_evidence_id):
            raise ValueError("swap evidence ID required")
        if self.resolution_status not in {"RESOLVED", "PARTIAL", "UNRESOLVED", "CONFLICT"}:
            raise ValueError("unsupported resolution status")
        if type(self.legs) is not tuple or any(not isinstance(leg, EvmSwapLegV1) for leg in self.legs):
            raise ValueError("legs must be an immutable tuple")
        if self.resolution_status == "RESOLVED":
            if len(self.legs) != 2 or tuple(leg.leg_index for leg in self.legs) != (0, 1):
                raise ValueError("resolved swap requires ordered leg 0 and leg 1")
            if any(leg.swap_evidence_id != self.swap_evidence_id for leg in self.legs):
                raise ValueError("leg/swap identity mismatch")
        elif self.legs:
            raise ValueError("non-resolved swap cannot produce definitive legs")
        if not isinstance(self.diagnostic, str) or not self.diagnostic:
            raise ValueError("explicit diagnostic required")
        if self.transaction_native_value_wei is not None:
            _integer(self.transaction_native_value_wei, 256)
        if type(self.transfer_evidence_rejected) is not bool:
            raise ValueError("transfer rejection indicator must be boolean")
        if self.transaction_context_id is not None and not re.fullmatch(
                r"[0-9a-f]{64}", self.transaction_context_id):
            raise ValueError("transaction context ID must be SHA-256 hex or None")
        if any(leg.transaction_context_id != self.transaction_context_id for leg in self.legs):
            raise ValueError("legs must reference the attribution transaction context")

    def to_dict(self):
        result = asdict(self)
        result["transaction_native_value_wei"] = (None if self.transaction_native_value_wei is None
                                                   else str(self.transaction_native_value_wei))
        result["legs"] = [leg.to_dict() for leg in self.legs]
        return result
