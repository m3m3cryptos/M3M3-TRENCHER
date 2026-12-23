"""Immutable direct observations for one explicitly supplied EVM wallet."""
from dataclasses import asdict, dataclass
import hashlib
import json
import re

from .evm_swap_v1 import _integer

SCHEMA_VERSION = "evm-wallet-perspective/v1"
FLOW_SCHEMA_VERSION = "evm-wallet-direct-flow/v1"
CURRENCY_SCHEMA_VERSION = "evm-wallet-currency-flow/v1"
NATIVE_SCHEMA_VERSION = "evm-wallet-top-level-native-flow/v1"
COVERAGE_FLAGS = (
    "DIRECT_ERC20_EVIDENCE", "TOP_LEVEL_NATIVE_EVIDENCE",
    "MIXED_DIRECT_EVIDENCE", "NO_DIRECT_WALLET_FLOW",
    "INCOMPLETE_NATIVE_VISIBILITY",
)


def _hex(value, size, name):
    if not isinstance(value, str) or not re.fullmatch(
            r"0x[0-9a-f]{" + str(size * 2) + "}", value):
        raise ValueError(f"{name} must be canonical lowercase hex")


def _id_tuple(value, name, *, nonempty=False):
    if (type(value) is not tuple or value != tuple(sorted(set(value)))
            or any(not isinstance(item, str) or not re.fullmatch(r"[0-9a-f]{64}", item)
                   for item in value) or (nonempty and not value)):
        raise ValueError(f"{name} must be immutable sorted unique SHA-256 IDs")


@dataclass(frozen=True)
class EvmTransferSwapPositionV1:
    swap_evidence_id: str
    swap_log_index: int
    relative_position: str

    def __post_init__(self):
        _id_tuple((self.swap_evidence_id,), "swap evidence ID", nonempty=True)
        _integer(self.swap_log_index, 256)
        if self.relative_position not in {"BEFORE_SWAP", "AFTER_SWAP"}:
            raise ValueError("unsupported relative swap position")


@dataclass(frozen=True)
class EvmDirectErc20FlowV1:
    chain: str
    tx_hash: str
    wallet_address: str
    currency_address: str
    amount_raw: int
    transfer_log_index: int
    from_address: str
    to_address: str
    direction: str
    candidate_related_leg_ids: tuple[str, ...]
    exact_amount_related_leg_ids: tuple[str, ...]
    before_after_swap_positions: tuple[EvmTransferSwapPositionV1, ...]
    source_raw_evidence_hash: str
    schema_version: str = FLOW_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != FLOW_SCHEMA_VERSION:
            raise ValueError("unsupported direct flow schema")
        if not isinstance(self.chain, str) or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain):
            raise ValueError("canonical chain required")
        for name, size in (("tx_hash", 32), ("wallet_address", 20),
                           ("currency_address", 20), ("from_address", 20),
                           ("to_address", 20)):
            _hex(getattr(self, name), size, name)
        _integer(self.amount_raw, 256)
        _integer(self.transfer_log_index, 256)
        expected = ("SELF_TRANSFER" if self.from_address == self.wallet_address
                    and self.to_address == self.wallet_address else
                    "OUT" if self.from_address == self.wallet_address else
                    "IN" if self.to_address == self.wallet_address else None)
        if self.direction != expected:
            raise ValueError("direction contradicts explicit Transfer endpoints")
        _id_tuple(self.candidate_related_leg_ids, "candidate leg IDs")
        _id_tuple(self.exact_amount_related_leg_ids, "exact leg IDs")
        if not set(self.exact_amount_related_leg_ids) <= set(self.candidate_related_leg_ids):
            raise ValueError("exact leg matches must be candidate leg matches")
        if (type(self.before_after_swap_positions) is not tuple
                or any(not isinstance(item, EvmTransferSwapPositionV1)
                       for item in self.before_after_swap_positions)):
            raise ValueError("validated swap positions required")
        if tuple(sorted(self.before_after_swap_positions, key=lambda item: (
                item.swap_log_index, item.swap_evidence_id))) != self.before_after_swap_positions:
            raise ValueError("swap positions must be canonically ordered")
        if not re.fullmatch(r"[0-9a-f]{64}", self.source_raw_evidence_hash):
            raise ValueError("receipt evidence SHA-256 required")

    @property
    def flow_id(self):
        identity = [self.schema_version, self.chain, self.tx_hash, self.wallet_address,
                    self.transfer_log_index, self.currency_address, self.amount_raw,
                    self.from_address, self.to_address]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        result = asdict(self)
        result["amount_raw"] = str(self.amount_raw)
        return result | {"flow_id": self.flow_id}


@dataclass(frozen=True)
class EvmWalletCurrencyFlowV1:
    currency_address: str
    flow_status: str
    flow_ids: tuple[str, ...]
    direct_in_total_raw: int
    direct_out_total_raw: int
    direct_net_raw: int
    schema_version: str = CURRENCY_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != CURRENCY_SCHEMA_VERSION:
            raise ValueError("unsupported currency flow schema")
        _hex(self.currency_address, 20, "currency_address")
        if self.flow_status not in {
                "DIRECT_IN_ONLY", "DIRECT_OUT_ONLY", "DIRECT_IN_AND_OUT",
                "SELF_ONLY", "NO_DIRECT_FLOW"}:
            raise ValueError("unsupported currency flow status")
        _id_tuple(self.flow_ids, "flow IDs")
        _integer(self.direct_in_total_raw, 256)
        _integer(self.direct_out_total_raw, 256)
        if (type(self.direct_net_raw) is not int
                or self.direct_net_raw != self.direct_in_total_raw - self.direct_out_total_raw):
            raise ValueError("direct net must equal direct in minus direct out")
        if self.flow_status == "NO_DIRECT_FLOW" and (self.flow_ids or self.direct_net_raw):
            raise ValueError("no-direct-flow projection cannot contain flows or totals")
        if self.flow_status == "SELF_ONLY" and (
                not self.flow_ids or self.direct_in_total_raw or self.direct_out_total_raw):
            raise ValueError("self-only projection cannot create direct in/out totals")

    def to_dict(self):
        result = asdict(self)
        for field in ("direct_in_total_raw", "direct_out_total_raw", "direct_net_raw"):
            result[field] = str(result[field])
        return result


@dataclass(frozen=True)
class EvmTopLevelNativeFlowV1:
    direction: str
    amount_wei: int
    from_address: str
    to_address: str | None
    transaction_context_id: str
    schema_version: str = NATIVE_SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != NATIVE_SCHEMA_VERSION:
            raise ValueError("unsupported native flow schema")
        if self.direction not in {"TOP_LEVEL_NATIVE_IN", "TOP_LEVEL_NATIVE_OUT",
                                  "TOP_LEVEL_NATIVE_SELF"}:
            raise ValueError("unsupported top-level native direction")
        _integer(self.amount_wei, 256)
        if self.amount_wei == 0:
            raise ValueError("zero value does not create native flow evidence")
        _hex(self.from_address, 20, "from_address")
        if self.to_address is not None:
            _hex(self.to_address, 20, "to_address")
        _id_tuple((self.transaction_context_id,), "transaction context ID", nonempty=True)

    def to_dict(self):
        result = asdict(self)
        result["amount_wei"] = str(self.amount_wei)
        return result


@dataclass(frozen=True)
class EvmWalletSwapAddressMatchV1:
    swap_evidence_id: str
    wallet_matches_swap_sender: bool
    wallet_matches_v3_recipient: bool

    def __post_init__(self):
        _id_tuple((self.swap_evidence_id,), "swap evidence ID", nonempty=True)
        if type(self.wallet_matches_swap_sender) is not bool or type(
                self.wallet_matches_v3_recipient) is not bool:
            raise ValueError("swap address matches must be boolean")


@dataclass(frozen=True)
class EvmWalletPerspectiveV1:
    chain: str
    tx_hash: str
    wallet_address: str
    transaction_context_id: str
    swap_evidence_ids: tuple[str, ...]
    leg_ids: tuple[str, ...]
    wallet_is_tx_from: bool
    wallet_is_tx_to: bool
    swap_address_matches: tuple[EvmWalletSwapAddressMatchV1, ...]
    direct_erc20_flows: tuple[EvmDirectErc20FlowV1, ...]
    currency_flows: tuple[EvmWalletCurrencyFlowV1, ...]
    top_level_native_flows: tuple[EvmTopLevelNativeFlowV1, ...]
    coverage_flags: tuple[str, ...]
    limitations: tuple[str, ...]
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported wallet perspective schema")
        if not isinstance(self.chain, str) or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain):
            raise ValueError("canonical chain required")
        _hex(self.tx_hash, 32, "tx_hash")
        _hex(self.wallet_address, 20, "wallet_address")
        _id_tuple((self.transaction_context_id,), "transaction context ID", nonempty=True)
        _id_tuple(self.swap_evidence_ids, "swap evidence IDs", nonempty=True)
        _id_tuple(self.leg_ids, "leg IDs", nonempty=True)
        if type(self.wallet_is_tx_from) is not bool or type(self.wallet_is_tx_to) is not bool:
            raise ValueError("transaction address matches must be boolean")
        for values, kind in ((self.swap_address_matches, EvmWalletSwapAddressMatchV1),
                             (self.direct_erc20_flows, EvmDirectErc20FlowV1),
                             (self.currency_flows, EvmWalletCurrencyFlowV1),
                             (self.top_level_native_flows, EvmTopLevelNativeFlowV1)):
            if type(values) is not tuple or any(not isinstance(item, kind) for item in values):
                raise ValueError("perspective observations must be immutable validated tuples")
        if tuple(item.swap_evidence_id for item in self.swap_address_matches) != self.swap_evidence_ids:
            raise ValueError("one ordered address match is required per swap")
        if any(flow.chain != self.chain or flow.tx_hash != self.tx_hash
               or flow.wallet_address != self.wallet_address for flow in self.direct_erc20_flows):
            raise ValueError("direct flow identity mismatch")
        for flow in self.top_level_native_flows:
            expected_direction = (
                "TOP_LEVEL_NATIVE_SELF" if flow.from_address == self.wallet_address
                and flow.to_address == self.wallet_address else
                "TOP_LEVEL_NATIVE_OUT" if flow.from_address == self.wallet_address else
                "TOP_LEVEL_NATIVE_IN" if flow.to_address == self.wallet_address else None)
            if (flow.transaction_context_id != self.transaction_context_id
                    or flow.direction != expected_direction):
                raise ValueError("native flow contradicts explicit wallet/context identity")
        expected_flags = tuple(flag for flag in COVERAGE_FLAGS if flag in self.coverage_flags)
        if self.coverage_flags != expected_flags or len(set(self.coverage_flags)) != len(self.coverage_flags):
            raise ValueError("coverage flags must be unique and canonically ordered")
        if type(self.limitations) is not tuple or self.limitations != tuple(sorted(set(self.limitations))):
            raise ValueError("limitations must be immutable, sorted and unique")

    @property
    def perspective_id(self):
        identity = [self.schema_version, self.chain, self.tx_hash, self.wallet_address,
                    self.transaction_context_id, self.swap_evidence_ids, self.leg_ids]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        result = asdict(self)
        result["direct_erc20_flows"] = [item.to_dict() for item in self.direct_erc20_flows]
        result["currency_flows"] = [item.to_dict() for item in self.currency_flows]
        result["top_level_native_flows"] = [item.to_dict() for item in self.top_level_native_flows]
        return result | {"perspective_id": self.perspective_id}
