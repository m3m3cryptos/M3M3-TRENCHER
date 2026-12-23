"""Immutable standard Solana getTransaction evidence; no trade semantics."""
from dataclasses import asdict, dataclass
import hashlib
import json
import re

SCHEMA_VERSION = "solana-transaction-evidence/v1"
CHAIN = "solana:mainnet"
BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


class SolanaEvidenceIntegrityError(ValueError):
    """Durable transaction evidence changed for an immutable identity."""


def _integer(value, name, *, signed=False):
    if type(value) is not int or (not signed and value < 0):
        raise ValueError(f"{name} must be an exact {'signed' if signed else 'nonnegative'} integer")


def _base58_bytes(value, expected_size, name):
    if not isinstance(value, str) or not value or any(char not in BASE58_ALPHABET for char in value):
        raise ValueError(f"{name} must be canonical base58")
    number = 0
    for char in value:
        number = number * 58 + BASE58_ALPHABET.index(char)
    decoded = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    decoded = b"\x00" * (len(value) - len(value.lstrip("1"))) + decoded
    if len(decoded) != expected_size:
        raise ValueError(f"{name} must decode to {expected_size} bytes")


def solana_address(value, name="address"):
    _base58_bytes(value, 32, name)
    return value


def solana_signature(value):
    _base58_bytes(value, 64, "signature")
    return value


def _sha(value, name):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"{name} must be lowercase SHA-256")


def _json_without_float(value, name):
    if isinstance(value, float):
        raise ValueError(f"{name} cannot contain floats")
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise ValueError(f"{name} keys must be strings")
        for item in value.values():
            _json_without_float(item, name)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _json_without_float(item, name)
    elif value is not None and type(value) not in {str, int, bool}:
        raise ValueError(f"{name} contains unsupported value")


@dataclass(frozen=True)
class SolanaAccountKeyV1:
    account_index: int
    address: str
    signer: bool
    writable: bool
    source: str | None = None

    def __post_init__(self):
        _integer(self.account_index, "account index")
        solana_address(self.address)
        if type(self.signer) is not bool or type(self.writable) is not bool:
            raise ValueError("signer/writable flags must be boolean")
        if self.source is not None and (not isinstance(self.source, str) or not self.source):
            raise ValueError("account source must be nonempty or None")


@dataclass(frozen=True)
class SolanaLamportDeltaV1:
    account_index: int
    address: str
    pre_lamports: int
    post_lamports: int
    delta_lamports: int
    fee_adjusted_lamport_delta: int | None = None

    def __post_init__(self):
        _integer(self.account_index, "account index")
        solana_address(self.address)
        _integer(self.pre_lamports, "pre lamports")
        _integer(self.post_lamports, "post lamports")
        _integer(self.delta_lamports, "lamport delta", signed=True)
        if self.delta_lamports != self.post_lamports - self.pre_lamports:
            raise ValueError("lamport delta must equal post minus pre")
        if self.fee_adjusted_lamport_delta is not None:
            _integer(self.fee_adjusted_lamport_delta, "fee-adjusted delta", signed=True)


@dataclass(frozen=True)
class SolanaTokenBalanceV1:
    account_index: int
    account_address: str
    mint: str
    owner: str | None
    program_id: str | None
    raw_amount: int
    decimals: int

    def __post_init__(self):
        _integer(self.account_index, "account index")
        solana_address(self.account_address, "token account address")
        solana_address(self.mint, "mint")
        if self.owner is not None:
            solana_address(self.owner, "token owner")
        if self.program_id is not None:
            solana_address(self.program_id, "token program")
        _integer(self.raw_amount, "raw token amount")
        _integer(self.decimals, "token decimals")
        if self.decimals > 255:
            raise ValueError("token decimals must fit uint8")


@dataclass(frozen=True)
class SolanaTokenDeltaV1:
    account_index: int
    account_address: str
    mint: str
    owner_pre: str | None
    owner_post: str | None
    raw_pre_amount: int
    raw_post_amount: int
    raw_delta: int
    decimals: int
    delta_status: str
    lifecycle_status: str
    owner_status: str

    def __post_init__(self):
        _integer(self.account_index, "account index")
        solana_address(self.account_address, "token account address")
        solana_address(self.mint, "mint")
        for owner in (self.owner_pre, self.owner_post):
            if owner is not None:
                solana_address(owner, "token owner")
        _integer(self.raw_pre_amount, "raw pre amount")
        _integer(self.raw_post_amount, "raw post amount")
        _integer(self.raw_delta, "raw token delta", signed=True)
        _integer(self.decimals, "token decimals")
        if self.raw_delta != self.raw_post_amount - self.raw_pre_amount:
            raise ValueError("token delta must equal post minus pre")
        expected = "INCREASE" if self.raw_delta > 0 else "DECREASE" if self.raw_delta < 0 else "ZERO"
        if self.delta_status != expected:
            raise ValueError("token delta status contradicts amount")
        if self.lifecycle_status not in {"PERSISTING", "ACCOUNT_APPEARED", "ACCOUNT_DISAPPEARED"}:
            raise ValueError("unsupported token-account lifecycle status")
        if self.owner_status not in {"CONSISTENT", "UNKNOWN", "OWNER_CONFLICT"}:
            raise ValueError("unsupported token owner status")


@dataclass(frozen=True)
class SolanaInstructionV1:
    outer_instruction_index: int
    inner_parent_index: int | None
    inner_order: int | None
    program: str | None
    program_id: str
    parsed_data: object | None
    accounts: tuple[str | int, ...]
    data: str | None

    def __post_init__(self):
        _integer(self.outer_instruction_index, "outer instruction index")
        if (self.inner_parent_index is None) != (self.inner_order is None):
            raise ValueError("inner parent and order must both be present or absent")
        if self.inner_parent_index is not None:
            _integer(self.inner_parent_index, "inner parent index")
            _integer(self.inner_order, "inner order")
            if self.outer_instruction_index != self.inner_parent_index:
                raise ValueError("inner instruction must retain its outer parent index")
        if self.program is not None and (not isinstance(self.program, str) or not self.program):
            raise ValueError("program label must be nonempty or None")
        solana_address(self.program_id, "program ID")
        if type(self.accounts) is not tuple:
            raise ValueError("instruction accounts must be immutable")
        for account in self.accounts:
            if type(account) is int:
                _integer(account, "instruction account index")
            else:
                solana_address(account, "instruction account")
        if self.data is not None and (not isinstance(self.data, str) or not self.data):
            raise ValueError("instruction data must be nonempty or None")
        _json_without_float(self.parsed_data, "parsed instruction")


@dataclass(frozen=True)
class SolanaLogMessageV1:
    log_index: int
    text: str

    def __post_init__(self):
        _integer(self.log_index, "log index")
        if not isinstance(self.text, str):
            raise ValueError("log text must be a string")


@dataclass(frozen=True)
class SolanaTransactionEvidenceV1:
    signature: str
    slot: int
    block_time_utc: str | None
    success: bool
    error: object | None
    fee_lamports: int
    ordered_account_keys: tuple[SolanaAccountKeyV1, ...]
    signer_addresses: tuple[str, ...]
    writable_addresses: tuple[str, ...]
    fee_payer: str
    outer_instructions: tuple[SolanaInstructionV1, ...]
    inner_instructions: tuple[SolanaInstructionV1, ...]
    pre_balances_lamports: tuple[int, ...]
    post_balances_lamports: tuple[int, ...]
    lamport_deltas: tuple[SolanaLamportDeltaV1, ...]
    pre_token_balances: tuple[SolanaTokenBalanceV1, ...]
    post_token_balances: tuple[SolanaTokenBalanceV1, ...]
    token_deltas: tuple[SolanaTokenDeltaV1, ...]
    log_messages: tuple[SolanaLogMessageV1, ...]
    raw_evidence_hash: str
    source_identifier: str
    transaction_version: int | str
    chain: str = CHAIN
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if self.chain != CHAIN or self.schema_version != SCHEMA_VERSION:
            raise ValueError("unsupported Solana chain or schema")
        solana_signature(self.signature)
        _integer(self.slot, "slot")
        if self.block_time_utc is not None and not re.fullmatch(
                r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.000000Z", self.block_time_utc):
            raise ValueError("block time must be fixed-width UTC or None")
        if type(self.success) is not bool or self.success != (self.error is None):
            raise ValueError("success must reflect transaction error absence")
        _json_without_float(self.error, "transaction error")
        _integer(self.fee_lamports, "fee")
        if self.transaction_version not in {"legacy", 0, 1}:
            raise ValueError("only legacy, version 0, and version 1 transactions are supported")
        typed = (
            (self.ordered_account_keys, SolanaAccountKeyV1),
            (self.outer_instructions, SolanaInstructionV1),
            (self.inner_instructions, SolanaInstructionV1),
            (self.lamport_deltas, SolanaLamportDeltaV1),
            (self.pre_token_balances, SolanaTokenBalanceV1),
            (self.post_token_balances, SolanaTokenBalanceV1),
            (self.token_deltas, SolanaTokenDeltaV1),
            (self.log_messages, SolanaLogMessageV1),
        )
        for values, expected_type in typed:
            if type(values) is not tuple or any(not isinstance(item, expected_type) for item in values):
                raise ValueError("evidence collections must be immutable validated tuples")
        if not self.ordered_account_keys or tuple(
                item.account_index for item in self.ordered_account_keys) != tuple(range(len(self.ordered_account_keys))):
            raise ValueError("account keys must preserve contiguous order")
        addresses = tuple(item.address for item in self.ordered_account_keys)
        if self.signer_addresses != tuple(item.address for item in self.ordered_account_keys if item.signer):
            raise ValueError("signer projection contradicts account keys")
        if self.writable_addresses != tuple(item.address for item in self.ordered_account_keys if item.writable):
            raise ValueError("writable projection contradicts account keys")
        if self.fee_payer != addresses[0] or not self.ordered_account_keys[0].signer:
            raise ValueError("fee payer must be the first signer account")
        if len(self.pre_balances_lamports) != len(addresses) or len(self.post_balances_lamports) != len(addresses):
            raise ValueError("SOL balances must align with effective account keys")
        if len(self.lamport_deltas) != len(addresses):
            raise ValueError("one lamport delta required per effective account")
        _sha(self.raw_evidence_hash, "raw evidence hash")
        if not isinstance(self.source_identifier, str) or not self.source_identifier.strip():
            raise ValueError("source identifier required")

    @property
    def evidence_id(self):
        identity = [self.schema_version, self.chain, self.signature, self.slot]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        return asdict(self) | {"evidence_id": self.evidence_id}


@dataclass(frozen=True)
class SolanaWalletDeltaProjectionV1:
    evidence_id: str
    signature: str
    wallet_address: str
    wallet_account_indexes: tuple[int, ...]
    wallet_is_signer: bool
    wallet_is_fee_payer: bool
    raw_lamport_delta: int
    fee_adjusted_lamport_delta: int | None
    token_deltas: tuple[SolanaTokenDeltaV1, ...]
    mints: tuple[str, ...]
    coverage_flags: tuple[str, ...]
    schema_version: str = "solana-wallet-delta-projection/v1"

    def __post_init__(self):
        _sha(self.evidence_id, "evidence ID")
        solana_signature(self.signature)
        solana_address(self.wallet_address, "wallet address")
        if type(self.wallet_account_indexes) is not tuple or any(
                type(item) is not int or item < 0 for item in self.wallet_account_indexes):
            raise ValueError("wallet account indexes must be immutable nonnegative integers")
        if type(self.wallet_is_signer) is not bool or type(self.wallet_is_fee_payer) is not bool:
            raise ValueError("wallet match flags must be boolean")
        _integer(self.raw_lamport_delta, "raw wallet lamport delta", signed=True)
        if self.fee_adjusted_lamport_delta is not None:
            _integer(self.fee_adjusted_lamport_delta, "fee-adjusted wallet delta", signed=True)
        if type(self.token_deltas) is not tuple or any(
                not isinstance(item, SolanaTokenDeltaV1) for item in self.token_deltas):
            raise ValueError("validated token deltas required")
        if self.mints != tuple(sorted({item.mint for item in self.token_deltas})):
            raise ValueError("mint projection contradicts token deltas")
        if type(self.coverage_flags) is not tuple or self.coverage_flags != tuple(sorted(set(self.coverage_flags))):
            raise ValueError("coverage flags must be sorted and unique")

    def to_dict(self):
        return asdict(self)
