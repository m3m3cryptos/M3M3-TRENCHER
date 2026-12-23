"""Offline ERC-20 Transfer receipt parser. Transfers are never trades."""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import re
from typing import Any, Iterable, Mapping

from m3m3.core.identity import canonical_chain
from m3m3.events import CanonicalWalletEventV1
from m3m3.events.wallet_v1 import evidence_hash, utc_timestamp

ADAPTER_VERSION = "evm-wallet-transfer/v1"
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ZERO_ADDRESS = "0x" + "0" * 40


def canonical_json(value: Any) -> bytes:
    """The exact evidence encoding: sorted keys, compact ASCII JSON, UTF-8."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("utf-8")


def decode_json(raw: bytes) -> Any:
    """Reject ambiguous duplicate keys and non-JSON numeric constants."""
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key: {key}")
            result[key] = value
        return result

    def invalid_constant(value):
        raise ValueError(f"invalid JSON constant: {value}")

    if not isinstance(raw, bytes):
        raise ValueError("RAW must be UTF-8 JSON bytes")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_constant)


def _hex_data(value: Any, size: int, name: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"0[xX][0-9a-fA-F]{" + str(size * 2) + "}", value):
        raise ValueError(f"{name} must be 0x-prefixed {size}-byte hex")
    return value.lower()


def evm_address(value: Any) -> str:
    """Case-insensitive EVM identity only; deliberately not a core rule."""
    return _hex_data(value, 20, "address")


def _quantity(value: Any, name: str) -> int:
    if not isinstance(value, str) or not re.fullmatch(r"0[xX](?:0|[1-9a-fA-F][0-9a-fA-F]{0,63})", value):
        raise ValueError(f"{name} must be a compact uint256 hex quantity")
    return int(value, 16)


def _rpc_result(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict) or value.get("jsonrpc") != "2.0" or "error" in value:
        raise ValueError(f"{name} requires a successful JSON-RPC 2.0 response")
    if not isinstance(value.get("result"), dict):
        raise ValueError(f"{name} result is missing, pending or malformed")
    return value["result"]


def _topic_address(value: Any) -> str:
    word = _hex_data(value, 32, "indexed address")
    if word[2:26] != "0" * 24:
        raise ValueError("indexed address has nonzero ABI padding")
    return "0x" + word[26:]


@dataclass(frozen=True)
class LogRejectionV1:
    log_position: int
    reason: str


@dataclass(frozen=True)
class EvmReplayResultV1:
    events: tuple[CanonicalWalletEventV1, ...]
    raw_evidence: bytes
    logs_processed: int
    ignored_unrelated: int
    ignored_unobserved: int
    filtered_mint_burn: int
    rejections: tuple[LogRejectionV1, ...]

    def report(self) -> dict[str, Any]:
        return {
            "adapter_version": ADAPTER_VERSION,
            "logs_processed": self.logs_processed,
            "events_produced": len(self.events),
            "wallets": sorted({e.wallet_address for e in self.events}),
            "tokens": sorted({e.token_address for e in self.events}),
            "TRANSFER_IN": sum(e.event_type == "TRANSFER_IN" for e in self.events),
            "TRANSFER_OUT": sum(e.event_type == "TRANSFER_OUT" for e in self.events),
            "unknown_amount_events": sum(e.token_amount is None for e in self.events),
            "ignored_unrelated": self.ignored_unrelated,
            "ignored_unobserved": self.ignored_unobserved,
            "filtered_mint_burn": self.filtered_mint_burn,
            "rejected_logs": len(self.rejections),
            "rejections": [asdict(item) for item in self.rejections],
            "raw_evidence_hash": evidence_hash(self.raw_evidence),
        }


class EvmWalletEventAdapterV1:
    """Implements WalletEventAdapterV1 using injected chain, wallets and metadata.

    RAW input is {receipt: JSON-RPC response, block: JSON-RPC response}.
    parse() returns the exact normalized evidence bytes to pass to storage.
    Missing decimals produce unknown amounts; mint/burn logs are filtered.
    """

    def __init__(self, *, chain: str, observed_wallets: Iterable[str],
                 token_decimals: Mapping[str, int | None] | None = None,
                 source_identifier: str = "evm:receipt-transfer/v1"):
        if not isinstance(chain, str):
            raise ValueError("chain must be a string")
        self.chain = canonical_chain(chain)
        if self.chain == "sol" or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", self.chain):
            raise ValueError("an explicit EVM chain namespace is required")
        if isinstance(observed_wallets, (str, bytes)):
            raise ValueError("observed_wallets must be a collection of addresses")
        self.observed_wallets = frozenset(evm_address(wallet) for wallet in observed_wallets)
        if not self.observed_wallets or ZERO_ADDRESS in self.observed_wallets:
            raise ValueError("observe at least one nonzero wallet; zero-address is not a wallet")
        if not isinstance(source_identifier, str) or not source_identifier.strip() or source_identifier != source_identifier.strip():
            raise ValueError("source_identifier must be a nonempty trimmed string")
        self.source_identifier = source_identifier
        metadata: dict[str, int | None] = {}
        if token_decimals is not None and not isinstance(token_decimals, Mapping):
            raise ValueError("token_decimals must map token addresses to uint8 decimals or null")
        for token, decimals in (token_decimals or {}).items():
            address = evm_address(token)
            if address == ZERO_ADDRESS:
                raise ValueError("zero-address is not a token contract")
            if decimals is not None and (type(decimals) is not int or not 0 <= decimals <= 255):
                raise ValueError("decimals must be uint8 or unknown (None)")
            if address in metadata and metadata[address] != decimals:
                raise ValueError("conflicting decimals for a case-normalized token")
            metadata[address] = decimals
        self._token_decimals = metadata

    def normalize(self, raw: bytes, *, observed_at_utc: str) -> tuple[CanonicalWalletEventV1, ...]:
        return self.parse(raw, observed_at_utc=observed_at_utc).events

    def parse(self, raw: bytes, *, observed_at_utc: str) -> EvmReplayResultV1:
        observed_at = utc_timestamp(observed_at_utc)
        payload = decode_json(raw)
        if not isinstance(payload, dict):
            raise ValueError("input must contain receipt and block JSON-RPC responses")
        receipt = _rpc_result(payload.get("receipt"), "receipt")
        block = _rpc_result(payload.get("block"), "block")
        if _quantity(receipt.get("status"), "receipt status") != 1:
            raise ValueError("receipt must have successful status 0x1")
        tx_hash = _hex_data(receipt.get("transactionHash"), 32, "transaction hash")
        block_hash = _hex_data(receipt.get("blockHash"), 32, "receipt block hash")
        block_number = _quantity(receipt.get("blockNumber"), "receipt block number")
        if (_hex_data(block.get("hash"), 32, "block hash") != block_hash
                or _quantity(block.get("number"), "block number") != block_number):
            raise ValueError("receipt and block identity mismatch")
        try:
            block_time = (datetime(1970, 1, 1, tzinfo=timezone.utc)
                          + timedelta(seconds=_quantity(block.get("timestamp"), "block timestamp")))
        except OverflowError as exc:
            raise ValueError("block timestamp outside supported datetime range") from exc
        timestamp = utc_timestamp(block_time.isoformat())
        logs = receipt.get("logs")
        if not isinstance(logs, list):
            raise ValueError("receipt logs must be a list")

        raw_evidence = canonical_json({
            "adapter_version": ADAPTER_VERSION, "chain": self.chain,
            "source_identifier": self.source_identifier, "observed_at_utc": observed_at,
            "observed_wallets": sorted(self.observed_wallets),
            "token_decimals": self._token_decimals, "rpc": payload,
        })
        raw_hash = evidence_hash(raw_evidence)
        # Ambiguous indexes reject all occurrences, never choose the first log.
        indexes = Counter()
        for log in logs:
            if isinstance(log, dict):
                try:
                    indexes[_quantity(log.get("logIndex"), "log index")] += 1
                except ValueError:
                    pass
        events, rejections = [], []
        unrelated = unobserved = mint_burn = 0
        for position, log in enumerate(logs):
            try:
                if not isinstance(log, dict):
                    raise ValueError("log must be an object")
                topics = log.get("topics")
                if not isinstance(topics, list) or not topics:
                    raise ValueError("log topics must be a nonempty list")
                if _hex_data(topics[0], 32, "topic0") != TRANSFER_TOPIC:
                    unrelated += 1
                    continue
                if len(topics) != 3:
                    raise ValueError("ERC-20 Transfer requires exactly three topics (NFT layout unsupported)")
                index = _quantity(log.get("logIndex"), "log index")
                if indexes[index] != 1:
                    raise ValueError("duplicate log index in receipt")
                if log.get("removed", False) is not False:
                    raise ValueError("removed or malformed removed flag")
                if (_hex_data(log.get("transactionHash"), 32, "log transaction hash") != tx_hash
                        or _hex_data(log.get("blockHash"), 32, "log block hash") != block_hash
                        or _quantity(log.get("blockNumber"), "log block number") != block_number):
                    raise ValueError("log identity does not match receipt")
                token = evm_address(log.get("address"))
                if token == ZERO_ADDRESS:
                    raise ValueError("zero-address cannot emit a token log")
                sender, receiver = _topic_address(topics[1]), _topic_address(topics[2])
                atomic_amount = int(_hex_data(log.get("data"), 32, "uint256 amount"), 16)
                if ZERO_ADDRESS in (sender, receiver):
                    mint_burn += 1
                    continue
                if not self.observed_wallets.intersection((sender, receiver)):
                    unobserved += 1
                    continue
                decimals = self._token_decimals.get(token)
                # Tuple construction is exact even at uint256 max and low context precision.
                amount = None if decimals is None else Decimal((0, tuple(map(int, str(atomic_amount))), -decimals))
                for wallet, counterparty, kind in ((sender, receiver, "TRANSFER_OUT"),
                                                    (receiver, sender, "TRANSFER_IN")):
                    if wallet in self.observed_wallets:
                        events.append(CanonicalWalletEventV1(
                            chain=self.chain, tx_hash=tx_hash, event_index=index,
                            wallet_address=wallet, token_address=token, event_type=kind,
                            block_number=block_number, block_timestamp_utc=timestamp,
                            observed_at_utc=observed_at, token_amount=amount, token_decimals=decimals,
                            counterparty_address=counterparty, source_identifier=self.source_identifier,
                            source_event_id=f"{self.chain}:{tx_hash}:log:{index}:{wallet}:{kind}",
                            raw_evidence_hash=raw_hash,
                        ))
            except ValueError as exc:
                rejections.append(LogRejectionV1(position, str(exc)))
        return EvmReplayResultV1(
            tuple(sorted(events, key=lambda e: (e.event_index, e.wallet_address, e.event_type))),
            raw_evidence, len(logs), unrelated, unobserved, mint_burn, tuple(rejections),
        )
