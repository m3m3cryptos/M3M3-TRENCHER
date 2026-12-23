"""Offline receipt decoding and descriptive transfer correlation, without IO."""
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import re

from m3m3.core.identity import canonical_chain
from m3m3.events.evm_swap_v1 import EvmSwapEvidenceV1, V3_SWAP_TOPIC, V4_SWAP_TOPIC
from m3m3.events.wallet_v1 import evidence_hash
from . import abi
from .wallet_v1 import TRANSFER_TOPIC, _hex_data, _quantity, _rpc_result, decode_json


def decode_swap_log(log, *, chain, raw_evidence_hash, block_timestamp_utc=None, source_reference=None):
    """Decode one validated receipt log; unknown topics raise, never guess."""
    if not isinstance(log, dict) or not isinstance(log.get("topics"), list) or len(log["topics"]) != 3:
        raise ValueError("swap requires exactly three topics")
    topic, first, second = map(abi.bytes32, log["topics"])
    if topic == V3_SWAP_TOPIC:
        kind, bits, count = "V3_STYLE", 256, 5
        extra = {"sender": abi.indexed_address(first), "recipient": abi.indexed_address(second)}
    elif topic == V4_SWAP_TOPIC:
        kind, bits, count = "V4_STYLE", 128, 6
        extra = {"pool_id": first, "sender": abi.indexed_address(second)}
    else:
        raise ValueError("unsupported swap topic")
    data = abi.words(log.get("data"), count)
    if kind == "V4_STYLE":
        extra["fee"] = abi.uint(data[5], 24)
    if log.get("removed", False) is not False:
        raise ValueError("removed log")
    return EvmSwapEvidenceV1(
        chain=chain, tx_hash=_hex_data(log.get("transactionHash"), 32, "tx hash"),
        log_index=_quantity(log.get("logIndex"), "log index"),
        emitter_address=_hex_data(log.get("address"), 20, "emitter"),
        evidence_kind=kind, block_number=_quantity(log.get("blockNumber"), "block number"),
        block_timestamp_utc=block_timestamp_utc, amount0_raw=abi.sint(data[0], bits),
        amount1_raw=abi.sint(data[1], bits), sqrt_price_x96=abi.uint(data[2], 160),
        liquidity=abi.uint(data[3], 128), tick=abi.sint(data[4], 24), topic0=topic,
        raw_evidence_hash=raw_evidence_hash, source_reference=source_reference, **extra,
    )


@dataclass(frozen=True)
class SwapReplayV1:
    evidences: tuple[EvmSwapEvidenceV1, ...]
    transfers: tuple[dict, ...]
    rejections: tuple[dict, ...]
    ignored_topics: dict[str, int]
    logs_processed: int
    receipt_failed: bool
    raw_evidence_hash: str
    upstream_logs_omitted: int

    def correlated_transfers(self, evidence):
        if evidence not in self.evidences:
            raise ValueError("evidence is not from this receipt")
        return [transfer | {"relative_position": "before" if transfer["log_index"] < evidence.log_index else "after"}
                for transfer in self.transfers]


def parse_swap_capture(raw: bytes, *, chain=None, source_reference=None):
    """Accept recon's sanitized capture envelope; block/time may be absent.

    Hashes EXACT input bytes. A source file or retained byte string supplies
    provenance. Does not derive wallets, token identities, roles or valuations.
    """
    capture = decode_json(raw)
    if not isinstance(capture, dict) or not isinstance(capture.get("rpc"), dict):
        raise ValueError("expected a receipt capture with rpc envelopes")
    chain_id = capture.get("chain_id")
    if chain_id is not None and (type(chain_id) is not int or chain_id <= 0):
        raise ValueError("invalid capture chain_id")
    if chain is None:
        if chain_id is None:
            raise ValueError("explicit chain or capture chain_id required")
        chain = f"eip155:{chain_id}"
    chain = canonical_chain(chain)
    if chain == "sol" or not re.fullmatch(r"[a-z0-9][a-z0-9:_-]*", chain):
        raise ValueError("EVM namespace required")
    if chain.startswith("eip155:") and chain_id is not None and chain != f"eip155:{chain_id}":
        raise ValueError("chain namespace contradicts capture chain_id")
    receipt = _rpc_result(capture["rpc"].get("receipt"), "receipt")
    status = _quantity(receipt.get("status"), "receipt status")
    if status not in (0, 1) or not isinstance(receipt.get("logs"), list):
        raise ValueError("invalid receipt status/logs")
    logs = receipt["logs"]
    if status == 0 and logs:
        raise ValueError("failed receipt contains logs")
    tx = _hex_data(receipt.get("transactionHash"), 32, "receipt tx")
    block_hash = _hex_data(receipt.get("blockHash"), 32, "receipt block")
    block_number = _quantity(receipt.get("blockNumber"), "receipt number")
    timestamp = None
    if "block" in capture["rpc"]:
        block = _rpc_result(capture["rpc"]["block"], "block")
        if (_hex_data(block.get("hash"), 32, "block hash") != block_hash
                or _quantity(block.get("number"), "block number") != block_number):
            raise ValueError("receipt/block identity mismatch")
        if block.get("timestamp") is not None:
            try:
                timestamp = (datetime(1970, 1, 1, tzinfo=timezone.utc)
                             + timedelta(seconds=_quantity(block["timestamp"], "timestamp"))).isoformat()
            except OverflowError as exc:
                raise ValueError("timestamp outside supported range") from exc
    omitted = capture.get("malformed_logs_omitted", 0)
    if type(omitted) is not int or omitted < 0:
        raise ValueError("invalid omitted-log count")
    raw_hash = evidence_hash(raw)
    counts = Counter()
    for log in logs:
        if isinstance(log, dict):
            try:
                counts[_quantity(log.get("logIndex"), "index")] += 1
            except ValueError:
                pass
    evidences, transfers, rejected, ignored = [], [], [], Counter()
    for position, log in enumerate(logs):
        try:
            if not isinstance(log, dict) or not isinstance(log.get("topics"), list):
                raise ValueError("malformed log/topics")
            index = _quantity(log.get("logIndex"), "index")
            if counts[index] != 1:
                raise ValueError("duplicate log index")
            if (log.get("removed", False) is not False
                    or _hex_data(log.get("transactionHash"), 32, "tx") != tx
                    or _hex_data(log.get("blockHash"), 32, "block") != block_hash
                    or _quantity(log.get("blockNumber"), "number") != block_number):
                raise ValueError("log/receipt identity mismatch or removed log")
            if not log["topics"]:
                ignored["NO_TOPIC"] += 1
                continue
            topic = abi.bytes32(log["topics"][0])
            if topic in (V3_SWAP_TOPIC, V4_SWAP_TOPIC):
                evidences.append(decode_swap_log(log, chain=chain, raw_evidence_hash=raw_hash,
                                                block_timestamp_utc=timestamp, source_reference=source_reference))
            elif topic == TRANSFER_TOPIC:
                if len(log["topics"]) != 3:
                    raise ValueError("Transfer ABI requires three topics")
                transfers.append({"log_index": index, "token_emitter": _hex_data(log.get("address"), 20, "token emitter"),
                                  "from": abi.indexed_address(log["topics"][1]), "to": abi.indexed_address(log["topics"][2]),
                                  "raw_amount": str(abi.uint(log.get("data"), 256))})
            else:
                ignored[topic] += 1
        except ValueError as exc:
            rejected.append({"log_position": position, "reason": str(exc)})
    return SwapReplayV1(tuple(sorted(evidences, key=lambda e: e.log_index)),
                        tuple(sorted(transfers, key=lambda t: t["log_index"])), tuple(rejected),
                        dict(sorted(ignored.items())), len(logs), status == 0, raw_hash, omitted)
