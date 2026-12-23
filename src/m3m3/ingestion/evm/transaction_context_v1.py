"""Strict offline parsing and exact-key indexing of EVM transaction contexts."""
import hashlib
import re

from m3m3.core.identity import canonical_chain
from m3m3.events.evm_transaction_context_v1 import (
    EvmTransactionContextV1, ResolvedTransactionContextV1,
)
from m3m3.events.wallet_v1 import evidence_hash
from .wallet_v1 import _hex_data, _quantity, canonical_json, decode_json, evm_address

CAPTURE_SCHEMA = "evm-transaction-context-capture/v1"


def _input_data(value):
    if not isinstance(value, str) or not re.fullmatch(r"0[xX](?:[0-9a-fA-F]{2})*", value):
        raise ValueError("input must be even-length hex data")
    return value.lower()


def _nullable_address(value):
    return None if value is None else evm_address(value)


def _parse_transaction(tx, *, chain, block_number, block_hash,
                       raw_evidence_hash, source_identifier):
    if not isinstance(tx, dict) or set(tx) - {
            "hash", "blockHash", "blockNumber", "transactionIndex", "from", "to",
            "value", "input", "type"}:
        raise ValueError("transaction contains unsupported or malformed fields")
    tx_hash = _hex_data(tx.get("hash"), 32, "transaction hash")
    if (_hex_data(tx.get("blockHash"), 32, "transaction block hash") != block_hash
            or _quantity(tx.get("blockNumber"), "transaction block") != block_number):
        raise ValueError("transaction/block placement mismatch")
    input_data = _input_data(tx.get("input"))
    transaction_type = None if "type" not in tx else _quantity(tx["type"], "transaction type")
    return EvmTransactionContextV1(
        chain=chain, tx_hash=tx_hash, block_number=block_number,
        transaction_index=_quantity(tx.get("transactionIndex"), "transaction index"),
        from_address=evm_address(tx.get("from")), to_address=_nullable_address(tx.get("to")),
        value_wei=_quantity(tx.get("value"), "transaction value"), input_data=input_data,
        input_selector=input_data[:10] if len(input_data) >= 10 else None,
        transaction_type=transaction_type, raw_evidence_hash=raw_evidence_hash,
        source_identifier=source_identifier,
    )


def parse_transaction_context_capture(raw, *, source_reference=None):
    value = decode_json(raw)
    if not isinstance(value, dict) or value.get("schema_version") != CAPTURE_SCHEMA:
        raise ValueError("expected transaction context capture v1")
    allowed = {"schema_version", "chain_id", "query", "blocks", "payload_hash"}
    if set(value) != allowed:
        raise ValueError("capture fields do not match schema")
    chain_id = value.get("chain_id")
    if type(chain_id) is not int or chain_id <= 0:
        raise ValueError("positive integer chain_id required")
    chain = canonical_chain(f"eip155:{chain_id}")
    query = value.get("query")
    if not isinstance(query, dict) or set(query) != {"blocks", "target_tx_hashes"}:
        raise ValueError("explicit query bounds required")
    blocks = query["blocks"]
    targets = query["target_tx_hashes"]
    if (not isinstance(blocks, list) or not 1 <= len(blocks) <= 16
            or any(type(item) is not int or item < 0 for item in blocks)
            or blocks != sorted(set(blocks))):
        raise ValueError("query blocks must be 1..16 sorted unique integers")
    if (not isinstance(targets, list) or not targets
            or targets != sorted(set(targets))):
        raise ValueError("target hashes must be nonempty, sorted and unique")
    canonical_targets = [_hex_data(item, 32, "target tx hash") for item in targets]
    if canonical_targets != targets:
        raise ValueError("target hashes must be canonical lowercase")
    payload = {key: value[key] for key in ("schema_version", "chain_id", "query", "blocks")}
    if value.get("payload_hash") != hashlib.sha256(canonical_json(payload)).hexdigest():
        raise ValueError("payload hash mismatch")
    capture_hash = evidence_hash(raw)
    source_identifier = (source_reference or f"capture-sha256:{capture_hash}")
    rows = value.get("blocks")
    if not isinstance(rows, list) or len(rows) != len(blocks):
        raise ValueError("one captured result per query block required")
    contexts, seen_indexes, seen_hashes = [], set(), set()
    for expected_number, row in zip(blocks, rows):
        if not isinstance(row, dict) or set(row) != {
                "block_number", "block_hash", "raw_block_response_hash", "transactions"}:
            raise ValueError("malformed captured block")
        if row["block_number"] != expected_number:
            raise ValueError("captured block order/number mismatch")
        block_hash = _hex_data(row["block_hash"], 32, "block hash")
        if not isinstance(row["raw_block_response_hash"], str) or not re.fullmatch(
                r"[0-9a-f]{64}", row["raw_block_response_hash"]):
            raise ValueError("raw block response hash required")
        if not isinstance(row["transactions"], list):
            raise ValueError("transactions must be a list")
        for tx in row["transactions"]:
            context = _parse_transaction(
                tx, chain=chain, block_number=expected_number, block_hash=block_hash,
                raw_evidence_hash=capture_hash, source_identifier=source_identifier)
            placement = (expected_number, context.transaction_index)
            if placement in seen_indexes or context.tx_hash in seen_hashes:
                raise ValueError("duplicate transaction placement or hash")
            if context.tx_hash not in targets:
                raise ValueError("capture contains a non-target transaction")
            seen_indexes.add(placement)
            seen_hashes.add(context.tx_hash)
            contexts.append(context)
    if seen_hashes != set(targets):
        raise ValueError("capture does not contain every target transaction")
    return tuple(sorted(contexts, key=lambda item: (item.block_number, item.transaction_index)))


class TransactionContextIndexV1:
    """Resolve transaction envelopes only by exact `(chain, tx_hash)` identity."""

    def __init__(self, contexts=()):
        self._contexts = {}
        for context in contexts:
            self.add(context)

    def add(self, context):
        if not isinstance(context, EvmTransactionContextV1):
            raise ValueError("validated transaction context required")
        key = (context.chain, context.tx_hash)
        self._contexts.setdefault(key, {})[context.context_id] = context

    @property
    def contexts(self):
        return tuple(sorted(
            (item for group in self._contexts.values() for item in group.values()),
            key=lambda item: item.context_id))

    def resolve(self, chain, tx_hash):
        chain = canonical_chain(chain)
        tx_hash = _hex_data(tx_hash, 32, "tx hash")
        observations = tuple(self._contexts.get((chain, tx_hash), {}).values())
        ids = tuple(sorted(item.context_id for item in observations))
        if not observations:
            return ResolvedTransactionContextV1(
                chain, tx_hash, "MISSING", None, (), "NO_EXACT_TRANSACTION_CONTEXT")
        envelopes = {item.envelope_identity() for item in observations}
        if len(envelopes) != 1:
            return ResolvedTransactionContextV1(
                chain, tx_hash, "CONFLICT", None, ids, "CONTRADICTORY_TRANSACTION_ENVELOPES")
        selected = min(observations, key=lambda item: item.context_id)
        return ResolvedTransactionContextV1(
            chain, tx_hash, "FOUND", selected, ids, "EXACT_CHAIN_AND_TRANSACTION_HASH")
