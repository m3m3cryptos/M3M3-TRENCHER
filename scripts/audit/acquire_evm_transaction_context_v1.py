"""Acquire bounded transaction-envelope evidence from explicit EVM blocks."""
import argparse
import hashlib
import math
import os
from pathlib import Path
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.ingestion.evm.transaction_context_v1 import (
    CAPTURE_SCHEMA, parse_transaction_context_capture,
)
from m3m3.ingestion.evm.wallet_v1 import _hex_data, _quantity, canonical_json, decode_json

METHODS = frozenset({"eth_chainId", "eth_getBlockByNumber"})
MAX_BLOCKS = 16
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
RESEARCH_ROOT = Path(__file__).resolve().parents[2] / "data/research/evm_recon"


class RpcError(ValueError):
    """Sanitized failure that never includes an endpoint or provider message."""


class TransactionContextRpc:
    def __init__(self, endpoint, *, delay=1.0, timeout=15.0, retries=2,
                 opener=urlopen, sleep=time.sleep):
        parsed = urlsplit(endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("RPC endpoint must be HTTP(S)")
        if not all(math.isfinite(x) and x > 0 for x in (delay, timeout)):
            raise ValueError("delay and timeout must be finite and positive")
        if delay > 60 or timeout > 60:
            raise ValueError("delay and timeout must be <=60 seconds")
        if type(retries) is not int or not 0 <= retries <= 3:
            raise ValueError("retries must be 0..3")
        self.endpoint = endpoint
        self.delay = delay
        self.timeout = timeout
        self.retries = retries
        self.opener = opener
        self.sleep = sleep
        self.attempts = 0

    def call(self, method, params):
        if method not in METHODS:
            raise RpcError("RPC method is not in the transaction-context allowlist")
        request_id = self.attempts + 1
        body = canonical_json({
            "jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
        for attempt in range(self.retries + 1):
            if self.attempts:
                self.sleep(self.delay)
            self.attempts += 1
            retryable = False
            try:
                request = Request(self.endpoint, data=body, headers={
                    "Content-Type": "application/json", "Accept": "application/json",
                    "User-Agent": "M3M3-Trencher/1.0",
                }, method="POST")
                with self.opener(request, timeout=self.timeout) as response:
                    raw = response.read(MAX_RESPONSE_BYTES + 1)
                if len(raw) > MAX_RESPONSE_BYTES:
                    raise RpcError("RPC response exceeds size limit")
                payload = decode_json(raw)
                if (not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0"
                        or payload.get("id") != request_id or "result" not in payload):
                    raise RpcError("invalid JSON-RPC response envelope")
                if "error" in payload:
                    raise RpcError("JSON-RPC error (provider message omitted)")
                return payload["result"]
            except RpcError:
                raise
            except HTTPError as exc:
                retryable = exc.code == 429 or 500 <= exc.code <= 599
                reason = "RPC HTTP failure"
            except (URLError, TimeoutError, OSError):
                retryable, reason = True, "RPC transport failure"
            except (ValueError, UnicodeError):
                reason = "RPC invalid response or provider error"
            if not retryable or attempt == self.retries:
                raise RpcError(reason) from None
            self.sleep(min(30.0, self.delay * 2 ** (attempt + 1)))
        raise RpcError("RPC retry budget exhausted")


def _sanitize_transaction(tx, *, block_number, block_hash):
    if not isinstance(tx, dict):
        raise ValueError("full transaction object required")
    clean = {
        "hash": _hex_data(tx.get("hash"), 32, "transaction hash"),
        "blockHash": _hex_data(tx.get("blockHash"), 32, "transaction block hash"),
        "blockNumber": hex(_quantity(tx.get("blockNumber"), "transaction block")),
        "transactionIndex": hex(_quantity(tx.get("transactionIndex"), "transaction index")),
        "from": _hex_data(tx.get("from"), 20, "transaction from"),
        "to": None if tx.get("to") is None else _hex_data(tx.get("to"), 20, "transaction to"),
        "value": hex(_quantity(tx.get("value"), "transaction value")),
    }
    input_data = tx.get("input")
    if (not isinstance(input_data, str) or not input_data.startswith(("0x", "0X"))
            or len(input_data) % 2):
        raise ValueError("transaction input must be even-length hex")
    clean["input"] = _hex_data(input_data, (len(input_data) - 2) // 2, "transaction input")
    if "type" in tx:
        clean["type"] = hex(_quantity(tx["type"], "transaction type"))
    if clean["blockNumber"] != hex(block_number) or clean["blockHash"] != block_hash:
        raise ValueError("transaction/block placement mismatch")
    return clean


def acquire(rpc, *, expected_chain_id, blocks, target_tx_hashes):
    if type(expected_chain_id) is not int or expected_chain_id <= 0:
        raise ValueError("positive expected chain ID required")
    if (not isinstance(blocks, (list, tuple)) or not 1 <= len(blocks) <= MAX_BLOCKS
            or any(type(number) is not int or number < 0 for number in blocks)):
        raise ValueError("1..16 explicit nonnegative blocks required")
    blocks = sorted(set(blocks))
    if not target_tx_hashes:
        raise ValueError("at least one target transaction is required")
    targets = sorted({_hex_data(item, 32, "target tx hash") for item in target_tx_hashes})
    chain_id = _quantity(rpc.call("eth_chainId", []), "chain id")
    if chain_id != expected_chain_id:
        raise ValueError("RPC chain ID does not match expected chain")
    captured, found = [], set()
    for number in blocks:
        block = rpc.call("eth_getBlockByNumber", [hex(number), True])
        if (not isinstance(block, dict) or _quantity(block.get("number"), "block number") != number
                or not isinstance(block.get("transactions"), list)):
            raise ValueError("full block response required")
        block_hash = _hex_data(block.get("hash"), 32, "block hash")
        selected = []
        for tx in block["transactions"]:
            tx_hash = _hex_data(tx.get("hash") if isinstance(tx, dict) else tx, 32, "transaction hash")
            if tx_hash in targets:
                selected.append(_sanitize_transaction(
                    tx, block_number=number, block_hash=block_hash))
                found.add(tx_hash)
        captured.append({
            "block_number": number, "block_hash": block_hash,
            "raw_block_response_hash": hashlib.sha256(canonical_json(block)).hexdigest(),
            "transactions": sorted(selected, key=lambda item: int(item["transactionIndex"], 16)),
        })
    if found != set(targets):
        raise ValueError("one or more target transactions were not found in explicit blocks")
    payload = {
        "schema_version": CAPTURE_SCHEMA, "chain_id": chain_id,
        "query": {"blocks": blocks, "target_tx_hashes": targets}, "blocks": captured,
    }
    return payload | {"payload_hash": hashlib.sha256(canonical_json(payload)).hexdigest()}


def _output_path(value):
    path = Path(value).resolve()
    if not path.is_relative_to(RESEARCH_ROOT.resolve()) or path.suffix.lower() != ".json":
        raise ValueError("output must be a JSON file under data/research/evm_recon")
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rpc-url-env", default="ROBINHOOD_RPC_URL")
    parser.add_argument("--chain-id", type=int, required=True)
    parser.add_argument("--block", action="append", type=int, required=True)
    parser.add_argument("--target-tx", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--request-delay", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--retries", type=int, default=2)
    args = parser.parse_args(argv)
    try:
        output = _output_path(args.output)
        if output.exists():
            raise ValueError("output already exists")
        endpoint = os.getenv(args.rpc_url_env, "").strip()
        if not endpoint:
            print(canonical_json({
                "status": "not_run", "reason": f"{args.rpc_url_env} is not configured",
                "rpc_requests": 0}).decode())
            return 2
        rpc = TransactionContextRpc(
            endpoint, delay=args.request_delay, timeout=args.timeout, retries=args.retries)
        capture = acquire(
            rpc, expected_chain_id=args.chain_id, blocks=args.block,
            target_tx_hashes=args.target_tx)
        encoded = canonical_json(capture)
        parse_transaction_context_capture(encoded)
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("xb") as file:
            file.write(encoded)
        print(canonical_json({
            "status": "complete", "contexts_captured": len(args.target_tx),
            "blocks_queried": len(set(args.block)), "rpc_requests": rpc.attempts,
            "output": str(output)}).decode())
        return 0
    except KeyboardInterrupt:
        print('{"status":"interrupted"}')
        return 130
    except (OSError, ValueError):
        print('{"status":"rejected","reason":"invalid configuration, RPC evidence, or output; sensitive details omitted"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
