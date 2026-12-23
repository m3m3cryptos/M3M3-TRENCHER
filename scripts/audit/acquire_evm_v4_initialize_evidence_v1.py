"""Bounded read-only acquisition of V4-style Initialize event evidence."""
from __future__ import annotations

import argparse
import math
import os
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.events.wallet_v1 import evidence_hash
from m3m3.ingestion.evm import abi
from m3m3.ingestion.evm.pool_currency_v1 import (
    INITIALIZE_TOPIC, MAX_V4_INITIALIZE_LOGS_PER_QUERY, MAX_V4_POOL_IDS,
    V4_INITIALIZE_CAPTURE_SCHEMA, parse_v4_initialize_capture,
)
from m3m3.ingestion.evm.wallet_v1 import _hex_data, _quantity, canonical_json, decode_json

METHODS = frozenset({"eth_chainId", "eth_getLogs"})
RESEARCH_ROOT = Path(__file__).resolve().parents[2] / "data/research/evm_recon"
MAX_RESPONSE_BYTES = 16 * 1024 * 1024


class RpcError(ValueError):
    """Deliberately excludes endpoint, provider body and headers."""


class ReadOnlyInitializeRpc:
    def __init__(self, endpoint, *, max_calls, delay=1.0, timeout=30.0, retries=1,
                 opener=urlopen, sleep=time.sleep):
        parsed = urlsplit(endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("RPC endpoint must be HTTP(S)")
        if type(max_calls) is not int or not 2 <= max_calls <= MAX_V4_POOL_IDS + 1:
            raise ValueError("max_calls must be 2..33")
        if not all(math.isfinite(value) and 0 < value <= 60 for value in (delay, timeout)):
            raise ValueError("delay and timeout must be finite, positive and <=60")
        if type(retries) is not int or not 0 <= retries <= 2:
            raise ValueError("retries must be 0..2")
        self.endpoint, self.max_calls = endpoint, max_calls
        self.delay, self.timeout, self.retries = delay, timeout, retries
        self.opener, self.sleep = opener, sleep
        self.calls = self.attempts = 0

    def call(self, method, params):
        if method not in METHODS:
            raise RpcError("RPC method is not in the read-only allowlist")
        if self.calls >= self.max_calls:
            raise RpcError("RPC call budget exhausted")
        self.calls += 1
        request_id = self.calls
        body = canonical_json({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
        for attempt in range(self.retries + 1):
            if self.attempts:
                self.sleep(self.delay)
            self.attempts += 1
            retryable = False
            try:
                request = Request(self.endpoint, data=body, headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "User-Agent": "M3M3-Trencher/1.0",
                }, method="POST")
                with self.opener(request, timeout=self.timeout) as response:
                    raw = response.read(MAX_RESPONSE_BYTES + 1)
                if len(raw) > MAX_RESPONSE_BYTES:
                    raise RpcError("RPC response exceeds size limit")
                payload = decode_json(raw)
                if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0" or payload.get("id") != request_id:
                    raise RpcError("invalid JSON-RPC response envelope")
                if "error" in payload:
                    error = payload["error"]
                    retryable = isinstance(error, dict) and error.get("code") in {-32005, -32016, -32603}
                    raise RpcError("JSON-RPC error (provider message omitted)")
                if "result" not in payload:
                    raise RpcError("JSON-RPC result missing")
                return payload["result"]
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


def _bounded_pairs(pool_ids, to_blocks):
    if not isinstance(pool_ids, list) or not isinstance(to_blocks, list) or len(pool_ids) != len(to_blocks):
        raise ValueError("each PoolId requires one to-block")
    if not 1 <= len(pool_ids) <= MAX_V4_POOL_IDS:
        raise ValueError("one to 32 PoolIds required")
    bounds = {}
    for pool_id, to_block in zip(pool_ids, to_blocks):
        pool_id = abi.bytes32(pool_id)
        if type(to_block) is not int or to_block < 0:
            raise ValueError("to-block must be a nonnegative integer")
        bounds[pool_id] = min(to_block, bounds.get(pool_id, to_block))
    return tuple(sorted(bounds.items()))


def _sanitize_log(log, *, manager, pool_id, to_block):
    if not isinstance(log, dict) or log.get("removed", False) is not False:
        raise ValueError("invalid or removed Initialize log")
    result = {
        "address": _hex_data(log.get("address"), 20, "pool manager"),
        "transactionHash": _hex_data(log.get("transactionHash"), 32, "transaction hash"),
        "blockHash": _hex_data(log.get("blockHash"), 32, "block hash"),
        "blockNumber": hex(_quantity(log.get("blockNumber"), "block number")),
        "logIndex": hex(_quantity(log.get("logIndex"), "log index")),
        "removed": False,
        "topics": log.get("topics"),
        "data": log.get("data"),
    }
    if result["address"] != manager or _quantity(result["blockNumber"], "block number") > to_block:
        raise ValueError("Initialize log outside exact manager/block filter")
    if not isinstance(result["topics"], list) or len(result["topics"]) != 4:
        raise ValueError("Initialize log requires exactly four topics")
    result["topics"] = [abi.bytes32(topic) for topic in result["topics"]]
    if result["topics"][:2] != [INITIALIZE_TOPIC, pool_id]:
        raise ValueError("Initialize log outside exact topic filter")
    result["data"] = _hex_data(result["data"], 160, "Initialize data")
    return result


def acquire(rpc, *, chain_id, pool_manager, pool_ids, to_blocks):
    if type(chain_id) is not int or chain_id <= 0:
        raise ValueError("positive chain id required")
    manager = _hex_data(pool_manager, 20, "pool manager")
    if manager == "0x" + "0" * 40:
        raise ValueError("nonzero pool manager required")
    pairs = _bounded_pairs(pool_ids, to_blocks)
    observed_chain = rpc.call("eth_chainId", [])
    if _quantity(observed_chain, "chain id") != chain_id:
        raise ValueError("RPC chain id mismatch")
    queries, responses = [], []
    for position, (pool_id, to_block) in enumerate(pairs):
        log_filter = {"address": manager, "fromBlock": "0x0", "toBlock": hex(to_block),
                      "topics": [INITIALIZE_TOPIC, pool_id]}
        logs = rpc.call("eth_getLogs", [log_filter])
        if not isinstance(logs, list) or len(logs) > MAX_V4_INITIALIZE_LOGS_PER_QUERY:
            raise ValueError("logs result missing or exceeds per-pool result limit")
        sanitized = [_sanitize_log(log, manager=manager, pool_id=pool_id, to_block=to_block) for log in logs]
        queries.append({"pool_id": pool_id, "to_block": to_block,
                        "method": "eth_getLogs", "params": [log_filter]})
        responses.append({"jsonrpc": "2.0", "id": position + 2, "result": sanitized})
    capture = {
        "schema_version": V4_INITIALIZE_CAPTURE_SCHEMA,
        "chain_id": chain_id,
        "pool_manager_address": manager,
        "queries": queries,
        "rpc": {"chain_id": {"jsonrpc": "2.0", "id": 1, "result": hex(chain_id)}, "logs": responses},
    }
    capture["payload_hash"] = evidence_hash(canonical_json(capture))
    parse_v4_initialize_capture(canonical_json(capture))
    return capture


def _output_path(path):
    resolved = Path(path).resolve()
    if not resolved.is_relative_to(RESEARCH_ROOT.resolve()) or resolved.suffix.lower() != ".json":
        raise ValueError("output must be a JSON file inside data/research/evm_recon")
    return resolved


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rpc-url-env", default="ROBINHOOD_RPC_URL")
    parser.add_argument("--chain-id", type=int, required=True)
    parser.add_argument("--pool-manager", required=True)
    parser.add_argument("--pool-id", action="append", required=True)
    parser.add_argument("--to-block", action="append", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--request-delay", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--retries", type=int, default=1)
    args = parser.parse_args(argv)
    try:
        if not re.fullmatch(r"[A-Z_][A-Z0-9_]*", args.rpc_url_env):
            raise ValueError("invalid RPC environment variable name")
        pairs = _bounded_pairs(args.pool_id, args.to_block)
        output = _output_path(args.output)
        if output.exists():
            raise ValueError("output already exists")
        endpoint = os.getenv(args.rpc_url_env, "").strip()
        if not endpoint:
            print(canonical_json({"status": "not_run", "reason": "RPC URL environment variable is not configured",
                                  "rpc_requests": 0, "output": None}).decode())
            return 2
        rpc = ReadOnlyInitializeRpc(endpoint, max_calls=len(pairs) + 1, delay=args.request_delay,
                                    timeout=args.timeout, retries=args.retries)
        capture = acquire(rpc, chain_id=args.chain_id, pool_manager=args.pool_manager,
                          pool_ids=args.pool_id, to_blocks=args.to_block)
        encoded = canonical_json(capture)
        evidences = parse_v4_initialize_capture(encoded)
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("xb") as file:
            file.write(encoded)
        print(canonical_json({
            "status": "complete", "rpc_methods": ["eth_chainId", "eth_getLogs"],
            "rpc_calls": rpc.calls, "rpc_attempts": rpc.attempts,
            "pool_ids_queried": [pool_id for pool_id, _ in pairs],
            "initialize_logs_captured": len(evidences),
            "evidences": [item.to_dict() for item in evidences], "output": str(output),
        }).decode())
        return 0
    except KeyboardInterrupt:
        print('{"status":"interrupted"}')
        return 130
    except (OSError, ValueError):
        print(canonical_json({"status": "rejected", "reason": "invalid configuration, RPC response, or output; sensitive details omitted"}).decode())
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
