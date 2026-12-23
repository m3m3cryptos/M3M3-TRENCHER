"""Bounded read-only EVM reconnaissance; descriptive evidence, never trades."""
from __future__ import annotations

import argparse
from collections import Counter
import json
import math
from pathlib import Path
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from urllib.parse import urlsplit
import uuid

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from m3m3.ingestion.evm.wallet_v1 import (
    TRANSFER_TOPIC, _hex_data, _quantity, _topic_address, canonical_json, decode_json,
)
from m3m3.events.evm_swap_v1 import V3_SWAP_TOPIC, V4_SWAP_TOPIC

METHODS = frozenset({"eth_chainId", "eth_blockNumber", "eth_getBlockByNumber", "eth_getTransactionReceipt"})
V2_SWAP_TOPIC = "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822"
APPROVAL_TOPIC = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"
KNOWN_SWAP_TOPICS = frozenset({V2_SWAP_TOPIC, V3_SWAP_TOPIC, V4_SWAP_TOPIC})
SIGNATURES = {
    TRANSFER_TOPIC: "Transfer(address,address,uint256)",
    V2_SWAP_TOPIC: "Swap(address,uint256,uint256,uint256,uint256,address)",
    APPROVAL_TOPIC: "Approval(address,address,uint256)",
    V3_SWAP_TOPIC: "Swap(address,address,int256,int256,uint160,uint128,int24)",
    V4_SWAP_TOPIC: "Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)",
}
SIGNATURE_SOURCES = {
    TRANSFER_TOPIC: "https://eips.ethereum.org/EIPS/eip-20",
    V2_SWAP_TOPIC: "https://github.com/Uniswap/v2-core/blob/master/contracts/interfaces/IUniswapV2Pair.sol",
    APPROVAL_TOPIC: "https://eips.ethereum.org/EIPS/eip-20",
    V3_SWAP_TOPIC: "https://github.com/Uniswap/v3-core/blob/main/contracts/interfaces/pool/IUniswapV3PoolEvents.sol",
    V4_SWAP_TOPIC: "https://github.com/Uniswap/v4-core/blob/main/src/interfaces/IPoolManager.sol",
}
RESEARCH_ROOT = Path(__file__).resolve().parents[2] / "data/research/evm_recon"
MAX_RESPONSE_BYTES = 16 * 1024 * 1024


class RpcError(ValueError):
    """Errors deliberately never include endpoint, headers or provider messages."""


class ReadOnlyRpc:
    def __init__(self, endpoint, *, delay=1.0, timeout=15.0, retries=2, opener=urlopen, sleep=time.sleep):
        parsed = urlsplit(endpoint)
        if parsed.scheme not in {"https", "http"} or not parsed.hostname:
            raise ValueError("RPC endpoint must be HTTP(S)")
        if not all(math.isfinite(x) and x > 0 for x in (delay, timeout)) or delay > 60 or timeout > 60:
            raise ValueError("delay and timeout must be finite, positive and <=60 seconds")
        if type(retries) is not int or not 0 <= retries <= 3:
            raise ValueError("retries must be 0..3")
        self.endpoint, self.delay, self.timeout, self.retries = endpoint, delay, timeout, retries
        self.opener, self.sleep = opener, sleep
        self.attempts = 0

    def call(self, method, params):
        if method not in METHODS:
            raise RpcError("RPC method is not in the read-only allowlist")
        request_id = self.attempts + 1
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


def _transfer(log):
    topics = log["topics"]
    if topics[0] != TRANSFER_TOPIC or len(topics) != 3:
        return False
    try:
        _topic_address(topics[1])
        _topic_address(topics[2])
        _hex_data(log["data"], 32, "amount")
        return True
    except ValueError:
        return False


def _sanitize_receipt(receipt, tx_hash, block):
    """Allowlisted, validated chain fields only; never save provider extras."""
    if not isinstance(receipt, dict):
        raise ValueError("missing receipt")
    result = {"transactionHash": _hex_data(receipt.get("transactionHash"), 32, "tx"),
              "blockHash": _hex_data(receipt.get("blockHash"), 32, "block"),
              "blockNumber": hex(_quantity(receipt.get("blockNumber"), "number")),
              "status": hex(_quantity(receipt.get("status"), "status"))}
    if (result["transactionHash"] != tx_hash or result["blockHash"] != block["hash"]
            or result["blockNumber"] != block["number"] or result["status"] not in {"0x0", "0x1"}
            or not isinstance(receipt.get("logs"), list)):
        raise ValueError("inconsistent receipt")
    if result["status"] == "0x0" and receipt["logs"]:
        raise ValueError("failed receipt contains logs")
    logs, malformed, indexes = [], 0, set()
    # Reject all duplicate indexes rather than choosing conflicting observations.
    counts = Counter(str(log.get("logIndex")).lower() for log in receipt["logs"] if isinstance(log, dict))
    for log in receipt["logs"]:
        try:
            if not isinstance(log, dict) or not isinstance(log.get("topics"), list) or len(log["topics"]) > 4:
                raise ValueError("invalid log")
            clean = {"address": _hex_data(log.get("address"), 20, "emitter"),
                     "topics": [_hex_data(t, 32, "topic") for t in log["topics"]],
                     "logIndex": hex(_quantity(log.get("logIndex"), "index")),
                     "transactionHash": _hex_data(log.get("transactionHash"), 32, "tx"),
                     "blockHash": _hex_data(log.get("blockHash"), 32, "block"),
                     "blockNumber": hex(_quantity(log.get("blockNumber"), "number")), "removed": False}
            data = log.get("data")
            if not isinstance(data, str) or not data.startswith(("0x", "0X")) or len(data) % 2:
                raise ValueError("invalid data")
            clean["data"] = _hex_data(data, (len(data) - 2) // 2, "data")
            if (log.get("removed", False) is not False or clean["transactionHash"] != tx_hash
                    or clean["blockHash"] != block["hash"] or clean["blockNumber"] != block["number"]
                    or counts[str(log["logIndex"]).lower()] > 1 or clean["logIndex"] in indexes):
                raise ValueError("inconsistent log")
            indexes.add(clean["logIndex"])
            logs.append(clean)
        except (ValueError, TypeError):
            malformed += 1
    result["logs"] = logs
    return result, malformed


def _report_topics(topics):
    return [{"topic0": topic, "signature": SIGNATURES.get(topic, "UNKNOWN"),
             "signature_source": SIGNATURE_SOURCES.get(topic),
             "count": item["count"], "unique_emitters": len(item["emitters"]),
             "sample_tx_hashes": sorted(item["txs"])[:5],
             "sample_contract_addresses": sorted(item["emitters"])[:5],
             "protocol": "UNKNOWN"}
            for topic, item in sorted(topics.items(), key=lambda pair: (-pair[1]["count"], pair[0]))]


def recon(rpc, *, blocks=3, start_block=None, max_transactions=25, capture=None):
    """One finite ascending block traversal. capture receives sanitized bundles."""
    if type(blocks) is not int or not 1 <= blocks <= 10:
        raise ValueError("blocks must be 1..10")
    if type(max_transactions) is not int or not 1 <= max_transactions <= 100:
        raise ValueError("max_transactions must be 1..100")
    if start_block is not None and (type(start_block) is not int or start_block < 0):
        raise ValueError("start_block must be nonnegative")
    report = {"schema_version": "evm-recon/v1", "status": "complete", "chain_id": None,
              "latest_block": None, "blocks_inspected": [], "transactions": [],
              "receipts_valid": 0, "receipts_failed": 0, "receipts_unavailable_or_invalid": 0,
              "malformed_logs": 0, "errors": [], "captures": [],
              "limits": {"blocks": blocks, "max_transactions": max_transactions},
              "limitations": ["signature matches do not identify protocols or trades",
                              "native value is top-level only; internal flows UNKNOWN",
                              "network identity beyond reported chainId is unverified",
                              "latest blocks may reorganize; incomplete samples prove no absence"]}
    topics, emitters, patterns = {}, Counter(), Counter({key: 0 for key in "ABCDE"})
    seen = set()
    try:
        report["chain_id"] = _quantity(rpc.call("eth_chainId", []), "chain id")
        latest = _quantity(rpc.call("eth_blockNumber", []), "latest block")
        report["latest_block"] = latest
        first = max(0, latest - blocks + 1) if start_block is None else start_block
        if first > latest:
            raise ValueError("start block beyond latest")
        report["requested_window"] = {"first": first, "last": min(latest, first + blocks - 1)}
        for number in range(first, min(latest + 1, first + blocks)):
            if len(report["transactions"]) >= max_transactions:
                break
            try:
                block = rpc.call("eth_getBlockByNumber", [hex(number), True])
                if not isinstance(block, dict) or _quantity(block.get("number"), "number") != number or not isinstance(block.get("transactions"), list):
                    raise ValueError("invalid block")
                clean_block = {"number": hex(number), "hash": _hex_data(block.get("hash"), 32, "block hash"),
                               "timestamp": hex(_quantity(block.get("timestamp"), "timestamp"))}
            except ValueError:
                report["errors"].append({"block": number, "reason": "block unavailable or invalid"})
                continue
            report["blocks_inspected"].append(number)
            for tx in block["transactions"]:
                if len(report["transactions"]) >= max_transactions:
                    break
                item = {"block_number": number, "tx_hash": None, "input_selector": None,
                        "native_value_wei": None, "native_value_observed_successfully": None,
                        "receipt_status": "unavailable", "logs_count": None, "distinct_emitters": None,
                        "transfer_logs": None, "transfer_tokens": [], "patterns": []}
                report["transactions"].append(item)
                try:
                    tx_hash = _hex_data(tx.get("hash") if isinstance(tx, dict) else tx, 32, "tx hash")
                    if tx_hash in seen:
                        raise ValueError("duplicate tx")
                    seen.add(tx_hash)
                    item["tx_hash"] = tx_hash
                    if isinstance(tx, dict):
                        try:
                            item["native_value_wei"] = str(_quantity(tx.get("value"), "value"))
                        except ValueError:
                            pass
                        data = tx.get("input")
                        if isinstance(data, str) and len(data) >= 10 and len(data) % 2 == 0:
                            try:
                                item["input_selector"] = _hex_data(data, (len(data) - 2) // 2, "input")[:10]
                            except ValueError:
                                pass
                    receipt, bad = _sanitize_receipt(rpc.call("eth_getTransactionReceipt", [tx_hash]), tx_hash, clean_block)
                except ValueError:
                    report["receipts_unavailable_or_invalid"] += 1
                    continue
                success = receipt["status"] == "0x1"
                report["receipts_valid"] += 1
                report["receipts_failed"] += int(not success)
                report["malformed_logs"] += bad
                item["receipt_status"] = "success" if success else "failed"
                item["native_value_observed_successfully"] = (success and int(item["native_value_wei"]) > 0) if item["native_value_wei"] is not None else None
                logs = receipt["logs"]
                transfers = [log for log in logs if log["topics"] and _transfer(log)]
                tokens = sorted({log["address"] for log in transfers})
                observed_topics = {log["topics"][0] for log in logs if log["topics"]}
                flags = {"A": len(transfers) == 1, "B": len(transfers) >= 2, "C": len(tokens) >= 2,
                         "D": bool(transfers) and bool(KNOWN_SWAP_TOPICS & observed_topics),
                         "E": bool(transfers) and bool(observed_topics - SIGNATURES.keys())}
                item.update(logs_count=len(logs) + bad, valid_logs_count=len(logs),
                            distinct_emitters=len({log["address"] for log in logs}), transfer_logs=len(transfers),
                            transfer_tokens=tokens, patterns=[key for key, yes in flags.items() if yes])
                patterns.update(item["patterns"])
                for log in logs:
                    emitters[log["address"]] += 1
                    if log["topics"]:
                        entry = topics.setdefault(log["topics"][0], {"count": 0, "emitters": set(), "txs": set()})
                        entry["count"] += 1
                        entry["emitters"].add(log["address"])
                        entry["txs"].add(tx_hash)
                if capture:
                    path = capture({"chain_id": report["chain_id"], "sanitized": True, "malformed_logs_omitted": bad,
                                    "rpc": {"receipt": {"jsonrpc": "2.0", "id": 1, "result": receipt},
                                            "block": {"jsonrpc": "2.0", "id": 2, "result": clean_block}}})
                    if path:
                        report["captures"].append(str(path))
    except KeyboardInterrupt:
        report["status"] = "interrupted"
    except (ValueError, OSError):
        report["status"] = "incomplete"
        report["errors"].append({"reason": "RPC, input or capture failure; sensitive details omitted"})
    report.update(transactions_inspected=len(report["transactions"]), topic0_distribution=_report_topics(topics),
                  emitters=[{"address": address, "log_count": count, "protocol": "UNKNOWN"}
                            for address, count in sorted(emitters.items(), key=lambda pair: (-pair[1], pair[0]))],
                  patterns=dict(patterns), transfer_logs=sum(item["transfer_logs"] or 0 for item in report["transactions"]))
    report["transaction_cap_reached"] = len(report["transactions"]) >= max_transactions
    report["native_value_transactions_successful"] = sum(item["native_value_observed_successfully"] is True for item in report["transactions"])
    if report["status"] == "complete" and (report["errors"] or report["receipts_unavailable_or_invalid"] or report["malformed_logs"]):
        report["status"] = "partial"
    return report


def _output_path(path):
    resolved = Path(path).resolve()
    if not resolved.is_relative_to(RESEARCH_ROOT.resolve()) or resolved.suffix.lower() != ".json":
        raise ValueError("output must be a JSON file inside data/research/evm_recon")
    return resolved


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blocks", type=int, default=3)
    parser.add_argument("--start-block", type=int)
    parser.add_argument("--request-delay", type=float, default=1.0)
    parser.add_argument("--max-transactions", type=int, default=25)
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument("--output-json", type=Path)
    parser.add_argument("--capture", action="store_true")
    parser.add_argument("--capture-limit", type=int, default=5)
    args = parser.parse_args(argv)
    try:
        if not 0 <= args.capture_limit <= 10:
            raise ValueError("capture-limit must be 0..10")
        output = _output_path(args.output_json) if args.output_json else None
        if output and output.exists():
            raise ValueError("output already exists")
        from m3m3.core.config import ROBINHOOD_RPC_URL
        if not ROBINHOOD_RPC_URL.strip():
            print(canonical_json({"status": "not_run", "reason": "ROBINHOOD_RPC_URL is not configured", "rpc_requests": 0}).decode())
            return 2
        rpc = ReadOnlyRpc(ROBINHOOD_RPC_URL, delay=args.request_delay, timeout=args.timeout, retries=args.retries)
        directory = RESEARCH_ROOT / ("capture-" + uuid.uuid4().hex)
        saved = []

        def capture(bundle):
            if len(saved) >= args.capture_limit:
                return None
            directory.mkdir(parents=True, exist_ok=True)
            path = directory / f"receipt-{len(saved):03d}.json"
            with path.open("xb") as file:
                file.write(canonical_json(bundle))
            saved.append(path)
            return path

        report = recon(rpc, blocks=args.blocks, start_block=args.start_block,
                       max_transactions=args.max_transactions, capture=capture if args.capture else None)
        report["rpc_requests"] = rpc.attempts
        report["output_json"] = str(output) if output else None
        if output:
            output.parent.mkdir(parents=True, exist_ok=True)
            with output.open("xb") as file:
                file.write(canonical_json(report))
        print(canonical_json(report).decode())
        return 130 if report["status"] == "interrupted" else 0 if report["status"] == "complete" else 2
    except KeyboardInterrupt:
        print('{"status":"interrupted"}')
        return 130
    except (ValueError, OSError):
        print('{"status":"rejected","reason":"invalid configuration or output; sensitive details omitted"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
