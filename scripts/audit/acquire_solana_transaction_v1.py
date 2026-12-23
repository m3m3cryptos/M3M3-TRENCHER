"""Acquire bounded standard Solana getTransaction evidence."""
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

from m3m3.events.solana_transaction_v1 import solana_signature
from m3m3.ingestion.evm.wallet_v1 import canonical_json, decode_json
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response

CAPTURE_SCHEMA = "solana-transaction-capture/v1"
DEFAULT_PUBLIC_RPC = "https://api.mainnet-beta.solana.com"
METHODS = frozenset({"getTransaction", "getVersion"})
MAX_SIGNATURES = 16
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
RESEARCH_ROOT = Path(__file__).resolve().parents[2] / "data/research"
GET_TRANSACTION_CONFIG = {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}


class RpcError(ValueError):
    """Sanitized RPC failure without endpoint or provider text."""


class SolanaReadOnlyRpc:
    def __init__(self, endpoint, *, timeout=30.0, retries=1, delay=0.5,
                 opener=urlopen, sleep=time.sleep):
        parsed = urlsplit(endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("RPC endpoint must be HTTP(S)")
        if not math.isfinite(timeout) or not 0 < timeout <= 60:
            raise ValueError("timeout must be finite, positive and <=60 seconds")
        if not math.isfinite(delay) or not 0 <= delay <= 60:
            raise ValueError("delay must be finite and between 0 and 60 seconds")
        if type(retries) is not int or not 0 <= retries <= 2:
            raise ValueError("retries must be 0..2")
        self.endpoint, self.timeout, self.retries, self.delay = endpoint, timeout, retries, delay
        self.opener, self.sleep, self.attempts = opener, sleep, 0

    def call(self, method, params):
        if method not in METHODS:
            raise RpcError("RPC method is not in the Solana read-only allowlist")
        request_id = self.attempts + 1
        body = canonical_json({
            "jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
        for attempt in range(self.retries + 1):
            if self.attempts and self.delay:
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
                        or payload.get("id") != request_id):
                    raise RpcError("invalid JSON-RPC response envelope")
                if "error" in payload:
                    raise RpcError("JSON-RPC error (provider message omitted)")
                if "result" not in payload:
                    raise RpcError("JSON-RPC result missing")
                return payload, hashlib.sha256(raw).hexdigest()
            except RpcError:
                raise
            except HTTPError as exc:
                retryable = exc.code == 429 or 500 <= exc.code <= 599
                reason = "RPC HTTP failure"
            except (URLError, TimeoutError, OSError):
                retryable, reason = True, "RPC transport failure"
            except (ValueError, UnicodeError):
                reason = "RPC invalid response"
            if not retryable or attempt == self.retries:
                raise RpcError(reason) from None
            self.sleep(min(5.0, self.delay * 2 ** (attempt + 1)))
        raise RpcError("RPC retry budget exhausted")


def acquire(rpc, signatures):
    if not isinstance(signatures, (list, tuple)) or not 1 <= len(signatures) <= MAX_SIGNATURES:
        raise ValueError("1..16 transaction signatures required")
    targets = sorted({solana_signature(item) for item in signatures})
    entries = []
    for signature in targets:
        response, response_hash = rpc.call(
            "getTransaction", [signature, GET_TRANSACTION_CONFIG])
        encoded = canonical_json(response)
        parse_get_transaction_response(
            encoded, source_identifier=f"solana-getTransaction:{response_hash}",
            expected_signature=signature)
        entries.append({
            "signature": signature, "response": response,
            "raw_response_hash": response_hash,
            "canonical_response_hash": hashlib.sha256(encoded).hexdigest()})
    payload = {
        "schema_version": CAPTURE_SCHEMA, "chain": "solana:mainnet",
        "query": {"signatures": targets, "config": GET_TRANSACTION_CONFIG},
        "entries": entries,
    }
    return payload | {"payload_hash": hashlib.sha256(canonical_json(payload)).hexdigest()}


def _output_path(value):
    path = Path(value).resolve()
    if not path.is_relative_to(RESEARCH_ROOT.resolve()) or path.suffix.lower() != ".json":
        raise ValueError("output must be JSON under data/research")
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
    parser.add_argument("--signature", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--retries", type=int, default=1)
    parser.add_argument("--request-delay", type=float, default=0.5)
    args = parser.parse_args(argv)
    try:
        output = _output_path(args.output)
        if output.exists():
            raise ValueError("output already exists")
        endpoint = os.getenv(args.rpc_url_env, "").strip() or DEFAULT_PUBLIC_RPC
        rpc = SolanaReadOnlyRpc(
            endpoint, timeout=args.timeout, retries=args.retries, delay=args.request_delay)
        capture = acquire(rpc, args.signature)
        encoded = canonical_json(capture)
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("xb") as file:
            file.write(encoded)
        print(canonical_json({
            "status": "complete", "signatures": len(capture["entries"]),
            "rpc_requests": rpc.attempts, "used_default_public_rpc": not bool(
                os.getenv(args.rpc_url_env, "").strip()), "output": str(output)}).decode())
        return 0
    except KeyboardInterrupt:
        print('{"status":"interrupted"}')
        return 130
    except (OSError, ValueError):
        print('{"status":"rejected","reason":"invalid configuration, RPC evidence, or output; sensitive details omitted"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
