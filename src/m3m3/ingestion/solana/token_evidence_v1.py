"""Bounded read-only Solana token evidence acquisition.

Only standard JSON-RPC methods needed for mint/security and bounded largest
token-account evidence are allowed.  No account-wide scan is performed.
"""
from __future__ import annotations

import base64
import binascii
from concurrent.futures import Future
from contextlib import closing, suppress
from dataclasses import dataclass, field
from datetime import datetime, timezone
import errno
from functools import partial
import hashlib
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import json
import math
import select
import socket
from threading import BoundedSemaphore, Event, Lock, Thread
import time
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.request import HTTPHandler, HTTPSHandler, Request, build_opener, urlopen
from uuid import uuid4

from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.solana.wallet_activity_v1 import DEFAULT_PUBLIC_RPC
from m3m3.providers import (
    CachePolicy, ProviderBadResponse, ProviderBudget, ProviderRateLimited,
    ProviderBudgetExceeded, ProviderCooldownActive, ProviderFetchResult,
    ProviderRuntime, ProviderTimeout, ProviderUnavailable, RetryPolicy,
    SemanticTTLCache,
)
from m3m3.providers.acquisition_limit import AcquisitionLimit, POLL_SECONDS


CAPABILITIES = frozenset({
    "mint_account", "metadata_account", "token_supply", "largest_token_accounts",
})
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
METADATA_PROGRAM = "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s"
PDA_MARKER = b"ProgramDerivedAddress"
TRANSPORT_CLEANUP_SECONDS = 0.1


@dataclass(frozen=True)
class _RpcObservation:
    payload: object
    observed_at_utc: str
    identity: str = field(default_factory=lambda: uuid4().hex)


@dataclass(frozen=True)
class SolanaRpcLeafV1:
    operation: str
    identity: str
    observed_at_utc: str
    slot: int | None
    commitment: str
    content: dict
    encoded: bytes
    deferred: bool


class SolanaRpcEvidenceV1(dict):
    def __init__(self, values: dict, *inputs: SolanaRpcLeafV1):
        super().__init__(values)
        self.inputs = inputs


def solana_rpc_leaf_values_v1(operation: str, excerpt: dict) -> dict:
    if operation == "mint_account":
        info = excerpt["info"]
        return {
            "chain": "solana", "token_program": str(excerpt["owner"]),
            "mint_authority_disabled": info.get("mintAuthority") is None,
            "freeze_authority_disabled": info.get("freezeAuthority") is None,
            "is_initialized": bool(info.get("isInitialized")), "decimals": int(info["decimals"]),
        }
    if operation == "metadata_account":
        creator = excerpt["verified_creator"]
        address = creator if creator is not None else excerpt["update_authority"]
        return {"chain": "solana", "address": address, "creator_identity": address,
                "creator_identity_type": "metadata_verified_creator" if creator is not None
                else "metadata_update_authority"}
    if operation == "token_supply":
        return {"amount": str(int(str(excerpt["amount"])))}
    if operation == "largest_token_accounts":
        return {"amounts": tuple(str(int(str(row["amount"]))) for row in excerpt["accounts"])}
    raise ValueError("unknown Solana RPC evidence operation")


def _leaf(result: ProviderFetchResult, excerpt: dict) -> SolanaRpcLeafV1:
    sample = result.value
    context = sample.payload.get("context")
    slot = context.get("slot") if isinstance(context, dict) else None
    slot = slot if type(slot) is int and slot >= 0 else None
    try:
        encoded = json.dumps(
            excerpt, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False,
        ).encode("ascii")
        content = solana_rpc_leaf_values_v1(result.operation, excerpt)
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ProviderBadResponse("malformed Solana evidence operands") from None
    return SolanaRpcLeafV1(result.operation, sample.identity, sample.observed_at_utc, slot, "confirmed",
                           content, encoded, deferred=result.freshness == "STALE")


def solana_rpc_metrics_v1(component: str, inputs: dict[str, dict]) -> dict:
    if component == "security" and inputs.keys() == {"mint_account"}:
        return dict(inputs["mint_account"])
    if component == "developer" and inputs.keys() == {"metadata_account"}:
        return {
            **inputs["metadata_account"], "token_count": 0, "labeled_count": 0,
            "rug_rate": None, "failure_rate": None, "success_rate": None,
            "outcomes": {}, "reputation_coverage": 0.0,
        }
    if component != "holder" or inputs.keys() != {"token_supply", "largest_token_accounts"}:
        raise ValueError("invalid Solana RPC reducer inputs")
    supply = int(inputs["token_supply"]["amount"])
    amounts = [int(amount) for amount in inputs["largest_token_accounts"]["amounts"]]
    return {
        "evidence_level": 2, "returned_holders": len(amounts),
        **{f"top{count}_concentration": round(sum(amounts[:count]) / supply * 100.0, 12) if supply else None
           for count in (5, 10, 20)},
    }


def _evidence_provenance(*results: ProviderFetchResult) -> dict:
    # Holder concentration depends on both reads. Carry the oldest time and
    # the provenance of the least fresh input, including any refresh failure.
    source = max(results, key=lambda result: (
        result.refresh_error is not None, result.freshness == "STALE",
        result.cache_age_seconds or 0.0, result.source != "LIVE",
    ))
    evidence = {
        "evidence_source": source.source,
        "evidence_freshness": source.freshness,
        "cache_age_seconds": source.cache_age_seconds,
        "observed_at_utc": min(result.value.observed_at_utc for result in results),
    }
    if source.refresh_error is not None:
        evidence["provider_reason_code"] = f"PROVIDER_{source.refresh_error.kind}"
    return evidence


def _base58_decode(value: str, *, size: int = 32) -> bytes:
    if not isinstance(value, str) or not value or any(char not in BASE58_ALPHABET for char in value):
        raise ValueError("invalid base58 value")
    number = 0
    for char in value:
        number = number * 58 + BASE58_ALPHABET.index(char)
    raw = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    raw = b"\0" * (len(value) - len(value.lstrip("1"))) + raw
    if len(raw) != size:
        raise ValueError(f"base58 value must decode to {size} bytes")
    return raw


def _base58_encode(value: bytes) -> str:
    number = int.from_bytes(value, "big")
    output = ""
    while number:
        number, remainder = divmod(number, 58)
        output = BASE58_ALPHABET[remainder] + output
    return "1" * (len(value) - len(value.lstrip(b"\0"))) + output


def _is_ed25519_point(value: bytes) -> bool:
    """Return whether bytes decode to a compressed Ed25519 point."""
    if len(value) != 32:
        return False
    prime = 2**255 - 19
    y = int.from_bytes(value, "little") & ((1 << 255) - 1)
    sign = value[31] >> 7
    if y >= prime:
        return False
    d = (-121665 * pow(121666, prime - 2, prime)) % prime
    y2 = y * y % prime
    denominator = (d * y2 + 1) % prime
    if denominator == 0:
        return False
    x2 = (y2 - 1) * pow(denominator, prime - 2, prime) % prime
    x = pow(x2, (prime + 3) // 8, prime)
    if x * x % prime != x2:
        x = x * pow(2, (prime - 1) // 4, prime) % prime
    if x * x % prime != x2 or (x == 0 and sign):
        return False
    return True


def _metadata_address(mint: str) -> str:
    program = _base58_decode(METADATA_PROGRAM)
    mint_bytes = _base58_decode(mint)
    seeds = (b"metadata", program, mint_bytes)
    for bump in range(255, -1, -1):
        candidate = hashlib.sha256(
            b"".join(seeds) + bytes((bump,)) + program + PDA_MARKER
        ).digest()
        if not _is_ed25519_point(candidate):
            return _base58_encode(candidate)
    raise ValueError("unable to derive metadata program address")


def _parse_metadata_identity(raw: bytes, mint: str) -> dict[str, object]:
    if len(raw) < 65 or raw[33:65] != _base58_decode(mint):
        raise ProviderBadResponse("malformed or mismatched Solana metadata account")
    update_authority = _base58_encode(raw[1:33])
    offset = 65

    def read_string() -> str:
        nonlocal offset
        if offset + 4 > len(raw):
            raise ProviderBadResponse("truncated Solana metadata string")
        size = int.from_bytes(raw[offset:offset + 4], "little")
        offset += 4
        if size > 1024 or offset + size > len(raw):
            raise ProviderBadResponse("invalid Solana metadata string")
        value = raw[offset:offset + size]
        offset += size
        return value.rstrip(b"\0").decode("utf-8", errors="replace")

    name, symbol, uri = read_string(), read_string(), read_string()
    if offset + 3 > len(raw):
        raise ProviderBadResponse("truncated Solana metadata payload")
    offset += 2  # seller fee basis points
    creators_option = raw[offset]
    offset += 1
    creators: list[dict[str, object]] = []
    if creators_option == 1:
        if offset + 4 > len(raw):
            raise ProviderBadResponse("truncated Solana metadata creators")
        count = int.from_bytes(raw[offset:offset + 4], "little")
        offset += 4
        if count > 64 or offset + count * 34 > len(raw):
            raise ProviderBadResponse("invalid Solana metadata creators")
        for _ in range(count):
            address = _base58_encode(raw[offset:offset + 32])
            verified = raw[offset + 32] == 1
            share = raw[offset + 33]
            offset += 34
            creators.append({"address": address, "verified": verified, "share": share})
    elif creators_option != 0:
        raise ProviderBadResponse("invalid Solana metadata creator option")
    verified = next((row for row in creators if row["verified"]), None)
    identity = str(verified["address"] if verified else update_authority)
    identity_type = "metadata_verified_creator" if verified else "metadata_update_authority"
    return {
        "chain": "solana", "address": identity,
        "creator_identity": identity, "creator_identity_type": identity_type,
        "metadata_update_authority": update_authority,
        "metadata_verified_creator_count": sum(bool(row["verified"]) for row in creators),
        "metadata_name": name, "metadata_symbol": symbol, "metadata_uri": uri,
    }


class _RpcTransport:
    """Allow the waiting caller to interrupt a blocking urllib exchange."""

    def __init__(self, limit: AcquisitionLimit, clock: Callable[[], float]) -> None:
        self._limit = limit
        self._clock = clock
        self._lock = Lock()
        self._closed = Event()
        self._interrupt_socket: socket.socket | None = None

    def _connect_remaining(self) -> float:
        if self._closed.is_set():
            raise TimeoutError
        try:
            return self._limit.remaining("solana_rpc", self._clock)
        except ProviderBudgetExceeded:
            raise TimeoutError from None

    def _dial(self, sock: socket.socket, address) -> None:
        sock.setblocking(False)
        # Serialize the nonblocking connect with close so abandonment cannot
        # be followed by another dial.
        with self._lock:
            self._connect_remaining()
            try:
                sock.connect(address)
                return
            except (BlockingIOError, InterruptedError):
                pass
        while True:
            wait = min(self._connect_remaining(), POLL_SECONDS)
            _, writable, failed = select.select([], [sock], [sock], wait)
            if writable or failed:
                error = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                if error in (errno.ETIMEDOUT, getattr(errno, "WSAETIMEDOUT", errno.ETIMEDOUT)):
                    raise TimeoutError
                if error:
                    raise OSError(error, "Solana RPC TCP connect failed")
                return

    def _connect(self, address, timeout, source_address) -> socket.socket:
        self._connect_remaining()
        host, port = address
        # DNS can block inside the OS resolver. Check the shared deadline
        # again after it returns, before opening or dialing the first socket.
        addresses = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
        last_error = None
        for family, kind, proto, _, destination in addresses:
            self._connect_remaining()
            try:
                sock = socket.socket(family, kind, proto)
                try:
                    if source_address:
                        sock.bind(source_address)
                    self._dial(sock, destination)
                    sock.settimeout(min(timeout, self._connect_remaining()))
                    with self._lock:
                        self._connect_remaining()
                        # Keep an independent handle across TLS wrapping and
                        # urllib handing the connection to the response reader.
                        interrupt_socket = sock.dup()
                        if self._interrupt_socket is not None:
                            self._interrupt_socket.close()
                        self._interrupt_socket = interrupt_socket
                    return sock
                except BaseException:
                    sock.close()
                    raise
            except OSError as exc:
                last_error = exc
        self._connect_remaining()
        if last_error is not None:
            raise last_error
        raise OSError("Solana RPC resolver returned no addresses")

    def open(self, request: Request, *, timeout: float):
        def connection(factory, *args, **kwargs):
            conn = factory(*args, **kwargs)
            conn._create_connection = self._connect
            return conn

        class Handler(HTTPHandler, HTTPSHandler):
            def http_open(self, req):
                return self.do_open(partial(connection, HTTPConnection), req)

            def https_open(self, req):
                return self.do_open(partial(connection, HTTPSConnection), req, context=self._context)

        return build_opener(Handler()).open(request, timeout=timeout)

    def close(self) -> None:
        with self._lock:
            self._closed.set()
            sock, self._interrupt_socket = self._interrupt_socket, None
        if sock is not None:
            # Closing a response from another thread can wait for its read
            # lock. Shut down TCP first so the worker can close the response.
            with suppress(OSError), sock:
                sock.shutdown(socket.SHUT_RDWR)


class SolanaTokenEvidenceClientV1:
    def __init__(
        self, endpoint: str = DEFAULT_PUBLIC_RPC, *, timeout_seconds: float = 12.0,
        max_requests_per_minute: int = 12, min_interval_seconds: float = 0.0,
        retry_policy: RetryPolicy | None = None,
        rate_limit_cooldown_base_seconds: float = 120.0,
        rate_limit_cooldown_max_seconds: float = 900.0,
        cache_max_entries: int = 512,
        opener=urlopen, sleep=time.sleep, monotonic_clock=time.monotonic,
        wall_clock=lambda: datetime.now(timezone.utc).isoformat(),
        mint_supply_observer=None,
    ) -> None:
        if not endpoint.startswith(("http://", "https://")):
            raise ValueError("Solana RPC endpoint must be HTTP(S)")
        if not math.isfinite(timeout_seconds) or not 0 < timeout_seconds <= 30:
            raise ValueError("RPC timeout must be finite, positive and <=30 seconds")
        self.endpoint = endpoint
        self.timeout_seconds = float(timeout_seconds)
        self.retry_policy = retry_policy or RetryPolicy(
            max_attempts=2, base_delay_seconds=0.25, max_delay_seconds=2.0,
        )
        self.opener = opener
        self.sleep = sleep
        self._clock = monotonic_clock
        self._wall_clock = wall_clock
        self._mint_supply_observer = mint_supply_observer
        if (not math.isfinite(rate_limit_cooldown_base_seconds)
                or not math.isfinite(rate_limit_cooldown_max_seconds)
                or rate_limit_cooldown_base_seconds < 0
                or rate_limit_cooldown_max_seconds < rate_limit_cooldown_base_seconds):
            raise ValueError("invalid rate-limit cooldown bounds")
        self.cooldown_base_seconds = float(rate_limit_cooldown_base_seconds)
        self.cooldown_max_seconds = float(rate_limit_cooldown_max_seconds)
        self._cooldown_until: dict[str, float] = {}
        self._rate_limit_streak: dict[str, int] = {}
        self._cooldown_lock = Lock()
        cache = SemanticTTLCache({
            "mint_account": CachePolicy(300, 1800),
            "metadata_account": CachePolicy(900, 3600),
            "token_supply": CachePolicy(60, 300),
            "largest_token_accounts": CachePolicy(300, 1800),
        }, max_entries=cache_max_entries, clock=monotonic_clock)
        self.runtime = ProviderRuntime(
            "solana_rpc", capabilities=CAPABILITIES,
            budget=ProviderBudget(
                min_interval_seconds=min_interval_seconds,
                max_requests_per_window=max_requests_per_minute,
                window_seconds=60,
                clock=monotonic_clock,
            ),
            cache=cache, monotonic_clock=monotonic_clock,
        )
        self._operation_budgets = {
            "mint_account": ProviderBudget(
                max_requests_per_window=max(1, max_requests_per_minute),
                window_seconds=60, clock=monotonic_clock,
            ),
            "metadata_account": ProviderBudget(
                max_requests_per_window=max(1, max_requests_per_minute // 2),
                window_seconds=60, clock=monotonic_clock,
            ),
            "token_supply": ProviderBudget(
                max_requests_per_window=max(1, max_requests_per_minute // 2),
                window_seconds=60, clock=monotonic_clock,
            ),
            "largest_token_accounts": ProviderBudget(
                min_interval_seconds=30,
                max_requests_per_window=max(1, min(2, max_requests_per_minute)),
                window_seconds=120, clock=monotonic_clock,
            ),
        }
        self._request_id = 0
        self._request_id_lock = Lock()
        self._transport_slots = BoundedSemaphore(8)

    def _rpc(
        self, method: str, params: list[object], limit: AcquisitionLimit | None = None,
        transport: _RpcTransport | None = None,
    ) -> object:
        with self._request_id_lock:
            self._request_id += 1
            request_id = self._request_id
        body = json.dumps({
            "jsonrpc": "2.0", "id": request_id, "method": method, "params": params,
        }, sort_keys=True, separators=(",", ":")).encode("utf-8")
        request = Request(self.endpoint, data=body, headers={
            "Accept": "application/json", "Content-Type": "application/json",
            "User-Agent": "M3M3-Trencher-Feature-Evidence/1.0",
        }, method="POST")
        timeout = self.timeout_seconds
        if limit is not None:
            timeout = min(timeout, limit.remaining("solana_rpc", self._clock))
        opener = self.opener if transport is None else transport.open
        try:
            try:
                with opener(request, timeout=timeout) as response:
                    response_length = getattr(response, "length", None)
                    raw = response.read(MAX_RESPONSE_BYTES + 1)
            except HTTPError as exc:
                with closing(exc):
                    if exc.code == 429:
                        retry_after = None
                        try:
                            retry_after = float(exc.headers.get("Retry-After"))
                        except (TypeError, ValueError):
                            pass
                        raise ProviderRateLimited(retry_after_seconds=retry_after) from None
                    if 500 <= exc.code <= 599:
                        raise ProviderUnavailable("Solana RPC server unavailable") from None
                    raise ProviderBadResponse("Solana RPC HTTP failure") from None
        except TimeoutError:
            raise ProviderTimeout("Solana RPC timeout") from None
        except URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                raise ProviderTimeout("Solana RPC timeout") from None
            raise ProviderUnavailable("Solana RPC transport unavailable") from None
        except (HTTPException, OSError):
            raise ProviderUnavailable("Solana RPC transport unavailable") from None
        if len(raw) > MAX_RESPONSE_BYTES:
            raise ProviderBadResponse("Solana RPC response exceeds size limit")
        # Bounded HTTPResponse.read can return short at a Content-Length EOF.
        if response_length is not None and len(raw) < response_length:
            raise ProviderUnavailable("Solana RPC response body incomplete")
        try:
            payload = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ProviderUnavailable("Solana RPC response body is not valid JSON") from None
        if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0":
            raise ProviderBadResponse("invalid Solana JSON-RPC envelope")
        if "error" in payload or "result" not in payload:
            raise ProviderBadResponse("Solana JSON-RPC result unavailable")
        return payload["result"]

    def _bounded_rpc(self, method: str, params: list[object], limit: AcquisitionLimit) -> object:
        started = self._clock()
        remaining = limit.remaining("solana_rpc", self._clock)
        duration = min(self.timeout_seconds, remaining)
        bounded_transport = self.opener is urlopen
        # Leave time for the worker to close the response and return its slot.
        cleanup = min(TRANSPORT_CLEANUP_SECONDS, duration / 2) if bounded_transport else 0.0
        deadline = started + duration
        io_deadline = deadline - cleanup
        io_limit = AcquisitionLimit(io_deadline, limit.cancelled) if bounded_transport else limit
        transport = _RpcTransport(io_limit, self._clock) if bounded_transport else None
        if not self._transport_slots.acquire(blocking=False):
            raise ProviderBudgetExceeded("solana_rpc", 0, "transport_concurrency")
        result: Future[object] = Future()
        done = Event()

        def run() -> None:
            try:
                value = self._rpc(method, params, io_limit, transport)
            except BaseException as exc:
                if result.set_running_or_notify_cancel():
                    result.set_exception(exc)
            else:
                if result.set_running_or_notify_cancel():
                    result.set_result(value)
            finally:
                try:
                    if transport is not None:
                        transport.close()
                finally:
                    self._transport_slots.release()
                    done.set()

        try:
            worker = Thread(target=run, name="solana-evidence-rpc", daemon=True)
            worker.start()
        except BaseException:
            self._transport_slots.release()
            raise
        try:
            if limit.wait(done, "solana_rpc", self._clock, io_deadline - self._clock()):
                return result.result()
            if remaining <= self.timeout_seconds:
                raise ProviderBudgetExceeded("solana_rpc", 0, "acquisition_deadline")
            raise ProviderTimeout("Solana RPC timeout")
        finally:
            if not done.is_set():
                result.cancel()
                if transport is not None:
                    transport.close()
                    worker.join(min(cleanup, max(0.0, deadline - self._clock())))
            if done.is_set():
                # Only the thread's exit remains after cleanup and release.
                worker.join()

    def _stale_or_suppressed(
        self, operation: str, mint: str, *, reason: str, wait_seconds: float,
    ) -> ProviderFetchResult:
        lookup = self.runtime.cache.lookup(operation, mint)
        self.runtime.health.record_suppressed(reason)
        if lookup.state == "STALE":
            self.runtime.health.record_stale_served()
            self.runtime.health.record_cache_hit("STALE")
            return ProviderFetchResult(
                provider="solana_rpc", operation=operation, value=lookup.value,
                source=f"CACHE_STALE_{reason}", freshness="STALE",
                cache_age_seconds=lookup.age_seconds,
            )
        if reason == "RATE_LIMIT_COOLDOWN":
            raise ProviderCooldownActive("solana_rpc", operation, wait_seconds)
        self.runtime.health.record_budget_rejected()
        raise ProviderBudgetExceeded("solana_rpc", wait_seconds, "operation_budget")

    def _enter_cooldown(self, operation: str, retry_after: float | None) -> None:
        with self._cooldown_lock:
            streak = self._rate_limit_streak.get(operation, 0) + 1
            self._rate_limit_streak[operation] = streak
            adaptive = min(
                self.cooldown_max_seconds,
                self.cooldown_base_seconds * (2 ** (streak - 1)),
            )
            wait = max(adaptive, max(0.0, float(retry_after or 0.0)))
            self._cooldown_until[operation] = max(
                self._cooldown_until.get(operation, 0.0), float(self._clock()) + wait,
            )

    @staticmethod
    def _deterministic_jitter(operation: str, mint: str, attempt: int) -> float:
        raw = hashlib.sha256(f"{operation}:{mint}:{attempt}".encode()).digest()
        return 0.9 + int.from_bytes(raw[:2], "big") / 65535.0 * 0.2

    def _fetch(
        self, operation: str, mint: str, method: str, params: list[object],
        limit: AcquisitionLimit | None = None, *, retry: bool = True,
    ):
        def check_limit() -> None:
            if limit is not None:
                limit.remaining("solana_rpc", self._clock)

        def load() -> _RpcObservation:
            value = self._rpc(method, params) if limit is None else self._bounded_rpc(method, params, limit)
            check_limit()
            return _RpcObservation(value, utc_timestamp(self._wall_clock()))

        check_limit()
        lookup = self.runtime.cache.lookup(operation, mint)
        if lookup.state == "FRESH":
            result = self.runtime.fetch(operation, mint, load, preflight=check_limit)
            check_limit()
            return result
        now = float(self._clock())
        with self._cooldown_lock:
            cooldown_wait = max(0.0, self._cooldown_until.get(operation, 0.0) - now)
        if cooldown_wait > 0:
            return self._stale_or_suppressed(
                operation, mint, reason="RATE_LIMIT_COOLDOWN",
                wait_seconds=cooldown_wait,
            )
        operation_budget = self._operation_budgets[operation].try_acquire()
        if not operation_budget.allowed:
            return self._stale_or_suppressed(
                operation, mint, reason="OPERATION_BUDGET",
                wait_seconds=operation_budget.wait_seconds,
            )
        for attempt in range(1, self.retry_policy.max_attempts + 1):
            try:
                result = self.runtime.fetch(
                    operation, mint, load, preflight=check_limit,
                    allow_stale_on_pressure=True, allow_stale_on_error=False,
                    wait_for_flight=(
                        Event.wait if limit is None else
                        lambda done: limit.wait(done, "solana_rpc", self._clock)
                    ),
                )
                check_limit()
                if result.source == "LIVE":
                    with self._cooldown_lock:
                        self._rate_limit_streak[operation] = 0
                        self._cooldown_until.pop(operation, None)
                return result
            except (ProviderRateLimited, ProviderTimeout, ProviderUnavailable) as exc:
                if isinstance(exc, ProviderRateLimited):
                    self._enter_cooldown(operation, exc.retry_after_seconds)
                    stale = self.runtime.cache.lookup(operation, mint)
                    if stale.state == "STALE":
                        self.runtime.health.record_suppressed("RATE_LIMIT_COOLDOWN")
                        self.runtime.health.record_stale_served()
                        self.runtime.health.record_cache_hit("STALE")
                        return ProviderFetchResult(
                            provider="solana_rpc", operation=operation,
                            value=stale.value, source="CACHE_STALE_RATE_LIMITED",
                            freshness="STALE", cache_age_seconds=stale.age_seconds,
                            refresh_error=exc,
                        )
                    raise
                check_limit()
                if not retry or not self.retry_policy.should_retry(exc.kind, attempt):
                    stale = self.runtime.cache.lookup(operation, mint)
                    if stale.state == "STALE":
                        self.runtime.health.record_stale_served()
                        self.runtime.health.record_cache_hit("STALE")
                        return ProviderFetchResult(
                            provider="solana_rpc", operation=operation,
                            value=stale.value, source="CACHE_STALE_PROVIDER_ERROR",
                            freshness="STALE", cache_age_seconds=stale.age_seconds,
                            refresh_error=exc,
                        )
                    raise
                delay = self.retry_policy.delay_seconds(
                    attempt, retry_after_seconds=exc.retry_after_seconds,
                ) * self._deterministic_jitter(operation, mint, attempt)
                if limit is None:
                    self.sleep(delay)
                else:
                    limit.sleep(delay, "solana_rpc", self._clock, self.sleep)
                    check_limit()
                self.runtime.health.record_retry()
        raise ProviderUnavailable("Solana RPC retry budget exhausted")

    @staticmethod
    def _validate_mint(mint: str) -> None:
        if not isinstance(mint, str) or not mint.strip():
            raise ValueError("mint address is required")

    def acquire_security(self, mint: str, *, limit: AcquisitionLimit | None = None) -> dict:
        self._validate_mint(mint)
        account = self._fetch(
            "mint_account", mint, "getAccountInfo",
            [mint, {"encoding": "jsonParsed", "commitment": "confirmed"}],
            limit,
        )
        payload = account.value.payload
        account_value = payload.get("value") if isinstance(payload, dict) else None
        try:
            owner = account_value["owner"]
            info = account_value["data"]["parsed"]["info"]
            if not isinstance(info, dict):
                raise TypeError
            decimals = int(info["decimals"])
            if decimals < 0:
                raise ValueError
        except (KeyError, TypeError, ValueError, OverflowError):
            raise ProviderBadResponse("malformed Solana mint account response") from None
        leaf = _leaf(account, {"owner": owner, "info": {
            field: info[field] for field in ("mintAuthority", "freezeAuthority", "isInitialized", "decimals")
            if field in info
        }})
        return SolanaRpcEvidenceV1({**leaf.content, **_evidence_provenance(account)}, leaf)

    def acquire_creator_identity(self, mint: str, *, limit: AcquisitionLimit | None = None) -> dict | None:
        self._validate_mint(mint)
        metadata_account = _metadata_address(mint)
        result = self._fetch(
            "metadata_account", mint, "getAccountInfo",
            [metadata_account, {"encoding": "base64", "commitment": "confirmed"}],
            limit,
        )
        payload = result.value.payload
        account_value = payload.get("value") if isinstance(payload, dict) else None
        if account_value is None:
            if result.refresh_error is not None:
                raise result.refresh_error
            return None
        try:
            data = account_value["data"]
            encoded = data[0] if isinstance(data, list) else data
            raw = base64.b64decode(encoded, validate=True)
        except (KeyError, TypeError, ValueError, binascii.Error):
            raise ProviderBadResponse("malformed Solana metadata account response") from None
        identity = _parse_metadata_identity(raw, mint)
        leaf = _leaf(result, {
            "metadata_account": metadata_account, "update_authority": identity["metadata_update_authority"],
            "verified_creator": (identity["address"] if identity["creator_identity_type"]
                                 == "metadata_verified_creator" else None),
        })
        identity.update({
            "metadata_account": metadata_account,
            **_evidence_provenance(result),
        })
        return SolanaRpcEvidenceV1(identity, leaf)

    def _fetch_mint_supply(self, mint, limit, *, retry=True):
        self._validate_mint(mint)
        supply = self._fetch(
            "token_supply", mint, "getTokenSupply", [mint, {"commitment": "confirmed"}], limit, retry=retry,
        )
        payload = supply.value.payload
        supply_value = payload.get("value") if isinstance(payload, dict) else None
        try:
            raw_supply = int(str(supply_value["amount"]))
            if raw_supply < 0:
                raise ValueError
        except (KeyError, TypeError, ValueError, OverflowError):
            raise ProviderBadResponse("malformed Solana token supply response") from None
        if self._mint_supply_observer is not None:
            decimals = supply_value.get("decimals")
            context = payload.get("context")
            slot = context.get("slot") if isinstance(context, dict) else None
            if type(decimals) is int and 0 <= decimals <= 255 and type(slot) is int and slot >= 0:
                self._mint_supply_observer(mint, supply.value, str(raw_supply), decimals, slot)
        return supply, supply_value, raw_supply

    def capture_mint_supply(self, mint: str, *, limit: AcquisitionLimit) -> None:
        """Publish through the existing observer using at most one HTTP attempt."""
        self._fetch_mint_supply(mint, limit, retry=False)

    def acquire_holder(self, mint: str, *, limit: AcquisitionLimit | None = None) -> dict:
        supply, supply_value, raw_supply = self._fetch_mint_supply(mint, limit)
        try:
            largest = self._fetch(
                "largest_token_accounts", mint, "getTokenLargestAccounts",
                [mint, {"commitment": "confirmed"}], limit,
            )
        except (ProviderRateLimited, ProviderCooldownActive, ProviderBudgetExceeded) as exc:
            return {
                "evidence_level": 0, "raw_supply": str(raw_supply),
                **_evidence_provenance(supply),
                "provider_reason_code": f"PROVIDER_{exc.kind}",
            }
        payload = largest.value.payload
        largest_value = payload.get("value") if isinstance(payload, dict) else None
        try:
            rows = list(largest_value)
            raw_amounts = [int(str(row["amount"])) for row in rows]
            if raw_supply < 0 or any(value < 0 for value in raw_amounts):
                raise ValueError
        except (KeyError, TypeError, ValueError, OverflowError):
            raise ProviderBadResponse("malformed Solana token evidence response") from None
        supply_leaf = _leaf(supply, {"amount": supply_value["amount"]})
        largest_leaf = _leaf(largest, {
            "accounts": [{key: row[key] for key in ("address", "amount") if key in row} for row in rows],
        })
        values = solana_rpc_metrics_v1("holder", {
            supply_leaf.operation: supply_leaf.content, largest_leaf.operation: largest_leaf.content,
        })
        return SolanaRpcEvidenceV1({**values, **_evidence_provenance(largest, supply)}, supply_leaf, largest_leaf)

    def acquire(self, mint: str) -> dict:
        security = self.acquire_security(mint)
        holder = self.acquire_holder(mint)
        return {
            "holder": holder, "security": security,
            "provenance": {
                "provider": "solana_rpc",
                "operations": ["getAccountInfo", "getTokenSupply", "getTokenLargestAccounts"],
            },
        }

    def status(self) -> dict:
        status = self.runtime.status()
        status["cache_hits"] = status["health"].get("cache_hits", 0)
        status["timeout_seconds"] = self.timeout_seconds
        status["retry_policy"] = {
            "max_attempts": self.retry_policy.max_attempts,
            "base_delay_seconds": self.retry_policy.base_delay_seconds,
            "max_delay_seconds": self.retry_policy.max_delay_seconds,
        }
        now = float(self._clock())
        with self._cooldown_lock:
            status["cooldowns"] = {
                operation: {
                    "active": until > now,
                    "seconds_remaining": max(0.0, until - now),
                    "rate_limit_streak": self._rate_limit_streak.get(operation, 0),
                }
                for operation, until in sorted(self._cooldown_until.items())
            }
        status["operation_budgets"] = {
            operation: budget.snapshot()
            for operation, budget in sorted(self._operation_budgets.items())
        }
        return status


__all__ = ["CAPABILITIES", "SolanaTokenEvidenceClientV1"]
