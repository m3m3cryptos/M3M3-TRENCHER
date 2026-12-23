"""Bounded standard-RPC Solana wallet activity acquisition and CLI."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import math
import os
from pathlib import Path
import random
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from m3m3.events.solana_transaction_v1 import CHAIN, solana_address, solana_signature
from m3m3.events.solana_wallet_activity_v1 import (
    COMMITMENTS, SolanaWalletActivityAssetDeltaV1,
    SolanaWalletActivityCursorV1, SolanaWalletActivityObservationV1,
)
from m3m3.ingestion.evm.wallet_v1 import canonical_json, decode_json
from m3m3.ingestion.solana.transaction_v1 import (
    parse_get_transaction_response, project_solana_wallet_deltas,
)
from m3m3.ingestion.solana.wallet_trade_v1 import consolidate_solana_wallet_assets
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1

DEFAULT_PUBLIC_RPC = "https://api.mainnet-beta.solana.com"
DEFAULT_POLL_SECONDS = 10.0
DEFAULT_DISCOVERY_LIMIT = 20
DEFAULT_DISCOVERY_PAGES = 5
MAX_DISCOVERY_LIMIT = 100
MAX_DISCOVERY_PAGES = 10
MAX_BACKFILL_LIMIT = 100
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
RPC_METHODS = frozenset({"getSignaturesForAddress", "getTransaction", "getVersion"})
GET_TRANSACTION_CONFIG = {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}


class SolanaActivityRpcError(ValueError):
    """Sanitized bounded-RPC failure."""


@dataclass(frozen=True)
class SolanaSignatureInfoV1:
    signature: str
    slot: int
    error: object | None
    memo: str | None
    block_time: int | None
    confirmation_status: str | None
    transaction_index: int | None = None


@dataclass(frozen=True)
class SolanaWalletActivityPollResultV1:
    mode: str
    signatures_discovered: int
    transactions_requested: int
    observations: tuple[SolanaWalletActivityObservationV1, ...]
    cursor: SolanaWalletActivityCursorV1 | None

    def to_dict(self):
        return {
            "mode": self.mode,
            "signatures_discovered": self.signatures_discovered,
            "transactions_requested": self.transactions_requested,
            "observations": [item.to_dict() for item in self.observations],
            "cursor": None if self.cursor is None else self.cursor.to_dict(),
        }


def _now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _bounded_int(value, name, maximum):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"{name} must be an integer between 1 and {maximum}")
    return value


def _commitment(value):
    if value not in COMMITMENTS:
        raise ValueError("commitment must be confirmed or finalized")
    return value


class SolanaWalletActivityRpcV1:
    """HTTP JSON-RPC client whose method and retry budgets are hard bounded."""

    def __init__(self, endpoint, *, timeout=30.0, retries=2, base_delay=0.5,
                 min_interval=0.0, opener=urlopen, sleep=time.sleep,
                 jitter=random.random, monotonic=time.monotonic):
        parsed = urlsplit(endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("RPC endpoint must be HTTP(S)")
        if not math.isfinite(timeout) or not 0 < timeout <= 60:
            raise ValueError("timeout must be finite, positive and <=60 seconds")
        if type(retries) is not int or not 0 <= retries <= 3:
            raise ValueError("retries must be 0..3")
        if not math.isfinite(base_delay) or not 0 <= base_delay <= 5:
            raise ValueError("base delay must be finite and between 0 and 5 seconds")
        if not math.isfinite(min_interval) or not 0 <= min_interval <= 5:
            raise ValueError("minimum RPC interval must be finite and between 0 and 5 seconds")
        self.endpoint = endpoint
        self.timeout = timeout
        self.retries = retries
        self.base_delay = base_delay
        self.min_interval = min_interval
        self.opener = opener
        self.sleep = sleep
        self.jitter = jitter
        self.monotonic = monotonic
        self._last_attempt_started = None
        self.attempts = 0
        self.method_counts = {method: 0 for method in RPC_METHODS}
        self.rate_limits = 0
        self.timeouts = 0
        self.transport_errors = 0
        self.retries_performed = 0
        self._request_id = 0

    def _pace(self):
        if self.min_interval <= 0:
            return
        now = float(self.monotonic())
        if not math.isfinite(now):
            raise SolanaActivityRpcError("RPC pacing clock is invalid")
        if self._last_attempt_started is not None:
            delay = self.min_interval - (now - self._last_attempt_started)
            if delay > 0:
                self.sleep(delay)
                now += delay
        self._last_attempt_started = now

    def call(self, method, params):
        if method not in RPC_METHODS:
            raise SolanaActivityRpcError("RPC method is not in the activity read-only allowlist")
        self._request_id += 1
        request_id = self._request_id
        body = canonical_json({
            "jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
        for attempt in range(self.retries + 1):
            self._pace()
            self.attempts += 1
            self.method_counts[method] += 1
            retryable = False
            reason = "RPC failure"
            try:
                request = Request(self.endpoint, data=body, headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "User-Agent": "M3M3-Trencher/1.0",
                }, method="POST")
                with self.opener(request, timeout=self.timeout) as response:
                    raw = response.read(MAX_RESPONSE_BYTES + 1)
                if len(raw) > MAX_RESPONSE_BYTES:
                    raise SolanaActivityRpcError("RPC response exceeds size limit")
                payload = decode_json(raw)
                if (not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0"
                        or payload.get("id") != request_id):
                    raise SolanaActivityRpcError("invalid JSON-RPC response envelope")
                if "error" in payload:
                    raise SolanaActivityRpcError("JSON-RPC error (provider message omitted)")
                if "result" not in payload:
                    raise SolanaActivityRpcError("JSON-RPC result missing")
                return payload, hashlib.sha256(raw).hexdigest()
            except SolanaActivityRpcError:
                raise
            except HTTPError as exc:
                retryable = exc.code == 429 or 500 <= exc.code <= 599
                self.rate_limits += int(exc.code == 429)
                reason = ("RPC HTTP 429 rate limit" if exc.code == 429
                          else "RPC HTTP server failure" if 500 <= exc.code <= 599
                          else "RPC HTTP failure")
            except (URLError, TimeoutError, OSError) as exc:
                retryable = True
                self.timeouts += int(isinstance(exc, TimeoutError))
                self.transport_errors += 1
                reason = "RPC transport failure"
            except (ValueError, UnicodeError):
                reason = "RPC invalid response"
            if not retryable or attempt == self.retries:
                raise SolanaActivityRpcError(reason) from None
            self.retries_performed += 1
            delay = min(5.0, self.base_delay * (2 ** attempt))
            delay += min(0.25, max(0.0, float(self.jitter())) * 0.25)
            if delay:
                self.sleep(delay)
        raise SolanaActivityRpcError("RPC retry budget exhausted")

    def get_signatures_for_address(self, wallet, *, limit, before=None, until=None,
                                   commitment="confirmed"):
        wallet = solana_address(wallet, "wallet address")
        limit = _bounded_int(limit, "signature limit", MAX_DISCOVERY_LIMIT)
        config = {"limit": limit, "commitment": _commitment(commitment)}
        if before is not None:
            config["before"] = solana_signature(before)
        if until is not None:
            config["until"] = solana_signature(until)
        payload, _ = self.call("getSignaturesForAddress", [wallet, config])
        return parse_signature_infos(payload)

    def get_transaction(self, signature, *, commitment="confirmed"):
        signature = solana_signature(signature)
        config = dict(GET_TRANSACTION_CONFIG, commitment=_commitment(commitment))
        payload, _transport_hash = self.call(
            "getTransaction", [signature, config])
        # JSON-RPC ``id`` belongs to the transport request/response envelope.
        # It changes on every call and therefore cannot participate in the
        # immutable identity of otherwise identical transaction evidence.
        canonical_response = {"jsonrpc": "2.0", "result": payload["result"]}
        encoded = canonical_json(canonical_response)
        response_hash = hashlib.sha256(encoded).hexdigest()
        evidence = parse_get_transaction_response(
            encoded, expected_signature=signature,
            source_identifier=(
                f"solana-wallet-activity:canonical-result:{response_hash}"))
        return evidence


def parse_signature_infos(value):
    """Parse a standard result while preserving provider newest-first order."""
    if (not isinstance(value, dict) or value.get("jsonrpc") != "2.0"
            or "error" in value or not isinstance(value.get("result"), list)):
        raise ValueError("successful getSignaturesForAddress response required")
    result = []
    for row in value["result"]:
        allowed = {
            "signature", "slot", "err", "memo", "blockTime",
            "confirmationStatus", "transactionIndex",
        }
        if not isinstance(row, dict) or set(row) - allowed or not {"signature", "slot"} <= set(row):
            raise ValueError("signature history row is not standard JSON")
        signature = solana_signature(row["signature"])
        slot = row["slot"]
        if type(slot) is not int or slot < 0:
            raise ValueError("signature slot must be an exact nonnegative integer")
        error, memo, block_time = row.get("err"), row.get("memo"), row.get("blockTime")
        if memo is not None and not isinstance(memo, str):
            raise ValueError("signature memo must be a string or null")
        if block_time is not None and (type(block_time) is not int or block_time < 0):
            raise ValueError("signature block time must be a nonnegative integer or null")
        status = row.get("confirmationStatus")
        if status is not None and status not in {"confirmed", "finalized"}:
            raise ValueError("signature finality must be confirmed, finalized, or null")
        transaction_index = row.get("transactionIndex")
        if transaction_index is not None and (
                type(transaction_index) is not int or transaction_index < 0):
            raise ValueError("signature transaction index must be a nonnegative integer or null")
        result.append(SolanaSignatureInfoV1(
            signature, slot, error, memo, block_time, status, transaction_index))
    return tuple(result)


def observe_solana_wallet_activity(evidence, wallet, *, commitment, observed_at_utc):
    """Project one parsed transaction without trade or protocol semantics."""
    wallet = solana_address(wallet, "wallet address")
    commitment = _commitment(commitment)
    projection = project_solana_wallet_deltas(evidence, wallet)
    consolidated = consolidate_solana_wallet_assets(evidence, wallet)
    deltas = []
    for item in consolidated:
        if item.raw_delta in {None, 0} or item.decimals is None:
            continue
        deltas.append(SolanaWalletActivityAssetDeltaV1.exact(
            kind=item.asset.kind, identifier=item.asset.mint,
            raw_delta=item.raw_delta, decimals=item.decimals,
            contributing_token_accounts=item.contributing_token_accounts,
            owner_evidence_status=item.owner_evidence_status,
            lifecycle_states=item.lifecycle_states,
        ))
    deltas.sort(key=lambda item: (item.kind, item.identifier or ""))
    return SolanaWalletActivityObservationV1(
        wallet_address=wallet, signature=evidence.signature, slot=evidence.slot,
        block_timestamp_utc=evidence.block_time_utc, success=evidence.success,
        transaction_version=evidence.transaction_version, commitment=commitment,
        wallet_is_signer=projection.wallet_is_signer,
        wallet_is_fee_payer=projection.wallet_is_fee_payer,
        evidence_id=evidence.evidence_id, raw_evidence_hash=evidence.raw_evidence_hash,
        native_raw_delta=projection.raw_lamport_delta,
        native_fee_adjusted_raw_delta=projection.fee_adjusted_lamport_delta,
        asset_deltas=tuple(deltas), observed_at_utc=observed_at_utc,
        source_identifier=evidence.source_identifier,
    )


def poll_solana_wallet_activity_once(
        rpc, store, *, wallet, commitment="confirmed", backfill_limit=None,
        discovery_limit=DEFAULT_DISCOVERY_LIMIT,
        discovery_pages=DEFAULT_DISCOVERY_PAGES, now=_now_utc,
        batch_processor=None):
    """Discover a bounded range, persist replay-safe progress, then advance its cursor."""
    wallet = solana_address(wallet, "wallet address")
    commitment = _commitment(commitment)
    discovery_limit = _bounded_int(discovery_limit, "discovery limit", MAX_DISCOVERY_LIMIT)
    discovery_pages = _bounded_int(
        discovery_pages, "discovery pages", MAX_DISCOVERY_PAGES)
    if backfill_limit is not None:
        backfill_limit = _bounded_int(backfill_limit, "backfill limit", MAX_BACKFILL_LIMIT)
    if batch_processor is not None and not callable(batch_processor):
        raise ValueError("batch processor must be callable")
    cursor = store.get_cursor(chain=CHAIN, wallet_address=wallet, commitment=commitment)
    mode = "BACKFILL" if backfill_limit is not None else ("FROM_NOW" if cursor is None else "RESUME")
    if cursor is None and backfill_limit is None:
        signatures = rpc.get_signatures_for_address(
            wallet, limit=1, commitment=commitment)
        if not signatures:
            return SolanaWalletActivityPollResultV1(mode, 0, 0, (), None)
        newest = signatures[0]
        new_cursor = SolanaWalletActivityCursorV1(
            wallet, newest.signature, newest.slot, commitment, now())
        store.append_batch_and_advance((), new_cursor)
        return SolanaWalletActivityPollResultV1(mode, 1, 0, (), new_cursor)

    limit = backfill_limit if backfill_limit is not None else discovery_limit
    pages = 1 if backfill_limit is not None or cursor is None else discovery_pages
    signatures = []
    before = None
    boundary_reached = False
    for _ in range(pages):
        page = tuple(rpc.get_signatures_for_address(
            wallet, limit=limit, before=before,
            until=None if cursor is None else cursor.newest_seen_signature,
            commitment=commitment))
        signatures.extend(page)
        if len(page) < limit:
            boundary_reached = True
            break
        next_before = page[-1].signature if page else None
        if next_before is None or next_before == before:
            raise SolanaActivityRpcError(
                "signature pagination did not advance; cursor was not advanced")
        before = next_before
    if cursor is not None and not boundary_reached:
        raise SolanaActivityRpcError(
            "new activity exceeds bounded paginated discovery capacity; cursor was not advanced")

    unique = []
    seen = set()
    for item in signatures:
        if item.signature not in seen:
            seen.add(item.signature)
            unique.append(item)
    if not unique:
        return SolanaWalletActivityPollResultV1(mode, 0, 0, (), cursor)

    newest = unique[0]
    chronological = tuple(reversed(unique))
    observations = []
    requested = 0
    for info in chronological:
        if store.has_observation(
                chain=CHAIN, wallet_address=wallet, signature=info.signature):
            continue
        requested += 1
        evidence = rpc.get_transaction(info.signature, commitment=commitment)
        if evidence.slot != info.slot:
            raise ValueError("discovery slot contradicts transaction evidence")
        observation = observe_solana_wallet_activity(
            evidence, wallet, commitment=commitment, observed_at_utc=now())
        if batch_processor is not None:
            batch_processor(((evidence, observation),))
        store.append_observations((observation,))
        observations.append(observation)

    new_cursor = SolanaWalletActivityCursorV1(
        wallet, newest.signature, newest.slot, commitment, now())
    store.append_batch_and_advance((), new_cursor)
    return SolanaWalletActivityPollResultV1(
        mode, len(unique), requested, tuple(observations), new_cursor)


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in ("once", "run"):
        sub = subparsers.add_parser(command)
        sub.add_argument("--wallet", required=True)
        sub.add_argument("--commitment", choices=sorted(COMMITMENTS), default="confirmed")
        sub.add_argument("--db-path", type=Path, default=Path("data/solana_wallet_activity.sqlite3"))
        sub.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
        sub.add_argument("--timeout", type=float, default=30.0)
        sub.add_argument("--retries", type=int, default=2)
        sub.add_argument("--rpc-min-interval", type=float, default=0.0)
        sub.add_argument("--discovery-limit", type=int, default=DEFAULT_DISCOVERY_LIMIT)
        sub.add_argument("--discovery-pages", type=int, default=DEFAULT_DISCOVERY_PAGES)
        if command == "once":
            sub.add_argument("--backfill-limit", type=int)
        else:
            sub.add_argument("--poll-seconds", type=float, default=DEFAULT_POLL_SECONDS)
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        endpoint = os.getenv(args.rpc_url_env, "").strip() or DEFAULT_PUBLIC_RPC
        rpc = SolanaWalletActivityRpcV1(
            endpoint, timeout=args.timeout, retries=args.retries,
            min_interval=args.rpc_min_interval)
        with SolanaWalletActivityStoreV1(args.db_path) as store:
            if args.command == "once":
                result = poll_solana_wallet_activity_once(
                    rpc, store, wallet=args.wallet, commitment=args.commitment,
                    backfill_limit=args.backfill_limit,
                    discovery_limit=args.discovery_limit,
                    discovery_pages=args.discovery_pages)
                print(canonical_json(result.to_dict()).decode())
                return 0
            if not math.isfinite(args.poll_seconds) or args.poll_seconds < 1:
                raise ValueError("poll seconds must be finite and at least 1")
            while True:
                result = poll_solana_wallet_activity_once(
                    rpc, store, wallet=args.wallet, commitment=args.commitment,
                    discovery_limit=args.discovery_limit,
                    discovery_pages=args.discovery_pages)
                print(canonical_json(result.to_dict()).decode(), flush=True)
                time.sleep(args.poll_seconds)
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError):
        print('{"status":"rejected","reason":"invalid configuration, RPC evidence, or storage; sensitive details omitted"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
