"""V6.6.2 live read-only Wallet RPC shadow runtime.

Architecture::

    allowlisted Solana RPC -> immutable evidence capture -> Wallet RPC V6
    -> isolated shadow stores -> V6.6.1 replay bundle + telemetry

This module intentionally contains no signing, transaction-construction,
submission, swap, order, or execution integration.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import inspect
import json
import math
import os
from pathlib import Path
import sqlite3
import threading
import time

import psutil

from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import (
    CHAIN, SolanaTransactionEvidenceV1, solana_address,
)
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.wallet_activity_v1 import (
    DEFAULT_PUBLIC_RPC, SolanaActivityRpcError, SolanaWalletActivityRpcV1,
)
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    WalletRpcDiscoveryBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydrationBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    WalletRpcAdmissionPolicyV1, WalletRpcPipelineConfigV1,
    run_wallet_rpc_pipeline_once,
)
from m3m3.ingestion.solana.wallet_rpc_processing_v1 import (
    WalletRpcFunctionalRetryPolicyV1,
)
from m3m3.ingestion.solana.wallet_rpc_replay_v1 import ReplayQuotePolicyV1
from m3m3.storage.canonical_asset_transfer_v1 import (
    CanonicalWalletAssetTransferStoreV1,
)
from m3m3.storage.canonical_wallet_trade_v1 import (
    CanonicalWalletTradeStoreV1,
)
from m3m3.storage.live_downstream_lineage_v1 import (
    LiveTokenLineageWatchStoreV1,
)
from m3m3.storage.prospective_campaign_v1 import (
    ProspectiveCampaignStateStoreV1, ProspectiveCampaignWriterGuardV1,
)
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryPromotionEvidenceV1, WalletRpcBoundaryProofV1,
    WalletRpcCatchupStoreV1,
)
from m3m3.storage.wallet_rpc_shadow_evidence_v1 import (
    ShadowEvidenceContradictionError, WalletRpcShadowEvidenceStoreV1,
)


MODE = "SHADOW"
EXECUTION_ENABLED = False
TELEMETRY_SCHEMA = "m3m3-wallet-rpc-shadow-telemetry/v1"
MIN_WALLETS = 1
MAX_WALLETS = 5
FORBIDDEN_PROVIDER_MEMBERS = frozenset({
    "sign", "signer", "wallet_signer", "private_key", "secret_key",
    "send_transaction", "submit_transaction", "simulate_and_send",
    "send_raw_transaction", "broadcast_transaction", "build_transaction",
    "construct_transaction", "transaction_builder", "order_intent",
    "swap", "buy", "sell", "place_order", "execute_order", "execute",
    "execution_engine", "execution_wallet",
})
_FORBIDDEN_PROVIDER_TOKENS = (
    "signer", "signtransaction", "signmessage", "private", "secret",
    "submit", "sendtransaction", "sendrawtransaction", "broadcast",
    "swap", "buy", "sell", "order", "execute", "executionengine",
    "executionwallet", "constructtransaction", "transactionbuilder",
    "buildtransaction",
)


class ShadowExecutionProhibitedError(RuntimeError):
    """A provider surface could reach an execution or signing capability."""


def utc_now():
    return (datetime.now(timezone.utc).isoformat(timespec="microseconds")
            .replace("+00:00", "Z"))


def _repo_root():
    return Path(__file__).resolve().parents[3]


def _is_within(path, parent):
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def validate_shadow_root(path):
    """Allow only explicitly versioned repository shadow subtrees."""
    root = Path(path).resolve()
    repository = _repo_root().resolve()
    allowed = tuple((repository / "data" / "shadow" / version).resolve()
                    for version in ("v6_6_2", "v6_6_3", "v6_6_4"))
    forbidden = tuple((repository / item).resolve() for item in (
        "data/prospective", "data/runtime", "data/db_backups",
        "data/trenches.db", "data/replay",
    ))
    if (root == repository or root == repository.parent or
            root == Path(root.anchor) or
            any(root == item or _is_within(root, item) for item in forbidden)):
        raise ValueError("shadow root overlaps a productive or broad path")
    if not any(_is_within(root, item) for item in allowed):
        raise ValueError(
            "repository shadow state is restricted to validated shadow roots")
    if root.exists() and not root.is_dir():
        raise ValueError("shadow root must be a directory")
    return root


def _read_wallet_file(path):
    path = Path(path)
    text = path.read_text(encoding="utf-8")
    if path.suffix.lower() == ".json":
        values = json.loads(text)
        if not isinstance(values, list):
            raise ValueError("wallet cohort JSON must be an array")
        return values
    return [line.strip() for line in text.splitlines() if line.strip()]


def _read_registry_immutable(path, *, chain, limit):
    source = Path(path).resolve()
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    connection = sqlite3.connect(
        source.as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        exists = connection.execute("""
            SELECT 1 FROM sqlite_master
             WHERE type='table' AND name='wallet_candidate'
        """).fetchone()
        if exists is None:
            raise ValueError("wallet registry schema is unavailable")
        columns = {row[1] for row in connection.execute(
            "PRAGMA table_info(wallet_candidate)")}
        ordering = ("last_seen_at_utc DESC,wallet_address"
                    if "last_seen_at_utc" in columns else "wallet_address")
        rows = connection.execute(f"""
            SELECT wallet_address FROM wallet_candidate
             WHERE chain=? AND enabled=1 ORDER BY {ordering} LIMIT ?
        """, (chain, limit)).fetchall()
    finally:
        connection.close()
    after = hashlib.sha256(source.read_bytes()).hexdigest()
    if before != after:
        raise RuntimeError("wallet registry changed during immutable read")
    return [row[0] for row in rows]


def _latest_activity_observed_at(path, *, fallback):
    """Read the functional clock without opening the SQLite file writable."""
    source = Path(path).resolve()
    if not source.exists():
        return fallback
    connection = sqlite3.connect(
        source.as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        exists = connection.execute("""
            SELECT 1 FROM sqlite_master
             WHERE type='table' AND name='wallet_activity_observation'
        """).fetchone()
        if exists is None:
            return fallback
        values = [json.loads(row[0])["observed_at_utc"]
                  for row in connection.execute(
                      "SELECT payload_json FROM wallet_activity_observation")]
        return max(values) if values else fallback
    finally:
        connection.close()


def load_shadow_cohort(*, wallets=(), wallet_file=None, wallet_registry=None,
                       registry_chain=CHAIN, wallet_limit=MAX_WALLETS):
    supplied = sum(bool(value) for value in (
        tuple(wallets), wallet_file, wallet_registry))
    if supplied != 1:
        raise ValueError("exactly one wallet/cohort/registry source is required")
    if type(wallet_limit) is not int or not MIN_WALLETS <= wallet_limit <= MAX_WALLETS:
        raise ValueError("wallet limit must be between 1 and 5")
    if wallets:
        values = list(wallets)
    elif wallet_file is not None:
        values = _read_wallet_file(wallet_file)
    else:
        values = _read_registry_immutable(
            wallet_registry, chain=registry_chain, limit=wallet_limit)
    addresses = tuple(sorted({solana_address(item) for item in values}))
    if not MIN_WALLETS <= len(addresses) <= min(wallet_limit, MAX_WALLETS):
        raise ValueError("shadow cohort must contain 1 to 5 unique wallets")
    return addresses


def _provider_capability_is_prohibited(name):
    compact = "".join(character for character in name.lower()
                      if character.isalnum())
    return (name in FORBIDDEN_PROVIDER_MEMBERS or
            any(token in compact for token in _FORBIDDEN_PROVIDER_TOKENS))


def assert_read_only_provider(provider):
    suspicious = set(FORBIDDEN_PROVIDER_MEMBERS)
    suspicious.update(
        name for name in dir(provider)
        if name not in {"get_signatures_for_address", "get_transaction"}
        and _provider_capability_is_prohibited(name))
    for name in suspicious:
        try:
            # Static inspection detects descriptors without evaluating a
            # property that could itself touch a key store.
            member = inspect.getattr_static(provider, name)
        except AttributeError:
            continue
        if member is not None:
            raise ShadowExecutionProhibitedError(
                f"shadow provider exposes prohibited capability: {name}")
    for required in ("get_signatures_for_address", "get_transaction"):
        if not callable(getattr(provider, required, None)):
            raise ValueError("shadow provider requires the Wallet RPC read interface")
    return provider


class CapturingReadOnlyRpcV1:
    """The only provider surface exposed to the V6 pipeline."""

    def __init__(self, provider, archive):
        self._provider = assert_read_only_provider(provider)
        if not isinstance(archive, WalletRpcShadowEvidenceStoreV1):
            raise ValueError("validated shadow evidence archive required")
        self._archive = archive
        self.signature_calls = 0
        self.transaction_calls = 0
        self.evidence_cache_hits = 0
        self.errors = 0
        self.rate_limits = 0
        self.timeouts = 0
        self.rpc_elapsed_ms = 0.0
        self.max_call_ms = 0.0

    def __getattr__(self, name):
        if _provider_capability_is_prohibited(name):
            raise ShadowExecutionProhibitedError(
                f"shadow execution tripwire blocked: {name}")
        raise AttributeError(name)

    def _failure(self, exc):
        self.errors += 1
        message = str(exc).lower()
        self.rate_limits += int("429" in message or "rate limit" in message)
        self.timeouts += int(isinstance(exc, TimeoutError) or "timeout" in message)

    def _elapsed(self, started):
        value = (time.monotonic_ns() - started) / 1_000_000
        self.rpc_elapsed_ms += value
        self.max_call_ms = max(self.max_call_ms, value)

    def get_signatures_for_address(self, wallet, **config):
        self.signature_calls += 1
        started = time.monotonic_ns()
        try:
            rows = tuple(self._provider.get_signatures_for_address(
                wallet, **config))
        except Exception as exc:
            self._failure(exc)
            raise
        finally:
            self._elapsed(started)
        self._archive.capture_signature_page(wallet, rows, request=config)
        return rows

    def get_transaction(self, signature, **config):
        self.transaction_calls += 1
        cached = self._archive.get_transaction_evidence(signature)
        if cached is not None:
            self.evidence_cache_hits += 1
            return cached
        started = time.monotonic_ns()
        try:
            evidence = self._provider.get_transaction(signature, **config)
        except Exception as exc:
            self._failure(exc)
            message = str(exc).lower()
            code = ("RPC_429" if "429" in message or "rate limit" in message
                    else "TIMEOUT" if isinstance(exc, TimeoutError) or
                    "timeout" in message else "TRANSPORT")
            self._archive.record_hydration_failure(signature, code)
            raise
        finally:
            self._elapsed(started)
        if evidence is None:
            self._archive.record_hydration_failure(signature, "UNAVAILABLE")
            return None
        if not isinstance(evidence, SolanaTransactionEvidenceV1):
            self._archive.record_hydration_failure(signature, "MALFORMED")
            return evidence
        self._archive.capture_transaction(evidence)
        return evidence

    def metrics(self):
        logical = self.signature_calls + self.transaction_calls
        attempts = int(getattr(self._provider, "attempts", logical))
        return {
            "logical_calls": logical,
            "signature_calls": self.signature_calls,
            "transaction_calls": self.transaction_calls,
            "evidence_cache_hits": self.evidence_cache_hits,
            "attempts": attempts,
            "retries": max(0, int(getattr(
                self._provider, "retries_performed", attempts - logical))),
            "rate_limits": max(self.rate_limits, int(getattr(
                self._provider, "rate_limits", 0))),
            "timeouts": max(self.timeouts, int(getattr(
                self._provider, "timeouts", 0))),
            "errors": self.errors,
            "elapsed_ms": round(self.rpc_elapsed_ms, 3),
            "max_call_ms": round(self.max_call_ms, 3),
        }


@dataclass(frozen=True)
class ShadowPathsV1:
    root: Path
    activity: Path
    trades: Path
    transfers: Path
    lineage: Path
    watches: Path
    work: Path
    evidence: Path
    campaign_state: Path
    activity_log: Path
    telemetry: Path
    replay_bundle: Path

    @classmethod
    def create(cls, root):
        root = validate_shadow_root(root)
        state = root / "state"
        reports = root / "reports"
        return cls(
            root, state / "activity.sqlite3", state / "trades.sqlite3",
            state / "transfers.sqlite3", state / "lineage.sqlite3",
            state / "market-watches.sqlite3",
            state / "wallet-rpc-work.sqlite3",
            root / "evidence" / "archive.sqlite3",
            state / "campaign-state.json", reports / "activity.jsonl",
            reports / "telemetry.json", root / "replay" / "bundle.json")

    def database_paths(self):
        return (self.activity, self.trades, self.transfers, self.lineage,
                self.watches, self.work, self.evidence)


@dataclass
class _ShadowStores:
    activity: SolanaWalletActivityStoreV1
    trades: CanonicalWalletTradeStoreV1
    transfers: CanonicalWalletAssetTransferStoreV1
    lineage: LiveTokenLineageWatchStoreV1
    watches: TargetedMarketWatchStoreV1
    work: WalletRpcCatchupStoreV1

    @classmethod
    def open(cls, paths):
        return cls(
            SolanaWalletActivityStoreV1(paths.activity),
            CanonicalWalletTradeStoreV1(paths.trades),
            CanonicalWalletAssetTransferStoreV1(paths.transfers),
            LiveTokenLineageWatchStoreV1(paths.lineage),
            TargetedMarketWatchStoreV1(paths.watches),
            WalletRpcCatchupStoreV1(paths.work))

    def functional(self):
        return {
            "activity": self.activity, "trades": self.trades,
            "transfers": self.transfers, "lineage": self.lineage,
            "market_watch": self.watches,
        }

    def close(self):
        self.work.close(); self.watches.close(); self.lineage.close()
        self.transfers.close(); self.trades.close(); self.activity.close()


def default_pipeline_config(*, discovery_pages=2, discovery_page_limit=10,
                            signature_budget=20, hydration_budget=20,
                            per_wallet_budget=5, processing_budget=20,
                            admission_low_water=20,
                            admission_high_water=40,
                            admission_throttled_page_depth=2):
    admitted = min(hydration_budget, processing_budget)
    return WalletRpcPipelineConfigV1(
        WalletRpcDiscoveryBudgetV1(
            discovery_pages, discovery_page_limit, signature_budget),
        WalletRpcHydrationBudgetV1(
            admitted, min(per_wallet_budget, admitted), 0, 0),
        WalletRpcFunctionalRetryPolicyV1(), service_rounds=1,
        admission=WalletRpcAdmissionPolicyV1(
            admission_low_water, admission_high_water,
            admission_throttled_page_depth))


class WalletRpcShadowRuntimeV1:
    """Bounded V6 cycles with exclusively local, isolated authority."""

    mode = MODE
    execution_enabled = EXECUTION_ENABLED

    def __init__(self, *, shadow_root, wallets, provider, quote_policy,
                 replay_quote_policy=None, commitment="confirmed",
                 config=None, bootstrap_history=1, now=utc_now):
        if commitment not in {"confirmed", "finalized"}:
            raise ValueError("unsupported shadow commitment")
        self.wallets = tuple(sorted({solana_address(item) for item in wallets}))
        if not MIN_WALLETS <= len(self.wallets) <= MAX_WALLETS:
            raise ValueError("shadow runtime requires 1 to 5 wallets")
        if not isinstance(quote_policy, SolanaTradeDetectionPolicyV1):
            raise ValueError("validated trade detection policy required")
        if replay_quote_policy is None:
            replay_quote_policy = ReplayQuotePolicyV1(
                tuple(item.mint for item in quote_policy.quote_assets
                      if item.kind == "SPL"),
                any(item.kind == "NATIVE" for item in quote_policy.quote_assets),
                quote_policy.require_wallet_signer)
        if not isinstance(replay_quote_policy, ReplayQuotePolicyV1):
            raise ValueError("validated replay quote policy required")
        if type(bootstrap_history) is not int or not 0 <= bootstrap_history <= 20:
            raise ValueError("bootstrap history must be between 0 and 20")
        self.paths = ShadowPathsV1.create(shadow_root)
        self.paths.root.mkdir(parents=True, exist_ok=True)
        self.stores = _ShadowStores.open(self.paths)
        try:
            self.archive = WalletRpcShadowEvidenceStoreV1(
                self.paths.evidence, wallets=self.wallets,
                commitment=commitment)
        except Exception:
            self.stores.close()
            raise
        self.rpc = CapturingReadOnlyRpcV1(provider, self.archive)
        self.state = ProspectiveCampaignStateStoreV1(
            self.paths.campaign_state, self.paths.activity_log)
        self.guard = ProspectiveCampaignWriterGuardV1(
            self.paths.campaign_state)
        self.quote_policy = quote_policy
        self.replay_quote_policy = replay_quote_policy
        self.commitment = commitment
        self.config = config or default_pipeline_config()
        self.bootstrap_history = bootstrap_history
        self.now = now
        self._started_monotonic = time.monotonic()
        self._last_error = None
        self._last_cycle_duration = 0.0
        self._last_result = None
        prior = self.state.load()
        self._recovered = prior["cycle_count"] > 0
        self._recovery_logged = False

    def _event(self, event_type, *, wallet=None, signature=None, context=None):
        abbreviated = (None if wallet is None else
                       f"{wallet[:4]}...{wallet[-4:]}")
        self.state.append_event({
            "timestamp": self.now(), "event_type": event_type,
            "wallet": abbreviated, "asset": None,
            "signature": signature, "context": context or {},
        })

    def _bootstrap(self, cycle_now):
        if self.bootstrap_history == 0:
            return
        for wallet in self.wallets:
            cursor = self.stores.activity.get_cursor(
                chain=CHAIN, wallet_address=wallet,
                commitment=self.commitment)
            if cursor is not None:
                continue
            rows = self.rpc.get_signatures_for_address(
                wallet, limit=self.bootstrap_history + 1,
                commitment=self.commitment)
            if not rows:
                continue
            boundary_index = min(self.bootstrap_history, len(rows) - 1)
            boundary = rows[boundary_index]
            self.archive.record_boundary(wallet, boundary)
            self.stores.activity.append_batch_and_advance((),
                SolanaWalletActivityCursorV1(
                    wallet, boundary.signature, boundary.slot,
                    self.commitment, cycle_now))

    @staticmethod
    def _counts(work):
        obligations = Counter(item.state for item in work.list_obligations())
        generations = Counter(item.state for item in work.list_generations())
        return obligations, generations

    def _receipt_counts(self):
        result = Counter()
        for store in self.stores.functional().values():
            rows = store._connection.execute("""
                SELECT effect_kind,COUNT(*) FROM functional_effect_receipt_v1
                 GROUP BY effect_kind
            """)
            result.update({row[0]: int(row[1]) for row in rows})
        return dict(sorted(result.items()))

    def _promote_captured_seed_boundaries(self, cycle_now):
        """Reconcile exclusive-``until`` RPC semantics with bootstrap proof."""
        promoted = 0
        for generation in self.stores.work.list_generations(
                states=("SEALED", "DRAINING")):
            if generation.boundary_proof_confidence != "PROVIDER_ASSUMED":
                continue
            stream = self.stores.work.get_stream(generation.stream_id)
            if stream.purpose != "SEED" or stream.scope_key:
                continue
            fact = self.archive.boundary_promotion_fact(
                stream.wallet_address)
            if (fact is None or
                    fact["signature"] != generation.low_boundary_signature):
                continue
            evidence = WalletRpcBoundaryPromotionEvidenceV1(
                WalletRpcBoundaryProofV1(
                    "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                fact["evidence_digest"], signature=fact["signature"])
            self.stores.work.promote_boundary_proof(
                generation.generation_id, evidence, now_utc=cycle_now)
            promoted += 1
        return promoted

    def _database_sizes(self):
        return {path.name: path.stat().st_size if path.exists() else 0
                for path in self.paths.database_paths()}

    def telemetry(self, *, status="IDLE"):
        work = self.stores.work
        obligations, generations = self._counts(work)
        streams = work.list_streams()
        confidence = Counter(
            item.boundary_proof_confidence or "UNSEALED"
            for item in work.list_generations())
        lineages = Counter(item.state for item in self.stores.lineage.list_lineages())
        evidence = self.archive.stats()
        operational = self.state.load()
        queue = work.backlog_metrics(now_utc=self.now())
        hydrated = int(work._connection.execute("""
            SELECT COUNT(*) FROM wallet_rpc_signature_v1
             WHERE last_hydrated_at_utc IS NOT NULL
        """).fetchone()[0])
        duration = max(self._last_cycle_duration, 1e-9)
        admission = (
            self._last_result.discovery.get("admission", {})
            if self._last_result is not None else {
                "per_wallet": {}, "wallets_paused": 0,
                "wallets_throttled": 0, "max_wallet_pressure": 0,
            })
        snapshot = {
            "schema_version": TELEMETRY_SCHEMA,
            "mode": MODE,
            "execution_enabled": False,
            "runtime_status": status,
            "uptime_seconds": round(time.monotonic() - self._started_monotonic, 3),
            "wallets_watched": len(self.wallets),
            "wallets": [f"{item[:4]}...{item[-4:]}" for item in self.wallets],
            "discovery_cycles": operational["cycle_count"],
            "signatures_discovered": work.signature_count(),
            "signatures_hydrated": hydrated,
            "obligations": {key.lower(): obligations.get(key, 0)
                            for key in ("PENDING", "RETRY_WAIT", "DONE", "BLOCKED")},
            "generations": dict(sorted(generations.items())),
            "boundary_confidence": dict(sorted(confidence.items())),
            "effects_by_type": self._receipt_counts(),
            "lineages": dict(sorted(lineages.items())),
            "lineages_active": sum(lineages[key] for key in ("ACTIVE", "AMBIGUOUS")),
            "market_watches_active": self.stores.watches.active_count(),
            "rpc": self.rpc.metrics(),
            "last_cycle_duration_seconds": round(self._last_cycle_duration, 6),
            "backlog": queue,
            "admission": admission,
            "wallets_paused": admission.get("wallets_paused", 0),
            "wallets_throttled": admission.get("wallets_throttled", 0),
            "max_wallet_pressure": admission.get(
                "max_wallet_pressure", 0),
            "oldest_pending_age_seconds": queue["oldest_backlog_age_seconds"],
            "evidence": evidence,
            "database_sizes_bytes": self._database_sizes(),
            "last_successful_cycle_at_utc": operational[
                "last_successful_cycle_at_utc"],
            "last_error": self._last_error,
            "performance": {
                "signatures_per_second": round(work.signature_count() / duration, 3),
                "obligations_per_second": round(sum(obligations.values()) / duration, 3),
                "rss_bytes": psutil.Process().memory_info().rss,
                "evidence_archive_bytes": (
                    self.paths.evidence.stat().st_size
                    if self.paths.evidence.exists() else 0),
            },
            "streams": len(streams),
        }
        return snapshot

    def _write_telemetry(self, snapshot):
        self.paths.telemetry.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.paths.telemetry.with_suffix(".json.tmp")
        temporary.write_bytes(canonical_json(snapshot) + b"\n")
        replace_with_retry(temporary, self.paths.telemetry)

    def cycle(self, *, discovery_mode="NORMAL"):
        # A V6 cycle is one deterministic evidence-processing instant. This
        # also lets a replay bundle reproduce timestamp-bearing effect digests
        # for every transaction admitted in this cycle.
        cycle_now = self.now()
        before_lineages = len(self.stores.lineage.list_lineages())
        before_watches = self.stores.watches.active_count()
        started = time.perf_counter()
        operational = self.state.load()
        if operational["started_at_utc"] is None:
            operational["started_at_utc"] = self.now()
            operational["stopped_at_utc"] = None
            self.state.save(operational)
        if self._recovered and not self._recovery_logged:
            self._event("RECOVERED_AFTER_RESTART", context={
                "prior_cycles": operational["cycle_count"]})
            self._recovery_logged = True
        try:
            with self.guard:
                authority = self.guard.maintenance_authority()
                self._bootstrap(cycle_now)
                result = run_wallet_rpc_pipeline_once(
                    self.rpc, self.stores.work, wallets=self.wallets,
                    activity_store=self.stores.activity,
                    trade_store=self.stores.trades,
                    transfer_store=self.stores.transfers,
                    lineage_store=self.stores.lineage,
                    market_watch_store=self.stores.watches,
                    quote_policy=self.quote_policy, config=self.config,
                    commitment=self.commitment, now=lambda: cycle_now,
                    maintenance_authority=authority,
                    discovery_mode=discovery_mode)
                self._promote_captured_seed_boundaries(cycle_now)
                self.archive.capture_work_snapshot(
                    self.stores.work, captured_at_utc=cycle_now)
            self._last_cycle_duration = time.perf_counter() - started
            self._last_result = result
            self._last_error = None
            operational = self.state.load()
            operational["cycle_count"] += 1
            operational["last_successful_cycle_at_utc"] = self.now()
            operational["stopped_at_utc"] = None
            self.state.save(operational)
            data = result.to_dict()
            discovered = data["discovery"].get("signatures_new", 0)
            hydrated = data["hydration"].get("rpc_success", 0)
            done = data["processing"].get("obligations_done", 0)
            if discovered:
                self._event("DISCOVERED", context={"count": discovered})
            if hydrated:
                self._event("HYDRATED", context={"count": hydrated})
            if done:
                self._event("PROCESSED", context={"count": done})
            added_lineages = len(self.stores.lineage.list_lineages()) - before_lineages
            if added_lineages:
                self._event("LINEAGE_CREATED", context={"count": added_lineages})
            added_watches = self.stores.watches.active_count() - before_watches
            if added_watches:
                self._event("MARKET_WATCH_CREATED", context={"count": added_watches})
            if data["queue"].get("backlog_blocked", 0):
                self._event("BLOCKED", context={
                    "count": data["queue"]["backlog_blocked"]})
            if result.errors:
                self._event("RETRY", context={"reasons": list(result.errors)})
            if self.archive.stats()["evidence_missing"]:
                self._event("MISSING_INPUT", context={
                    "count": self.archive.stats()["evidence_missing"]})
            snapshot = self.telemetry(status="IDLE")
            self._write_telemetry(snapshot)
            return snapshot
        except Exception as exc:
            self._last_cycle_duration = time.perf_counter() - started
            self._last_error = (
                exc.diagnostic()
                if isinstance(exc, ShadowEvidenceContradictionError) else
                {"type": type(exc).__name__})
            operational = self.state.load()
            operational["error_count"] += 1
            self.state.save(operational)
            event = "RPC_ERROR" if isinstance(
                exc, (SolanaActivityRpcError, TimeoutError, OSError)) else "BLOCKED"
            self._event(event, context={
                "error_type": type(exc).__name__,
                "error": self._last_error,
            })
            self._write_telemetry(self.telemetry(status="ERROR"))
            raise

    def run(self, *, interval_seconds, stop_event=None, stop_file=None,
            max_cycles=None, sleep=time.sleep):
        if not math.isfinite(interval_seconds) or interval_seconds < 0:
            raise ValueError("shadow interval must be finite and nonnegative")
        if max_cycles is not None and (
                type(max_cycles) is not int or max_cycles < 1):
            raise ValueError("maximum cycles must be positive or null")
        stop_event = stop_event or threading.Event()
        completed = 0
        while not stop_event.is_set() and not (
                stop_file is not None and Path(stop_file).is_file()):
            self.cycle()
            completed += 1
            if max_cycles is not None and completed >= max_cycles:
                break
            deadline = time.monotonic() + interval_seconds
            while time.monotonic() < deadline:
                if stop_event.is_set() or (
                        stop_file is not None and Path(stop_file).is_file()):
                    break
                sleep(min(0.25, max(0, deadline - time.monotonic())))
        snapshot = self.telemetry(status="STOPPED")
        self._write_telemetry(snapshot)
        return snapshot

    def export_replay(self, path=None):
        destination = (self.paths.replay_bundle if path is None else
                       Path(path).resolve())
        allowed = (self.paths.root / "replay").resolve()
        if not _is_within(destination, allowed):
            raise ValueError("replay bundle must remain inside the shadow root")
        return self.archive.export_replay_bundle(
            destination,
            quote_policy=self.replay_quote_policy,
            replay_time_utc=_latest_activity_observed_at(
                self.paths.activity, fallback=self.now()),
            work_store=self.stores.work,
            activity_store=self.stores.activity)

    def close(self):
        operational = self.state.load()
        if operational["started_at_utc"] is not None:
            operational["stopped_at_utc"] = self.now()
            self.state.save(operational)
        self.archive.close()
        self.stores.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def _policies(args):
    if not args.quote_spl and not args.quote_native:
        raise ValueError("at least one explicit quote asset is required")
    spl = tuple(sorted(set(args.quote_spl)))
    live = SolanaTradeDetectionPolicyV1.create(
        spl_mints=spl, include_native=args.quote_native,
        require_wallet_signer=not args.allow_nonsigner)
    replay = ReplayQuotePolicyV1(
        spl, args.quote_native, not args.allow_nonsigner)
    return live, replay


def _common(sub):
    sub.add_argument("--shadow-root", type=Path, required=True)
    cohort = sub.add_mutually_exclusive_group(required=True)
    cohort.add_argument("--wallet", action="append")
    cohort.add_argument("--wallet-file", type=Path)
    cohort.add_argument("--wallet-registry", type=Path)
    sub.add_argument("--wallet-limit", type=int, default=MAX_WALLETS)
    sub.add_argument("--registry-chain", default=CHAIN)
    sub.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
    sub.add_argument("--commitment", choices=("confirmed", "finalized"),
                     default="confirmed")
    sub.add_argument("--timeout", type=float, default=30.0)
    sub.add_argument("--retries", type=int, default=2)
    sub.add_argument("--rpc-min-interval", type=float, default=0.0)
    sub.add_argument("--bootstrap-history", type=int, default=1)
    sub.add_argument("--quote-spl", action="append", default=[])
    sub.add_argument("--quote-native", action="store_true")
    sub.add_argument("--allow-nonsigner", action="store_true")
    sub.add_argument("--discovery-pages", type=int, default=2)
    sub.add_argument("--discovery-page-limit", type=int, default=10)
    sub.add_argument("--signature-budget", type=int, default=20)
    sub.add_argument("--hydration-budget", type=int, default=20)
    sub.add_argument("--per-wallet-budget", type=int, default=5)
    sub.add_argument("--processing-budget", type=int, default=20)
    sub.add_argument("--admission-low-water", type=int, default=20)
    sub.add_argument("--admission-high-water", type=int, default=40)
    sub.add_argument(
        "--admission-throttled-page-depth", type=int, default=2)


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    once = subparsers.add_parser("once")
    _common(once)
    run = subparsers.add_parser("run")
    _common(run)
    run.add_argument("--interval-seconds", type=float, default=10.0)
    run.add_argument("--max-cycles", type=int)
    run.add_argument("--stop-file", type=Path)
    export = subparsers.add_parser("export-replay")
    export.add_argument("--shadow-root", type=Path, required=True)
    export.add_argument("--bundle-out", type=Path)
    export.add_argument("--quote-spl", action="append", default=[])
    export.add_argument("--quote-native", action="store_true")
    export.add_argument("--allow-nonsigner", action="store_true")
    return parser


def _runtime(args):
    wallets = load_shadow_cohort(
        wallets=args.wallet or (), wallet_file=args.wallet_file,
        wallet_registry=args.wallet_registry,
        registry_chain=args.registry_chain, wallet_limit=args.wallet_limit)
    live_policy, replay_policy = _policies(args)
    endpoint = os.getenv(args.rpc_url_env, "").strip() or DEFAULT_PUBLIC_RPC
    provider = SolanaWalletActivityRpcV1(
        endpoint, timeout=args.timeout, retries=args.retries,
        min_interval=args.rpc_min_interval)
    config = default_pipeline_config(
        discovery_pages=args.discovery_pages,
        discovery_page_limit=args.discovery_page_limit,
        signature_budget=args.signature_budget,
        hydration_budget=args.hydration_budget,
        per_wallet_budget=args.per_wallet_budget,
        processing_budget=args.processing_budget,
        admission_low_water=args.admission_low_water,
        admission_high_water=args.admission_high_water,
        admission_throttled_page_depth=
        args.admission_throttled_page_depth)
    return WalletRpcShadowRuntimeV1(
        shadow_root=args.shadow_root, wallets=wallets, provider=provider,
        quote_policy=live_policy, replay_quote_policy=replay_policy,
        commitment=args.commitment, config=config,
        bootstrap_history=args.bootstrap_history)


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        if args.command == "export-replay":
            _, replay_policy = _policies(args)
            paths = ShadowPathsV1.create(args.shadow_root)
            destination = (paths.replay_bundle if args.bundle_out is None else
                           args.bundle_out.resolve())
            if not _is_within(destination, (paths.root / "replay").resolve()):
                raise ValueError(
                    "replay bundle must remain inside the shadow root")
            stores = _ShadowStores.open(paths)
            try:
                archive = WalletRpcShadowEvidenceStoreV1(paths.evidence)
                try:
                    bundle = archive.export_replay_bundle(
                        destination,
                        quote_policy=replay_policy,
                        replay_time_utc=_latest_activity_observed_at(
                            paths.activity, fallback=utc_now()),
                        work_store=stores.work,
                        activity_store=stores.activity)
                finally:
                    archive.close()
            finally:
                stores.close()
            print(canonical_json({
                "mode": MODE, "execution_enabled": False,
                "bundle_id": bundle.bundle_id,
                "wallets": len(bundle.wallets),
                "warnings": list(bundle.warnings),
            }).decode())
            return 0
        with _runtime(args) as runtime:
            if args.command == "once":
                snapshot = runtime.cycle()
            else:
                snapshot = runtime.run(
                    interval_seconds=args.interval_seconds,
                    max_cycles=args.max_cycles, stop_file=args.stop_file)
            print(canonical_json(snapshot).decode())
        return 0
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError, RuntimeError):
        print('{"status":"rejected","reason":"invalid shadow configuration, RPC evidence, or isolated storage; sensitive details omitted"}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
