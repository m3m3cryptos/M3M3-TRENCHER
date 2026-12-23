"""Continuous orchestration of existing prospective wallet-intelligence V1 modules."""
from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import replace
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import threading
import time
from contextlib import contextmanager

from m3m3.events.live_downstream_lineage_v1 import (
    LiveLineagePollingPolicyV1, OBSERVABLE_LINEAGE_STATES,
    OBSERVABLE_WALLET_STATES,
)
from m3m3.events.prospective_campaign_v1 import ProspectiveCampaignCoverageV1
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.ingestion.solana.live_trade_v1 import poll_solana_live_trades_once
from m3m3.ingestion.solana.wallet_activity_v1 import (
    DEFAULT_DISCOVERY_PAGES, DEFAULT_PUBLIC_RPC, SolanaSignatureInfoV1,
    SolanaWalletActivityRpcV1,
)
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    WalletRpcDiscoveryBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydrationBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_mode_transition_v1 import (
    assert_wallet_rpc_mode_selection, assert_wallet_rpc_mode_startup,
    revalidate_wallet_rpc_campaign_authority,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    WalletRpcAdmissionPolicyV1, WalletRpcPipelineConfigV1,
    run_wallet_rpc_pipeline_once,
)
from m3m3.ingestion.solana.wallet_rpc_processing_v1 import (
    WalletRpcFunctionalRetryPolicyV1,
)
from m3m3.market_watch.targeted_v1 import (
    market_watch_queue_metrics, register_trade_market_watch,
    run_targeted_market_watch_cycle, trade_market_watch_is_timely,
)
from m3m3.market_watch.pretrade_candidate_v1 import (
    DEFAULT_CANDIDATE_LIMIT, DEFAULT_LOOKBACK_SECONDS,
    DEFAULT_PREWATCH_DURATION_SECONDS,
    PreTradeCandidateCoordinatorV1, select_recent_shadow_candidates,
)
from m3m3.normalization.fused_market_price_v1 import load_fused_market_prices
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.storage.prospective_campaign_v1 import (
    CampaignAlreadyRunningError, ProspectiveCampaignStateStoreV1,
    ProspectiveCampaignWriterGuardV1,
)
from m3m3.storage.shadow_v1 import open_shadow_v1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.wallet_candidate_registry_v1 import WalletCandidateRegistryStoreV1
from m3m3.storage.wallet_rpc_catchup_v1 import WalletRpcCatchupStoreV1
from m3m3.storage.wallet_rpc_mode_authority_v1 import (
    WalletRpcModeAuthorityStoreV1, wallet_rpc_mode_authority_path,
)
from m3m3.wallet_intelligence.live_lineage_v1 import (
    evaluate_live_lineage, poll_live_lineages_once,
)
from m3m3.wallet_intelligence.trade_outcome_v1 import evaluate_trade_market_outcome

HORIZONS = (300, 600, 1800)


def _stop_requested(stop_file):
    return stop_file is not None and Path(stop_file).is_file()


def _sleep_with_stop_check(seconds, *, stop_file, sleep=time.sleep):
    deadline = time.monotonic() + seconds
    while True:
        if _stop_requested(stop_file):
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        sleep(min(1.0, remaining))


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _elapsed_seconds(start_utc, end_utc):
    start = datetime.fromisoformat(start_utc.replace("Z", "+00:00"))
    end = datetime.fromisoformat(end_utc.replace("Z", "+00:00"))
    return (end - start).total_seconds()


def _merge_market_cycle_counts(total, current):
    """Merge one additional market-service pass into cycle-level metrics."""
    if total is None:
        return dict(current, service_passes=1)
    merged = dict(total)
    for key in (
        "attempted", "success", "failed", "rate_limited", "expired",
        "selected", "selected_canonical", "selected_pretrade",
    ):
        merged[key] = int(merged.get(key, 0)) + int(current.get(key, 0))
    for key in (
        "due_total", "due_canonical", "due_pretrade",
        "deferred_total", "deferred_canonical", "deferred_pretrade",
        "oldest_due_seconds",
    ):
        if key in current:
            merged[key] = current[key]
    merged["service_passes"] = int(merged.get("service_passes", 1)) + 1
    return merged


def abbreviate_address(value):
    if value is None: return None
    if not isinstance(value, str) or len(value) < 9:
        raise ValueError("address must contain at least nine characters")
    return f"{value[:4]}...{value[-4:]}"


def load_seed_wallets(wallets=(), wallet_file=None, wallet_registry=None,
                      registry_chain="solana:mainnet"):
    values = list(wallets)
    if wallet_file is not None:
        path = Path(wallet_file)
        text = path.read_text(encoding="utf-8")
        if path.suffix.lower() == ".json":
            loaded = json.loads(text)
            if not isinstance(loaded, list): raise ValueError("wallet JSON must be a list")
            values.extend(loaded)
        else:
            values.extend(line.strip() for line in text.splitlines() if line.strip())
    if wallet_registry is not None:
        with WalletCandidateRegistryStoreV1(wallet_registry) as registry:
            values.extend(registry.active_wallets(chain=registry_chain))
    if not values:
        raise ValueError("at least one seed wallet is required")
    if any(not isinstance(item, str) or not item.strip() for item in values):
        raise ValueError("seed wallets must be nonempty strings")
    return tuple(sorted(set(values)))


class CycleCachedRpcV1:
    def __init__(self, rpc, *, progress_callback=None):
        self.rpc, self.cache = rpc, {}
        self.progress_callback = progress_callback
        self.signature_calls = self.get_transaction_calls = self.cache_hits = 0
        self.cache_misses = 0
        self.errors = self.rate_limits = 0
        self.rpc_elapsed_ms = self.max_call_ms = 0.0
        self.discovered_signatures = set()

    def _progress(self):
        if self.progress_callback is not None:
            self.progress_callback()

    def get_signatures_for_address(self, wallet, **kwargs):
        self._progress()
        self.signature_calls += 1
        started = time.monotonic_ns()
        try:
            result = self.rpc.get_signatures_for_address(wallet, **kwargs)
            self.discovered_signatures.update(item.signature for item in result)
            return result
        except Exception as exc:
            self.errors += 1
            self.rate_limits += int("429" in str(exc).lower() or "rate" in str(exc).lower())
            raise
        finally:
            elapsed_ms = (time.monotonic_ns() - started) / 1_000_000
            self.rpc_elapsed_ms += elapsed_ms
            self.max_call_ms = max(self.max_call_ms, elapsed_ms)
            self._progress()

    def get_transaction(self, signature, **kwargs):
        self._progress()
        if signature in self.cache:
            self.cache_hits += 1
            value = self.cache[signature]
            self._progress()
            return value
        self.get_transaction_calls += 1
        self.cache_misses += 1
        started = time.monotonic_ns()
        try:
            value = self.rpc.get_transaction(signature, **kwargs)
        except Exception as exc:
            self.errors += 1
            self.rate_limits += int("429" in str(exc).lower() or "rate" in str(exc).lower())
            raise
        finally:
            elapsed_ms = (time.monotonic_ns() - started) / 1_000_000
            self.rpc_elapsed_ms += elapsed_ms
            self.max_call_ms = max(self.max_call_ms, elapsed_ms)
            self._progress()
        self.cache[signature] = value
        return value


def outcome_readiness(trades, prices, now_utc):
    now = datetime.fromisoformat(now_utc.replace("Z", "+00:00"))
    result = {h: {"pending": 0, "matured": 0, "evaluable": 0, "insufficient": 0}
              for h in HORIZONS}
    outcomes = {}
    prices_by_identity = defaultdict(list)
    for price in prices:
        prices_by_identity[(price.chain, price.asset)].append(price)
    for trade in trades:
        observed = prices_by_identity.get(
            (trade.chain, trade.target.asset), ())
        for horizon in HORIZONS:
            maturity = datetime.fromisoformat(
                trade.block_timestamp_utc.replace("Z", "+00:00")).timestamp() + horizon
            if now.timestamp() < maturity:
                result[horizon]["pending"] += 1; continue
            result[horizon]["matured"] += 1
            outcome = evaluate_trade_market_outcome(trade, observed, horizon)
            outcomes[(trade.event_id, horizon)] = outcome
            key = "insufficient" if outcome.coverage_status == "INSUFFICIENT" else "evaluable"
            result[horizon][key] += 1
    return result, outcomes


class ProspectiveWalletIntelligenceCampaignV1:
    def __init__(self, *, wallets, rpc, activity_store, trade_store, transfer_store,
                 lineage_store, market_watch_store, shadow_connection, state_store,
                 quote_policy, market_provider=None, fusion_mode="external",
                 discovery_limit=20, discovery_pages=DEFAULT_DISCOVERY_PAGES,
                 lineage_polling_policy=LiveLineagePollingPolicyV1(),
                 market_watch_policy=TargetedMarketWatchPolicyV1(),
                 commitment="confirmed", now=utc_now, prewatch_mode="none",
                 prewatch_limit=DEFAULT_CANDIDATE_LIMIT,
                 prewatch_lookback_seconds=DEFAULT_LOOKBACK_SECONDS,
                 prewatch_duration_seconds=DEFAULT_PREWATCH_DURATION_SECONDS,
                 prewatch_chain="solana:mainnet", phase_log=None,
                 wallet_rpc_mode="legacy", wallet_rpc_store=None,
                 wallet_rpc_config=None, wallet_rpc_mode_authority=None,
                 writer_guard=None):
        self.wallets = tuple(sorted(set(wallets)))
        if not self.wallets: raise ValueError("seed wallets required")
        if fusion_mode not in {"external", "in-process"}:
            raise ValueError("fusion mode must be external or in-process")
        if prewatch_mode not in {"none", "shadow-recent"}:
            raise ValueError("prewatch mode must be none or shadow-recent")
        if type(prewatch_limit) is not int or prewatch_limit < 0:
            raise ValueError("prewatch limit must be an exact nonnegative integer")
        if type(prewatch_lookback_seconds) is not int or prewatch_lookback_seconds < 1:
            raise ValueError("prewatch lookback must be a positive exact integer")
        if type(prewatch_duration_seconds) is not int or prewatch_duration_seconds < 1:
            raise ValueError("prewatch duration must be a positive exact integer")
        if not isinstance(prewatch_chain, str) or not prewatch_chain:
            raise ValueError("prewatch chain required")
        if commitment not in {"confirmed", "finalized"}:
            raise ValueError("commitment must be confirmed or finalized")
        if wallet_rpc_mode not in {"legacy", "v6"}:
            raise ValueError("wallet RPC mode must be legacy or v6")
        if wallet_rpc_mode == "v6":
            if not isinstance(wallet_rpc_store, WalletRpcCatchupStoreV1):
                raise ValueError("V6 mode requires an explicit wallet RPC work store")
            if not isinstance(wallet_rpc_config, WalletRpcPipelineConfigV1):
                raise ValueError("V6 mode requires validated wallet RPC budgets")
        elif wallet_rpc_store is not None or wallet_rpc_config is not None:
            raise ValueError("legacy mode cannot open or configure V6 work state")
        authority_token = assert_wallet_rpc_mode_startup(
            wallet_rpc_mode, wallet_rpc_mode_authority, wallet_rpc_store,
            activity_store, trade_store, transfer_store, lineage_store,
            market_watch_store, wallets=self.wallets,
            commitment=commitment)
        self.rpc, self.activity_store, self.trade_store = rpc, activity_store, trade_store
        self.transfer_store, self.lineage_store = transfer_store, lineage_store
        self.market_watch_store, self.shadow = market_watch_store, shadow_connection
        self.state_store, self.quote_policy = state_store, quote_policy
        self.market_provider, self.fusion_mode = market_provider, fusion_mode
        self.prewatch_mode, self.prewatch_limit = prewatch_mode, prewatch_limit
        self.prewatch_lookback_seconds, self.prewatch_chain = (
            prewatch_lookback_seconds, prewatch_chain)
        self.discovery_limit, self.discovery_pages = discovery_limit, discovery_pages
        self.lineage_polling_policy, self.now = lineage_polling_policy, now
        if not isinstance(market_watch_policy, TargetedMarketWatchPolicyV1):
            raise ValueError("validated market watch policy required")
        self.market_watch_policy = market_watch_policy
        self.prewatch_policy = replace(
            market_watch_policy, duration_seconds=prewatch_duration_seconds)
        self._announced_outcomes = set(
            self.state_store.logged_event_context_keys(
                "OUTCOME_EVALUABLE", "event_id", "horizon_seconds"))
        self.commitment = commitment
        self.phase_log = None if phase_log is None else Path(phase_log)
        self.wallet_rpc_mode = wallet_rpc_mode
        self.wallet_rpc_store = wallet_rpc_store
        self.wallet_rpc_config = wallet_rpc_config
        self.wallet_rpc_mode_authority = wallet_rpc_mode_authority
        self._wallet_rpc_authority_token = authority_token
        guard_state_path = (
            wallet_rpc_mode_authority.campaign_state_path
            if isinstance(
                wallet_rpc_mode_authority, WalletRpcModeAuthorityStoreV1)
            else self.state_store.state_path)
        if writer_guard is None:
            writer_guard = ProspectiveCampaignWriterGuardV1(guard_state_path)
        elif not isinstance(writer_guard, ProspectiveCampaignWriterGuardV1):
            raise ValueError("validated campaign writer guard required")
        if writer_guard.state_path != Path(guard_state_path).resolve():
            raise ValueError("campaign writer guard path mismatch")
        if authority_token is not None:
            writer_guard.bind_maintenance_domain(authority_token.campaign_id)
        self._writer_guard = writer_guard
        self._cycle_mutex = threading.Lock()
        self._last_wallet_rpc_v6 = None
        self._diagnostic_cycle_id = None

    @contextmanager
    def _phase(self, phase, **fields):
        started = time.monotonic_ns()
        error = None
        try:
            yield
        except Exception as exc:
            error = type(exc).__name__
            raise
        finally:
            self._emit_phase(phase, (time.monotonic_ns() - started) / 1_000_000,
                             error=error, **fields)

    def _emit_phase(self, phase, elapsed_ms, **fields):
        if self.phase_log is None:
            return
        record = {"record_type": "phase", "cycle_id": self._diagnostic_cycle_id,
                  "phase": phase, "elapsed_ms": round(elapsed_ms, 3), **fields}
        self.phase_log.parent.mkdir(parents=True, exist_ok=True)
        with self.phase_log.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n")

    def _measure(self, phase, function, **fields):
        with self._phase(phase, **fields):
            return function()

    def _prices(self, diagnostics=None):
        exists = self.shadow.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fused_v1_snapshots'").fetchone()
        if exists is None:
            return ()
        local_diagnostics = {} if diagnostics is None else diagnostics
        result = load_fused_market_prices(self.shadow, diagnostics=local_diagnostics)
        self._last_price_diagnostics = dict(local_diagnostics)
        return result

    def _event(self, timestamp, event_type, *, wallet=None, asset=None,
               signature=None, context=None):
        self.state_store.append_event({
            "timestamp": timestamp, "event_type": event_type,
            "wallet": None if wallet is None else abbreviate_address(wallet),
            "asset": None if asset is None else abbreviate_address(asset),
            "signature": signature, "context": context or {}})

    @contextmanager
    def _exclusive_cycle(self):
        """Hold writer authority for the complete public cycle."""
        with self._cycle_mutex:
            acquired_here = not self._writer_guard.acquired
            self._writer_guard.acquire()
            try:
                yield self._writer_guard.maintenance_authority()
            finally:
                if acquired_here:
                    self._writer_guard.release()

    def cycle(self, *, backfill_limit=None):
        with self._exclusive_cycle() as maintenance_authority:
            revalidate_wallet_rpc_campaign_authority(
                self._wallet_rpc_authority_token,
                self.wallet_rpc_mode_authority, self.wallet_rpc_store,
                self.activity_store, self.trade_store, self.transfer_store,
                self.lineage_store, self.market_watch_store,
                wallets=self.wallets, commitment=self.commitment)
            return self._cycle_unlocked(
                backfill_limit=backfill_limit,
                maintenance_authority=maintenance_authority)

    def _cycle_unlocked(
            self, *, backfill_limit=None, maintenance_authority):
        if self.wallet_rpc_mode == "v6" and backfill_limit is not None:
            raise ValueError("legacy backfill limit is unavailable in V6 mode")
        cycle_started = time.monotonic_ns()
        timestamp = self.now(); state = self.state_store.load()
        self._diagnostic_cycle_id = f"{timestamp}:{state['cycle_count'] + 1}"
        self._emit_phase("initial_state_load", (time.monotonic_ns() - cycle_started) / 1_000_000)
        if state["started_at_utc"] is None: state["started_at_utc"] = timestamp
        state["stopped_at_utc"] = None
        before_trades = {item.event_id for item in self._measure("trade_store_query_baseline", self.trade_store.query)}
        before_transfers = {item.transfer_id for item in self._measure("transfer_store_query_baseline", self.transfer_store.query)}
        before_lineages = {item.lineage_id for item in self._measure("lineage_list_baseline", self.lineage_store.list_lineages)}
        before_members = {(item.lineage_id, item.wallet_address)
                          for item in self._measure("lineage_members_list_baseline", self.lineage_store.list_wallets)}
        before_watches = {item.watch_id for item in self._measure("market_watches_list_baseline", self.market_watch_store.list_watches)}
        before_attempts = len(self._measure("market_attempts_list_baseline", self.market_watch_store.list_attempts))
        market_maintenance = self._measure(
            "market_maintenance", lambda: run_targeted_market_watch_cycle(
                self.market_watch_store, provider=None,
                now_utc=timestamp, policy=self.market_watch_policy))
        prewatch = PreTradeCandidateCoordinatorV1(
            self.market_watch_store, policy=self.prewatch_policy)
        candidates = self._measure(
            "prewatch_candidate_selection",
            lambda: (() if self.prewatch_mode == "none" else
                      select_recent_shadow_candidates(
                          self.shadow, chain=self.prewatch_chain, now_utc=timestamp,
                          lookback_seconds=self.prewatch_lookback_seconds,
                          limit=self.prewatch_limit)),
            candidates_limit=self.prewatch_limit)
        prewatch_sync = self._measure(
            "prewatch_sync", lambda: prewatch.sync(candidates, now_utc=timestamp),
            candidates=len(candidates))
        for registration in prewatch_sync.registrations:
            if registration.status == "UNCHANGED":
                continue
            event_type = {
                "REGISTERED": "PREWATCH_REGISTERED",
                "RENEWED": "PREWATCH_RENEWED",
                "CAPACITY_REACHED": "PREWATCH_CAPACITY_REACHED",
            }[registration.status]
            candidate = registration.candidate
            self._event(
                timestamp, event_type, asset=candidate.asset.identifier,
                context={"source_type": candidate.source_type,
                         "source_observation_id": candidate.source_observation_id,
                         "watch_id": registration.watch_id})

        # Acquisition must happen immediately after prewatch registration.
        # Running the provider only after wallet/lineage RPC work makes the
        # scheduler timestamp look pre-trade while the actual GMGN capture can
        # occur after the trade. Keep the same bounded scheduler and provider
        # budget, but execute it before the expensive wallet scan.
        market_cycle = self._measure(
            "initial_market_acquisition",
            lambda: run_targeted_market_watch_cycle(
                self.market_watch_store, provider=self.market_provider,
                now_utc=timestamp, policy=self.market_watch_policy))
        market_cycle["expired"] += market_maintenance["expired"]
        market_cycle["service_passes"] = 1

        # A wallet/lineage RPC sweep can legitimately run for many minutes.
        # Service targeted market work between bounded RPC calls so market
        # cadence is not hostage to completion of the whole wallet cycle.
        errors = []
        last_market_service_at = timestamp
        market_heartbeat_seconds = max(
            1,
            min(15, self.market_watch_policy.cadence_seconds // 4),
        )

        def service_market_heartbeat():
            nonlocal market_cycle, last_market_service_at
            current = self.now()
            if _elapsed_seconds(last_market_service_at, current) < market_heartbeat_seconds:
                return
            try:
                heartbeat = run_targeted_market_watch_cycle(
                    self.market_watch_store,
                    provider=self.market_provider,
                    now_utc=current,
                    policy=self.market_watch_policy,
                )
                market_cycle = _merge_market_cycle_counts(
                    market_cycle,
                    heartbeat,
                )
                last_market_service_at = current
            except Exception:
                if "MARKET_HEARTBEAT_FAILED" not in errors:
                    errors.append("MARKET_HEARTBEAT_FAILED")
                last_market_service_at = current

        # Legacy keeps the existing CycleCachedRpc heartbeat wrapper.  V6
        # receives the callback explicitly in discovery and hydration, avoiding
        # duplicate before/after heartbeat opportunities around one RPC.
        cycle_rpc = CycleCachedRpcV1(
            self.rpc,
            progress_callback=(service_market_heartbeat
                               if self.wallet_rpc_mode == "legacy" else None),
        )
        unknown = 0
        wallet_rpc_v6 = None
        if self.wallet_rpc_mode == "legacy":
            shared = defaultdict(list)
            for wallet in self.wallets:
                captured = []
                wallet_started = time.monotonic_ns()
                wallet_rpc_before = (cycle_rpc.signature_calls, cycle_rpc.get_transaction_calls)
                try:
                    result = poll_solana_live_trades_once(
                        cycle_rpc, self.activity_store, self.trade_store,
                        wallet=wallet, policy=self.quote_policy,
                        commitment=self.commitment,
                        backfill_limit=backfill_limit,
                        discovery_limit=self.discovery_limit,
                        discovery_pages=self.discovery_pages, now=lambda: timestamp,
                        market_watch_store=self.market_watch_store,
                        market_watch_policy=self.market_watch_policy,
                        lineage_watch_store=self.lineage_store,
                        evidence_consumer=captured.extend)
                    unknown += sum(item.status in {"CLASSIFIER_UNKNOWN", "AMBIGUOUS"}
                                   for item in result.detections)
                    shared.setdefault(wallet, [])
                    for evidence, _ in captured:
                        shared[wallet].append((SolanaSignatureInfoV1(
                            evidence.signature, evidence.slot, evidence.error, None,
                            None, self.commitment), evidence))
                    errors.extend(result.market_watch_errors + result.lineage_watch_errors)
                except Exception:
                    errors.append(f"SEED_POLL_FAILED:{abbreviate_address(wallet)}")
                    shared.setdefault(wallet, [])
                finally:
                    self._emit_phase(
                        "seed_wallet_poll",
                        (time.monotonic_ns() - wallet_started) / 1_000_000,
                        wallet=abbreviate_address(wallet),
                        signature_calls=cycle_rpc.signature_calls - wallet_rpc_before[0],
                        transaction_calls=cycle_rpc.get_transaction_calls - wallet_rpc_before[1],
                        observations=len(captured),
                        errors=sum(item == f"SEED_POLL_FAILED:{abbreviate_address(wallet)}" for item in errors),
                    )
            try:
                with self._phase("lineage_polling"):
                    lineage_metrics = poll_live_lineages_once(
                        cycle_rpc, self.activity_store, self.trade_store, self.transfer_store,
                        self.lineage_store, quote_policy=self.quote_policy,
                        commitment=self.commitment,
                        polling_policy=self.lineage_polling_policy, now=lambda: timestamp,
                        market_watch_store=self.market_watch_store,
                        market_watch_policy=self.market_watch_policy,
                        shared_wallet_batches=shared)
            except Exception:
                errors.append("LINEAGE_CYCLE_FAILED"); lineage_metrics = None
        else:
            with self._phase("wallet_rpc_v6_pipeline"):
                wallet_rpc_v6 = run_wallet_rpc_pipeline_once(
                    cycle_rpc, self.wallet_rpc_store, wallets=self.wallets,
                    activity_store=self.activity_store,
                    trade_store=self.trade_store,
                    transfer_store=self.transfer_store,
                    lineage_store=self.lineage_store,
                    quote_policy=self.quote_policy,
                    config=self.wallet_rpc_config,
                    commitment=self.commitment,
                    market_watch_store=self.market_watch_store,
                    market_watch_policy=self.market_watch_policy,
                    now=lambda: timestamp,
                    maintenance_authority=maintenance_authority,
                    progress_callback=service_market_heartbeat)
            self._last_wallet_rpc_v6 = wallet_rpc_v6
            lineage_metrics = wallet_rpc_v6.lineage
            errors.extend(wallet_rpc_v6.errors)
            unknown = wallet_rpc_v6.processing.get("unknown_detections", 0)
            for phase, elapsed_ms in wallet_rpc_v6.timings_ms.items():
                self._emit_phase(f"wallet_rpc_v6_{phase}", elapsed_ms)
        trigger_ids = {
            row["trigger_id"] for row in self._measure("market_reconciliation_trigger_query", self.market_watch_store.list_triggers)
            if row["trigger_type"] == "CANONICAL_TRADE"
        }
        with self._phase("market_watch_reconciliation"):
            for trade in self.trade_store.query():
                if trade.event_id in trigger_ids:
                    continue
                try:
                    if not trade_market_watch_is_timely(
                            trade, now_utc=timestamp,
                            policy=self.market_watch_policy):
                        continue
                    register_trade_market_watch(
                        trade, self.market_watch_store,
                        now_utc=trade.block_timestamp_utc,
                        policy=self.market_watch_policy)
                    trigger_ids.add(trade.event_id)
                except Exception:
                    errors.append(
                        f"MARKET_WATCH_RECONCILIATION_FAILED:{trade.event_id}")
        fusion_result = None
        if self.fusion_mode == "in-process":
            try:
                with self._phase("fusion_materialization"):
                    from m3m3.fusion.materializer_v1 import materialize_cycle
                    fusion_result = materialize_cycle(self.shadow)
            except Exception:
                errors.append("FUSION_CYCLE_FAILED")

        trades = self._measure("trade_store_query", self.trade_store.query)
        transfers = self._measure("transfer_store_query", self.transfer_store.query)
        self._last_price_diagnostics = {}
        prices = self._measure("load_fused_market_prices", self._prices)
        price_diagnostics = getattr(self, "_last_price_diagnostics", {})
        self._emit_phase("load_fused_market_prices_stats", 0, **price_diagnostics)
        readiness, outcomes = self._measure(
            "outcome_readiness", lambda: outcome_readiness(trades, prices, timestamp))
        detection_started = time.monotonic_ns()
        new_trades = [row for row in trades if row.event_id not in before_trades]
        new_transfers = [row for row in transfers if row.transfer_id not in before_transfers]
        new_lineages = [row for row in self.lineage_store.list_lineages()
                        if row.lineage_id not in before_lineages]
        new_members = [row for row in self.lineage_store.list_wallets()
                       if (row.lineage_id, row.wallet_address) not in before_members]
        new_watches = [row for row in self.market_watch_store.list_watches()
                       if row.watch_id not in before_watches]
        self._emit_phase("new_entity_detection",
                         (time.monotonic_ns() - detection_started) / 1_000_000,
                         new_trades=len(new_trades), new_transfers=len(new_transfers),
                         new_lineages=len(new_lineages), new_members=len(new_members),
                         new_watches=len(new_watches))
        event_started = time.monotonic_ns()
        for row in new_trades:
            self._event(timestamp, "TRADE_DETECTED", wallet=row.wallet_address,
                        asset=row.target.asset.identifier, signature=row.tx_hash,
                        context={"trade_type": row.trade_type})
        for row in new_transfers:
            self._event(timestamp, "TRANSFER_DETECTED", wallet=row.source_wallet,
                        asset=row.asset.identifier, signature=row.tx_hash,
                        context={"destination": abbreviate_address(row.destination_wallet)})
        for row in new_lineages:
            self._event(timestamp, "LINEAGE_CREATED", wallet=row.root_wallet,
                        asset=row.asset.identifier,
                        context={"lineage_id": row.lineage_id})
        for row in new_watches:
            self._event(timestamp, "MARKET_WATCH_REGISTERED",
                        asset=row.asset.identifier,
                        context={"watch_id": row.watch_id})
        for row in new_members:
            if row.hop_depth > 0:
                self._event(timestamp, "CHILD_WALLET_ADDED",
                            wallet=row.wallet_address, asset=row.asset.identifier,
                            context={"lineage_id": row.lineage_id,
                                     "hop_depth": row.hop_depth})
        child_wallets = {row.wallet_address for row in self.lineage_store.list_wallets()
                         if row.hop_depth > 0}
        for row in new_trades:
            if row.trade_type == "SELL" and row.wallet_address in child_wallets:
                self._event(timestamp, "DOWNSTREAM_SELL", wallet=row.wallet_address,
                            asset=row.target.asset.identifier, signature=row.tx_hash,
                            context={"event_id": row.event_id})
        new_attempts = self.market_watch_store.list_attempts()[before_attempts:]
        for row in new_attempts:
            if row["status"] == "SUCCESS":
                watch = self.market_watch_store.get(row["watch_id"])
                self._event(timestamp, "MARKET_OBSERVATION",
                            asset=None if watch is None else watch.asset.identifier,
                            context={"watch_id": row["watch_id"],
                                     "observation_id": row["resulting_shadow_observation_id"]})
        for (event_id, horizon), outcome in outcomes.items():
            key = (event_id, horizon)
            if (outcome.coverage_status != "INSUFFICIENT"
                    and key not in self._announced_outcomes):
                self._event(timestamp, "OUTCOME_EVALUABLE",
                            context={"event_id": event_id, "horizon_seconds": horizon})
                self._announced_outcomes.add(key)
        if cycle_rpc.rate_limits:
            self._event(timestamp, "RPC_RATE_LIMIT",
                        context={"count": cycle_rpc.rate_limits})
        for reason in errors:
            self._event(timestamp, "ERROR", context={"reason": reason})

        self._emit_phase("event_emission",
                         (time.monotonic_ns() - event_started) / 1_000_000,
                         new_trades=len(new_trades),
                         new_transfers=len(new_transfers), new_lineages=len(new_lineages),
                         new_members=len(new_members), new_watches=len(new_watches))
        state["cycle_count"] += 1
        state["error_count"] += len(errors)
        if not errors: state["last_successful_cycle_at_utc"] = timestamp
        self._measure("campaign_state_save", lambda: self.state_store.save(state))
        status = self._measure("status_construction_final_json", lambda: self.status(timestamp=timestamp, readiness=readiness,
                             unknown=unknown, rpc=cycle_rpc,
                             lineage_metrics=lineage_metrics,
                             market_cycle=market_cycle, fusion_result=fusion_result,
                             errors=errors, outcomes=outcomes,
                             prewatch_sync=prewatch_sync,
                             wallet_rpc_v6=wallet_rpc_v6))
        self._emit_phase("cycle_total", (time.monotonic_ns() - cycle_started) / 1_000_000,
                         rpc_calls=cycle_rpc.signature_calls + cycle_rpc.get_transaction_calls,
                         rpc_elapsed_ms=round(cycle_rpc.rpc_elapsed_ms, 3))
        return status

    def status(self, *, timestamp=None, readiness=None, unknown=0, rpc=None,
               lineage_metrics=None, market_cycle=None, fusion_result=None,
               errors=(), outcomes=None, prewatch_sync=None,
               wallet_rpc_v6=None):
        timestamp = timestamp or self.now(); state = self.state_store.load()
        trades = self.trade_store.query(); transfers = self.transfer_store.query()
        prices = self._prices()
        if readiness is None: readiness, outcomes = outcome_readiness(trades, prices, timestamp)
        market = self.market_watch_store.summary(now_utc=timestamp)
        market.update(market_watch_queue_metrics(
            self.market_watch_store.list_watches(state="ACTIVE"), timestamp))
        if prewatch_sync is None:
            coordinator = PreTradeCandidateCoordinatorV1(
                self.market_watch_store, policy=self.prewatch_policy)
            prewatch_metrics = {
                "prewatch_candidates_seen": 0, "prewatch_registered": 0,
                "prewatch_renewed": 0, "prewatch_unchanged": 0,
                "prewatch_capacity_rejected": 0,
                "prewatch_active": coordinator.active_count(),
                "registrations": [],
                "schema_version": "pretrade-candidate-sync/v1",
            }
        else:
            prewatch_metrics = prewatch_sync.to_dict()
        market["assets"] = [dict(row, asset_identifier=(
            None if row["asset_identifier"] is None
            else abbreviate_address(row["asset_identifier"])))
            for row in market["assets"]]
        lineages = self.lineage_store.list_lineages()
        children = self.lineage_store.list_wallets()
        root_wallets = {row.root_wallet for row in lineages}
        evaluations = []
        for row in lineages:
            try: evaluations.append(evaluate_live_lineage(
                row, self.trade_store, self.transfer_store, self.lineage_store))
            except ValueError: pass
        mixed = sum(node.inventory_status == "MIXED" for ev in evaluations for node in ev.nodes)
        ambiguous = sum(node.downstream_sell_attribution == "AMBIGUOUS"
                        for ev in evaluations for node in ev.nodes)
        downstream_nodes = [node for ev in evaluations for node in ev.nodes
                            if node.hop_depth > 0]
        downstream_wallets = {node.wallet_address for node in downstream_nodes}
        downstream_observed = sum(
            node.observed_canonical_sell_raw > 0 for node in downstream_nodes)
        downstream_strong = sum(
            node.downstream_sell_attribution == "STRONG" for node in downstream_nodes)
        downstream_ambiguous = sum(
            node.downstream_sell_attribution == "AMBIGUOUS" for node in downstream_nodes)
        counts = {kind: sum(row.trade_type == kind for row in trades) for kind in ("BUY", "SELL")}
        coverage = []
        for wallet in self.wallets:
            wallet_trades = [row for row in trades if row.wallet_address == wallet]
            wallet_lineages = [ev for ev in evaluations if ev.lineage.root_wallet == wallet]
            coverage.append(ProspectiveCampaignCoverageV1(
                wallet, len(wallet_trades),
                sum(any(outcomes.get((row.event_id, h)) is not None and
                        outcomes[(row.event_id, h)].anchor_observation_id is not None
                        for h in HORIZONS) for row in wallet_trades),
                *(sum(outcomes.get((row.event_id, h)) is not None and
                       outcomes[(row.event_id, h)].coverage_status != "INSUFFICIENT"
                       for row in wallet_trades) for h in HORIZONS),
                len(wallet_lineages),
                sum(bool(ev.edges) for ev in wallet_lineages),
                sum(ev.status.downstream_sold_raw_amount > 0 for ev in wallet_lineages)))
        now_dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        started = state["started_at_utc"]
        uptime = 0 if started is None else max(0, int((now_dt - datetime.fromisoformat(
            started.replace("Z", "+00:00"))).total_seconds()))
        if wallet_rpc_v6 is None and self.wallet_rpc_mode == "v6":
            wallet_rpc_v6 = self._last_wallet_rpc_v6
        wallet_rpc_status = None
        if self.wallet_rpc_mode == "v6":
            if wallet_rpc_v6 is not None:
                wallet_rpc_status = wallet_rpc_v6.to_dict()
            else:
                queue = self.wallet_rpc_store.backlog_metrics(now_utc=timestamp)
                generations = self.wallet_rpc_store.list_generations()
                queue["generations_open"] = sum(
                    item.state in {"SCANNING", "SEALED", "DRAINING"}
                    for item in generations)
                queue["generations_committable"] = sum(
                    self.wallet_rpc_store.generation_can_advance(item.generation_id)
                    for item in generations)
                wallet_rpc_status = {"queue": queue}
        return {
            "wallet_rpc_mode": self.wallet_rpc_mode,
            "wallet_rpc_mode_authority": (
                "LEGACY_ACTIVE" if self.wallet_rpc_mode_authority is None else
                self.wallet_rpc_mode_authority.authority().state),
            "campaign": {"uptime_seconds": uptime, **state, "degraded": bool(errors),
                         "errors": list(errors)},
            "seed_wallets": {"configured": len(self.wallets), "active": len(self.wallets),
                             "display": [abbreviate_address(x) for x in self.wallets]},
            "rpc": {"get_signatures_for_address": 0 if rpc is None else rpc.signature_calls,
                    "signatures_discovered": 0 if rpc is None else len(rpc.discovered_signatures),
                    "unique_signatures": 0 if rpc is None else len(rpc.discovered_signatures),
                    "get_transaction": 0 if rpc is None else rpc.get_transaction_calls,
                    "transaction_cache_hits": 0 if rpc is None else rpc.cache_hits,
                    "transaction_cache_misses": 0 if rpc is None else rpc.cache_misses,
                    "elapsed_ms": 0 if rpc is None else round(rpc.rpc_elapsed_ms, 3),
                    "max_call_ms": 0 if rpc is None else round(rpc.max_call_ms, 3),
                    "errors": 0 if rpc is None else rpc.errors,
                    "rate_limits": 0 if rpc is None else rpc.rate_limits},
            "trades": {"total": len(trades), "buy": counts["BUY"], "sell": counts["SELL"],
                       "unknown_detections": unknown},
            "targeted_market": {**market, "fused_snapshots": self.shadow.execute(
                "SELECT COUNT(*) FROM fused_v1_snapshots").fetchone()[0] if self.shadow.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fused_v1_snapshots'").fetchone() else 0,
                "valid_price_observations": len(prices)},
            "lineage": {"active_lineages": sum(
                            x.state in OBSERVABLE_LINEAGE_STATES for x in lineages),
                        "observable_lineages": sum(
                            x.state in OBSERVABLE_LINEAGE_STATES for x in lineages),
                        "ambiguous_lineages": sum(x.state == "AMBIGUOUS" for x in lineages),
                        "expired_lineages": sum(x.state == "EXPIRED" for x in lineages),
                        "watched_child_wallets": len({
                            x.wallet_address for x in children
                            if x.hop_depth > 0 and x.state in OBSERVABLE_WALLET_STATES}),
                        "canonical_transfers": len(transfers),
                        "recipients": len({x.destination_wallet for x in transfers}),
                        "direct_sells": sum(x.trade_type == "SELL" and x.wallet_address in root_wallets for x in trades),
                        "downstream_sells": sum(
                            x.trade_type == "SELL" and x.wallet_address in downstream_wallets
                            for x in trades),
                        "downstream_sells_observed": downstream_observed,
                        "downstream_sells_strong": downstream_strong,
                        "downstream_sells_ambiguous": downstream_ambiguous,
                        "mixed_inventory_nodes": mixed, "ambiguous_nodes": ambiguous},
            "outcomes": {str(h): readiness[h] for h in HORIZONS},
            "prewatch": prewatch_metrics,
            "coverage": [dict(row.to_dict(), wallet_address=abbreviate_address(
                row.wallet_address)) for row in coverage],
            "cycle": {
                "market": market_cycle,
                "market_heartbeat_seconds": max(
                    1,
                    min(15, self.market_watch_policy.cadence_seconds // 4),
                ),
                "lineage": None if lineage_metrics is None else lineage_metrics.to_dict(),
                "wallet_rpc_v6": wallet_rpc_status,
                "fusion": None if fusion_result is None else fusion_result.__dict__,
            },
        }


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command in ("once", "run", "status"):
        sub = subparsers.add_parser(command)
        sub.add_argument("--wallet", action="append", default=[])
        sub.add_argument("--wallet-file", type=Path)
        sub.add_argument("--wallet-registry", type=Path)
        sub.add_argument("--wallet-registry-chain", default="solana:mainnet")
        sub.add_argument("--quote-spl", action="append", default=[])
        sub.add_argument("--quote-native", action="store_true")
        sub.add_argument("--activity-db", type=Path, required=True)
        sub.add_argument("--trade-db", type=Path, required=True)
        sub.add_argument("--transfer-db", type=Path, required=True)
        sub.add_argument("--lineage-db", type=Path, required=True)
        sub.add_argument("--targeted-watch-db", type=Path, required=True)
        sub.add_argument("--shadow-db", type=Path, required=True)
        sub.add_argument("--campaign-state", type=Path, required=True)
        sub.add_argument("--campaign-log", type=Path, required=True)
        sub.add_argument("--phase-log", type=Path,
                         default=Path("data/runtime/wallet-intelligence-phases.jsonl"))
        sub.add_argument("--commitment", choices=("confirmed", "finalized"), default="confirmed")
        sub.add_argument("--market-provider", choices=("none", "gmgn-token-info"), default="none")
        sub.add_argument("--fusion-mode", choices=("external", "in-process"), default="external")
        sub.add_argument("--discovery-limit", type=int, default=20)
        sub.add_argument("--discovery-pages", type=int, default=10)
        sub.add_argument("--wallet-rpc-mode", choices=("legacy", "v6"),
                         default="legacy")
        sub.add_argument("--wallet-rpc-work-db", type=Path)
        sub.add_argument("--wallet-rpc-discovery-max-pages", type=int, default=2)
        sub.add_argument("--wallet-rpc-discovery-page-limit", type=int, default=100)
        sub.add_argument("--wallet-rpc-discovery-max-signatures", type=int,
                         default=200)
        sub.add_argument("--wallet-rpc-global-budget", type=int, default=20)
        sub.add_argument("--wallet-rpc-per-wallet-budget", type=int, default=5)
        sub.add_argument("--wallet-rpc-live-quota", type=int, default=12)
        sub.add_argument("--wallet-rpc-backlog-quota", type=int, default=8)
        sub.add_argument("--wallet-rpc-retry-base-seconds", type=int, default=30)
        sub.add_argument("--wallet-rpc-retry-max-seconds", type=int, default=3600)
        sub.add_argument("--wallet-rpc-functional-retry-base-seconds", type=int,
                         default=30)
        sub.add_argument("--wallet-rpc-functional-retry-max-seconds", type=int,
                         default=3600)
        sub.add_argument("--wallet-rpc-service-rounds", type=int, default=1)
        sub.add_argument(
            "--wallet-rpc-admission-low-water", type=int, default=20)
        sub.add_argument(
            "--wallet-rpc-admission-high-water", type=int, default=40)
        sub.add_argument(
            "--wallet-rpc-admission-throttled-page-depth", type=int,
            default=2)
        sub.add_argument("--poll-seconds", type=float, default=10.0)
        sub.add_argument("--backfill-limit", type=int)
        sub.add_argument("--rpc-url-env", default="SOLANA_RPC_URL")
        sub.add_argument("--rpc-min-interval", type=float, default=0.35)
        sub.add_argument("--market-cadence-seconds", type=int, default=60)
        sub.add_argument("--market-duration-seconds", type=int, default=2100)
        sub.add_argument("--market-max-active-watches", type=int, default=50)
        sub.add_argument("--market-max-attempts-per-cycle", type=int, default=5)
        sub.add_argument("--market-provider-min-interval", type=float, default=2.0)
        sub.add_argument("--prewatch-mode", choices=("none", "shadow-recent"),
                         default="none")
        sub.add_argument("--prewatch-limit", type=int, default=DEFAULT_CANDIDATE_LIMIT)
        sub.add_argument("--prewatch-lookback-seconds", type=int,
                         default=DEFAULT_LOOKBACK_SECONDS)
        sub.add_argument("--prewatch-duration-seconds", type=int,
                         default=DEFAULT_PREWATCH_DURATION_SECONDS)
        sub.add_argument("--prewatch-chain", default="solana:mainnet")
        sub.add_argument("--stop-file", type=Path)
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    writer_guard = None
    shadow = None
    campaign = None
    wallet_rpc_store = None
    wallet_rpc_mode_authority = None
    try:
        if (args.wallet_rpc_mode == "v6" and
                args.wallet_rpc_work_db is None):
            raise ValueError("V6 mode requires --wallet-rpc-work-db")
        if args.command in {"once", "run"}:
            writer_guard = ProspectiveCampaignWriterGuardV1(args.campaign_state)
            writer_guard.acquire()
        wallets = load_seed_wallets(
            args.wallet, args.wallet_file, args.wallet_registry,
            args.wallet_registry_chain)
        quote_policy = SolanaTradeDetectionPolicyV1.create(
            spl_mints=args.quote_spl, include_native=args.quote_native)
        authority_path = wallet_rpc_mode_authority_path(args.campaign_state)
        wallet_rpc_mode_authority = WalletRpcModeAuthorityStoreV1(
            authority_path, campaign_state_path=args.campaign_state)
        if args.wallet_rpc_mode == "legacy":
            wallet_rpc_mode_authority.initialize_pristine_legacy_authority(
                now_utc=utc_now())
            # This check happens before constructing the RPC client or opening
            # functional stores.  Removing the work-DB CLI argument therefore
            # cannot bypass an authoritative V6 manifest.
            assert_wallet_rpc_mode_selection(
                "legacy", wallet_rpc_mode_authority, None)
        market_watch_policy = TargetedMarketWatchPolicyV1(
            cadence_seconds=args.market_cadence_seconds,
            duration_seconds=args.market_duration_seconds,
            max_active_watches=args.market_max_active_watches,
            max_attempts_per_cycle=args.market_max_attempts_per_cycle)
        wallet_rpc_config = None
        if args.wallet_rpc_mode == "v6":
            wallet_rpc_store = WalletRpcCatchupStoreV1(args.wallet_rpc_work_db)
            wallet_rpc_config = WalletRpcPipelineConfigV1(
                discovery=WalletRpcDiscoveryBudgetV1(
                    max_pages=args.wallet_rpc_discovery_max_pages,
                    page_limit=args.wallet_rpc_discovery_page_limit,
                    max_signatures=args.wallet_rpc_discovery_max_signatures),
                hydration=WalletRpcHydrationBudgetV1(
                    global_rpc_budget=args.wallet_rpc_global_budget,
                    per_wallet_budget=args.wallet_rpc_per_wallet_budget,
                    live_quota=args.wallet_rpc_live_quota,
                    backlog_quota=args.wallet_rpc_backlog_quota,
                    retry_base_seconds=args.wallet_rpc_retry_base_seconds,
                    retry_max_seconds=args.wallet_rpc_retry_max_seconds),
                functional_retry=WalletRpcFunctionalRetryPolicyV1(
                    retry_base_seconds=
                    args.wallet_rpc_functional_retry_base_seconds,
                    retry_max_seconds=
                    args.wallet_rpc_functional_retry_max_seconds),
                service_rounds=args.wallet_rpc_service_rounds,
                admission=WalletRpcAdmissionPolicyV1(
                    args.wallet_rpc_admission_low_water,
                    args.wallet_rpc_admission_high_water,
                    args.wallet_rpc_admission_throttled_page_depth))
        assert_wallet_rpc_mode_selection(
            args.wallet_rpc_mode, wallet_rpc_mode_authority,
            wallet_rpc_store)
        shadow = open_shadow_v1(args.shadow_db)
        with (SolanaWalletActivityStoreV1(args.activity_db) as activity,
              CanonicalWalletTradeStoreV1(args.trade_db) as trades,
              CanonicalWalletAssetTransferStoreV1(args.transfer_db) as transfers,
              LiveTokenLineageWatchStoreV1(args.lineage_db) as lineages,
              TargetedMarketWatchStoreV1(args.targeted_watch_db) as watches):
            assert_wallet_rpc_mode_startup(
                args.wallet_rpc_mode, wallet_rpc_mode_authority,
                wallet_rpc_store, activity, trades, transfers, lineages,
                watches, wallets=wallets, commitment=args.commitment)
            rpc = SolanaWalletActivityRpcV1(
                os.getenv(args.rpc_url_env, "").strip() or DEFAULT_PUBLIC_RPC,
                min_interval=args.rpc_min_interval)
            provider = None
            if args.market_provider == "gmgn-token-info":
                from m3m3.ingestion.gmgn.targeted_market_watch_v1 import GMGNTokenInfoTargetedCollectorV1
                provider = GMGNTokenInfoTargetedCollectorV1(
                    shadow, min_interval=args.market_provider_min_interval)
            campaign = ProspectiveWalletIntelligenceCampaignV1(
                wallets=wallets, rpc=rpc, activity_store=activity,
                trade_store=trades, transfer_store=transfers,
                lineage_store=lineages, market_watch_store=watches,
                shadow_connection=shadow,
                state_store=ProspectiveCampaignStateStoreV1(
                    args.campaign_state, args.campaign_log),
                quote_policy=quote_policy, market_provider=provider,
                fusion_mode=args.fusion_mode,
                discovery_limit=args.discovery_limit,
                discovery_pages=args.discovery_pages,
                market_watch_policy=market_watch_policy,
                commitment=args.commitment,
                prewatch_mode=args.prewatch_mode,
                prewatch_limit=args.prewatch_limit,
                prewatch_lookback_seconds=args.prewatch_lookback_seconds,
                prewatch_duration_seconds=args.prewatch_duration_seconds,
                prewatch_chain=args.prewatch_chain,
                phase_log=args.phase_log,
                wallet_rpc_mode=args.wallet_rpc_mode,
                wallet_rpc_store=wallet_rpc_store,
                wallet_rpc_config=wallet_rpc_config,
                wallet_rpc_mode_authority=wallet_rpc_mode_authority,
                writer_guard=writer_guard)
            if args.command == "status":
                print(json.dumps(campaign.status(), sort_keys=True, separators=(",", ":")))
                return 0
            if not math.isfinite(args.poll_seconds) or args.poll_seconds < 1:
                raise ValueError("poll seconds must be finite and at least one")
            while True:
                if _stop_requested(args.stop_file):
                    return 0
                result = campaign.cycle(backfill_limit=args.backfill_limit)
                print(json.dumps(result, sort_keys=True, separators=(",", ":")), flush=True)
                if args.command == "once":
                    return 0
                if _sleep_with_stop_check(
                    args.poll_seconds,
                    stop_file=args.stop_file,
                ):
                    return 0
    except CampaignAlreadyRunningError as exc:
        print(json.dumps({"status": "rejected", "reason": "CAMPAIGN_ALREADY_RUNNING",
                          "pid": exc.pid}, sort_keys=True, separators=(",", ":")))
        return 2
    except KeyboardInterrupt:
        return 130
    except Exception:
        print('{"status":"rejected","reason":"invalid campaign configuration or evidence; details omitted"}')
        return 2
    finally:
        if writer_guard is not None and writer_guard.acquired:
            try:
                if campaign is not None:
                    state = campaign.state_store.load()
                    state["stopped_at_utc"] = utc_now()
                    campaign.state_store.save(state)
            finally:
                writer_guard.release()
        if shadow is not None:
            shadow.close()
        if wallet_rpc_store is not None:
            wallet_rpc_store.close()
        if wallet_rpc_mode_authority is not None:
            wallet_rpc_mode_authority.close()


if __name__ == "__main__":
    raise SystemExit(main())
