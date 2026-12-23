"""Restart-safe functional processing for hydrated wallet RPC obligations V6.4.

This isolated stage performs no discovery, scheduling, RPC, heartbeat, cursor
projection, Fusion, risk, or execution work.  It applies the existing canonical
wallet-activity, seed-trade, and lineage processors to validated in-memory
transaction evidence.  Each queue obligation is marked DONE only after every
effect required by that obligation has committed.

Functional stores and the queue database cannot share one SQLite transaction.
The contract is deliberately at-least-once: effects commit first, then DONE is
written.  A crash in between replays deterministic identities on restart.
"""
from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import sqlite3

from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import (
    CHAIN, SolanaTransactionEvidenceV1,
)
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.solana.live_trade_v1 import (
    process_solana_live_trade_evidence,
)
from m3m3.ingestion.solana.wallet_activity_v1 import (
    observe_solana_wallet_activity,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydratedTransactionV1,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcCatchupStoreV1,
    wallet_rpc_chronology_key,
    wallet_rpc_lineage_head_ids,
)
from m3m3.wallet_intelligence.downstream_token_flow_v1 import (
    LineageWatchPolicyV1,
)
from m3m3.wallet_intelligence.live_lineage_v1 import (
    process_live_lineage_evidence,
)


KIND_ORDER = {"ACTIVITY": 0, "SEED_TRADE": 1, "LINEAGE": 2}


def _now_utc():
    return datetime.now(timezone.utc).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _positive_int(value, name):
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


@dataclass(frozen=True)
class WalletRpcFunctionalRetryPolicyV1:
    retry_base_seconds: int = 30
    retry_max_seconds: int = 3600

    def __post_init__(self):
        _positive_int(self.retry_base_seconds, "functional retry base seconds")
        _positive_int(self.retry_max_seconds, "functional retry maximum seconds")
        if self.retry_base_seconds > self.retry_max_seconds:
            raise ValueError("functional retry base cannot exceed maximum")


@dataclass(frozen=True)
class WalletRpcObligationProcessingResultV1:
    obligation_id: str
    kind: str
    signature: str
    status: str
    error_code: str | None = None
    functional_status: str | None = None


@dataclass(frozen=True)
class WalletRpcProcessingResultV1:
    obligations_attempted: int
    obligations_done: int
    obligations_retry: int
    obligations_blocked: int
    obligations_deferred: int
    activity_processed: int
    seed_processed: int
    lineage_processed: int
    observations_written: int
    trades_written: int
    transfers_written: int
    lineages_created: int
    lineage_members_added: int
    balances_written: int
    market_watches_registered: int
    replayed_effects: int
    functional_errors: int
    obligation_results: tuple[WalletRpcObligationProcessingResultV1, ...]

    def metrics_dict(self):
        return {
            key: value for key, value in self.__dict__.items()
            if key != "obligation_results"
        }


class WalletRpcFunctionalTransientError(RuntimeError):
    """A functional effect is incomplete but may succeed on retry."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


class WalletRpcFunctionalContradictionError(ValueError):
    """Validated evidence or deterministic persisted state contradicts work."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


def _retry_timestamp(now, previous_attempts, policy):
    parsed = datetime.fromisoformat(now.replace("Z", "+00:00"))
    delay = min(
        policy.retry_max_seconds,
        policy.retry_base_seconds * (2 ** min(previous_attempts, 30)),
    )
    return (parsed + timedelta(seconds=delay)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _error_classification(error):
    if isinstance(error, WalletRpcFunctionalContradictionError):
        return "BLOCKED", error.code
    if isinstance(error, WalletRpcFunctionalTransientError):
        return "RETRY", error.code
    if isinstance(error, sqlite3.IntegrityError):
        return "BLOCKED", "FUNCTIONAL_IDENTITY_CONTRADICTION"
    if isinstance(error, ValueError):
        return "BLOCKED", "FUNCTIONAL_EVIDENCE_CONTRADICTION"
    if isinstance(error, LookupError):
        return "RETRY", "FUNCTIONAL_DEPENDENCY_UNAVAILABLE"
    if isinstance(error, sqlite3.OperationalError):
        return "RETRY", "FUNCTIONAL_SQLITE_TRANSIENT"
    return "RETRY", "FUNCTIONAL_EFFECT_FAILED"


def _validate_hydrated(value):
    if not isinstance(value, WalletRpcHydratedTransactionV1):
        raise ValueError("validated hydrated transactions required")
    if value.chain != CHAIN:
        raise ValueError("only canonical Solana hydration is supported")
    if not isinstance(value.evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated transaction evidence required")
    if (value.evidence.chain != value.chain or
            value.evidence.signature != value.signature or
            value.evidence.slot != value.slot):
        raise ValueError("hydrated evidence contradicts selected signature")
    utc_timestamp(value.hydrated_at_utc)


def _observation_for(
        obligation, evidence, hydrated_at_utc, activity_store, cache):
    key = (
        obligation.chain, obligation.commitment, obligation.signature,
        obligation.wallet_address,
    )
    if key in cache:
        return cache[key]
    existing = activity_store.get_observation(
        chain=obligation.chain,
        wallet_address=obligation.wallet_address,
        signature=obligation.signature)
    if existing is not None:
        if (existing.slot != evidence.slot or
                existing.commitment != obligation.commitment or
                existing.raw_evidence_hash != evidence.raw_evidence_hash):
            raise WalletRpcFunctionalContradictionError(
                "ACTIVITY_EVIDENCE_CONTRADICTION")
        cache[key] = existing
        return existing
    # Legacy observed_at is the time getTransaction evidence is observed, not
    # its block time and not a later V6.4 processing clock.  A restart without
    # raw evidence re-fetches and therefore establishes a new observation time
    # unless an earlier activity row already made the original one durable.
    observation = observe_solana_wallet_activity(
        evidence, obligation.wallet_address,
        commitment=obligation.commitment,
        observed_at_utc=hydrated_at_utc)
    cache[key] = observation
    return observation


def _lineage_admission_is_durable(store, obligation, lineage):
    """Validate the V6 admission envelope independently of current lifecycle.

    A lineage generation opened no later than ``expires_at`` owns its complete
    bounded range even if later pages and effects drain after expiration.
    This never authorizes a generation opened after the watch window closed.
    """
    generation = store.get_generation(obligation.generation_id)
    stream = store.get_stream(obligation.stream_id)
    if generation is None or stream is None:
        raise WalletRpcFunctionalContradictionError(
            "LINEAGE_ADMISSION_STATE_MISSING")
    lineage_stream_scope_matches = (
        stream.purpose in {"LINEAGE_BOOTSTRAP", "LINEAGE_LIVE"} and
        stream.scope_key == obligation.scope_key)
    shared_seed_scope = stream.purpose == "SEED"
    if (generation.stream_id != stream.stream_id or
            not (lineage_stream_scope_matches or shared_seed_scope) or
            obligation.scope_key != lineage.lineage_id):
        raise WalletRpcFunctionalContradictionError(
            "LINEAGE_ADMISSION_SCOPE_CONTRADICTION")
    if generation.created_at_utc > lineage.expires_at_utc:
        raise WalletRpcFunctionalContradictionError(
            "LINEAGE_ADMISSION_AFTER_EXPIRY")
    return True


def process_wallet_rpc_hydrated_once(
        hydrated_transactions, store, *, activity_store, trade_store,
        quote_policy, transfer_store=None, lineage_store=None,
        market_watch_store=None,
        market_watch_policy=TargetedMarketWatchPolicyV1(),
        lineage_watch_policy=LineageWatchPolicyV1(),
        retry_policy=WalletRpcFunctionalRetryPolicyV1(),
        semantic_observation_times=None,
        semantic_chronology_order=None,
        now=_now_utc, before_effect_callback=None,
        before_done_callback=None):
    """Apply one in-memory hydrated batch and complete obligations separately."""
    hydrated_transactions = tuple(hydrated_transactions)
    if not isinstance(store, WalletRpcCatchupStoreV1):
        raise ValueError("wallet RPC catch-up store required")
    if not isinstance(quote_policy, SolanaTradeDetectionPolicyV1):
        raise ValueError("validated trade detection policy required")
    if not isinstance(market_watch_policy, TargetedMarketWatchPolicyV1):
        raise ValueError("validated market watch policy required")
    if not isinstance(lineage_watch_policy, LineageWatchPolicyV1):
        raise ValueError("validated lineage policy required")
    if not isinstance(retry_policy, WalletRpcFunctionalRetryPolicyV1):
        raise ValueError("validated functional retry policy required")
    if not callable(now):
        raise ValueError("UTC clock callable required")
    if semantic_observation_times is None:
        semantic_observation_times = {}
    if not isinstance(semantic_observation_times, dict):
        raise ValueError("semantic observation times must be a mapping")
    semantic_observation_times = {
        tuple(key): utc_timestamp(value)
        for key, value in semantic_observation_times.items()
    }
    if any(len(key) != 2 for key in semantic_observation_times):
        raise ValueError(
            "semantic observation time keys must be wallet/signature pairs")
    if semantic_chronology_order is None:
        semantic_chronology_order = {}
    if not isinstance(semantic_chronology_order, dict):
        raise ValueError("semantic chronology order must be a mapping")
    for callback, name in (
            (before_effect_callback, "before-effect callback"),
            (before_done_callback, "before-DONE callback")):
        if callback is not None and not callable(callback):
            raise ValueError(f"{name} must be callable or None")
    for hydrated in hydrated_transactions:
        _validate_hydrated(hydrated)

    functional_stores = {
        role: functional_store for role, functional_store in (
            ("activity", activity_store), ("trades", trade_store),
            ("transfers", transfer_store), ("lineage", lineage_store),
            ("market_watch", market_watch_store),
        ) if functional_store is not None
    }
    store.validate_required_functional_receipts(functional_stores)

    store.block_lineage_slot_regressions(now_utc=utc_timestamp(now()))

    counters = {
        "obligations_attempted": 0,
        "obligations_done": 0,
        "obligations_retry": 0,
        "obligations_blocked": 0,
        "obligations_deferred": 0,
        "activity_processed": 0,
        "seed_processed": 0,
        "lineage_processed": 0,
        "observations_written": 0,
        "trades_written": 0,
        "transfers_written": 0,
        "lineages_created": 0,
        "lineage_members_added": 0,
        "balances_written": 0,
        "market_watches_registered": 0,
        "replayed_effects": 0,
        "functional_errors": 0,
    }
    results = []
    observation_cache = {}

    hydration_rows = {
        row.obligation_id: row for row in store.list_hydration_obligations()
    }
    work = []
    seen_obligation_ids = set()
    for hydrated in hydrated_transactions:
        for obligation_id in hydrated.obligation_ids:
            durable = store.get_obligation(obligation_id)
            if durable is None:
                raise ValueError("hydrated transaction names unknown obligation")
            if durable.state in {"DONE", "BLOCKED"}:
                continue
            row = hydration_rows.get(obligation_id)
            if row is None:
                raise ValueError(
                    "pending obligation is absent from processing state")
            if obligation_id not in seen_obligation_ids:
                seen_obligation_ids.add(obligation_id)
                work.append((hydrated, row))
    # The kind order is significant only within the same chronological fact.
    # Activity creates a stable observed timestamp first; seed and lineage
    # obligations remain independent and are still completed one by one.
    def processing_key(pair):
        row = pair[1]
        chronology = wallet_rpc_chronology_key(row)
        if row.obligation_id in semantic_chronology_order:
            return ((0, semantic_chronology_order[row.obligation_id]),
                    *chronology[:-1], KIND_ORDER[row.kind], chronology[-1])
        # Preserve the pre-v2 processing order byte-for-byte when no durable
        # chronology override applies.  In particular, kind order must remain
        # ahead of the hash-derived obligation identity for shared signatures.
        return ((1,), *chronology[:-1],
                KIND_ORDER[row.kind], chronology[-1])
    work.sort(key=processing_key)

    for hydrated, scheduled in work:
        obligation = store.get_obligation(scheduled.obligation_id)
        if obligation is None or obligation.state in {"DONE", "BLOCKED"}:
            continue
        attempt_at = utc_timestamp(now())
        if (obligation.state == "RETRY_WAIT" and
                obligation.next_attempt_at_utc > attempt_at):
            counters["obligations_deferred"] += 1
            results.append(WalletRpcObligationProcessingResultV1(
                obligation.obligation_id, obligation.kind,
                obligation.signature, "DEFERRED", obligation.last_error_code))
            continue
        if obligation.state == "RETRY_WAIT":
            store.release_obligation_retry(
                obligation.obligation_id, now_utc=attempt_at)
            obligation = store.get_obligation(obligation.obligation_id)

        if obligation.kind == "LINEAGE":
            heads = wallet_rpc_lineage_head_ids(
                store.list_hydration_obligations())
            if obligation.obligation_id not in heads:
                counters["obligations_deferred"] += 1
                results.append(WalletRpcObligationProcessingResultV1(
                    obligation.obligation_id, obligation.kind,
                    obligation.signature, "DEFERRED",
                    "LINEAGE_PREDECESSOR_PENDING"))
                continue

        counters["obligations_attempted"] += 1
        functional_status = None
        required_receipts = ()
        try:
            if (obligation.chain != hydrated.chain or
                    obligation.commitment != hydrated.commitment or
                    obligation.signature != hydrated.signature or
                    obligation.obligation_id not in hydrated.obligation_ids or
                    obligation.wallet_address not in
                    hydrated.wallet_addresses):
                raise WalletRpcFunctionalContradictionError(
                    "HYDRATION_OBLIGATION_CONTRADICTION")
            evidence = hydrated.evidence
            if before_effect_callback is not None:
                before_effect_callback(obligation, evidence)
            captures = []
            with ExitStack() as receipt_stack:
                for functional_store in functional_stores.values():
                    capture = getattr(
                        functional_store,
                        "capture_functional_effect_receipts", None)
                    if capture is not None:
                        captures.append(receipt_stack.enter_context(capture()))

                if obligation.kind == "ACTIVITY":
                    observation = _observation_for(
                        obligation, evidence,
                        semantic_observation_times.get(
                            (obligation.wallet_address,
                             obligation.signature),
                            hydrated.hydrated_at_utc),
                        activity_store, observation_cache)
                    existing = activity_store.get_observation(
                        chain=obligation.chain,
                        wallet_address=obligation.wallet_address,
                        signature=obligation.signature)
                    activity_store.append_observations((observation,))
                    counters["activity_processed"] += 1
                    functional_status = "OBSERVED"
                    if existing is None:
                        counters["observations_written"] += 1
                    else:
                        counters["replayed_effects"] += 1

                elif obligation.kind == "SEED_TRADE":
                    observation = _observation_for(
                        obligation, evidence,
                        semantic_observation_times.get(
                            (obligation.wallet_address,
                             obligation.signature),
                            hydrated.hydrated_at_utc),
                        activity_store, observation_cache)
                    processed = process_solana_live_trade_evidence(
                        evidence, observation, trade_store,
                        policy=quote_policy,
                        market_watch_store=market_watch_store,
                        market_watch_policy=market_watch_policy,
                        lineage_watch_store=lineage_store,
                        lineage_watch_policy=lineage_watch_policy)
                    counters["seed_processed"] += 1
                    functional_status = processed.detection.status
                    counters["trades_written"] += int(processed.trade_written)
                    counters["market_watches_registered"] += int(
                        processed.market_watch_registered)
                    counters["lineages_created"] += int(
                        processed.lineage_created)
                    counters["lineage_members_added"] += int(
                        processed.lineage_created)
                    counters["replayed_effects"] += sum((
                        int(processed.trade_replayed),
                        int(processed.market_watch_replayed),
                        int(processed.lineage_replayed),
                    ))
                    if processed.market_watch_errors:
                        if processed.market_watch_contradiction:
                            raise WalletRpcFunctionalContradictionError(
                                "FUNCTIONAL_MARKET_WATCH_CONTRADICTION")
                        raise WalletRpcFunctionalTransientError(
                            "FUNCTIONAL_MARKET_WATCH_RETRY")
                    if processed.lineage_watch_errors:
                        if processed.lineage_watch_contradiction:
                            raise WalletRpcFunctionalContradictionError(
                                "FUNCTIONAL_LINEAGE_ROOT_CONTRADICTION")
                        raise WalletRpcFunctionalTransientError(
                            "FUNCTIONAL_LINEAGE_ROOT_RETRY")

                elif obligation.kind == "LINEAGE":
                    if transfer_store is None or lineage_store is None:
                        raise WalletRpcFunctionalTransientError(
                            "FUNCTIONAL_LINEAGE_STORES_UNAVAILABLE")
                    lineage = lineage_store.get_lineage(obligation.scope_key)
                    if lineage is None:
                        raise WalletRpcFunctionalContradictionError(
                            "FUNCTIONAL_LINEAGE_SCOPE_UNKNOWN")
                    admitted_before_expiry = _lineage_admission_is_durable(
                        store, obligation, lineage)
                    processed = process_live_lineage_evidence(
                        evidence, wallet=obligation.wallet_address,
                        lineage_id=obligation.scope_key,
                        trade_store=trade_store,
                        transfer_store=transfer_store,
                        lineage_store=lineage_store,
                        quote_policy=quote_policy,
                        observed_at_utc=obligation.discovered_at_utc,
                        market_watch_store=market_watch_store,
                        market_watch_policy=market_watch_policy,
                        evaluate_after=True,
                        admitted_before_expiry=admitted_before_expiry)
                    counters["lineage_processed"] += 1
                    functional_status = (
                        processed.skip_reason if processed.skipped else
                        "PROCESSED")
                    counters["trades_written"] += \
                        processed.canonical_trades_written
                    counters["transfers_written"] += \
                        processed.canonical_transfers_written
                    counters["lineage_members_added"] += processed.children_added
                    counters["balances_written"] += processed.balances_written
                    counters["market_watches_registered"] += \
                        processed.market_watches_registered
                    counters["replayed_effects"] += processed.replayed_effects
                    if processed.market_watch_errors:
                        if processed.market_watch_contradiction:
                            raise WalletRpcFunctionalContradictionError(
                                "FUNCTIONAL_MARKET_WATCH_CONTRADICTION")
                        raise WalletRpcFunctionalTransientError(
                            "FUNCTIONAL_MARKET_WATCH_RETRY")
                else:
                    raise WalletRpcFunctionalContradictionError(
                        "UNSUPPORTED_FUNCTIONAL_OBLIGATION")
            required_receipts = tuple(
                receipt for capture in captures for receipt in capture)
            if obligation.kind == "LINEAGE":
                recovered = store.matching_functional_receipts_for_obligation(
                    functional_stores,
                    obligation_id=obligation.obligation_id)
                required_receipts = tuple(dict.fromkeys((
                    *required_receipts, *recovered)))
        except Exception as error:
            counters["functional_errors"] += 1
            action, code = _error_classification(error)
            if action == "BLOCKED":
                store.mark_obligation_blocked(
                    obligation.obligation_id, now_utc=attempt_at,
                    error_code=code)
                counters["obligations_blocked"] += 1
                status = "BLOCKED"
            else:
                retry_at = _retry_timestamp(
                    attempt_at, obligation.attempt_count, retry_policy)
                store.mark_obligation_retry(
                    obligation.obligation_id, now_utc=attempt_at,
                    next_attempt_at_utc=retry_at, error_code=code)
                counters["obligations_retry"] += 1
                status = "RETRY_WAIT"
            results.append(WalletRpcObligationProcessingResultV1(
                obligation.obligation_id, obligation.kind,
                obligation.signature, status, code, functional_status))
            continue

        if functional_status is None:
            raise WalletRpcFunctionalContradictionError(
                "FUNCTIONAL_COMPLETION_CODE_MISSING")
        if before_done_callback is not None:
            before_done_callback(obligation, hydrated.evidence)
        store.mark_obligation_done(
            obligation.obligation_id, now_utc=utc_timestamp(now()),
            completion_code=functional_status,
            required_receipts=required_receipts)
        counters["obligations_done"] += 1
        results.append(WalletRpcObligationProcessingResultV1(
            obligation.obligation_id, obligation.kind,
            obligation.signature, "DONE", None, functional_status))

    return WalletRpcProcessingResultV1(
        **counters, obligation_results=tuple(results))
