"""Opt-in orchestration of the bounded Wallet RPC V6 stages.

This module owns orchestration only.  Discovery, hydration, functional
processing, and canonical stores retain their existing contracts.  The V6
queue is authoritative; the legacy activity cursor is a compatibility
projection written only after a contiguous generation is committed.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from time import monotonic_ns

from m3m3.events.live_downstream_lineage_v1 import (
    OBSERVABLE_LINEAGE_STATES, OBSERVABLE_WALLET_STATES,
)
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchPolicyV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    BOOTSTRAP_BOUNDED_HISTORY,
    BOOTSTRAP_FROM_NOW,
    WalletRpcDiscoveryBudgetV1,
    discover_wallet_rpc_signatures_once,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydrationBudgetV1,
    hydrate_wallet_rpc_once,
)
from m3m3.ingestion.solana.wallet_rpc_processing_v1 import (
    WalletRpcFunctionalRetryPolicyV1,
    process_wallet_rpc_hydrated_once,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcAdmissionStateV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcObligationSpecV1,
)
from m3m3.wallet_intelligence.downstream_token_flow_v1 import LineageWatchPolicyV1
from m3m3.wallet_intelligence.live_lineage_v1 import (
    LiveLineageCycleMetricsV1,
    evaluate_live_lineages_once,
    expire_live_lineages_once,
)


DISCOVERY_SCHEDULER_KEY = "wallet-rpc-discovery-v1"
DISCOVERY_SCHEDULER_VERSION = "m3m3-wallet-rpc-discovery-scheduler/v1"


class WalletRpcAdmissionInvariantError(WalletRpcCatchupStateError):
    """An impossible admission decision would make discovery unsafe."""


@dataclass(frozen=True)
class WalletRpcAdmissionPolicyV1:
    low_water_mark: int = 20
    high_water_mark: int = 40
    throttled_page_depth: int = 2

    def __post_init__(self):
        for name in (
                "low_water_mark", "high_water_mark",
                "throttled_page_depth"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(
                    f"admission {name.replace('_', ' ')} must be a "
                    "positive integer")
        if self.high_water_mark <= self.low_water_mark:
            raise ValueError(
                "admission high water mark must exceed low water mark")


@dataclass(frozen=True)
class WalletRpcPipelineConfigV1:
    discovery: WalletRpcDiscoveryBudgetV1
    hydration: WalletRpcHydrationBudgetV1
    functional_retry: WalletRpcFunctionalRetryPolicyV1 = \
        WalletRpcFunctionalRetryPolicyV1()
    service_rounds: int = 1
    admission: WalletRpcAdmissionPolicyV1 = WalletRpcAdmissionPolicyV1()

    def __post_init__(self):
        if not isinstance(self.discovery, WalletRpcDiscoveryBudgetV1):
            raise ValueError("validated discovery budget required")
        if not isinstance(self.hydration, WalletRpcHydrationBudgetV1):
            raise ValueError("validated hydration budget required")
        if not isinstance(
                self.functional_retry, WalletRpcFunctionalRetryPolicyV1):
            raise ValueError("validated functional retry policy required")
        if type(self.service_rounds) is not int or self.service_rounds < 1:
            raise ValueError("service rounds must be a positive integer")
        if not isinstance(self.admission, WalletRpcAdmissionPolicyV1):
            raise ValueError("validated admission policy required")


@dataclass(frozen=True)
class LegacyCursorProjectionResultV1:
    stream_id: str
    wallet_address: str
    action: str
    signature: str | None
    slot: int | None


@dataclass(frozen=True)
class WalletRpcPipelineResultV1:
    discovery: dict
    hydration: dict
    processing: dict
    queue: dict
    cursor: dict
    lineage: LiveLineageCycleMetricsV1
    timings_ms: dict
    errors: tuple[str, ...]

    def to_dict(self):
        return {
            "discovery": dict(self.discovery),
            "hydration": dict(self.hydration),
            "processing": dict(self.processing),
            "queue": dict(self.queue),
            "cursor": dict(self.cursor),
            "lineage": self.lineage.to_dict(),
            "timings_ms": dict(self.timings_ms),
            "errors": list(self.errors),
        }


@dataclass(frozen=True)
class _DiscoveryTaskV1:
    wallet: str
    purpose: str
    scope_key: str
    obligations: tuple[WalletRpcObligationSpecV1, ...]
    legacy_cursor: SolanaWalletActivityCursorV1 | None
    bootstrap_policy: str
    boundary_slot: int | None = None
    boundary_time_utc: str | None = None


def _elapsed_ms(started):
    return round((monotonic_ns() - started) / 1_000_000, 3)


def _utc_epoch(value):
    return datetime.fromisoformat(
        utc_timestamp(value).replace("Z", "+00:00")).timestamp()


def _wallet_admission_state(
        store, wallet, policy, *, normal_page_depth, now_utc, persist=True,
        transition_prior=None):
    metrics = store.wallet_admission_metrics(wallet, now_utc=now_utc)
    pending = metrics["admitted_pending"]
    durable_prior = store.get_admission_state(wallet)
    prior = transition_prior or durable_prior
    if pending >= policy.high_water_mark:
        admission_state = "PAUSED"
        page_depth = 0
    elif (prior is not None and prior.admission_state == "PAUSED" and
          pending >= policy.low_water_mark):
        admission_state = "PAUSED"
        page_depth = 0
    elif pending >= policy.low_water_mark:
        admission_state = "THROTTLED"
        page_depth = min(normal_page_depth, policy.throttled_page_depth)
    else:
        admission_state = "NORMAL"
        page_depth = normal_page_depth

    pause_count = 0
    throttle_count = 0
    seconds_paused = 0.0
    arrival_rate = 0.0
    completion_rate = 0.0
    if prior is not None:
        if (prior.low_water_mark != policy.low_water_mark or
                prior.high_water_mark != policy.high_water_mark):
            raise WalletRpcCatchupStateError(
                "durable admission watermarks contradict runtime policy")
        pause_count = prior.pause_count
        throttle_count = prior.throttle_count
        seconds_paused = prior.seconds_paused
        arrival_rate = prior.arrival_rate
        completion_rate = prior.completion_rate
    if durable_prior is not None:
        elapsed = _utc_epoch(now_utc) - _utc_epoch(
            durable_prior.observed_at_utc)
        if elapsed < 0:
            raise WalletRpcCatchupStateError(
                "admission clock precedes durable state")
        admitted_delta = (
            metrics["admitted_total"] - durable_prior.admitted_total)
        completed_delta = (
            metrics["completed_total"] - durable_prior.completed_total)
        if admitted_delta < 0 or completed_delta < 0:
            raise WalletRpcCatchupStateError(
                "durable admission counters regressed")
        if elapsed > 0:
            arrival_rate = admitted_delta / elapsed
            completion_rate = completed_delta / elapsed
            if (transition_prior is None and
                    durable_prior.admission_state == "PAUSED"):
                seconds_paused += elapsed
    if admission_state == "PAUSED" and (
            prior is None or prior.admission_state != "PAUSED"):
        pause_count += 1
    if admission_state == "THROTTLED" and (
            prior is None or prior.admission_state != "THROTTLED"):
        throttle_count += 1

    state = WalletRpcAdmissionStateV1(
        wallet_address=wallet,
        admission_state=admission_state,
        arrival_rate=round(arrival_rate, 6),
        completion_rate=round(completion_rate, 6),
        pause_count=pause_count,
        throttle_count=throttle_count,
        seconds_paused=round(seconds_paused, 6),
        low_water_mark=policy.low_water_mark,
        high_water_mark=policy.high_water_mark,
        discovery_page_depth=page_depth,
        observed_at_utc=now_utc,
        **metrics)
    return store.save_admission_state(state) if persist else state


def _admission_summary(states):
    states = tuple(states)
    per_wallet = {
        item.wallet_address: item.to_dict() for item in states}
    return {
        "per_wallet": per_wallet,
        "wallets_paused": sum(
            item.admission_state == "PAUSED" for item in states),
        "wallets_throttled": sum(
            item.admission_state == "THROTTLED" for item in states),
        "max_wallet_pressure": max(
            (item.admitted_pending for item in states), default=0),
    }


def _pending_lineage_causal_scopes(
        store, lineage_store, *, commitment,
        semantic_chronology_order=None):
    """Return scopes whose durable LINEAGE work must precede global effects.

    The hydration scheduler exposes every non-DONE obligation, including
    chronological successors, retry rows, and eligible heads that were not
    admitted by the current cycle budget.  A newly created lineage is also
    fenced until each active member has completed its scoped bootstrap; its
    first causal obligations do not exist before the following discovery
    phase.  Either condition is a causal frontier: global evaluation must not
    claim a transition before durable work can preserve its provenance.
    """
    pending = store.list_hydration_obligations()
    if semantic_chronology_order:
        missing = tuple(
            row.obligation_id for row in pending
            if row.obligation_id not in semantic_chronology_order)
        completed = store.list_obligations(states=("DONE",))
        missing += tuple(
            row.obligation_id for row in completed
            if row.obligation_id not in semantic_chronology_order)
        if missing:
            raise ValueError(
                "durable chronology is missing a lineage frontier obligation")
        # Chronology replay restores all later obligations before processing
        # begins.  Only rows already admitted by the durable live phase being
        # reproduced existed from that phase's perspective.  A future
        # pre-restored row must not suppress a genuine global effect, while an
        # already-discovered causal row must continue to guard its provenance.
        reproduced_frontier = max((
            semantic_chronology_order[row.obligation_id]
            for row in completed), default=None)
        if reproduced_frontier is None:
            causal_pending = pending
        else:
            reproduced_at_utc = reproduced_frontier[0]
            if not isinstance(reproduced_at_utc, str) or not reproduced_at_utc:
                raise ValueError(
                    "durable chronology frontier requires a UTC timestamp")
            causal_pending = tuple(
                row for row in pending
                if row.discovered_at_utc <= reproduced_at_utc)
    else:
        causal_pending = pending
    scopes = {
        (row.chain, row.scope_key)
        for row in causal_pending
        if row.kind == "LINEAGE"}
    observable = {
        lineage.lineage_id for lineage in lineage_store.list_lineages()
        if lineage.state in OBSERVABLE_LINEAGE_STATES}
    for member in lineage_store.list_wallets():
        if (member.state not in OBSERVABLE_WALLET_STATES or
                member.lineage_id not in observable):
            continue
        bootstrap_id = store.stream_id(
            member.chain, member.wallet_address, commitment,
            "LINEAGE_BOOTSTRAP", member.lineage_id)
        bootstrap = store.get_stream(bootstrap_id)
        if ((bootstrap is None and not member.bootstrap_complete) or
                (bootstrap is not None and
                 not store.lineage_bootstrap_can_handoff(bootstrap_id))):
            scopes.add((member.chain, member.lineage_id))
    return frozenset(scopes)


def _seed_obligations(wallet, lane):
    return (
        WalletRpcObligationSpecV1("ACTIVITY", wallet, lane),
        WalletRpcObligationSpecV1(
            "SEED_TRADE", f"seed:{wallet}", lane),
    )


def _lineage_obligations(wallet, lineage_id, lane):
    return (
        WalletRpcObligationSpecV1("ACTIVITY", wallet, lane),
        WalletRpcObligationSpecV1("LINEAGE", lineage_id, lane),
    )


def project_v6_processed_watermark_to_legacy_cursor(
        store, activity_store, *, stream_id, now_utc,
        maintenance_authority, functional_stores=None):
    """Idempotently project one authoritative V6 watermark.

    A differing legacy cursor is accepted as behind only when the V6 generation
    chain proves it is a prior contiguous boundary.  Slot comparison alone is
    intentionally insufficient because same-slot signatures have provider
    order that slots cannot express.
    """
    if not isinstance(store, WalletRpcCatchupStoreV1):
        raise ValueError("wallet RPC catch-up store required")
    store.require_maintenance_authority(maintenance_authority)
    stream = store.get_stream(stream_id)
    if stream is None:
        raise ValueError("unknown V6 discovery stream")
    required_receipts = store.required_functional_receipts(
        stream_id=stream_id)
    if required_receipts and functional_stores is None:
        raise WalletRpcCatchupStateError(
            "FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE: projection "
            "requires all bound functional stores")
    if functional_stores is not None:
        store.validate_required_functional_receipts(
            functional_stores, stream_id=stream_id)
    target_signature = stream.processed_high_signature
    target_slot = stream.processed_high_slot
    if target_signature is None:
        return LegacyCursorProjectionResultV1(
            stream_id, stream.wallet_address, "UNCHANGED", None, None)
    if not store.processed_watermark_is_authoritative(stream_id):
        return LegacyCursorProjectionResultV1(
            stream_id, stream.wallet_address, "WITHHELD_UNVERIFIED",
            target_signature, target_slot)
    current = activity_store.get_cursor(
        chain=stream.chain, wallet_address=stream.wallet_address,
        commitment=stream.commitment)
    if current is not None and current.newest_seen_signature == target_signature:
        if current.newest_seen_slot != target_slot:
            raise WalletRpcCatchupStateError(
                "legacy cursor slot contradicts V6 processed watermark")
        return LegacyCursorProjectionResultV1(
            stream_id, stream.wallet_address, "UNCHANGED",
            target_signature, target_slot)

    if current is not None:
        committed = store.list_generations(
            stream_id=stream_id, states=("COMMITTED",))
        proven_boundaries = {
            value for generation in committed
            if generation.boundary_proof_confidence == "VERIFIED"
            for value in (generation.low_boundary_signature,
                          generation.high_signature)
            if value is not None
        }
        if current.newest_seen_signature not in proven_boundaries:
            raise WalletRpcCatchupStateError(
                "legacy cursor is ahead of or divergent from V6 authority")

    cursor = SolanaWalletActivityCursorV1(
        stream.wallet_address, target_signature, target_slot,
        stream.commitment, utc_timestamp(now_utc), stream.chain)
    activity_store.append_batch_and_advance((), cursor)
    return LegacyCursorProjectionResultV1(
        stream_id, stream.wallet_address,
        "CREATED" if current is None else "REPAIRED",
        target_signature, target_slot)


def _finalize_committed_bootstraps(store, lineage_store, seed_wallets):
    completed = 0
    for stream in store.list_streams(purpose="LINEAGE_BOOTSTRAP"):
        if (not stream.scope_key or
                not store.lineage_bootstrap_can_handoff(stream.stream_id)):
            continue
        member = lineage_store.get_wallet(
            stream.scope_key, stream.wallet_address)
        # Legacy shared seed batches never flip the lineage bootstrap marker;
        # preserve that functional-store representation while the scoped V6
        # stream itself remains the operational completion authority.
        if (member is not None and
                member.wallet_address not in seed_wallets and
                not member.bootstrap_complete):
            lineage_store.mark_member_bootstrap_complete(
                stream.scope_key, stream.wallet_address)
            completed += 1
    return completed


def _discovery_tasks(
        wallets, store, activity_store, lineage_store, commitment, *,
        existing_only=False):
    tasks = []
    for wallet in sorted(set(wallets)):
        cursor = activity_store.get_cursor(
            chain=CHAIN, wallet_address=wallet, commitment=commitment)
        stream = store.get_stream(store.stream_id(
            CHAIN, wallet, commitment, "SEED", ""))
        # The first generation imported from a legacy processed cursor is the
        # catch-up range.  Once it seals, later generations start at the
        # discovered watermark and represent activity that arrived during the
        # drain; seed processing is transaction-local, so that newer work may
        # use the LIVE lane while contiguous generation commit still prevents
        # cursor advancement over the older BACKLOG generation.
        lane = "BACKLOG" if (
            stream is None or
            (stream.state == "SCANNING" and stream.generation_number <= 1) or
            stream.generation_number == 0
        ) else "LIVE"
        tasks.append(_DiscoveryTaskV1(
            wallet, "SEED", "", _seed_obligations(wallet, lane), cursor,
            BOOTSTRAP_FROM_NOW))

    lineages = {
        item.lineage_id: item for item in lineage_store.list_lineages()
        if item.state in OBSERVABLE_LINEAGE_STATES
    }
    active_keys = set()
    for member in lineage_store.list_wallets():
        if (member.state not in OBSERVABLE_WALLET_STATES or
                member.lineage_id not in lineages):
            continue
        scoped_cursor = None
        bootstrap_stream = store.get_stream(store.stream_id(
            CHAIN, member.wallet_address, commitment,
            "LINEAGE_BOOTSTRAP", member.lineage_id))
        queue_bootstrap_complete = bool(
            bootstrap_stream is not None and
            store.lineage_bootstrap_can_handoff(
                bootstrap_stream.stream_id))
        # A shared legacy activity cursor is never lineage authority.  Every
        # scope must prove its own bootstrap handoff, including memberships
        # whose legacy bootstrap_complete flag predates V6 activation.
        bootstrap_complete = queue_bootstrap_complete
        if bootstrap_complete:
            if (bootstrap_stream is not None and
                    bootstrap_stream.processed_high_signature is None):
                raise WalletRpcCatchupStateError(
                    "completed lineage bootstrap has no scoped processed "
                    "watermark")
            if bootstrap_stream is not None:
                scoped_cursor = SolanaWalletActivityCursorV1(
                    member.wallet_address,
                    bootstrap_stream.processed_high_signature,
                    bootstrap_stream.processed_high_slot,
                    commitment,
                    bootstrap_stream.updated_at_utc,
                    CHAIN,
                )
        live = bootstrap_complete and scoped_cursor is not None
        purpose = "LINEAGE_LIVE" if live else "LINEAGE_BOOTSTRAP"
        lane = "LIVE" if live else "BACKLOG"
        active_keys.add((member.wallet_address, purpose, member.lineage_id))
        tasks.append(_DiscoveryTaskV1(
            member.wallet_address, purpose, member.lineage_id,
            _lineage_obligations(
                member.wallet_address, member.lineage_id, lane),
            scoped_cursor if live else None,
            BOOTSTRAP_FROM_NOW if live else BOOTSTRAP_BOUNDED_HISTORY,
            None if live else member.watch_start_slot,
            None if live or member.watch_start_slot is not None else
            member.watch_start_timestamp_utc,
        ))

    # Expiration closes new admission but does not revoke a generation opened
    # while the scope was active.  Finish that durable range; V6.4 validates
    # each transaction against watch_start/expires_at before applying effects.
    for stream in store.list_streams():
        key = (stream.wallet_address, stream.purpose, stream.scope_key)
        if (stream.purpose not in {"LINEAGE_BOOTSTRAP", "LINEAGE_LIVE"} or
                stream.state != "SCANNING" or key in active_keys):
            continue
        lane = "BACKLOG" if stream.purpose == "LINEAGE_BOOTSTRAP" else "LIVE"
        tasks.append(_DiscoveryTaskV1(
            stream.wallet_address, stream.purpose, stream.scope_key,
            _lineage_obligations(
                stream.wallet_address, stream.scope_key, lane),
            None,
            (BOOTSTRAP_BOUNDED_HISTORY
             if stream.purpose == "LINEAGE_BOOTSTRAP"
             else BOOTSTRAP_FROM_NOW),
            stream.boundary_slot, stream.boundary_time_utc,
        ))
    if existing_only:
        tasks = [task for task in tasks if (
            (stream := store.get_stream(_task_stream_id(
                store, task, commitment))) is not None and
            stream.state == "SCANNING")]
    return tuple(sorted(tasks, key=lambda item: (
        item.wallet, item.purpose, item.scope_key)))


def _task_stream_id(store, task, commitment):
    return store.stream_id(
        CHAIN, task.wallet, commitment, task.purpose, task.scope_key)


def _rotate_discovery_tasks(tasks, store, commitment):
    """Resume deterministic stream-level round robin after the durable head."""
    ordered = sorted(
        tasks, key=lambda item: _task_stream_id(store, item, commitment))
    if not ordered:
        return deque()
    state = store.get_scheduler_state(DISCOVERY_SCHEDULER_KEY)
    if (state is not None and
            state.scheduler_version != DISCOVERY_SCHEDULER_VERSION):
        raise WalletRpcCatchupStateError(
            "durable discovery scheduler has an unsupported version")
    last_stream_id = None if state is None else state.last_stream_id
    if last_stream_id is None:
        return deque(ordered)
    identities = [
        _task_stream_id(store, item, commitment) for item in ordered]
    offset = bisect_right(identities, last_stream_id)
    return deque(ordered[offset:] + ordered[:offset])


def _discover_fair_bounded_once(
        rpc, store, tasks, *, budget, commitment, now, progress_callback,
        totals, errors, admission_policy, admission_now_utc,
        prior_admission_states):
    """Spend one global page/signature budget fairly across stream scopes."""
    queue = _rotate_discovery_tasks(tasks, store, commitment)
    remaining_pages = budget.max_pages
    remaining_signatures = budget.max_signatures
    failed_streams = set()
    admission_states = {
        wallet: _wallet_admission_state(
            store, wallet, admission_policy,
            normal_page_depth=budget.page_limit,
            now_utc=admission_now_utc, persist=False,
            transition_prior=prior_admission_states.get(wallet))
        for wallet in sorted({task.wallet for task in tasks})
    }
    while queue and remaining_pages > 0 and (
            remaining_signatures is None or remaining_signatures > 0):
        task = queue.popleft()
        stream_id = _task_stream_id(store, task, commitment)
        # Persist rotation before an RPC can block or crash.  A restart begins
        # after this stream instead of repeatedly favoring the first wallet.
        store.save_scheduler_state(
            scheduler_key=DISCOVERY_SCHEDULER_KEY,
            last_wallet_address=task.wallet,
            last_stream_id=stream_id,
            live_deficit=0,
            backlog_deficit=0,
            scheduler_version=DISCOVERY_SCHEDULER_VERSION,
            now_utc=now())
        totals["streams_considered"] += 1
        admission = admission_states[task.wallet]
        stream = store.get_stream(stream_id)
        scan_continuation = bool(
            stream is not None and stream.state == "SCANNING")
        if admission.admission_state == "PAUSED":
            if admission.discovery_page_depth != 0:
                raise WalletRpcAdmissionInvariantError(
                    "paused admission must use the zero page-depth sentinel")
            if not scan_continuation:
                totals["streams_paused"] += 1
                continue
        elif admission.discovery_page_depth < 1:
            raise WalletRpcAdmissionInvariantError(
                "active admission requires a positive discovery page depth")
        capacity = admission.high_water_mark - admission.admitted_pending
        capacity_signatures = capacity // len(task.obligations)
        if capacity_signatures < 1 and not scan_continuation:
            totals["streams_capacity_limited"] += 1
            continue
        totals["streams_attempted"] += 1
        if scan_continuation and (
                admission.admission_state == "PAUSED" or
                capacity_signatures < 1):
            page_limit = min(
                budget.page_limit, admission_policy.throttled_page_depth)
            totals["streams_scan_continuations"] += 1
        else:
            page_limit = min(
                budget.page_limit, admission.discovery_page_depth,
                capacity_signatures)
        if admission.admission_state == "THROTTLED":
            totals["streams_throttled"] += 1
        if remaining_signatures is not None:
            page_limit = min(page_limit, remaining_signatures)
        if type(page_limit) is not int or page_limit < 1:
            raise WalletRpcAdmissionInvariantError(
                "discovery admission produced an invalid provider page limit")
        task_budget = WalletRpcDiscoveryBudgetV1(
            max_pages=1,
            page_limit=page_limit,
            max_signatures=page_limit,
        )
        # Admission, not successful response, consumes the global page slot.
        # A timeout/429 must not let later streams exceed max_pages.
        remaining_pages -= 1
        try:
            result = discover_wallet_rpc_signatures_once(
                rpc, store, wallet=task.wallet, purpose=task.purpose,
                stream_scope_key=task.scope_key,
                obligations=task.obligations, budget=task_budget,
                commitment=commitment, legacy_cursor=task.legacy_cursor,
                bootstrap_policy=task.bootstrap_policy,
                boundary_slot=task.boundary_slot,
                boundary_time_utc=task.boundary_time_utc,
                now=now, progress_callback=progress_callback)
        except WalletRpcCatchupStateError:
            raise
        except Exception as error:
            text = str(error).lower()
            if not any(token in text for token in (
                    "429", "rate", "timeout", "transport",
                    "server failure", "rpc failure")):
                raise
            totals["streams_failed"] += 1
            totals["pages"] += 1
            failed_streams.add(stream_id)
            errors.append(
                f"DISCOVERY_TRANSIENT:{task.wallet}:{task.purpose}:"
                f"{task.scope_key}")
            continue

        totals["pages"] += result.pages_requested
        totals["signatures_received"] += result.signatures_received
        totals["signatures_new"] += result.signatures_new
        totals["signatures_replayed"] += result.signatures_replayed
        totals["generations_opened"] += result.generations_opened
        totals["generations_sealed"] += result.generations_sealed
        totals["boundary_reached"] += int(result.boundary_reached)
        if remaining_signatures is not None:
            remaining_signatures -= result.signatures_received
        admission_states[task.wallet] = _wallet_admission_state(
            store, task.wallet, admission_policy,
            normal_page_depth=budget.page_limit,
            now_utc=admission_now_utc, persist=False,
            transition_prior=admission_states[task.wallet])
        if (result.pages_requested and result.budget_exhausted and
                stream_id not in failed_streams):
            queue.append(task)
    totals["admission"] = _admission_summary(
        admission_states.values())
    return admission_states


def _aggregate_hydration_metrics(totals, hydration):
    metrics = hydration.metrics_dict()
    snapshots = {
        "retry_wait", "pending_remaining", "blocked",
        "oldest_backlog_age_seconds", "wallets_deferred",
    }
    for key, value in metrics.items():
        if key == "per_wallet_admitted_count":
            aggregate = totals.setdefault(key, {})
            for wallet, count in value.items():
                aggregate[wallet] = aggregate.get(wallet, 0) + count
        elif key == "wallets_serviced":
            # Recomputed from the aggregated per-wallet admission map below.
            continue
        elif key == "wallets_considered":
            totals[key] = max(totals.get(key, 0), value)
        elif key in snapshots:
            totals[key] = value
        elif isinstance(value, int):
            totals[key] = totals.get(key, 0) + value
        else:
            totals[key] = value
    totals["wallets_serviced"] = len(
        totals.get("per_wallet_admitted_count", {}))


def _project_authoritative_cursors(
        wallets, store, activity_store, lineage_store, *, commitment, now_utc,
        maintenance_authority, functional_stores):
    repaired = created = unchanged = 0
    seed_wallets = set(wallets)
    candidates = []
    for wallet in sorted(seed_wallets):
        stream = store.get_stream(store.stream_id(
            CHAIN, wallet, commitment, "SEED", ""))
        if stream is not None:
            candidates.append(stream)

    # A lineage-only wallet projects only when all of its currently observable
    # scopes agree on one processed high.  A faster scope can never move the
    # compatibility cursor over a slower scope's outstanding obligations.
    members_by_wallet = {}
    for member in lineage_store.list_wallets():
        if (member.wallet_address in seed_wallets or
                member.state not in OBSERVABLE_WALLET_STATES):
            continue
        members_by_wallet.setdefault(member.wallet_address, []).append(member)
    for wallet, members in sorted(members_by_wallet.items()):
        streams = []
        for member in members:
            bootstrap = store.get_stream(store.stream_id(
                CHAIN, wallet, commitment, "LINEAGE_BOOTSTRAP",
                member.lineage_id))
            bootstrap_complete = (
                store.lineage_bootstrap_can_handoff(bootstrap.stream_id)
                if bootstrap is not None else member.bootstrap_complete)
            purpose = ("LINEAGE_LIVE" if bootstrap_complete else
                       "LINEAGE_BOOTSTRAP")
            stream = store.get_stream(store.stream_id(
                CHAIN, wallet, commitment, purpose, member.lineage_id))
            if stream is None and member.bootstrap_complete:
                # Immediately after bootstrap commit the compatibility cursor
                # is still projected from the bootstrap authority.  The live
                # stream is imported from that cursor on the next discovery.
                stream = store.get_stream(store.stream_id(
                    CHAIN, wallet, commitment, "LINEAGE_BOOTSTRAP",
                    member.lineage_id))
            if stream is None or stream.processed_high_signature is None:
                streams = []
                break
            streams.append(stream)
        identities = {(item.processed_high_signature,
                       item.processed_high_slot) for item in streams}
        if streams and len(identities) == 1:
            candidates.append(sorted(streams, key=lambda item: item.stream_id)[0])

    for stream in candidates:
        result = project_v6_processed_watermark_to_legacy_cursor(
            store, activity_store, stream_id=stream.stream_id,
            now_utc=now_utc, maintenance_authority=maintenance_authority,
            functional_stores=functional_stores)
        if result.action == "REPAIRED":
            repaired += 1
        elif result.action == "CREATED":
            created += 1
        else:
            unchanged += 1
    return {"legacy_projections_repaired": repaired,
            "legacy_projections_created": created,
            "legacy_projections_unchanged": unchanged}


def run_wallet_rpc_pipeline_once(
        rpc, store, *, wallets, activity_store, trade_store, transfer_store,
        lineage_store, quote_policy, config, commitment="confirmed",
        market_watch_store=None,
        market_watch_policy=TargetedMarketWatchPolicyV1(),
        lineage_watch_policy=LineageWatchPolicyV1(), now,
        maintenance_authority, progress_callback=None,
        checkpoint_callback=None, discovery_mode="NORMAL",
        semantic_observation_times=None, semantic_chronology_order=None,
        authority_commit_generation_ids=None):
    """Run a bounded V6 campaign service pass without legacy RPC polling."""
    if not isinstance(store, WalletRpcCatchupStoreV1):
        raise ValueError("wallet RPC catch-up store required")
    store.require_maintenance_authority(maintenance_authority)
    if not isinstance(config, WalletRpcPipelineConfigV1):
        raise ValueError("validated wallet RPC pipeline config required")
    if not isinstance(quote_policy, SolanaTradeDetectionPolicyV1):
        raise ValueError("validated quote policy required")
    if not callable(now):
        raise ValueError("UTC clock callable required")
    if checkpoint_callback is not None and not callable(checkpoint_callback):
        raise ValueError("checkpoint callback must be callable or None")
    if discovery_mode not in {
            "NORMAL", "EXISTING_ONLY", "DURABLE_CHRONOLOGY"}:
        raise ValueError(
            "discovery mode must be NORMAL, EXISTING_ONLY or "
            "DURABLE_CHRONOLOGY")

    def checkpoint(name):
        if checkpoint_callback is not None:
            checkpoint_callback(name)

    functional_stores = {
        role: functional_store for role, functional_store in (
            ("activity", activity_store), ("trades", trade_store),
            ("transfers", transfer_store), ("lineage", lineage_store),
            ("market_watch", market_watch_store),
        ) if functional_store is not None
    }
    # Fail before any expiry mutation, RPC, commit, or compatibility cursor
    # projection when a functional database was partially restored.
    store.validate_required_functional_receipts(functional_stores)

    cycle_now = utc_timestamp(now())
    timings = {}
    errors = []
    lineage_metrics = LiveLineageCycleMetricsV1()

    started = monotonic_ns()
    lineage_metrics.lineages_expired = expire_live_lineages_once(
        lineage_store, now_utc=cycle_now)
    seed_wallets = frozenset(wallets)
    bootstrap_completed = _finalize_committed_bootstraps(
        store, lineage_store, seed_wallets)
    timings["lineage_prepare"] = _elapsed_ms(started)

    discovery_totals = {
        "pages": 0, "signatures_received": 0, "signatures_new": 0,
        "signatures_replayed": 0, "generations_opened": 0,
        "generations_sealed": 0, "boundary_reached": 0,
        "streams_attempted": 0, "streams_failed": 0,
        "streams_considered": 0, "streams_paused": 0,
        "streams_throttled": 0, "streams_capacity_limited": 0,
        "streams_scan_continuations": 0,
    }
    hydration_totals = {}
    processing_totals = {}
    committed = 0
    admission_wallets = set()
    admission_states = {}
    cursor_metrics = {
        "legacy_projections_repaired": 0,
        "legacy_projections_created": 0,
        "legacy_projections_unchanged": 0,
    }
    started = monotonic_ns()
    projected = _project_authoritative_cursors(
        wallets, store, activity_store, lineage_store,
        commitment=commitment, now_utc=now(),
        maintenance_authority=maintenance_authority,
        functional_stores=functional_stores)
    for key, value in projected.items():
        cursor_metrics[key] += value
    timings["cursor_projection"] = _elapsed_ms(started)

    for _round in range(config.service_rounds):
        started = monotonic_ns()
        tasks = (() if discovery_mode == "DURABLE_CHRONOLOGY" else
                 _discovery_tasks(
                     wallets, store, activity_store, lineage_store,
                     commitment,
                     existing_only=discovery_mode == "EXISTING_ONLY"))
        admission_wallets.update(task.wallet for task in tasks)
        round_admission_states = _discover_fair_bounded_once(
            rpc, store, tasks, budget=config.discovery,
            commitment=commitment, now=now,
            progress_callback=progress_callback,
            totals=discovery_totals, errors=errors,
            admission_policy=config.admission,
            admission_now_utc=cycle_now,
            prior_admission_states=admission_states)
        admission_states.update(round_admission_states)
        checkpoint("AFTER_DISCOVERY")
        timings["discovery"] = timings.get("discovery", 0) + _elapsed_ms(started)

        started = monotonic_ns()
        hydration = hydrate_wallet_rpc_once(
            rpc, store, budget=config.hydration, now=now,
            progress_callback=progress_callback, rehydrate_pending=True,
            semantic_chronology_order=semantic_chronology_order)
        checkpoint("AFTER_HYDRATION")
        timings["hydration"] = timings.get("hydration", 0) + _elapsed_ms(started)
        _aggregate_hydration_metrics(hydration_totals, hydration)

        started = monotonic_ns()
        processing = process_wallet_rpc_hydrated_once(
            hydration.hydrated_transactions, store,
            activity_store=activity_store, trade_store=trade_store,
            transfer_store=transfer_store, lineage_store=lineage_store,
            quote_policy=quote_policy,
            market_watch_store=market_watch_store,
            market_watch_policy=market_watch_policy,
            lineage_watch_policy=lineage_watch_policy,
            retry_policy=config.functional_retry,
            semantic_observation_times=semantic_observation_times,
            semantic_chronology_order=semantic_chronology_order,
            now=now)
        checkpoint("AFTER_FUNCTIONAL_EFFECT")
        timings["processing"] = timings.get("processing", 0) + _elapsed_ms(started)
        for key, value in processing.metrics_dict().items():
            processing_totals[key] = processing_totals.get(key, 0) + value
        processing_totals["unknown_detections"] = (
            processing_totals.get("unknown_detections", 0) + sum(
                item.kind == "SEED_TRADE" and
                item.functional_status in {"CLASSIFIER_UNKNOWN", "AMBIGUOUS"}
                for item in processing.obligation_results))

        started = monotonic_ns()
        checkpoint("BEFORE_GENERATION_COMMIT")
        if authority_commit_generation_ids is not None:
            authority_commit_generation_ids = frozenset(
                authority_commit_generation_ids)
            if any(not isinstance(item, str) or not item
                   for item in authority_commit_generation_ids):
                raise ValueError(
                    "authority generation IDs must be nonempty strings")
        for generation in store.list_generations(
                states=("SEALED", "DRAINING")):
            if (authority_commit_generation_ids is not None and
                    generation.generation_id not in
                    authority_commit_generation_ids):
                continue
            if not store.generation_can_advance(generation.generation_id):
                continue
            store.validate_required_functional_receipts(
                functional_stores, generation_id=generation.generation_id)
            store.commit_generation(
                generation.generation_id, now_utc=now(),
                maintenance_authority=maintenance_authority,
                functional_stores=functional_stores)
            committed += 1
        checkpoint("AFTER_GENERATION_COMMIT")
        bootstrap_completed += _finalize_committed_bootstraps(
            store, lineage_store, seed_wallets)
        timings["generation_commit"] = (
            timings.get("generation_commit", 0) + _elapsed_ms(started))
        started = monotonic_ns()
        projected = _project_authoritative_cursors(
            wallets, store, activity_store, lineage_store,
            commitment=commitment, now_utc=now(),
            maintenance_authority=maintenance_authority,
            functional_stores=functional_stores)
        for key, value in projected.items():
            cursor_metrics[key] += value
        timings["cursor_projection"] = (
            timings.get("cursor_projection", 0) + _elapsed_ms(started))

    if admission_wallets:
        discovery_totals["admission"] = _admission_summary(
            _wallet_admission_state(
                store, wallet, config.admission,
                normal_page_depth=config.discovery.page_limit,
                now_utc=cycle_now,
                transition_prior=admission_states.get(wallet))
            for wallet in sorted(admission_wallets))

    cursor_metrics["generations_committed"] = committed
    cursor_metrics["lineage_bootstraps_completed"] = bootstrap_completed

    started = monotonic_ns()
    pending_lineage_scopes = _pending_lineage_causal_scopes(
        store, lineage_store, commitment=commitment,
        semantic_chronology_order=semantic_chronology_order)
    globally_evaluable_lineages = tuple(
        lineage for lineage in lineage_store.list_lineages()
        if (lineage.chain, lineage.lineage_id) not in
        pending_lineage_scopes)
    lineage_metrics.lineages_ambiguous = evaluate_live_lineages_once(
        trade_store, transfer_store, lineage_store,
        lineages=globally_evaluable_lineages)
    active = [item for item in lineage_store.list_lineages()
              if item.state in OBSERVABLE_LINEAGE_STATES]
    watched = [item for item in lineage_store.list_wallets()
               if item.state in OBSERVABLE_WALLET_STATES]
    lineage_metrics.active_lineages = len(active)
    lineage_metrics.watched_wallets = len({item.wallet_address for item in watched})
    lineage_metrics.signature_calls = discovery_totals["pages"]
    lineage_metrics.signatures_discovered = discovery_totals["signatures_received"]
    lineage_metrics.unique_signatures = discovery_totals["signatures_new"]
    lineage_metrics.get_transaction_calls = hydration_totals.get("rpc_admitted", 0)
    lineage_metrics.transaction_cache_hits = hydration_totals.get(
        "shared_signature_hits", 0)
    lineage_metrics.canonical_trades = processing_totals.get("trades_written", 0)
    lineage_metrics.canonical_transfers = processing_totals.get(
        "transfers_written", 0)
    lineage_metrics.children_added = processing_totals.get(
        "lineage_members_added", 0)
    lineage_metrics.market_watch_errors = processing_totals.get(
        "functional_errors", 0)
    lineage_metrics.bootstrap_partial_coverage_count = lineage_store.summary()[
        "bootstrap_partial_coverage_count"]
    timings["lineage_evaluation"] = _elapsed_ms(started)

    queue = store.backlog_metrics(now_utc=now())
    generations = store.list_generations()
    queue["generations_open"] = sum(
        item.state in {"SCANNING", "SEALED", "DRAINING"}
        for item in generations)
    queue["generations_committable"] = sum(
        store.generation_can_advance(item.generation_id)
        for item in generations)
    if hydration_totals.get("rpc_failed", 0):
        errors.append(
            f"HYDRATION_RETRY:{hydration_totals['rpc_failed']}")
    if hydration_totals.get("blocked", 0):
        errors.append(
            f"HYDRATION_BLOCKED:{hydration_totals['blocked']}")
    if processing_totals.get("obligations_retry", 0):
        errors.append(
            f"FUNCTIONAL_RETRY:{processing_totals['obligations_retry']}")
    if processing_totals.get("obligations_blocked", 0):
        errors.append(
            "FUNCTIONAL_BLOCKED:"
            f"{processing_totals['obligations_blocked']}")
    return WalletRpcPipelineResultV1(
        discovery_totals, hydration_totals, processing_totals, queue,
        cursor_metrics, lineage_metrics, timings, tuple(errors))
