"""Fair, bounded and restart-safe Solana transaction hydration for V6.3.

This component only admits ``getTransaction`` calls and records hydration or
retry metadata in the dedicated V6 queue database.  It deliberately performs
no trade, transfer, lineage, market-watch, Fusion, risk, or execution effects,
and it never marks a functional obligation DONE.

LIVE and BACKLOG are explicit immutable obligation lanes assigned by discovery;
this scheduler never infers or rewrites them from wall-clock age.  LIVE can
overtake unrelated work, while the oldest non-DONE LINEAGE obligation in each
wallet/scope remains the only lineage hydration eligible for admission.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from m3m3.events.solana_transaction_v1 import (
    SolanaEvidenceIntegrityError, SolanaTransactionEvidenceV1,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaActivityRpcError
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcCatchupStoreV1,
    WalletRpcHydrationObligationV1,
    wallet_rpc_chronology_key,
    wallet_rpc_lineage_head_ids,
)


SCHEDULER_VERSION = "m3m3-wallet-rpc-hydration/v1"
DEFAULT_SCHEDULER_KEY = "wallet-rpc-hydration-v1"
ELIGIBLE_GENERATION_STATES = frozenset({"SEALED", "DRAINING"})


def _now_utc():
    return datetime.now(timezone.utc).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _nonnegative_int(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def _positive_int(value, name):
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


@dataclass(frozen=True)
class WalletRpcHydrationBudgetV1:
    global_rpc_budget: int
    per_wallet_budget: int
    live_quota: int
    backlog_quota: int
    retry_base_seconds: int = 30
    retry_max_seconds: int = 3600
    scheduler_key: str = DEFAULT_SCHEDULER_KEY

    def __post_init__(self):
        _positive_int(self.global_rpc_budget, "global RPC budget")
        _positive_int(self.per_wallet_budget, "per-wallet budget")
        _nonnegative_int(self.live_quota, "LIVE quota")
        _nonnegative_int(self.backlog_quota, "BACKLOG quota")
        if self.live_quota + self.backlog_quota > self.global_rpc_budget:
            raise ValueError("reserved lane quotas cannot exceed global budget")
        _positive_int(self.retry_base_seconds, "retry base seconds")
        _positive_int(self.retry_max_seconds, "retry maximum seconds")
        if self.retry_base_seconds > self.retry_max_seconds:
            raise ValueError("retry base cannot exceed retry maximum")
        if not isinstance(self.scheduler_key, str) or not self.scheduler_key.strip():
            raise ValueError("scheduler key required")


@dataclass(frozen=True)
class WalletRpcHydratedTransactionV1:
    chain: str
    commitment: str
    signature: str
    slot: int
    selected_lane: str
    obligation_ids: tuple[str, ...]
    wallet_addresses: tuple[str, ...]
    evidence: SolanaTransactionEvidenceV1
    hydrated_at_utc: str


@dataclass(frozen=True)
class WalletRpcHydrationResultV1:
    rpc_budget: int
    rpc_admitted: int
    rpc_success: int
    rpc_failed: int
    rpc_rate_limited: int
    rpc_timeouts: int
    rpc_unavailable: int
    rpc_malformed: int
    rpc_contradictions: int
    live_selected: int
    backlog_selected: int
    wallets_considered: int
    wallets_serviced: int
    wallets_deferred: int
    shared_signature_hits: int
    retry_wait: int
    pending_remaining: int
    blocked: int
    per_wallet_admitted_count: tuple[tuple[str, int], ...]
    oldest_backlog_age_seconds: int
    hydrated_transactions: tuple[WalletRpcHydratedTransactionV1, ...]

    def metrics_dict(self):
        return {
            "rpc_budget": self.rpc_budget,
            "rpc_admitted": self.rpc_admitted,
            "rpc_success": self.rpc_success,
            "rpc_failed": self.rpc_failed,
            "rpc_rate_limited": self.rpc_rate_limited,
            "rpc_timeouts": self.rpc_timeouts,
            "rpc_unavailable": self.rpc_unavailable,
            "rpc_malformed": self.rpc_malformed,
            "rpc_contradictions": self.rpc_contradictions,
            "live_selected": self.live_selected,
            "backlog_selected": self.backlog_selected,
            "wallets_considered": self.wallets_considered,
            "wallets_serviced": self.wallets_serviced,
            "wallets_deferred": self.wallets_deferred,
            "shared_signature_hits": self.shared_signature_hits,
            "retry_wait": self.retry_wait,
            "pending_remaining": self.pending_remaining,
            "blocked": self.blocked,
            "per_wallet_admitted_count": dict(
                self.per_wallet_admitted_count),
            "oldest_backlog_age_seconds": self.oldest_backlog_age_seconds,
        }


class _HydrationResponseError(ValueError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def _retry_is_due(value, now):
    return value is None or value <= now


def _eligible_rows(
        rows, now, *, rehydrate_pending=False,
        semantic_chronology_order=None, semantic_frontier_limit=None):
    if semantic_chronology_order is None:
        semantic_chronology_order = {}
    lineage_heads = wallet_rpc_lineage_head_ids(rows)
    candidates = []
    for row in rows:
        if row.generation_state not in ELIGIBLE_GENERATION_STATES:
            continue
        if row.state not in {"PENDING", "RETRY_WAIT"}:
            continue
        # V6.3 records a completed hydration stage but does not persist the raw
        # transaction.  V6.4 must consume the evidence returned by this pass,
        # or explicitly re-fetch it after a crash; the functional obligation
        # stays visible and PENDING until that later stage commits its effects.
        if (row.signature_last_hydrated_at_utc is not None and
                not rehydrate_pending):
            continue
        if not _retry_is_due(row.signature_next_attempt_at_utc, now):
            continue
        if not _retry_is_due(row.next_attempt_at_utc, now):
            continue
        candidates.append(row)

    # DURABLE_CHRONOLOGY compresses several live service rounds into replay
    # passes.  An older causal LINEAGE obligation may be temporarily excluded
    # only because its predecessor is still the head.  Its semantic position
    # is therefore a phase frontier: later seed/global work must not overtake
    # it while the head progression catches up.
    deferred_lineage_keys = []
    if semantic_chronology_order:
        for row in candidates:
            if row.kind != "LINEAGE" or row.obligation_id in lineage_heads:
                continue
            if row.obligation_id not in semantic_chronology_order:
                raise ValueError(
                    "durable chronology is missing a LINEAGE obligation")
            deferred_lineage_keys.append(
                semantic_chronology_order[row.obligation_id])
    frontier = min(deferred_lineage_keys) if deferred_lineage_keys else None

    eligible = []
    for row in candidates:
        if row.kind == "LINEAGE" and row.obligation_id not in lineage_heads:
            continue
        if frontier is not None:
            if row.obligation_id not in semantic_chronology_order:
                raise ValueError(
                    "durable chronology is missing an eligible obligation")
            if semantic_chronology_order[row.obligation_id] > frontier:
                continue
        eligible.append(row)
    if semantic_chronology_order and eligible:
        earliest_phase = min(
            semantic_chronology_order[row.obligation_id][0]
            for row in eligible)
        later_lineage = tuple(
            semantic_chronology_order[row.obligation_id]
            for row in eligible
            if (row.kind == "LINEAGE" and
                semantic_chronology_order[row.obligation_id][0] >
                earliest_phase))
        if later_lineage:
            # A replay pass may compress work from several live cycles.  Stop
            # before the first LINEAGE obligation admitted in a later durable
            # phase so global evaluation observes the same intervening state
            # as live.  Same-phase SEED/LINEAGE work remains batchable.
            phase_barrier = min(later_lineage)
            eligible = [
                row for row in eligible
                if semantic_chronology_order[row.obligation_id] <
                phase_barrier]
    if semantic_chronology_order and semantic_frontier_limit is not None:
        for row in eligible:
            if row.obligation_id not in semantic_chronology_order:
                raise ValueError(
                    "durable chronology is missing an eligible obligation")
        # One transaction may participate in several service phases whose
        # durable positions are separated by other signatures.  Limiting by
        # whole signature would pull a later LINEAGE obligation into the
        # earlier SEED phase under a small budget.  Limit semantic obligations
        # first; the immutable evidence can be replayed again when the later
        # obligation reaches its own frontier.
        eligible = sorted(
            eligible,
            key=lambda row: (
                semantic_chronology_order[row.obligation_id],
                wallet_rpc_chronology_key(row)))[:semantic_frontier_limit]
    return tuple(eligible)


def _failure_code(error):
    if isinstance(error, _HydrationResponseError):
        return error.code
    text = str(error).lower()
    if isinstance(error, TimeoutError) or "timeout" in text:
        return "RPC_TIMEOUT"
    if "429" in text or "rate limit" in text:
        return "RPC_429"
    if isinstance(error, SolanaActivityRpcError):
        return "RPC_TRANSPORT"
    return "RPC_TRANSPORT"


def _retry_timestamp(now, previous_attempts, budget):
    parsed = datetime.fromisoformat(now.replace("Z", "+00:00"))
    exponent = min(previous_attempts, 30)
    delay = min(
        budget.retry_max_seconds,
        budget.retry_base_seconds * (2 ** exponent),
    )
    return (parsed + timedelta(seconds=delay)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _validate_evidence(value, candidate):
    if value is None:
        raise _HydrationResponseError("RPC_TRANSACTION_UNAVAILABLE")
    if not isinstance(value, SolanaTransactionEvidenceV1):
        raise _HydrationResponseError("RPC_MALFORMED_RESPONSE")
    if value.signature != candidate.signature:
        raise _HydrationResponseError("RPC_SIGNATURE_CONTRADICTION")
    if value.slot != candidate.slot:
        raise _HydrationResponseError("RPC_SLOT_CONTRADICTION")
    return value


def hydrate_wallet_rpc_once(
        rpc, store, *, budget, now=_now_utc, progress_callback=None,
        rehydrate_pending=False, semantic_chronology_order=None):
    """Run one deterministic, bounded V6.3 hydration scheduling pass.

    ``global_rpc_budget`` bounds admitted logical calls, not elapsed wall time.
    The underlying synchronous RPC retains its existing timeout/retry behavior,
    so a final admitted call may take that complete transport envelope.
    """
    if not isinstance(store, WalletRpcCatchupStoreV1):
        raise ValueError("wallet RPC catch-up store required")
    if not hasattr(rpc, "get_transaction"):
        raise ValueError("compatible Solana transaction RPC required")
    if not isinstance(budget, WalletRpcHydrationBudgetV1):
        raise ValueError("validated hydration budget required")
    if not callable(now):
        raise ValueError("UTC clock callable required")
    if progress_callback is not None and not callable(progress_callback):
        raise ValueError("progress callback must be callable or None")
    if type(rehydrate_pending) is not bool:
        raise ValueError("rehydrate pending must be a boolean")
    if semantic_chronology_order is None:
        semantic_chronology_order = {}
    if not isinstance(semantic_chronology_order, dict):
        raise ValueError("semantic chronology order must be a mapping")

    started_at = utc_timestamp(now())
    store.block_lineage_slot_regressions(now_utc=started_at)
    rows = store.list_hydration_obligations()
    eligible = _eligible_rows(
        rows, started_at, rehydrate_pending=rehydrate_pending,
        semantic_chronology_order=semantic_chronology_order,
        semantic_frontier_limit=budget.global_rpc_budget)
    by_signature = defaultdict(list)
    for row in eligible:
        by_signature[(row.chain, row.commitment, row.signature)].append(row)

    queues = defaultdict(list)
    queue_members = defaultdict(set)
    order_keys = {}
    for signature_key, candidate_rows in by_signature.items():
        for row in candidate_rows:
            queue_key = (row.wallet_address, row.lane)
            if signature_key not in queue_members[queue_key]:
                queue_members[queue_key].add(signature_key)
                queues[queue_key].append(signature_key)
                chronology = wallet_rpc_chronology_key(row)
                order_keys[(queue_key, signature_key)] = (
                    ((0, semantic_chronology_order[row.obligation_id])
                     if row.obligation_id in semantic_chronology_order else
                     (1, chronology)), chronology)
            else:
                chronology = wallet_rpc_chronology_key(row)
                order_keys[(queue_key, signature_key)] = min(
                    order_keys[(queue_key, signature_key)],
                    (((0, semantic_chronology_order[row.obligation_id])
                      if row.obligation_id in semantic_chronology_order else
                      (1, chronology)), chronology))
    for queue_key, values in tuple(queues.items()):
        values.sort(key=lambda item: order_keys[(queue_key, item)])
        queues[queue_key] = deque(values)

    wallets = sorted({wallet for wallet, _lane in queues})
    scheduler = store.get_scheduler_state(budget.scheduler_key)
    if scheduler is not None and scheduler.scheduler_version != SCHEDULER_VERSION:
        raise ValueError("durable scheduler state has an unsupported version")
    last_wallet = None if scheduler is None else scheduler.last_wallet_address
    previous_live_deficit = 0 if scheduler is None else scheduler.live_deficit
    previous_backlog_deficit = (
        0 if scheduler is None else scheduler.backlog_deficit)
    cursor = (-1 if not wallets or last_wallet is None else
              bisect_right(wallets, last_wallet) - 1)

    handled_signatures = set()
    per_wallet = defaultdict(int)
    serviced_wallets = set()
    hydrated = []
    admitted = successes = failures = rate_limited = timeouts = 0
    unavailable = malformed = contradictions = 0
    live_selected = backlog_selected = 0
    shared_hits = 0
    lane_alternator = "LIVE"

    def queue_has_work(wallet_address, lane):
        queue = queues.get((wallet_address, lane))
        if queue is None:
            return False
        while queue and queue[0] in handled_signatures:
            queue.popleft()
        return bool(queue)

    def lane_has_work(lane):
        return any(
            per_wallet[wallet_address] < budget.per_wallet_budget and
            queue_has_work(wallet_address, lane)
            for wallet_address in wallets)

    def lane_has_pending(lane):
        return any(queue_has_work(wallet_address, lane)
                   for wallet_address in wallets)

    def next_candidate(lane):
        nonlocal cursor
        if not wallets:
            return None
        for step in range(1, len(wallets) + 1):
            index = (cursor + step) % len(wallets)
            wallet_address = wallets[index]
            if per_wallet[wallet_address] >= budget.per_wallet_budget:
                continue
            queue = queues.get((wallet_address, lane))
            if queue is None:
                continue
            while queue and queue[0] in handled_signatures:
                queue.popleft()
            if not queue:
                continue
            signature_key = queue.popleft()
            cursor = index
            return wallet_address, signature_key
        return None

    live_target = budget.live_quota + previous_live_deficit
    backlog_target = budget.backlog_quota + previous_backlog_deficit

    def current_debt(lane):
        selected = live_selected if lane == "LIVE" else backlog_selected
        target = live_target if lane == "LIVE" else backlog_target
        debt = max(0, target - selected)
        # A configured zero reservation means no guaranteed share, but it must
        # not mean starvation.  Remember one missed turn whenever both lanes
        # remain busy; the next pass repays that durable debt first.
        if selected == 0 and lane_has_pending(lane):
            debt = max(1, debt)
        return min(budget.global_rpc_budget, debt)

    def persist_rotation(wallet_address):
        store.save_scheduler_state(
            scheduler_key=budget.scheduler_key,
            last_wallet_address=wallet_address,
            live_deficit=current_debt("LIVE"),
            backlog_deficit=current_debt("BACKLOG"),
            scheduler_version=SCHEDULER_VERSION,
            now_utc=utc_timestamp(now()),
        )

    def admit(lane):
        nonlocal admitted, successes, failures, rate_limited, timeouts
        nonlocal unavailable, malformed, contradictions
        nonlocal live_selected, backlog_selected
        nonlocal shared_hits
        if admitted >= budget.global_rpc_budget:
            return False
        selection = next_candidate(lane)
        if selection is None:
            return False
        wallet_address, signature_key = selection
        candidate_rows = tuple(by_signature[signature_key])
        candidate = min(candidate_rows, key=wallet_rpc_chronology_key)
        handled_signatures.add(signature_key)
        per_wallet[wallet_address] += 1
        serviced_wallets.add(wallet_address)
        admitted += 1
        if lane == "LIVE":
            live_selected += 1
        else:
            backlog_selected += 1
        shared_hits += max(0, len(candidate_rows) - 1)

        # Rotation is durable before entering a potentially long RPC call.  A
        # crash cannot reset every pass to the first lexical wallet.
        persist_rotation(wallet_address)
        attempt_at = utc_timestamp(now())
        if (candidate.signature_next_attempt_at_utc is not None or
                any(item.state == "RETRY_WAIT" for item in candidate_rows)):
            store.release_hydration_retry(
                chain=candidate.chain, commitment=candidate.commitment,
                signature=candidate.signature, now_utc=attempt_at)

        if progress_callback is not None:
            progress_callback()
        rpc_error = None
        try:
            evidence = rpc.get_transaction(
                candidate.signature, commitment=candidate.commitment)
        except SolanaEvidenceIntegrityError:
            # An immutable durable identity changed.  Retrying it as a
            # transport failure would hide corruption and permanently poison
            # queue ordering; preserve the existing fail-closed policy.
            raise
        except Exception as error:
            rpc_error = error
            evidence = None
        finally:
            if progress_callback is not None:
                progress_callback()
        try:
            if rpc_error is not None:
                raise rpc_error
            evidence = _validate_evidence(evidence, candidate)
        except Exception as error:
            failures += 1
            code = _failure_code(error)
            if code == "RPC_429":
                rate_limited += 1
            if code == "RPC_TIMEOUT":
                timeouts += 1
            if code == "RPC_TRANSACTION_UNAVAILABLE":
                unavailable += 1
            if code == "RPC_MALFORMED_RESPONSE":
                malformed += 1
            if code in {
                    "RPC_SIGNATURE_CONTRADICTION",
                    "RPC_SLOT_CONTRADICTION"}:
                contradictions += 1
                store.mark_hydration_blocked(
                    chain=candidate.chain, commitment=candidate.commitment,
                    signature=candidate.signature,
                    obligation_ids=tuple(
                        item.obligation_id for item in candidate_rows),
                    now_utc=attempt_at, error_code=code)
                return True
            retry_at = _retry_timestamp(
                attempt_at, candidate.signature_rpc_attempt_count, budget)
            store.mark_hydration_retry(
                chain=candidate.chain, commitment=candidate.commitment,
                signature=candidate.signature,
                obligation_ids=tuple(
                    item.obligation_id for item in candidate_rows),
                now_utc=attempt_at, next_attempt_at_utc=retry_at,
                error_code=code)
            return True

        hydrated_at = utc_timestamp(now())
        # Offline replay separates the original evidence-observation time
        # from its current execution clock.  Ordinary live providers expose
        # no such method and retain the existing wall-clock behavior.
        observation_clock = getattr(
            rpc, "transaction_observed_at_utc", None)
        if callable(observation_clock):
            captured_at = observation_clock(candidate.signature)
            if captured_at is not None:
                hydrated_at = utc_timestamp(captured_at)
        store.mark_signature_hydrated(
            chain=candidate.chain, commitment=candidate.commitment,
            signature=candidate.signature, now_utc=hydrated_at)
        successes += 1
        hydrated.append(WalletRpcHydratedTransactionV1(
            chain=candidate.chain,
            commitment=candidate.commitment,
            signature=candidate.signature,
            slot=candidate.slot,
            selected_lane=lane,
            obligation_ids=tuple(sorted(
                item.obligation_id for item in candidate_rows)),
            wallet_addresses=tuple(sorted({
                item.wallet_address for item in candidate_rows})),
            evidence=evidence,
            hydrated_at_utc=hydrated_at,
        ))
        return True

    # Repay durable missed turns first.  This also gives a zero-reservation
    # lane eventual service under a one-call global budget.
    debt_remaining = {
        "LIVE": previous_live_deficit,
        "BACKLOG": previous_backlog_deficit,
    }
    while admitted < budget.global_rpc_budget and any(debt_remaining.values()):
        choices = [lane for lane in ("LIVE", "BACKLOG")
                   if debt_remaining[lane] > 0 and lane_has_work(lane)]
        if not choices:
            break
        lane = max(choices, key=lambda item: (
            debt_remaining[item], item == "LIVE"))
        if not admit(lane):
            debt_remaining[lane] = 0
            continue
        debt_remaining[lane] -= 1

    # Each lane then receives its current reserved share.  Unused capacity is
    # lent deterministically; both busy lanes alternate afterwards.
    for lane, quota in (("LIVE", budget.live_quota),
                        ("BACKLOG", budget.backlog_quota)):
        for _ in range(quota):
            if admitted >= budget.global_rpc_budget or not admit(lane):
                break

    while admitted < budget.global_rpc_budget:
        live_work = lane_has_work("LIVE")
        backlog_work = lane_has_work("BACKLOG")
        if not live_work and not backlog_work:
            break
        live_debt = max(0, live_target - live_selected)
        backlog_debt = max(0, backlog_target - backlog_selected)
        if live_work and not backlog_work:
            lane = "LIVE"
        elif backlog_work and not live_work:
            lane = "BACKLOG"
        elif live_debt > backlog_debt:
            lane = "LIVE"
        elif backlog_debt > live_debt:
            lane = "BACKLOG"
        else:
            lane = lane_alternator
            lane_alternator = (
                "BACKLOG" if lane_alternator == "LIVE" else "LIVE")
        if not admit(lane):
            other = "BACKLOG" if lane == "LIVE" else "LIVE"
            if not admit(other):
                break

    final_now = utc_timestamp(now())
    final_last_wallet = (
        last_wallet if not serviced_wallets else wallets[cursor])
    store.save_scheduler_state(
        scheduler_key=budget.scheduler_key,
        last_wallet_address=final_last_wallet,
        live_deficit=current_debt("LIVE"),
        backlog_deficit=current_debt("BACKLOG"),
        scheduler_version=SCHEDULER_VERSION,
        now_utc=final_now,
    )
    backlog = store.backlog_metrics(now_utc=final_now)
    retry_wait = len(store.list_obligations(states=("RETRY_WAIT",)))
    considered = set(wallets)
    return WalletRpcHydrationResultV1(
        rpc_budget=budget.global_rpc_budget,
        rpc_admitted=admitted,
        rpc_success=successes,
        rpc_failed=failures,
        rpc_rate_limited=rate_limited,
        rpc_timeouts=timeouts,
        rpc_unavailable=unavailable,
        rpc_malformed=malformed,
        rpc_contradictions=contradictions,
        live_selected=live_selected,
        backlog_selected=backlog_selected,
        wallets_considered=len(considered),
        wallets_serviced=len(serviced_wallets),
        wallets_deferred=len(considered - serviced_wallets),
        shared_signature_hits=shared_hits,
        retry_wait=retry_wait,
        pending_remaining=backlog["backlog_pending"],
        blocked=backlog["backlog_blocked"],
        per_wallet_admitted_count=tuple(sorted(per_wallet.items())),
        oldest_backlog_age_seconds=backlog["oldest_backlog_age_seconds"],
        hydrated_transactions=tuple(hydrated),
    )
