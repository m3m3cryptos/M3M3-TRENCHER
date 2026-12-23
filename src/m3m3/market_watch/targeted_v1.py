"""Pure registry transitions and deterministic scheduling for targeted watches."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta

from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.targeted_market_watch_v1 import (
    TargetedMarketWatchAttemptV1, TargetedMarketWatchPolicyV1,
    TargetedMarketWatchTriggerV1, TargetedMarketWatchV1,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.market_watch.errors import (
    MarketWatchCapacityError, MarketWatchRateLimitedError,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    functional_effect_provenance,
)

PRETRADE_TRIGGER_TYPES = frozenset({"DISCOVERY", "MANUAL", "CME", "SMART_MONEY"})


def _dt(value):
    return datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))


def _add_seconds(value, seconds):
    return (_dt(value) + timedelta(seconds=seconds)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def create_targeted_market_watch(*, chain, asset, trigger_type, trigger_id,
                                 trigger_timestamp_utc, now_utc,
                                 policy=TargetedMarketWatchPolicyV1()):
    now = utc_timestamp(now_utc)
    return TargetedMarketWatchV1(
        chain=chain, asset=asset, trigger_type=trigger_type, trigger_id=trigger_id,
        trigger_timestamp_utc=trigger_timestamp_utc, created_at_utc=now,
        expires_at_utc=_add_seconds(now, policy.duration_seconds),
        cadence_seconds=policy.cadence_seconds, state="ACTIVE",
        last_attempt_at_utc=None, last_success_at_utc=None,
        next_due_at_utc=now, successful_observation_count=0,
        failed_attempt_count=0)


def renew_targeted_market_watch(existing, *, trigger_type, trigger_id,
                                trigger_timestamp_utc, now_utc,
                                policy=TargetedMarketWatchPolicyV1()):
    if not isinstance(existing, TargetedMarketWatchV1):
        raise ValueError("validated targeted watch required")
    now = utc_timestamp(now_utc)
    proposed_expiry = _add_seconds(now, policy.duration_seconds)
    if existing.state == "ACTIVE":
        # A canonical trade is a lifecycle promotion, not just another trigger.
        # Once promoted, later discovery refreshes may append provenance but must
        # never demote the live watch or extend it using pre-trade semantics.
        if (existing.trigger_type == "CANONICAL_TRADE"
                and trigger_type in PRETRADE_TRIGGER_TYPES):
            return existing
        # Replay may encounter a previously captured canonical trade after a
        # newer one.  The watch is a monotonic projection of event chronology:
        # an older trigger must never regress its identity or timestamp.  A
        # stable identity tie-break makes equal timestamps deterministic.
        if (existing.trigger_type == "CANONICAL_TRADE"
                and trigger_type == "CANONICAL_TRADE"
                and (utc_timestamp(trigger_timestamp_utc), trigger_id)
                <= (existing.trigger_timestamp_utc, existing.trigger_id)):
            return existing
        # Re-seeing the same (or older) pre-trade evidence must not continuously
        # lease the watch. Only fresher evidence may extend a prewatch lifetime.
        if (existing.trigger_type in PRETRADE_TRIGGER_TYPES
                and trigger_type in PRETRADE_TRIGGER_TYPES
                and utc_timestamp(trigger_timestamp_utc)
                <= existing.trigger_timestamp_utc):
            return existing
        next_due = existing.next_due_at_utc
        if trigger_type == "CANONICAL_TRADE":
            # Capture as soon as a real trade arrives, even when the discovery
            # watch had a later cadence tick scheduled.
            next_due = min(next_due, now)
        return replace(
            existing, trigger_type=trigger_type, trigger_id=trigger_id,
            trigger_timestamp_utc=trigger_timestamp_utc,
            expires_at_utc=max(existing.expires_at_utc, proposed_expiry),
            next_due_at_utc=next_due)
    return replace(
        existing, trigger_type=trigger_type, trigger_id=trigger_id,
        trigger_timestamp_utc=trigger_timestamp_utc,
        expires_at_utc=proposed_expiry, cadence_seconds=policy.cadence_seconds,
        state="ACTIVE", next_due_at_utc=now)


def register_market_watch(store, *, chain, asset, trigger_type, trigger_id,
                          trigger_timestamp_utc, now_utc,
                          policy=TargetedMarketWatchPolicyV1(),
                          functional_provenance=None):
    existing = store.get_by_asset(chain=chain, asset=asset)
    watch = (create_targeted_market_watch(
        chain=chain, asset=asset, trigger_type=trigger_type, trigger_id=trigger_id,
        trigger_timestamp_utc=trigger_timestamp_utc, now_utc=now_utc, policy=policy)
        if existing is None else renew_targeted_market_watch(
            existing, trigger_type=trigger_type, trigger_id=trigger_id,
            trigger_timestamp_utc=trigger_timestamp_utc, now_utc=now_utc, policy=policy))
    trigger = TargetedMarketWatchTriggerV1(
        watch.watch_id, trigger_type, trigger_id, trigger_timestamp_utc, now_utc)
    # Trigger identity excludes registration time.  Replaying an already
    # committed functional obligation must therefore be a true no-op: in
    # particular it must not reactivate or extend an expired watch.
    get_trigger = getattr(store, "get_trigger", None)
    prior = None if get_trigger is None else get_trigger(trigger.watch_trigger_id)
    if prior is not None:
        expected = trigger.to_dict()
        comparable = {
            key: value for key, value in expected.items()
            if key not in {"registered_at_utc", "trigger_timestamp_utc"}
        }
        prior_comparable = {
            key: value for key, value in prior.items()
            if key not in {"registered_at_utc", "trigger_timestamp_utc"}
        }
        if prior_comparable != comparable or existing is None:
            raise ValueError("conflicting targeted market watch trigger identity")
        confirm_effect = getattr(store, "confirm_trigger_effect", None)
        if confirm_effect is not None:
            confirm_effect(
                trigger.watch_trigger_id,
                functional_provenance=functional_provenance)
        return existing
    store.register(
        watch, trigger, max_active_watches=policy.max_active_watches,
        functional_provenance=functional_provenance)
    return watch


def trade_market_watch_is_timely(
        trade, *, now_utc, policy=TargetedMarketWatchPolicyV1()):
    if not isinstance(trade, CanonicalWalletTradeV1):
        raise ValueError("validated canonical trade required")
    if not isinstance(policy, TargetedMarketWatchPolicyV1):
        raise ValueError("validated targeted watch policy required")
    age_seconds = (_dt(now_utc) - _dt(trade.block_timestamp_utc)).total_seconds()
    return 0 <= age_seconds <= policy.duration_seconds


def register_trade_market_watch(trade, store, *, now_utc,
                                policy=TargetedMarketWatchPolicyV1()):
    if not isinstance(trade, CanonicalWalletTradeV1):
        raise ValueError("validated canonical trade required")
    return register_market_watch(
        store, chain=trade.chain, asset=trade.target.asset,
        trigger_type="CANONICAL_TRADE", trigger_id=trade.event_id,
        trigger_timestamp_utc=trade.block_timestamp_utc,
        now_utc=now_utc, policy=policy,
        functional_provenance=functional_effect_provenance(
            source_chain=trade.chain, source_signature=trade.tx_hash,
            source_wallets=(trade.wallet_address,)))


def market_watch_queue_metrics(watches, now_utc):
    """Describe due backlog without mutating scheduler state."""
    now = utc_timestamp(now_utc)
    rows = sorted((
        item for item in watches
        if isinstance(item, TargetedMarketWatchV1) and item.state == "ACTIVE"
        and item.next_due_at_utc <= now < item.expires_at_utc
    ), key=lambda item: (item.next_due_at_utc, item.watch_id))
    canonical = [item for item in rows if item.trigger_type == "CANONICAL_TRADE"]
    pretrade = [item for item in rows if item.trigger_type in PRETRADE_TRIGGER_TYPES]
    oldest_due_seconds = 0 if not rows else max(
        0, int((_dt(now) - _dt(rows[0].next_due_at_utc)).total_seconds()))
    return {
        "due_total": len(rows),
        "due_canonical": len(canonical),
        "due_pretrade": len(pretrade),
        "oldest_due_seconds": oldest_due_seconds,
    }


def select_due_market_watches(watches, now_utc, max_items):
    """Select due watches with bounded lane fairness and deterministic borrowing."""
    if type(max_items) is not int or max_items < 0:
        raise ValueError("max items must be an exact nonnegative integer")
    now = utc_timestamp(now_utc)
    rows = sorted((
        item for item in watches
        if isinstance(item, TargetedMarketWatchV1) and item.state == "ACTIVE"
        and item.next_due_at_utc <= now < item.expires_at_utc
    ), key=lambda item: (item.next_due_at_utc, item.watch_id))
    if not rows or max_items == 0:
        return ()
    canonical = [item for item in rows if item.trigger_type == "CANONICAL_TRADE"]
    pretrade = [item for item in rows if item.trigger_type in PRETRADE_TRIGGER_TYPES]
    if not canonical or not pretrade:
        return tuple(rows[:max_items])
    if max_items == 1:
        # With one slot there is no meaningful quota split. Oldest-due wins;
        # advancing that watch's due time lets the other lane take the next turn
        # instead of permanently starving pre-trade work behind canonical load.
        return tuple(rows[:1])

    # Guarantee progress in both lanes, then spend the remaining budget on
    # the globally oldest due work. This keeps deterministic anti-starvation
    # while adapting automatically when one lane accumulates more temporal debt.
    reserved_ids = {canonical[0].watch_id, pretrade[0].watch_id}
    selected = [
        item for item in rows
        if item.watch_id in reserved_ids
    ]
    selected_ids = {item.watch_id for item in selected}
    leftovers = [
        item for item in rows
        if item.watch_id not in selected_ids
    ]
    selected.extend(leftovers[:max_items - len(selected)])
    return tuple(selected[:max_items])


def next_scheduled_due(previous_due_at_utc, attempted_at_utc, cadence_seconds):
    if type(cadence_seconds) is not int or cadence_seconds <= 0:
        raise ValueError("cadence must be a positive exact integer")
    previous, attempted = _dt(previous_due_at_utc), _dt(attempted_at_utc)
    candidate = previous + timedelta(seconds=cadence_seconds)
    if candidate <= attempted:
        elapsed = (attempted - candidate).total_seconds()
        missed = int(elapsed // cadence_seconds) + 1
        candidate += timedelta(seconds=missed * cadence_seconds)
    return candidate.isoformat(timespec="microseconds").replace("+00:00", "Z")


def apply_market_watch_attempt(watch, attempt):
    if not isinstance(watch, TargetedMarketWatchV1) or not isinstance(
            attempt, TargetedMarketWatchAttemptV1):
        raise ValueError("validated watch and attempt required")
    if attempt.watch_id != watch.watch_id or attempt.due_at_utc != watch.next_due_at_utc:
        raise ValueError("attempt does not match scheduled watch")
    if attempt.status == "SKIPPED_EXPIRED":
        return replace(watch, state="EXPIRED", last_attempt_at_utc=attempt.attempted_at_utc)
    success = attempt.status == "SUCCESS"
    return replace(
        watch, last_attempt_at_utc=attempt.attempted_at_utc,
        last_success_at_utc=(attempt.attempted_at_utc if success else watch.last_success_at_utc),
        next_due_at_utc=next_scheduled_due(
            watch.next_due_at_utc, attempt.attempted_at_utc, watch.cadence_seconds),
        successful_observation_count=watch.successful_observation_count + int(success),
        failed_attempt_count=watch.failed_attempt_count + int(not success))


def expire_market_watch(watch, now_utc):
    now = utc_timestamp(now_utc)
    return replace(watch, state="EXPIRED") if (
        watch.state == "ACTIVE" and now >= watch.expires_at_utc) else watch


def cancel_market_watch(watch):
    if not isinstance(watch, TargetedMarketWatchV1):
        raise ValueError("validated targeted watch required")
    return replace(watch, state="CANCELLED")


def run_targeted_market_watch_cycle(
        store, *, provider=None, now_utc,
        policy=TargetedMarketWatchPolicyV1()):
    """Run one bounded cycle; a missing provider performs no acquisition."""
    now = utc_timestamp(now_utc)
    expired = 0
    for watch in store.list_watches(state="ACTIVE"):
        updated = expire_market_watch(watch, now)
        if updated != watch:
            attempt = TargetedMarketWatchAttemptV1(
                watch.watch_id, watch.next_due_at_utc, now, "SKIPPED_EXPIRED",
                None, "WATCH_EXPIRED")
            store.record_attempt(apply_market_watch_attempt(watch, attempt), attempt)
            expired += 1
    active = store.list_watches(state="ACTIVE")
    queue = market_watch_queue_metrics(active, now)
    due = select_due_market_watches(active, now, policy.max_attempts_per_cycle)
    selected_canonical = sum(
        item.trigger_type == "CANONICAL_TRADE" for item in due)
    selected_pretrade = sum(
        item.trigger_type in PRETRADE_TRIGGER_TYPES for item in due)
    counts = {
        **queue,
        "selected": len(due),
        "selected_canonical": selected_canonical,
        "selected_pretrade": selected_pretrade,
        "deferred_total": queue["due_total"] - len(due),
        "deferred_canonical": queue["due_canonical"] - selected_canonical,
        "deferred_pretrade": queue["due_pretrade"] - selected_pretrade,
        "attempted": 0, "success": 0, "failed": 0,
        "rate_limited": 0, "expired": expired,
    }
    if provider is None:
        return counts
    for watch in due:
        counts["attempted"] += 1
        try:
            observation_id = provider.acquire(watch, attempted_at_utc=now)
            attempt = TargetedMarketWatchAttemptV1(
                watch.watch_id, watch.next_due_at_utc, now, "SUCCESS",
                observation_id, None)
            counts["success"] += 1
        except MarketWatchRateLimitedError:
            attempt = TargetedMarketWatchAttemptV1(
                watch.watch_id, watch.next_due_at_utc, now, "RATE_LIMITED",
                None, "PROVIDER_RATE_LIMITED")
            counts["rate_limited"] += 1
        except Exception:
            attempt = TargetedMarketWatchAttemptV1(
                watch.watch_id, watch.next_due_at_utc, now, "FAILED",
                None, "PROVIDER_ACQUISITION_FAILED")
            counts["failed"] += 1
        store.record_attempt(apply_market_watch_attempt(watch, attempt), attempt)
    return counts


def main(argv=None):
    from m3m3.market_watch.cli_v1 import main as cli_main
    return cli_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
