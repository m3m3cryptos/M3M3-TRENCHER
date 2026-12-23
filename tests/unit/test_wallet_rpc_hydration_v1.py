"""Offline tests for fair bounded wallet RPC hydration V6.3."""
from collections import deque
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import (
    SolanaActivityRpcError,
    SolanaSignatureInfoV1,
)
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    WalletRpcDiscoveryBudgetV1,
    discover_wallet_rpc_signatures_once,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    SCHEDULER_VERSION,
    WalletRpcHydrationBudgetV1,
    hydrate_wallet_rpc_once,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)
from m3m3.storage.wallet_rpc_shadow_evidence_v1 import (
    ShadowEvidenceContradictionError,
)


NOW = "2026-09-22T14:00:00.000000Z"
ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
BASE_EVIDENCE = parse_get_transaction_response(
    FIXTURE.read_bytes(), source_identifier="fixture:v6.3")


def base58(value):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(value, "big")
    result = ""
    while number:
        number, remainder = divmod(number, 58)
        result = alphabet[remainder] + result
    return "1" * (len(value) - len(value.lstrip(b"\0"))) + (result or "")


def signature(number):
    return base58(number.to_bytes(64, "big"))


def wallet(number):
    return base58(number.to_bytes(32, "big"))


class Clock:
    def __init__(self, value=NOW):
        self.value = datetime.fromisoformat(value.replace("Z", "+00:00"))

    def __call__(self):
        return self.value.astimezone(timezone.utc).isoformat(
            timespec="microseconds").replace("+00:00", "Z")

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


class TransactionRpc:
    def __init__(self, slots, scripts=None):
        self.slots = dict(slots)
        self.scripts = {
            key: deque(value) for key, value in (scripts or {}).items()
        }
        self.calls = []

    def get_transaction(self, requested, *, commitment="confirmed"):
        self.calls.append((requested, commitment))
        if requested in self.scripts and self.scripts[requested]:
            action = self.scripts[requested].popleft()
            if isinstance(action, BaseException):
                raise action
            if action is not Ellipsis:
                return action
        return replace(
            BASE_EVIDENCE, signature=requested, slot=self.slots[requested])


def add_generation(
        store, *, wallet_number, start, count, lane="BACKLOG",
        kind="ACTIVITY", scope_key=None, purpose="SEED",
        commitment="confirmed", stream=None, now=NOW):
    if stream is None:
        stream = store.create_stream(
            chain=CHAIN, wallet_address=wallet(wallet_number),
            commitment=commitment, purpose=purpose, now_utc=now,
            processed_high_signature=signature(start - 1),
            processed_high_slot=start - 1)
    generation = store.open_generation(stream.stream_id, now_utc=now)
    spec = WalletRpcObligationSpecV1(
        kind, scope_key or wallet(wallet_number), lane)
    numbers = tuple(range(start + count - 1, start - 1, -1))
    before = None
    for offset in range(0, len(numbers), 100):
        batch = numbers[offset:offset + 100]
        rows = tuple(WalletRpcDiscoveredSignatureV1(
            signature(number), number,
            obligations=(spec,)) for number in batch)
        store.enqueue_discovery_page(
            generation.generation_id, rows,
            page_before_signature=before,
            next_before_signature=rows[-1].signature, now_utc=now)
        before = rows[-1].signature
    store.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
        now_utc=now)
    return stream, generation, {
        signature(number): number for number in numbers
    }


def budget(global_budget, *, per_wallet=None, live=0, backlog=None,
           retry_base=30):
    return WalletRpcHydrationBudgetV1(
        global_rpc_budget=global_budget,
        per_wallet_budget=per_wallet or global_budget,
        live_quota=live,
        backlog_quota=(global_budget - live if backlog is None else backlog),
        retry_base_seconds=retry_base,
        retry_max_seconds=3600)


def hydrated_signatures(store):
    identities = {
        (row.chain, row.commitment, row.signature)
        for row in store.list_hydration_obligations()
    }
    return {
        identity for identity in identities
        if store.get_signature(
            chain=identity[0], commitment=identity[1],
            signature=identity[2]).last_hydrated_at_utc is not None
    }


def test_scheduler_version_cannot_silently_replace_durable_rotation(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        original = store.save_scheduler_state(
            scheduler_key="test", last_wallet_address=wallet(1),
            live_deficit=1, backlog_deficit=2,
            scheduler_version=SCHEDULER_VERSION, now_utc=NOW)
        with pytest.raises(WalletRpcCatchupStateError, match="version"):
            store.save_scheduler_state(
                scheduler_key="test", last_wallet_address=wallet(2),
                live_deficit=0, backlog_deficit=0,
                scheduler_version="incompatible", now_utc=NOW)
        assert store.get_scheduler_state("test") == original


def test_busy_wallet_cannot_block_two_smaller_wallets(tmp_path):
    path = tmp_path / "queue.sqlite3"
    slots = {}
    with WalletRpcCatchupStoreV1(path) as store:
        for wallet_number, start, count in (
                (1, 10_000, 900), (2, 20_000, 2), (3, 30_000, 15)):
            _stream, _generation, added = add_generation(
                store, wallet_number=wallet_number, start=start, count=count)
            slots.update(added)
        rpc = TransactionRpc(slots)
        result = hydrate_wallet_rpc_once(
            rpc, store, budget=budget(
                6, per_wallet=2, live=0, backlog=6), now=Clock())

        counts = dict(result.per_wallet_admitted_count)
        assert counts == {wallet(1): 2, wallet(2): 2, wallet(3): 2}
        assert result.wallets_considered == 3
        assert result.wallets_serviced == 3
        assert result.wallets_deferred == 0
        assert result.rpc_admitted == result.rpc_success == 6


def test_per_wallet_cap_is_never_exceeded(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=100, count=20)
        result = hydrate_wallet_rpc_once(
            TransactionRpc(slots), store,
            budget=budget(10, per_wallet=2, live=0, backlog=10),
            now=Clock())
        assert result.rpc_admitted == 2
        assert dict(result.per_wallet_admitted_count) == {wallet(1): 2}


def test_global_rpc_cap_is_never_exceeded(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        slots = {}
        for number in range(1, 6):
            _stream, _generation, added = add_generation(
                store, wallet_number=number, start=number * 100, count=10)
            slots.update(added)
        result = hydrate_wallet_rpc_once(
            TransactionRpc(slots), store,
            budget=budget(3, per_wallet=3, live=0, backlog=3),
            now=Clock())
        assert result.rpc_budget == 3
        assert result.rpc_admitted == 3


def test_live_reservation_services_recent_work_before_large_backlog(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, backlog_slots = add_generation(
            store, wallet_number=1, start=100, count=100, lane="BACKLOG")
        _stream, _generation, live_slots = add_generation(
            store, wallet_number=2, start=1000, count=2, lane="LIVE")
        rpc = TransactionRpc(backlog_slots | live_slots)
        result = hydrate_wallet_rpc_once(
            rpc, store,
            budget=budget(4, per_wallet=4, live=2, backlog=2),
            now=Clock())

        assert {item[0] for item in rpc.calls[:2]} == set(live_slots)
        assert result.live_selected == 2
        assert result.backlog_selected == 2


@pytest.mark.parametrize("lane,live_quota,backlog_quota", (
    ("LIVE", 2, 2),
    ("BACKLOG", 2, 2),
))
def test_unused_lane_quota_is_lent(lane, live_quota, backlog_quota, tmp_path):
    with WalletRpcCatchupStoreV1(
            tmp_path / f"{lane.lower()}.sqlite3") as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=100, count=10, lane=lane)
        result = hydrate_wallet_rpc_once(
            TransactionRpc(slots), store,
            budget=WalletRpcHydrationBudgetV1(
                global_rpc_budget=5, per_wallet_budget=5,
                live_quota=live_quota, backlog_quota=backlog_quota),
            now=Clock())
        assert result.rpc_admitted == 5
        assert (result.live_selected if lane == "LIVE"
                else result.backlog_selected) == 5


def test_zero_reserved_lane_gets_a_durable_anti_starvation_turn(tmp_path):
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        stream, _generation, backlog_slots = add_generation(
            store, wallet_number=1, start=10, count=2, lane="BACKLOG")
        _stream, _generation, live_slots = add_generation(
            store, wallet_number=1, start=12, count=2, lane="LIVE",
            stream=stream)
    rpc = TransactionRpc(backlog_slots | live_slots)
    selected = []
    for _ in range(2):
        with WalletRpcCatchupStoreV1(path) as store:
            result = hydrate_wallet_rpc_once(
                rpc, store,
                budget=budget(1, per_wallet=1, live=1, backlog=0),
                now=Clock())
            selected.append(result.hydrated_transactions[0].selected_lane)
    assert selected == ["LIVE", "BACKLOG"]


def test_round_robin_rotation_survives_repeated_database_reopens(tmp_path):
    path = tmp_path / "queue.sqlite3"
    slots = {}
    owners = {}
    with WalletRpcCatchupStoreV1(path) as store:
        for wallet_number in (1, 2, 3):
            _stream, _generation, added = add_generation(
                store, wallet_number=wallet_number,
                start=wallet_number * 100, count=3)
            slots.update(added)
            owners.update({item: wallet_number for item in added})

    rpc = TransactionRpc(slots)
    served = []
    for _ in range(3):
        with WalletRpcCatchupStoreV1(path) as store:
            before = len(rpc.calls)
            result = hydrate_wallet_rpc_once(
                rpc, store,
                budget=budget(1, per_wallet=1, live=0, backlog=1),
                now=Clock())
            assert result.rpc_admitted == 1
            served.append(owners[rpc.calls[before][0]])
    assert set(served) == {1, 2, 3}
    with WalletRpcCatchupStoreV1(path) as store:
        state = store.get_scheduler_state("wallet-rpc-hydration-v1")
        assert state.scheduler_version == SCHEDULER_VERSION


def test_shared_seed_and_lineage_signature_uses_one_rpc_and_stays_pending(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        seed, _generation, slots = add_generation(
            store, wallet_number=1, start=42, count=1, lane="LIVE",
            kind="SEED_TRADE", scope_key="seed:one", purpose="SEED")
        _stream, _generation, duplicate = add_generation(
            store, wallet_number=1, start=42, count=1,
            kind="LINEAGE", scope_key="lineage:one",
            purpose="LINEAGE_LIVE")
        slots.update(duplicate)
        rpc = TransactionRpc(slots)
        result = hydrate_wallet_rpc_once(
            rpc, store, budget=budget(1, live=1, backlog=0), now=Clock())

        assert seed.wallet_address == wallet(1)
        assert result.rpc_admitted == 1
        assert len(rpc.calls) == 1
        assert result.shared_signature_hits == 1
        obligations = store.list_obligations()
        assert {item.kind for item in obligations} == {"SEED_TRADE", "LINEAGE"}
        assert {item.state for item in obligations} == {"PENDING"}


def test_timeout_enters_durable_retry_without_losing_work(tmp_path):
    path = tmp_path / "queue.sqlite3"
    clock = Clock()
    with WalletRpcCatchupStoreV1(path) as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        sig = next(iter(slots))
        result = hydrate_wallet_rpc_once(
            TransactionRpc(slots, {sig: [TimeoutError("timeout")]}),
            store, budget=budget(1), now=clock)
        assert result.rpc_failed == result.rpc_timeouts == 1
        assert result.retry_wait == 1
        assert store.list_obligations()[0].state == "RETRY_WAIT"
    with WalletRpcCatchupStoreV1(path) as store:
        fact = store.get_signature(
            chain=CHAIN, commitment="confirmed", signature=sig)
        assert fact.last_hydrated_at_utc is None
        assert fact.next_attempt_at_utc is not None
        assert store.list_pending_obligations()[0].signature == sig


def test_http_429_records_rate_limit_and_durable_retry(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        sig = next(iter(slots))
        rpc = TransactionRpc(slots, {sig: [
            SolanaActivityRpcError("RPC HTTP 429 rate limit"),
        ]})
        result = hydrate_wallet_rpc_once(
            rpc, store, budget=budget(1), now=Clock())
        assert result.rpc_failed == 1
        assert result.rpc_rate_limited == 1
        assert store.list_obligations()[0].last_error_code == "RPC_429"


@pytest.mark.parametrize("action,error_code,metric", (
    (OSError("transport down"), "RPC_TRANSPORT", "rpc_failed"),
    (object(), "RPC_MALFORMED_RESPONSE", "rpc_malformed"),
))
def test_transport_and_malformed_responses_remain_retryable(
        action, error_code, metric, tmp_path):
    with WalletRpcCatchupStoreV1(
            tmp_path / f"{error_code}.sqlite3") as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        sig = next(iter(slots))
        result = hydrate_wallet_rpc_once(
            TransactionRpc(slots, {sig: [action]}), store,
            budget=budget(1), now=Clock())
        assert getattr(result, metric) == 1
        obligation = store.list_obligations()[0]
        assert obligation.state == "RETRY_WAIT"
        assert obligation.last_error_code == error_code


def test_durable_evidence_contradiction_is_not_degraded_to_transport(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        sig = next(iter(slots))
        error = ShadowEvidenceContradictionError(
            "durable evidence changed", identity_key=f"{CHAIN}:{sig}")

        with pytest.raises(ShadowEvidenceContradictionError):
            hydrate_wallet_rpc_once(
                TransactionRpc(slots, {sig: [error]}), store,
                budget=budget(1), now=Clock())

        obligation = store.list_obligations()[0]
        assert obligation.state == "PENDING"
        assert obligation.last_error_code is None


def test_deterministic_slot_contradiction_blocks_instead_of_retrying(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream, generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        sig = next(iter(slots))
        contradiction = replace(
            BASE_EVIDENCE, signature=sig, slot=slots[sig] + 1)
        result = hydrate_wallet_rpc_once(
            TransactionRpc(slots, {sig: [contradiction]}), store,
            budget=budget(1), now=Clock())
        assert result.rpc_contradictions == 1
        assert result.blocked == 1
        assert result.retry_wait == 0
        assert store.list_obligations()[0].state == "BLOCKED"
        assert store.get_generation(generation.generation_id).state == "BLOCKED"
        assert store.get_stream(stream.stream_id).state == "BLOCKED"


def test_success_records_hydration_but_never_completes_functional_work(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1,
            kind="SEED_TRADE", scope_key="seed:one")
        sig = next(iter(slots))
        result = hydrate_wallet_rpc_once(
            TransactionRpc(slots), store, budget=budget(1), now=Clock())
        assert result.rpc_success == 1
        assert store.get_signature(
            chain=CHAIN, commitment="confirmed",
            signature=sig).last_hydrated_at_utc == NOW
        obligation = store.list_obligations()[0]
        assert obligation.state == "PENDING"
        assert obligation.completed_at_utc is None
        assert obligation.attempt_count == 0


def test_crash_after_rpc_before_hydration_commit_refetches_safely(tmp_path):
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        sig = next(iter(slots))
        crashing_rpc = TransactionRpc(slots)
        callbacks = []

        def crash_after_rpc():
            callbacks.append("heartbeat")
            if len(callbacks) == 2:
                raise RuntimeError("simulated process crash")

        with pytest.raises(RuntimeError, match="simulated process crash"):
            hydrate_wallet_rpc_once(
                crashing_rpc, store, budget=budget(1), now=Clock(),
                progress_callback=crash_after_rpc)
        assert len(crashing_rpc.calls) == 1
        assert store.get_signature(
            chain=CHAIN, commitment="confirmed",
            signature=sig).last_hydrated_at_utc is None
        assert store.list_obligations()[0].state == "PENDING"

    with WalletRpcCatchupStoreV1(path) as restarted:
        replay_rpc = TransactionRpc(slots)
        result = hydrate_wallet_rpc_once(
            replay_rpc, restarted, budget=budget(1), now=Clock())
        assert result.rpc_success == 1
        assert len(replay_rpc.calls) == 1


def test_restart_recognizes_persisted_hydration_without_raw_payload(tmp_path):
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        hydrate_wallet_rpc_once(
            TransactionRpc(slots), store, budget=budget(1), now=Clock())

    with WalletRpcCatchupStoreV1(path) as restarted:
        rpc = TransactionRpc(slots)
        result = hydrate_wallet_rpc_once(
            rpc, restarted, budget=budget(1), now=Clock())
        assert result.rpc_admitted == 0
        assert rpc.calls == []
        assert restarted.list_obligations()[0].state == "PENDING"


def test_retry_is_not_selected_before_next_attempt_and_releases_after(tmp_path):
    path = tmp_path / "queue.sqlite3"
    clock = Clock()
    with WalletRpcCatchupStoreV1(path) as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        sig = next(iter(slots))
        first = TransactionRpc(slots, {sig: [None]})
        failed = hydrate_wallet_rpc_once(
            first, store, budget=budget(1, retry_base=30), now=clock)
        assert failed.rpc_unavailable == 1
        immediate = TransactionRpc(slots)
        skipped = hydrate_wallet_rpc_once(
            immediate, store, budget=budget(1), now=clock)
        assert skipped.rpc_admitted == 0
        assert immediate.calls == []

        clock.advance(31)
        recovered = hydrate_wallet_rpc_once(
            immediate, store, budget=budget(1), now=clock)
        assert recovered.rpc_success == 1
        assert store.list_obligations()[0].state == "PENDING"


def test_commitment_scopes_do_not_collide(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, confirmed = add_generation(
            store, wallet_number=1, start=50, count=1,
            commitment="confirmed")
        _stream, _generation, finalized = add_generation(
            store, wallet_number=2, start=50, count=1,
            commitment="finalized")
        rpc = TransactionRpc(confirmed | finalized)
        result = hydrate_wallet_rpc_once(
            rpc, store,
            budget=budget(2, per_wallet=1, live=0, backlog=2),
            now=Clock())
        assert result.rpc_success == 2
        assert {commitment for _signature, commitment in rpc.calls} == {
            "confirmed", "finalized"}


def test_lineage_hydration_never_overtakes_oldest_pending_predecessor(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream, generation, slots = add_generation(
            store, wallet_number=1, start=10, count=2,
            kind="LINEAGE", scope_key="lineage:one", lane="BACKLOG",
            purpose="LINEAGE_LIVE")
        _stream, _live_generation, live_slots = add_generation(
            store, wallet_number=1, start=12, count=1,
            kind="LINEAGE", scope_key="lineage:one", lane="LIVE",
            purpose="LINEAGE_LIVE", stream=stream)
        slots.update(live_slots)
        rpc = TransactionRpc(slots)
        first = hydrate_wallet_rpc_once(
            rpc, store,
            budget=budget(3, per_wallet=3, live=2, backlog=1),
            now=Clock())
        assert first.rpc_admitted == 1
        assert first.live_selected == 0
        assert first.backlog_selected == 1
        assert rpc.calls[0][0] == signature(10)

        oldest = next(item for item in store.list_obligations(
            generation_id=generation.generation_id)
                      if item.signature == signature(10))
        store.mark_obligation_done(
            oldest.obligation_id, now_utc=NOW,
            completion_code="PROCESSED")
        second = hydrate_wallet_rpc_once(
            rpc, store,
            budget=budget(3, per_wallet=3, live=2, backlog=1),
            now=Clock())
        assert second.rpc_admitted == 1
        assert rpc.calls[-1][0] == signature(11)


def test_durable_lineage_frontier_blocks_later_seed_until_successor_is_head(
        tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, lineage_slots = add_generation(
            store, wallet_number=1, start=10, count=2,
            kind="LINEAGE", scope_key="lineage:one", lane="BACKLOG",
            purpose="LINEAGE_LIVE")
        _stream, _generation, seed_slots = add_generation(
            store, wallet_number=1, start=20, count=1,
            kind="SEED_TRADE", scope_key="seed:one", lane="BACKLOG",
            purpose="SEED")
        obligations = {
            row.signature: row for row in store.list_obligations()}
        chronology = {
            obligations[signature(10)].obligation_id: (0,),
            obligations[signature(11)].obligation_id: (1,),
            obligations[signature(20)].obligation_id: (2,),
        }
        rpc = TransactionRpc(lineage_slots | seed_slots)

        first = hydrate_wallet_rpc_once(
            rpc, store, budget=budget(1, live=0, backlog=1), now=Clock(),
            semantic_chronology_order=chronology)
        assert first.rpc_admitted == 1
        assert rpc.calls[-1][0] == signature(10)
        store.mark_obligation_done(
            obligations[signature(10)].obligation_id, now_utc=NOW,
            completion_code="PROCESSED")

        second = hydrate_wallet_rpc_once(
            rpc, store, budget=budget(1, live=0, backlog=1), now=Clock(),
            semantic_chronology_order=chronology)
        assert second.rpc_admitted == 1
        assert rpc.calls[-1][0] == signature(11)
        assert signature(20) not in {item[0] for item in rpc.calls}


def test_durable_chronology_applies_cap_before_fair_lane_rotation(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, older_slots = add_generation(
            store, wallet_number=1, start=10, count=1,
            lane="BACKLOG")
        _stream, _generation, newer_slots = add_generation(
            store, wallet_number=2, start=20, count=1, lane="LIVE")
        obligations = {
            row.signature: row for row in store.list_obligations()}
        chronology = {
            obligations[signature(10)].obligation_id: (0,),
            obligations[signature(20)].obligation_id: (1,),
        }
        rpc = TransactionRpc(older_slots | newer_slots)

        result = hydrate_wallet_rpc_once(
            rpc, store,
            budget=budget(1, per_wallet=1, live=1, backlog=0),
            now=Clock(), semantic_chronology_order=chronology)

        assert result.rpc_admitted == 1
        assert rpc.calls == [(signature(10), "confirmed")]


def test_durable_cap_does_not_pull_later_phase_from_shared_signature(
        tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _seed_stream, _generation, seed_slots = add_generation(
            store, wallet_number=1, start=10, count=2,
            kind="SEED_TRADE", scope_key="seed:one", purpose="SEED")
        _stream, _generation, lineage_slots = add_generation(
            store, wallet_number=1, start=10, count=1,
            kind="LINEAGE", scope_key="lineage:one",
            purpose="LINEAGE_BOOTSTRAP")
        obligations = {
            (row.signature, row.kind): row
            for row in store.list_obligations()}
        chronology = {
            obligations[(signature(10), "SEED_TRADE")].obligation_id: (0,),
            obligations[(signature(11), "SEED_TRADE")].obligation_id: (1,),
            obligations[(signature(10), "LINEAGE")].obligation_id: (2,),
        }
        rpc = TransactionRpc(seed_slots | lineage_slots)

        result = hydrate_wallet_rpc_once(
            rpc, store,
            budget=budget(1, per_wallet=1, live=0, backlog=1),
            now=Clock(), rehydrate_pending=True,
            semantic_chronology_order=chronology)

        assert result.rpc_admitted == 1
        assert result.hydrated_transactions[0].signature == signature(10)
        assert result.hydrated_transactions[0].obligation_ids == (
            obligations[(signature(10), "SEED_TRADE")].obligation_id,)


class HistoryRpc:
    def __init__(self, history):
        self.history = list(history)

    def get_signatures_for_address(self, _wallet, **config):
        rows = self.history
        before = config.get("before")
        if before is not None:
            index = next(index for index, item in enumerate(rows)
                         if item.signature == before)
            rows = rows[index + 1:]
        until = config.get("until")
        if until is not None:
            matches = [index for index, item in enumerate(rows)
                       if item.signature == until]
            if matches:
                rows = rows[:matches[0]]
        return tuple(rows[:config["limit"]])


def signature_info(number):
    return SolanaSignatureInfoV1(
        signature(number), number, None, None,
        1_700_000_000 + number, "confirmed")


def test_2500_backlog_and_new_live_generation_share_bounded_budget(tmp_path):
    path = tmp_path / "queue.sqlite3"
    clock = Clock()
    history_rpc = HistoryRpc(
        [signature_info(number) for number in range(2501, 0, -1)])
    old_cursor = SolanaWalletActivityCursorV1(
        wallet(1), signature(1), 1, "confirmed", NOW)
    backlog_spec = (WalletRpcObligationSpecV1(
        "ACTIVITY", wallet(1), "BACKLOG"),)
    result = None
    with WalletRpcCatchupStoreV1(path) as store:
        for cycle in range(10):
            result = discover_wallet_rpc_signatures_once(
                history_rpc, store, wallet=wallet(1), purpose="SEED",
                obligations=backlog_spec,
                budget=WalletRpcDiscoveryBudgetV1(
                    max_pages=5, page_limit=100),
                legacy_cursor=old_cursor if cycle == 0 else None,
                now=clock)
            if result.boundary_reached:
                break
        assert result.boundary_reached
        assert store.get_generation(result.generation_id).discovered_count == 2500

        history_rpc.history = [signature_info(2503), signature_info(2502),
                               *history_rpc.history]
        live = discover_wallet_rpc_signatures_once(
            history_rpc, store, wallet=wallet(1), purpose="SEED",
            obligations=(WalletRpcObligationSpecV1(
                "ACTIVITY", wallet(1), "LIVE"),),
            budget=WalletRpcDiscoveryBudgetV1(
                max_pages=2, page_limit=100), now=clock)
        assert live.boundary_reached
        assert store.get_generation(live.generation_id).discovered_count == 2

        slots = {signature(number): number for number in range(2, 2504)}
        rpc = TransactionRpc(slots)
        hydrated = hydrate_wallet_rpc_once(
            rpc, store,
            budget=budget(10, per_wallet=10, live=2, backlog=8),
            now=clock)
        assert hydrated.live_selected == 2
        assert hydrated.backlog_selected == 8
        assert {item[0] for item in rpc.calls[:2]} == {
            signature(2502), signature(2503)}
        assert hydrated.rpc_admitted == 10
        assert hydrated.pending_remaining == 2502


def _populate_budget_property_store(path):
    slots = {}
    with WalletRpcCatchupStoreV1(path) as store:
        for wallet_number in range(1, 5):
            _stream, _generation, added = add_generation(
                store, wallet_number=wallet_number,
                start=wallet_number * 100, count=5)
            slots.update(added)
    return slots


def test_large_budget_equals_small_budgets_with_restarts(tmp_path):
    large_path = tmp_path / "large.sqlite3"
    split_path = tmp_path / "split.sqlite3"
    slots = _populate_budget_property_store(large_path)
    assert slots == _populate_budget_property_store(split_path)

    with WalletRpcCatchupStoreV1(large_path) as store:
        large_rpc = TransactionRpc(slots)
        large = hydrate_wallet_rpc_once(
            large_rpc, store,
            budget=budget(20, per_wallet=20, live=0, backlog=20),
            now=Clock())
        assert large.rpc_success == 20
        expected = hydrated_signatures(store)
        expected_obligations = tuple(
            (item.obligation_id, item.state) for item in store.list_obligations())

    split_rpc = TransactionRpc(slots)
    for _ in range(20):
        with WalletRpcCatchupStoreV1(split_path) as store:
            partial = hydrate_wallet_rpc_once(
                split_rpc, store,
                budget=budget(3, per_wallet=1, live=0, backlog=3),
                now=Clock())
            if partial.rpc_admitted == 0:
                break
    with WalletRpcCatchupStoreV1(split_path) as store:
        assert hydrated_signatures(store) == expected
        assert tuple((item.obligation_id, item.state)
                     for item in store.list_obligations()) == expected_obligations
        assert all(item.state == "PENDING" for item in store.list_obligations())


def test_hydration_api_has_no_functional_store_side_effects(tmp_path):
    sentinels = {}
    for name in ("trades", "transfers", "lineage", "market", "fusion"):
        path = tmp_path / f"{name}.sqlite3"
        path.write_bytes(f"untouched:{name}".encode())
        sentinels[path] = path.read_bytes()

    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        _stream, _generation, slots = add_generation(
            store, wallet_number=1, start=10, count=1)
        events = []
        hydrate_wallet_rpc_once(
            TransactionRpc(slots), store, budget=budget(1), now=Clock(),
            progress_callback=lambda: events.append("heartbeat-opportunity"))
        assert events == ["heartbeat-opportunity", "heartbeat-opportunity"]
        assert store.table_names() == frozenset({
            "wallet_rpc_activation_binding_v1",
            "wallet_rpc_schema_metadata_v1",
            "wallet_rpc_discovery_stream_v1",
            "wallet_rpc_generation_v1",
            "wallet_rpc_signature_v1",
            "wallet_rpc_generation_signature_v1",
            "wallet_rpc_discovery_page_v1",
                "wallet_rpc_obligation_v1",
                "wallet_rpc_obligation_required_receipt_v1",
            "wallet_rpc_completion_code_v1",
            "wallet_rpc_boundary_proof_promotion_v1",
            "wallet_rpc_scheduler_state_v1",
        })
    assert {path: path.read_bytes() for path in sentinels} == sentinels


def _many_obligations_one_signature(store, count):
    stream = store.create_stream(
        chain=CHAIN, wallet_address=wallet(1), commitment="confirmed",
        purpose="SEED", now_utc=NOW, processed_high_signature=signature(9),
        processed_high_slot=9)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    specs = tuple(
        WalletRpcObligationSpecV1("ACTIVITY", wallet(1000 + index), "BACKLOG")
        for index in range(count))
    row = WalletRpcDiscoveredSignatureV1(
        signature(10), 10, obligations=specs)
    store.enqueue_discovery_page(
        generation.generation_id, (row,), page_before_signature=None,
        next_before_signature=row.signature, now_utc=NOW)
    store.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
        now_utc=NOW)
    return signature(10), tuple(
        sorted(item.obligation_id for item in store.list_hydration_obligations()))


@pytest.mark.parametrize("method", ["mark_hydration_retry", "mark_hydration_blocked"])
def test_hydration_failure_marks_stay_within_sqlite_variable_limit(
        tmp_path, monkeypatch, method):
    import sqlite3
    from m3m3.storage import sqlite_bounded_v1
    monkeypatch.setattr(sqlite_bounded_v1, "SQLITE_IN_CHUNK_SIZE_V1", 7)
    outcomes = []
    for name, limit in (("plain", None), ("limited", 40)):
        with WalletRpcCatchupStoreV1(tmp_path / f"{name}.sqlite3") as store:
            sig, ids = _many_obligations_one_signature(store, 60)
            assert len(ids) == 60
            if limit is not None:
                store._connection.setlimit(
                    sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)
            kwargs = dict(
                chain=CHAIN, commitment="confirmed", signature=sig,
                obligation_ids=ids, now_utc=NOW, error_code="RPC_TEST")
            if method == "mark_hydration_retry":
                kwargs["next_attempt_at_utc"] = "2026-09-22T14:01:00.000000Z"
            getattr(store, method)(**kwargs)
            outcomes.append((
                tuple((r.obligation_id, r.state, r.attempt_count)
                      for r in store.list_obligations()),
                tuple(g.state for g in store.list_generations()),
            ))
    assert outcomes[0] == outcomes[1]
    expected = "RETRY_WAIT" if method == "mark_hydration_retry" else "BLOCKED"
    assert {state for _, state, _ in outcomes[0][0]} == {expected}
