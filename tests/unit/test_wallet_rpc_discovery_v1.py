"""Offline tests for bounded persistent wallet RPC signature discovery V6.2."""
from pathlib import Path
import sqlite3

import pytest

from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.ingestion.solana.wallet_activity_v1 import (
    SolanaActivityRpcError, SolanaSignatureInfoV1,
)
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    BOOTSTRAP_BOUNDED_HISTORY,
    WalletRpcDiscoveryBudgetV1,
    discover_wallet_rpc_signatures_once,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcObligationSpecV1,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FunctionalEffectReceiptV1, _receipt_hash, canonical_effect_digest,
    functional_effect_provenance,
)
from m3m3.storage.prospective_campaign_v1 import campaign_maintenance_guard


NOW = "2026-09-22T12:00:00.000000Z"
ROOT = Path(__file__).resolve().parents[2]


def activity_effect_receipt(obligation):
    database_id = "a" * 32
    digest = canonical_effect_digest({"fixture": "activity"})
    provenance = functional_effect_provenance(
        source_chain=obligation.chain,
        source_signature=obligation.signature,
        source_wallets=(obligation.wallet_address,))
    receipt_hash = _receipt_hash(
        database_instance_id=database_id, role="activity", sequence=1,
        effect_identity="fixture:activity", effect_kind="ACTIVITY_OBSERVATION",
        effect_digest=digest, previous_receipt_hash=None,
        provenance=provenance)
    return FunctionalEffectReceiptV1(
        database_id, "activity", 1, "fixture:activity",
        "ACTIVITY_OBSERVATION", digest, None, receipt_hash, NOW, provenance)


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


def wallet(number=1):
    return base58(number.to_bytes(32, "big"))


def info(number, slot=None, *, block_time=1_700_000_000,
         status="confirmed"):
    return SolanaSignatureInfoV1(
        signature(number), number if slot is None else slot,
        None, None, block_time, status)


def cursor(number=9000, slot=None, *, wallet_number=1):
    return SolanaWalletActivityCursorV1(
        wallet(wallet_number), signature(number),
        number if slot is None else slot, "confirmed", NOW)


def seed_obligations(wallet_number=1):
    return (
        WalletRpcObligationSpecV1("ACTIVITY", wallet(wallet_number)),
        WalletRpcObligationSpecV1("SEED_TRADE", f"seed:{wallet_number}", "LIVE"),
    )


def lineage_obligations(scope="lineage:alpha"):
    return (WalletRpcObligationSpecV1("LINEAGE", scope),)


class HistoryRpc:
    """Standard `before`/exclusive `until` history with mutable head."""

    def __init__(self, history):
        self.history = list(history)
        self.calls = []

    def get_signatures_for_address(self, requested_wallet, **config):
        self.calls.append((requested_wallet, dict(config)))
        before = config.get("before")
        until = config.get("until")
        start = 0
        if before is not None:
            matches = [index for index, item in enumerate(self.history)
                       if item.signature == before]
            if not matches:
                raise AssertionError("test history does not contain before checkpoint")
            start = matches[0] + 1
        rows = self.history[start:]
        if until is not None:
            matches = [index for index, item in enumerate(rows)
                       if item.signature == until]
            if matches:
                rows = rows[:matches[0]]
        return tuple(rows[:config["limit"]])


class ScriptedRpc:
    def __init__(self, pages):
        self.pages = list(pages)
        self.calls = []

    def get_signatures_for_address(self, requested_wallet, **config):
        self.calls.append((requested_wallet, dict(config)))
        if not self.pages:
            raise AssertionError("unexpected signature RPC request")
        page = self.pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return tuple(page)


def discover(rpc, store, *, max_pages=10, page_limit=100,
             max_signatures=None, purpose="SEED", obligations=None,
             legacy_cursor=None, wallet_number=1, **kwargs):
    return discover_wallet_rpc_signatures_once(
        rpc, store, wallet=wallet(wallet_number), purpose=purpose,
        obligations=obligations or seed_obligations(wallet_number),
        commitment="confirmed", legacy_cursor=legacy_cursor,
        budget=WalletRpcDiscoveryBudgetV1(
            max_pages=max_pages, page_limit=page_limit,
            max_signatures=max_signatures),
        now=lambda: NOW, **kwargs)


def generation_snapshot(store, generation_id):
    return (
        store.get_generation(generation_id),
        store.list_generation_signatures(generation_id),
        store.list_obligations(generation_id=generation_id),
        store.list_discovery_pages(generation_id),
    )


def test_generation_identity_changes_when_same_history_is_batched_differently(
        tmp_path):
    history = tuple(info(number) for number in range(106, 99, -1))
    old = cursor(100, 100)
    generation_ids = []
    for name, page_limit in (("two", 2), ("three", 3), ("two-again", 2)):
        with WalletRpcCatchupStoreV1(tmp_path / f"{name}.sqlite3") as store:
            result = discover(
                HistoryRpc(history), store, max_pages=10,
                page_limit=page_limit, legacy_cursor=old)
            assert [item.signature for item in store.list_generation_signatures(
                result.generation_id)] == [
                    signature(number) for number in range(106, 100, -1)]
            generation_ids.append(result.generation_id)

    assert generation_ids[0] != generation_ids[1]
    assert generation_ids[0] == generation_ids[2]


def test_single_page_reaches_boundary_without_queueing_boundary_signature(tmp_path):
    old = cursor(100, 100)
    rpc = ScriptedRpc(((
        info(110, 110), info(109, 109), info(108, 108), info(100, 100),
    ),))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        result = discover(
            rpc, store, page_limit=10, legacy_cursor=old)
        generation = store.get_generation(result.generation_id)
        queued = store.list_generation_signatures(result.generation_id)

        assert result.pages_requested == 1
        assert result.signatures_received == 4
        assert result.signatures_new == 3
        assert result.boundary_signatures_excluded == 1
        assert result.generations_opened == 1
        assert result.generations_sealed == 1
        assert result.boundary_reached
        assert result.pending_obligations == 6
        assert generation.state == "SEALED"
        assert generation.boundary_proof_kind == "EXPLICIT_SIGNATURE_BOUNDARY"
        assert generation.boundary_proof_confidence == "VERIFIED"
        proof_page = store.list_discovery_pages(result.generation_id)[-1]
        assert generation.boundary_proof_page_id == proof_page.page_id
        assert proof_page.boundary_proof_kind == generation.boundary_proof_kind
        assert [item.signature for item in queued] == [
            signature(110), signature(109), signature(108)]
        assert store.get_signature(
            chain=CHAIN, commitment="confirmed",
            signature=signature(100)) is None


def test_multi_page_boundary_preserves_provider_history_positions(tmp_path):
    old = cursor(100, 100)
    history = [info(number, number) for number in range(109, 99, -1)]
    rpc = HistoryRpc(history)
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        result = discover(
            rpc, store, max_pages=10, page_limit=3, legacy_cursor=old)
        queued = store.list_generation_signatures(result.generation_id)

        assert result.pages_requested == 4
        assert result.signatures_received == 9
        assert result.signatures_new == 9
        assert result.boundary_reached
        assert result.boundary_proof_kind == "EMPTY_UNTIL_RESPONSE"
        assert result.boundary_proof_confidence == "PROVIDER_ASSUMED"
        generation = store.get_generation(result.generation_id)
        proof_page = store.list_discovery_pages(result.generation_id)[-1]
        assert proof_page.response_signature_count == 0
        assert generation.boundary_proof_page_id == proof_page.page_id
        assert [item.history_position for item in queued] == list(range(9))
        assert [item.signature for item in queued] == [
            signature(number) for number in range(109, 100, -1)]


def test_budget_exhaustion_leaves_durable_scanning_checkpoint(tmp_path):
    old = cursor(100, 100)
    history = [info(number, number) for number in range(110, 99, -1)]
    rpc = HistoryRpc(history)
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        result = discover(
            rpc, store, max_pages=2, page_limit=2, legacy_cursor=old)
        stream = store.get_stream(result.stream_id)
        generation = store.get_generation(result.generation_id)

        assert result.pages_requested == 2
        assert result.signatures_new == 4
        assert result.budget_exhausted
        assert not result.boundary_reached
        assert generation.state == "SCANNING"
        assert stream.scan_before_signature == signature(107)
        assert generation.discovered_count == 4


def test_more_than_2500_signatures_progress_across_cycles_and_restarts(tmp_path):
    path = tmp_path / "queue.sqlite3"
    old = cursor(1, 1000)
    new_rows = [
        info(number + 2, 3500 - number)
        for number in range(2501)
    ]
    rpc = HistoryRpc([*new_rows, info(1, 1000)])
    totals = {"pages": 0, "new": 0}
    counts = []
    final = None

    for run in range(20):
        with WalletRpcCatchupStoreV1(path) as store:
            result = discover(
                rpc, store, max_pages=3, page_limit=100,
                legacy_cursor=old if run == 0 else None)
            totals["pages"] += result.pages_requested
            totals["new"] += result.signatures_new
            counts.append(store.get_generation(result.generation_id).discovered_count)
            if result.boundary_reached:
                final = result
                break

    assert final is not None
    # The final explicit empty response is the provider-assumed boundary proof;
    # a short nonempty page is deliberately insufficient.
    assert totals == {"pages": 27, "new": 2501}
    assert counts[0] == 300
    assert counts == sorted(counts)
    with WalletRpcCatchupStoreV1(path) as store:
        generation = store.get_generation(final.generation_id)
        queued = store.list_generation_signatures(final.generation_id)
        assert generation.state == "SEALED"
        assert generation.discovered_count == 2501
        assert len(queued) == 2501
        assert [item.history_position for item in queued] == list(range(2501))
        assert [item.signature for item in queued] == [
            item.signature for item in new_rows]
        obligations = store.list_obligations(generation_id=final.generation_id)
        assert len(obligations) == 5002
        assert all(item.state == "PENDING" for item in obligations)


def test_restart_after_page_continues_from_durable_scan_before(tmp_path):
    path = tmp_path / "queue.sqlite3"
    old = cursor(100, 100)
    rpc = HistoryRpc([info(number, number) for number in range(106, 99, -1)])
    with WalletRpcCatchupStoreV1(path) as store:
        first = discover(
            rpc, store, max_pages=1, page_limit=2, legacy_cursor=old)
        checkpoint = first.scan_checkpoint
        generation_id = first.generation_id

    with WalletRpcCatchupStoreV1(path) as restarted:
        second = discover(rpc, restarted, max_pages=10, page_limit=2)
        assert rpc.calls[1][1]["before"] == checkpoint
        assert second.generation_id == generation_id
        assert second.boundary_reached
        assert restarted.get_generation(generation_id).discovered_count == 6


def test_exact_page_replay_is_idempotent(tmp_path):
    old = cursor(100, 100)
    first_page = (info(104, 104), info(103, 103))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            ScriptedRpc((first_page,)), store,
            max_pages=1, page_limit=2, legacy_cursor=old)
        before = generation_snapshot(store, first.generation_id)
        replay = discover(
            ScriptedRpc((first_page,)), store,
            max_pages=1, page_limit=2)

        assert replay.signatures_new == 0
        assert replay.signatures_replayed == 2
        assert replay.scan_checkpoint == signature(103)
        assert generation_snapshot(store, first.generation_id) == before


def test_short_stale_replay_cannot_falsely_prove_boundary(tmp_path):
    old = cursor(100, 100)
    first_page = (info(104, 104), info(103, 103))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            ScriptedRpc((first_page,)), store,
            max_pages=1, page_limit=2, legacy_cursor=old)
        replay = discover(
            ScriptedRpc((first_page,)), store,
            max_pages=1, page_limit=100)
        assert replay.signatures_replayed == 2
        assert not replay.boundary_reached
        assert replay.generation_state == "SCANNING"

        sealed = discover(
            ScriptedRpc(((),)), store,
            max_pages=1, page_limit=100)
        assert sealed.boundary_reached
        assert sealed.generation_id == first.generation_id
        assert sealed.generation_state == "SEALED"


def test_repeated_response_cannot_modify_a_sealed_generation(tmp_path):
    old = cursor(100, 100)
    page = (info(102, 102), info(101, 101), info(100, 100))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        sealed = discover(
            ScriptedRpc((page,)), store,
            max_pages=1, page_limit=10, legacy_cursor=old)
        snapshot = generation_snapshot(store, sealed.generation_id)
        with pytest.raises(SolanaActivityRpcError, match="older than"):
            discover(
                ScriptedRpc((page,)), store,
                max_pages=1, page_limit=10)
        assert generation_snapshot(store, sealed.generation_id) == snapshot
        assert store.get_scanning_generation(sealed.stream_id) is None


def test_contradictory_page_replay_rolls_back_atomically(tmp_path):
    old = cursor(100, 100)
    first_page = (info(104, 104), info(103, 103))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            ScriptedRpc((first_page,)), store,
            max_pages=1, page_limit=2, legacy_cursor=old)
        before = generation_snapshot(store, first.generation_id)
        checkpoint = store.get_stream(first.stream_id).scan_before_signature

        contradictory = (info(104, 999), info(103, 103))
        with pytest.raises(
                WalletRpcCatchupStateError,
                match="exact durable receipt|slot contradicts"):
            discover(
                ScriptedRpc((contradictory,)), store,
                max_pages=1, page_limit=2)
        assert generation_snapshot(store, first.generation_id) == before
        assert store.get_stream(first.stream_id).scan_before_signature == checkpoint


def test_pagination_cannot_regress_toward_newer_history(tmp_path):
    old = cursor(100, 100)
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            ScriptedRpc(((info(104, 104), info(103, 103)),)), store,
            max_pages=1, page_limit=2, legacy_cursor=old)
        snapshot = generation_snapshot(store, first.generation_id)
        with pytest.raises(SolanaActivityRpcError, match="regressed"):
            discover(
                ScriptedRpc(((info(105, 105), info(102, 102)),)), store,
                max_pages=1, page_limit=2)
        assert generation_snapshot(store, first.generation_id) == snapshot
        assert store.get_stream(
            first.stream_id).scan_before_signature == signature(103)


def test_new_activity_during_scan_is_captured_by_later_generation(tmp_path):
    old = cursor(100, 100)
    original = [info(number, number) for number in range(110, 99, -1)]
    rpc = HistoryRpc(original)
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            rpc, store, max_pages=1, page_limit=3, legacy_cursor=old)
        rpc.history = [info(112, 112), info(111, 111), *original]
        completed_old = discover(rpc, store, max_pages=10, page_limit=3)
        caught_live = discover(rpc, store, max_pages=10, page_limit=3)

        old_rows = store.list_generation_signatures(first.generation_id)
        live_rows = store.list_generation_signatures(caught_live.generation_id)
        assert completed_old.generation_id == first.generation_id
        assert completed_old.boundary_reached
        assert [item.signature for item in old_rows] == [
            signature(number) for number in range(110, 100, -1)]
        assert caught_live.generation_id != first.generation_id
        assert [item.signature for item in live_rows] == [
            signature(112), signature(111)]
        stream = store.get_stream(caught_live.stream_id)
        assert stream.discovered_high_signature == signature(112)
        assert stream.processed_high_signature == signature(100)


def test_empty_page_has_no_fictitious_work_and_can_seal_existing_scan(tmp_path):
    old = cursor(100, 100)
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        empty = discover(
            HistoryRpc((info(100, 100),)), store,
            max_pages=1, page_limit=1, legacy_cursor=old)
        assert empty.boundary_reached
        assert empty.generation_id is None
        assert empty.pending_obligations == 0

        scanning = discover(
            ScriptedRpc(((info(101, 101),),)), store,
            max_pages=1, page_limit=1)
        assert scanning.generation_state == "SCANNING"
        sealed = discover(
            HistoryRpc((info(101, 101), info(100, 100))), store,
            max_pages=1, page_limit=1)
        assert sealed.boundary_reached
        assert sealed.generation_id == scanning.generation_id
        assert sealed.generation_state == "SEALED"


@pytest.mark.parametrize("message", [
    "RPC transport failure",
    "RPC HTTP 429 rate limit",
])
def test_rpc_failure_does_not_change_durable_checkpoint(tmp_path, message):
    old = cursor(100, 100)
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            ScriptedRpc(((info(104, 104), info(103, 103)),)), store,
            max_pages=1, page_limit=2, legacy_cursor=old)
        snapshot = generation_snapshot(store, first.generation_id)
        checkpoint = store.get_stream(first.stream_id).scan_before_signature

        with pytest.raises(SolanaActivityRpcError, match=message):
            discover(
                ScriptedRpc((SolanaActivityRpcError(message),)), store,
                max_pages=1, page_limit=2)
        assert generation_snapshot(store, first.generation_id) == snapshot
        assert store.get_stream(first.stream_id).scan_before_signature == checkpoint


def test_new_seed_wallet_bootstraps_from_now_without_backfill(tmp_path):
    rpc = HistoryRpc((info(103, 103), info(102, 102), info(101, 101)))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        anchored = discover(rpc, store, max_pages=5, page_limit=100)
        stream = store.get_stream(anchored.stream_id)
        assert anchored.bootstrap_anchored
        assert anchored.pages_requested == 1
        assert anchored.signatures_received == 1
        assert anchored.generation_id is None
        assert stream.processed_high_signature == signature(103)
        assert stream.discovered_high_signature == signature(103)
        assert store.signature_count() == 0

        rpc.history.insert(0, info(104, 104))
        live = discover(rpc, store, max_pages=5, page_limit=100)
        assert live.boundary_reached
        assert [item.signature for item in store.list_generation_signatures(
            live.generation_id)] == [signature(104)]


def test_empty_from_now_activation_survives_restart_and_queues_first_signature(
        tmp_path):
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        activated = discover(
            ScriptedRpc(((),)), store, max_pages=1, page_limit=1)
        stream = store.get_stream(activated.stream_id)
        assert activated.bootstrap_anchored
        assert activated.boundary_reached
        assert activated.boundary_proof_kind == "FROM_NOW_EMPTY_HEAD"
        assert activated.boundary_proof_confidence == "PROVIDER_ASSUMED"
        assert stream.activation_proof_kind == "FROM_NOW_EMPTY_HEAD"
        assert stream.activation_fence_at_utc == NOW
        assert stream.activation_observed_at_utc == NOW
        assert stream.empty_head_observation_count == 1
        assert stream.processed_high_signature is None
        assert stream.discovered_high_signature is None

    with WalletRpcCatchupStoreV1(path) as restarted:
        caught = discover(
            HistoryRpc((info(1, 1),)), restarted,
            max_pages=3, page_limit=1)
        generation = restarted.get_generation(caught.generation_id)
        assert caught.boundary_reached
        assert caught.signatures_new == 1
        assert generation.state == "SEALED"
        assert generation.seal_reason == "FROM_NOW_ACTIVATION_FENCE"
        assert generation.boundary_proof_kind == (
            "FROM_NOW_ACTIVATION_FENCE_EXHAUSTION")
        assert generation.boundary_proof_confidence == "PROVIDER_ASSUMED"
        assert [item.signature for item in
                restarted.list_generation_signatures(caught.generation_id)] == [
                    signature(1)]
        pending = restarted.list_pending_obligations(
            generation_id=caught.generation_id)
        assert len(pending) == 2
        assert restarted.get_stream(
            caught.stream_id).processed_high_signature is None

        for item in pending:
                restarted.mark_obligation_done(
                    item.obligation_id, now_utc=NOW,
                    completion_code=("OBSERVED" if item.kind == "ACTIVITY"
                                     else "NO_CANDIDATE"),
                    required_receipts=(activity_effect_receipt(item),)
                    if item.kind == "ACTIVITY" else ())
        readiness = restarted.generation_readiness(
            caught.generation_id, authority_policy="AUTHORITATIVE")
        assert readiness.functional_complete
        assert not readiness.authority_eligible
        assert not readiness.committable
        with campaign_maintenance_guard(
                f"{restarted.database_path}.campaign.json") as authority:
            with pytest.raises(WalletRpcCatchupStateError, match="verified"):
                restarted.commit_generation(
                    caught.generation_id, now_utc=NOW,
                    maintenance_authority=authority)
        assert restarted.get_stream(
            caught.stream_id).processed_high_signature is None


def test_repeated_empty_from_now_observations_preserve_later_activity(tmp_path):
    path = tmp_path / "queue.sqlite3"
    for _ in range(10):
        with WalletRpcCatchupStoreV1(path) as store:
            empty = discover(
                ScriptedRpc(((),)), store, max_pages=1, page_limit=2)
            assert empty.boundary_reached

    with WalletRpcCatchupStoreV1(path) as store:
        stream = store.get_stream(empty.stream_id)
        assert stream.empty_head_observation_count == 10

    history = (info(3, 3), info(2, 2), info(1, 1))
    rpc = HistoryRpc(history)
    final = None
    for _ in range(5):
        with WalletRpcCatchupStoreV1(path) as store:
            final = discover(rpc, store, max_pages=1, page_limit=2)
            if final.boundary_reached:
                break
    assert final is not None and final.boundary_reached
    with WalletRpcCatchupStoreV1(path) as store:
        assert [item.signature for item in store.list_generation_signatures(
            final.generation_id)] == [signature(3), signature(2), signature(1)]
        assert len(store.list_pending_obligations(
            generation_id=final.generation_id)) == 6


@pytest.mark.parametrize("message", [
    "RPC timeout after empty activation",
    "RPC HTTP 429 after empty activation",
])
def test_empty_from_now_activation_survives_transient_rpc_error(
        tmp_path, message):
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        activated = discover(
            ScriptedRpc(((),)), store, max_pages=1, page_limit=1)
        before = store.get_stream(activated.stream_id)

    with WalletRpcCatchupStoreV1(path) as restarted:
        with pytest.raises(SolanaActivityRpcError, match=message):
            discover(
                ScriptedRpc((SolanaActivityRpcError(message),)),
                restarted, max_pages=1, page_limit=1)
        assert restarted.get_stream(activated.stream_id) == before

    with WalletRpcCatchupStoreV1(path) as restarted:
        caught = discover(
            HistoryRpc((info(1, 1),)), restarted,
            max_pages=3, page_limit=1)
        assert caught.boundary_reached
        assert [item.signature for item in
                restarted.list_generation_signatures(caught.generation_id)] == [
                    signature(1)]


def test_first_activity_after_empty_activation_can_span_many_pages(tmp_path):
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        discover(ScriptedRpc(((),)), store, max_pages=1, page_limit=100)

    history = tuple(info(number, number) for number in range(205, 0, -1))
    rpc = HistoryRpc(history)
    final = None
    for _ in range(10):
        with WalletRpcCatchupStoreV1(path) as store:
            final = discover(rpc, store, max_pages=1, page_limit=100)
            if final.boundary_reached:
                break
    assert final is not None and final.boundary_reached
    with WalletRpcCatchupStoreV1(path) as store:
        generation = store.get_generation(final.generation_id)
        assert generation.discovered_count == 205
        assert generation.seal_reason == "FROM_NOW_ACTIVATION_FENCE"
        assert [item.signature for item in store.list_generation_signatures(
            final.generation_id)] == [
                signature(number) for number in range(205, 0, -1)]


def test_short_page_without_previous_boundary_does_not_seal_safely(tmp_path):
    old = cursor(100, 100)
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        short = discover(
            ScriptedRpc(((info(103, 103), info(102, 102), info(101, 101)),)),
            store, max_pages=1, page_limit=100, legacy_cursor=old)
        generation = store.get_generation(short.generation_id)
        assert not short.boundary_reached
        assert short.boundary_proof_kind is None
        assert generation.state == "SCANNING"
        assert generation.seal_reason is None
        assert store.list_discovery_pages(short.generation_id)[0].boundary_proof_kind is None

        assumed = discover(
            ScriptedRpc(((),)), store, max_pages=1, page_limit=100)
        generation = store.get_generation(short.generation_id)
        assert assumed.boundary_reached
        assert generation.state == "SEALED"
        assert generation.boundary_proof_kind == "EMPTY_UNTIL_RESPONSE"
        assert generation.boundary_proof_confidence == "PROVIDER_ASSUMED"


@pytest.mark.parametrize("replay", [
    (info(2, 100), info(1, 100)),
    (info(2, 100), info(3, 100), info(1, 100)),
    (info(4, 100), info(3, 100), info(2, 100), info(1, 100)),
    (
        SolanaSignatureInfoV1(
            signature(3), 100, None, "changed memo",
            1_700_000_000, "confirmed"),
        info(2, 100), info(1, 100),
    ),
])
def test_non_exact_page_replay_is_a_contradiction(tmp_path, replay):
    old = cursor(100, 50)
    original = (info(3, 100), info(2, 100), info(1, 100))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            ScriptedRpc((original,)), store,
            max_pages=1, page_limit=3, legacy_cursor=old)
        snapshot = generation_snapshot(store, first.generation_id)
        checkpoint = store.get_stream(first.stream_id).scan_before_signature

        with pytest.raises(
                WalletRpcCatchupStateError, match="exact durable receipt"):
            discover(
                ScriptedRpc((replay,)), store,
                max_pages=1, page_limit=max(3, len(replay)))
        assert generation_snapshot(store, first.generation_id) == snapshot
        assert store.get_stream(
            first.stream_id).scan_before_signature == checkpoint


def test_exact_replay_receipt_captures_order_count_and_checkpoints(tmp_path):
    old = cursor(100, 100)
    page = (info(103, 103), info(102, 102), info(101, 101))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        first = discover(
            ScriptedRpc((page,)), store,
            max_pages=1, page_limit=3, legacy_cursor=old)
        receipt = store.list_discovery_pages(first.generation_id)[0]
        assert receipt.page_ordinal == 0
        assert receipt.requested_before_signature is None
        assert receipt.outgoing_before_signature == signature(101)
        assert receipt.response_signature_count == 3
        assert receipt.queued_signature_count == 3
        assert len(receipt.response_ordered_digest) == 64
        assert len(receipt.queued_ordered_digest) == 64

        replay = discover(
            ScriptedRpc((page,)), store, max_pages=1, page_limit=3)
        assert replay.signatures_replayed == 3
        assert store.list_discovery_pages(first.generation_id) == (receipt,)


def test_page_receipt_failure_rolls_back_signatures_obligations_and_checkpoint(
        tmp_path):
    old = cursor(100, 100)
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        store.initialize_stream_from_legacy_cursor(
            old, purpose="SEED", now_utc=NOW)
        with store._connection:
            store._connection.execute("""
                CREATE TRIGGER fail_discovery_page_receipt
                BEFORE INSERT ON wallet_rpc_discovery_page_v1
                BEGIN
                    SELECT RAISE(ABORT,'simulated page-commit crash');
                END
            """)
        with pytest.raises(sqlite3.IntegrityError, match="simulated"):
            discover(
                ScriptedRpc(((info(101, 101),),)), store,
                max_pages=1, page_limit=1)

        stream_id = store.stream_id(CHAIN, wallet(), "confirmed", "SEED")
        stream = store.get_stream(stream_id)
        generation = store.get_scanning_generation(stream_id)
        assert generation is not None
        assert generation.discovered_count == 0
        assert stream.scan_before_signature is None
        assert stream.scan_high_signature is None
        assert store.signature_count() == 0
        assert store.list_generation_signatures(generation.generation_id) == ()
        assert store.list_obligations(generation_id=generation.generation_id) == ()
        assert store.list_discovery_pages(generation.generation_id) == ()


def test_empty_activation_split_budgets_equal_continuous_discovery(tmp_path):
    histories = tuple(info(number, number) for number in range(23, 0, -1))
    continuous_path = tmp_path / "continuous-empty.sqlite3"
    split_path = tmp_path / "split-empty.sqlite3"

    for path in (continuous_path, split_path):
        for _ in range(3):
            with WalletRpcCatchupStoreV1(path) as store:
                discover(
                    ScriptedRpc(((),)), store, max_pages=1, page_limit=5)

    with WalletRpcCatchupStoreV1(continuous_path) as store:
        continuous = discover(
            HistoryRpc(histories), store, max_pages=100, page_limit=5)
        continuous_snapshot = generation_snapshot(
            store, continuous.generation_id)
        continuous_stream = store.get_stream(continuous.stream_id)

    split = None
    split_rpc = HistoryRpc(histories)
    for _ in range(20):
        with WalletRpcCatchupStoreV1(split_path) as store:
            split = discover(
                split_rpc, store, max_pages=1, page_limit=5)
            if split.boundary_reached:
                break
    assert split is not None and split.boundary_reached
    with WalletRpcCatchupStoreV1(split_path) as store:
        split_snapshot = generation_snapshot(store, split.generation_id)
        split_stream = store.get_stream(split.stream_id)

    assert split_snapshot == continuous_snapshot
    assert split_stream == continuous_stream


def test_crash_between_empty_response_and_activation_commit_cannot_create_gap(
        tmp_path, monkeypatch):
    path = tmp_path / "queue.sqlite3"

    class SimulatedCrash(BaseException):
        pass

    with WalletRpcCatchupStoreV1(path) as store:
        def crash_before_finalize(*_args, **_kwargs):
            raise SimulatedCrash()

        monkeypatch.setattr(
            store, "complete_from_now_empty_activation",
            crash_before_finalize)
        with pytest.raises(SimulatedCrash):
            discover(
                ScriptedRpc(((),)), store, max_pages=1, page_limit=1)
        stream_id = store.stream_id(CHAIN, wallet(), "confirmed", "SEED")
        pending = store.get_stream(stream_id)
        assert pending.activation_proof_kind == "FROM_NOW_PENDING_HEAD"
        assert pending.activation_proof_confidence == "LOCAL_DURABLE_FENCE"
        assert pending.activation_fence_at_utc == NOW
        assert pending.activation_observed_at_utc is None
        assert pending.processed_high_signature is None

    with WalletRpcCatchupStoreV1(path) as restarted:
        caught = discover(
            HistoryRpc((info(1, 1),)), restarted,
            max_pages=3, page_limit=1)
        assert caught.boundary_reached
        assert caught.signatures_new == 1
        assert [item.signature for item in
                restarted.list_generation_signatures(caught.generation_id)] == [
                    signature(1)]
        assert len(restarted.list_pending_obligations(
            generation_id=caught.generation_id)) == 2


def test_invalid_rpc_row_cannot_create_stream_or_generation(tmp_path):
    invalid = SolanaSignatureInfoV1(
        signature(1), -1, None, None, 1_700_000_000, "confirmed")
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        with pytest.raises(SolanaActivityRpcError, match="invalid slot"):
            discover(
                ScriptedRpc(((invalid,),)), store,
                max_pages=1, page_limit=1)
        stream_id = store.stream_id(CHAIN, wallet(), "confirmed", "SEED")
        stream = store.get_stream(stream_id)
        assert stream.activation_proof_kind == "FROM_NOW_PENDING_HEAD"
        assert stream.processed_high_signature is None
        assert stream.discovered_high_signature is None
        assert store.get_scanning_generation(stream_id) is None
        assert store.signature_count() == 0


def test_lineage_bootstrap_requires_and_honors_explicit_slot_boundary(tmp_path):
    rpc = HistoryRpc((
        info(105, 105), info(104, 104), info(100, 100), info(99, 99),
    ))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        result = discover(
            rpc, store, purpose="LINEAGE_BOOTSTRAP",
            obligations=lineage_obligations(), legacy_cursor=None,
            bootstrap_policy=BOOTSTRAP_BOUNDED_HISTORY,
            boundary_slot=100)
        generation = store.get_generation(result.generation_id)
        assert result.boundary_reached
        assert generation.state == "SEALED"
        assert generation.seal_reason == "SLOT_BOUNDARY_REACHED"
        assert [item.signature for item in store.list_generation_signatures(
            result.generation_id)] == [
                signature(105), signature(104), signature(100)]

    with WalletRpcCatchupStoreV1(tmp_path / "other.sqlite3") as store:
        with pytest.raises(ValueError, match="slot or time boundary"):
            discover(
                rpc, store, purpose="LINEAGE_BOOTSTRAP",
                obligations=lineage_obligations(),
                bootstrap_policy=BOOTSTRAP_BOUNDED_HISTORY)


def test_lineage_restart_uses_durable_boundary_without_reconfiguration(tmp_path):
    path = tmp_path / "queue.sqlite3"
    history = (
        info(105, 105), info(104, 104), info(100, 100), info(99, 99),
    )
    with WalletRpcCatchupStoreV1(path) as store:
        first = discover(
            HistoryRpc(history), store, max_pages=1, page_limit=2,
            purpose="LINEAGE_BOOTSTRAP", obligations=lineage_obligations(),
            bootstrap_policy=BOOTSTRAP_BOUNDED_HISTORY,
            boundary_slot=100)
        assert first.generation_state == "SCANNING"

    with WalletRpcCatchupStoreV1(path) as restarted:
        finished = discover(
            HistoryRpc(history), restarted, max_pages=2, page_limit=10,
            purpose="LINEAGE_BOOTSTRAP", obligations=lineage_obligations(),
            bootstrap_policy=BOOTSTRAP_BOUNDED_HISTORY)
        assert finished.generation_id == first.generation_id
        assert finished.generation_state == "SEALED"
        assert restarted.get_generation(
            finished.generation_id).seal_reason == "SLOT_BOUNDARY_REACHED"


def test_seed_and_lineage_share_signature_fact_but_keep_obligations(tmp_path):
    old = cursor(100, 100)
    rpc = HistoryRpc((info(101, 101), info(100, 100)))
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        seed = discover(
            rpc, store, purpose="SEED", obligations=seed_obligations(),
            legacy_cursor=old)
        lineage = discover(
            rpc, store, purpose="LINEAGE_LIVE",
            obligations=lineage_obligations(), legacy_cursor=old)

        assert store.signature_count() == 1
        assert store.generation_signature_count(seed.generation_id) == 1
        assert store.generation_signature_count(lineage.generation_id) == 1
        obligations = store.list_obligations(wallet_address=wallet())
        assert {(item.kind, item.scope_key) for item in obligations} == {
            ("ACTIVITY", wallet()),
            ("SEED_TRADE", "seed:1"),
            ("LINEAGE", "lineage:alpha"),
        }
        assert all(item.state == "PENDING" for item in obligations)


def test_repeated_restarts_equal_continuous_discovery(tmp_path):
    old = cursor(100, 100)
    history = [info(number, number) for number in range(357, 99, -1)]
    continuous_path = tmp_path / "continuous.sqlite3"
    split_path = tmp_path / "split.sqlite3"

    with WalletRpcCatchupStoreV1(continuous_path) as store:
        continuous = discover(
            HistoryRpc(history), store, max_pages=100, page_limit=17,
            legacy_cursor=old)
        continuous_snapshot = generation_snapshot(
            store, continuous.generation_id)
        continuous_stream = store.get_stream(continuous.stream_id)

    split_rpc = HistoryRpc(history)
    split = None
    for run in range(100):
        with WalletRpcCatchupStoreV1(split_path) as store:
            split = discover(
                split_rpc, store, max_pages=1, page_limit=17,
                legacy_cursor=old if run == 0 else None)
            if split.boundary_reached:
                break
    assert split is not None and split.boundary_reached
    with WalletRpcCatchupStoreV1(split_path) as store:
        split_snapshot = generation_snapshot(store, split.generation_id)
        split_stream = store.get_stream(split.stream_id)

    assert split_snapshot == continuous_snapshot
    assert split_stream.discovered_high_signature == (
        continuous_stream.discovered_high_signature)
    assert split_stream.discovered_high_slot == continuous_stream.discovered_high_slot
    assert split_stream.scan_before_signature == continuous_stream.scan_before_signature


def test_max_signatures_is_a_deterministic_secondary_budget(tmp_path):
    old = cursor(100, 100)
    history = [info(number, number) for number in range(120, 99, -1)]
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        result = discover(
            HistoryRpc(history), store, max_pages=10, page_limit=10,
            max_signatures=7, legacy_cursor=old)
        assert result.pages_requested == 1
        assert result.signatures_received == 7
        assert result.signatures_new == 7
        assert result.budget_exhausted
        assert result.scan_checkpoint == signature(114)


def test_discovery_component_has_no_hydration_or_live_runtime_integration():
    source = (ROOT / "src/m3m3/ingestion/solana/wallet_rpc_discovery_v1.py").read_text(
        encoding="utf-8")
    assert ".get_transaction(" not in source
    assert "poll_solana_wallet_activity_once" not in source
    assert "poll_solana_live_trades_once" not in source
    assert "poll_live_lineages_once" not in source
    assert "runtime_supervisor" not in source
