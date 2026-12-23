"""Offline state-machine tests for persistent wallet RPC catch-up V6.1."""
from pathlib import Path
import sqlite3

import pytest

from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryPromotionEvidenceV1,
    WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    FunctionalEffectReceiptV1, _receipt_hash, canonical_effect_digest,
    functional_effect_provenance,
)
from m3m3.storage.database_identity_v1 import DatabaseIdentityV1
from m3m3.storage.prospective_campaign_v1 import campaign_maintenance_guard


NOW = "2026-09-22T10:00:00.000000Z"
LATER = "2026-09-22T10:01:00.000000Z"
RETRY_AT = "2026-09-22T10:00:30.000000Z"


def effect_receipt(obligation, role="activity"):
    database_id = "a" * 32
    effect_kind = {
        "activity": "ACTIVITY_OBSERVATION",
        "trades": "CANONICAL_TRADE",
    }[role]
    identity = f"fixture:{role}:{obligation.obligation_id}"
    digest = canonical_effect_digest({"fixture": identity})
    provenance = functional_effect_provenance(
        source_chain=obligation.chain,
        source_signature=obligation.signature,
        source_wallets=(obligation.wallet_address,))
    receipt_hash = _receipt_hash(
        database_instance_id=database_id, role=role, sequence=1,
        effect_identity=identity, effect_kind=effect_kind,
        effect_digest=digest, previous_receipt_hash=None,
        provenance=provenance)
    return FunctionalEffectReceiptV1(
        database_id, role, 1, identity, effect_kind, digest,
        None, receipt_hash, NOW, provenance)


class FixtureEffectStore:
    def __init__(self, role, receipts):
        self.database_identity = DatabaseIdentityV1(role, "a" * 32, NOW)
        self.receipts = {
            (item.receipt_sequence, item.receipt_hash): item
            for item in receipts if item.role == role
        }

    def validate_functional_effect_receipt(
            self, *, receipt_sequence, receipt_hash):
        try:
            return self.receipts[(receipt_sequence, receipt_hash)]
        except KeyError as error:
            raise ValueError("fixture receipt mismatch") from error


def commit(store, generation, *, now_utc):
    receipts = tuple(
        effect_receipt(store.get_obligation(item.obligation_id))
        for item in store.required_functional_receipts(
            generation_id=generation.generation_id))
    with campaign_maintenance_guard(
            Path(f"{store.database_path}.campaign.json")) as authority:
        return store.commit_generation(
            generation.generation_id, now_utc=now_utc,
            maintenance_authority=authority,
            functional_stores={
                "activity": FixtureEffectStore("activity", receipts)})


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


def obligation(kind="ACTIVITY", scope_key=None, lane="BACKLOG"):
    return WalletRpcObligationSpecV1(
        kind, scope_key or wallet(1), lane)


def discovered(number, *, slot=None, obligations=None):
    return WalletRpcDiscoveredSignatureV1(
        signature(number), number if slot is None else slot,
        obligations=tuple(obligations or (obligation(),)))


def create_stream(store, *, wallet_number=1, purpose="SEED", cursor_number=9000):
    return store.create_stream(
        chain=CHAIN, wallet_address=wallet(wallet_number),
        commitment="confirmed", purpose=purpose, now_utc=NOW,
        processed_high_signature=signature(cursor_number),
        processed_high_slot=cursor_number)


def enqueue_page(store, generation, items, *, before=None):
    items = tuple(items)
    return store.enqueue_discovery_page(
        generation.generation_id, items, page_before_signature=before,
        next_before_signature=items[-1].signature, now_utc=NOW)


def seal(store, generation):
    store.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
        now_utc=NOW)
    return store.promote_boundary_proof(
        generation.generation_id,
        WalletRpcBoundaryPromotionEvidenceV1(
            WalletRpcBoundaryProofV1(
                "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
            "a" * 64, signature=generation.low_boundary_signature),
        now_utc=NOW)


def test_schema_is_additive_namespaced_and_requires_a_dedicated_database(tmp_path):
    path = tmp_path / "wallet-rpc.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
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

    unrelated = tmp_path / "legacy.sqlite3"
    connection = sqlite3.connect(unrelated)
    connection.execute("CREATE TABLE legacy_cursor(value TEXT)")
    connection.commit()
    connection.close()
    with pytest.raises(ValueError, match="dedicated"):
        WalletRpcCatchupStoreV1(unrelated)


def test_discovery_page_and_pagination_checkpoint_are_atomic(tmp_path):
    path = tmp_path / "queue.sqlite3"
    with WalletRpcCatchupStoreV1(path) as store:
        first_stream = create_stream(store, wallet_number=1)
        first_generation = store.open_generation(
            first_stream.stream_id, now_utc=NOW)
        enqueue_page(store, first_generation, (discovered(1, slot=10),))

        second_stream = create_stream(store, wallet_number=2)
        second_generation = store.open_generation(
            second_stream.stream_id, now_utc=NOW)
        conflicting_page = (
            discovered(2, slot=20),
            discovered(1, slot=999),
        )
        with pytest.raises(WalletRpcCatchupStateError, match="slot contradicts"):
            enqueue_page(store, second_generation, conflicting_page)

        persisted = store.get_stream(second_stream.stream_id)
        assert persisted.scan_before_signature is None
        assert store.get_generation(second_generation.generation_id).discovered_count == 0
        assert store.generation_signature_count(second_generation.generation_id) == 0
        assert store.list_obligations(
            generation_id=second_generation.generation_id) == ()
        assert store.get_signature(
            chain=CHAIN, commitment="confirmed", signature=signature(2)) is None


def test_pending_from_now_fence_cannot_be_falsely_recovered_without_work(
        tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = store.prepare_from_now_stream(
            chain=CHAIN, wallet_address=wallet(1), commitment="confirmed",
            purpose="SEED", now_utc=NOW)
        with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint"):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_discovery_stream_v1
                       SET activation_proof_kind='FROM_NOW_RECOVERED_FENCE',
                           activation_proof_confidence='PROVIDER_ASSUMED',
                           activation_observed_at_utc=?
                     WHERE stream_id=?
                """, (NOW, stream.stream_id))
        persisted = store.get_stream(stream.stream_id)
        assert persisted.activation_proof_kind == "FROM_NOW_PENDING_HEAD"
        assert persisted.discovered_high_signature is None


def test_discovery_requires_exact_checkpoint_and_is_idempotent(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = create_stream(store)
        generation = store.open_generation(stream.stream_id, now_utc=NOW)
        specs = (
            obligation("ACTIVITY", wallet(1)),
            obligation("SEED_TRADE", "seed:alpha", "LIVE"),
        )
        item = discovered(10, obligations=specs)
        enqueue_page(store, generation, (item, item))
        assert store.signature_count() == 1
        assert store.generation_signature_count(generation.generation_id) == 1
        assert len(store.list_obligations(
            generation_id=generation.generation_id)) == 2

        with pytest.raises(WalletRpcCatchupStateError, match="duplicate page"):
            enqueue_page(store, generation, (
                item,
                discovered(10, obligations=(
                    obligation("LINEAGE", "lineage:alpha"),)),
            ))

        # An uncertain caller may replay the exact already-committed page.
        enqueue_page(store, generation, (item, item), before=None)
        assert store.signature_count() == 1
        assert len(store.list_obligations(
            generation_id=generation.generation_id)) == 2

        contradictory = discovered(10, obligations=(
            obligation("ACTIVITY", wallet(1), "LIVE"),
            obligation("SEED_TRADE", "seed:alpha", "LIVE"),
        ))
        with pytest.raises(WalletRpcCatchupStateError, match="contradicts"):
            enqueue_page(store, generation, (contradictory,), before=None)

        with pytest.raises(WalletRpcCatchupStateError, match="checkpoint"):
            enqueue_page(store, generation, (discovered(9),), before=None)


def test_crash_after_discovery_retains_every_pending_obligation(tmp_path):
    path = tmp_path / "queue.sqlite3"
    store = WalletRpcCatchupStoreV1(path)
    stream = create_stream(store)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    items = tuple(discovered(number) for number in (3, 2, 1))
    enqueue_page(store, generation, items)
    store.close()

    with WalletRpcCatchupStoreV1(path) as restarted:
        persisted = restarted.get_stream(stream.stream_id)
        assert persisted.scan_before_signature == signature(1)
        assert restarted.get_generation(generation.generation_id).state == "SCANNING"
        pending = restarted.list_pending_obligations(
            generation_id=generation.generation_id)
        assert [item.signature for item in pending] == [
            signature(1), signature(2), signature(3)]


def test_crash_during_hydration_resumes_only_unfinished_obligations(tmp_path):
    path = tmp_path / "queue.sqlite3"
    store = WalletRpcCatchupStoreV1(path)
    stream = create_stream(store)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    enqueue_page(store, generation, (discovered(2), discovered(1)))
    seal(store, generation)
    oldest, newest = store.list_obligations(
        generation_id=generation.generation_id)
    store.mark_signature_hydrated(
        chain=CHAIN, commitment="confirmed", signature=oldest.signature,
        now_utc=NOW)
    store.mark_obligation_done(
        oldest.obligation_id, now_utc=NOW, completion_code="OBSERVED",
        required_receipts=(effect_receipt(oldest),))
    store.close()

    with WalletRpcCatchupStoreV1(path) as restarted:
        assert [item.obligation_id for item in restarted.list_pending_obligations(
            generation_id=generation.generation_id)] == [newest.obligation_id]
        states = {item.obligation_id: item.state for item in
                  restarted.list_obligations(generation_id=generation.generation_id)}
        assert states == {oldest.obligation_id: "DONE", newest.obligation_id: "PENDING"}
        assert restarted.get_obligation(
            oldest.obligation_id).completion_code == \
            "OBSERVED"
        assert restarted.get_signature(
            chain=CHAIN, commitment="confirmed",
            signature=oldest.signature).rpc_attempt_count == 1
        assert not restarted.generation_can_advance(generation.generation_id)


def test_crash_after_effects_before_cursor_commit_is_repairable(tmp_path):
    path = tmp_path / "queue.sqlite3"
    store = WalletRpcCatchupStoreV1(path)
    stream = create_stream(store, cursor_number=100)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    enqueue_page(store, generation, (discovered(101),))
    seal(store, generation)
    work = store.list_pending_obligations(
        generation_id=generation.generation_id)[0]
    store.mark_obligation_done(
        work.obligation_id, now_utc=NOW, completion_code="OBSERVED",
        required_receipts=(effect_receipt(work),))
    assert store.generation_can_advance(generation.generation_id)
    assert store.get_stream(stream.stream_id).processed_high_signature == signature(100)
    store.close()

    with WalletRpcCatchupStoreV1(path) as restarted:
        assert restarted.generation_can_advance(generation.generation_id)
        commit(restarted, generation, now_utc=LATER)
        persisted = restarted.get_stream(stream.stream_id)
        assert persisted.processed_high_signature == signature(101)
        assert persisted.processed_high_slot == 101
        assert restarted.get_generation(generation.generation_id).state == "COMMITTED"


def test_pending_work_cannot_advance_cursor_via_api_or_sql(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = create_stream(store, cursor_number=100)
        generation = store.open_generation(stream.stream_id, now_utc=NOW)
        enqueue_page(store, generation, (discovered(101),))
        seal(store, generation)

        with pytest.raises(WalletRpcCatchupStateError, match="pending"):
            commit(store, generation, now_utc=NOW)
        with pytest.raises(sqlite3.IntegrityError, match="committed generation"):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_discovery_stream_v1
                       SET processed_high_signature=?,processed_high_slot=?
                     WHERE stream_id=?
                """, (signature(101), 101, stream.stream_id))
        assert store.get_stream(stream.stream_id).processed_high_signature == signature(100)


def test_sealed_generation_is_immutable_and_commits_only_when_complete(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = create_stream(store)
        generation = store.open_generation(stream.stream_id, now_utc=NOW)
        enqueue_page(store, generation, (discovered(10),))
        sealed = seal(store, generation)
        assert sealed.seal_reason == "LOW_BOUNDARY_REACHED"
        assert not store.generation_can_advance(generation.generation_id)

        with pytest.raises(WalletRpcCatchupStateError, match="not open"):
            store.enqueue_discovery_page(
                generation.generation_id, (discovered(9),),
                page_before_signature=signature(10),
                next_before_signature=signature(9), now_utc=NOW)
        work = store.list_pending_obligations(
            generation_id=generation.generation_id)[0]
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            with store._connection:
                store._connection.execute(
                    "DELETE FROM wallet_rpc_obligation_v1 WHERE obligation_id=?",
                    (work.obligation_id,))

        store.mark_obligation_done(
            work.obligation_id, now_utc=NOW, completion_code="OBSERVED",
            required_receipts=(effect_receipt(work),))
        assert store.generation_can_advance(generation.generation_id)
        commit(store, generation, now_utc=LATER)
        assert store.get_generation(generation.generation_id).state == "COMMITTED"


def test_s10_through_s1_remain_no_gap_after_only_three_are_processed(tmp_path):
    path = tmp_path / "queue.sqlite3"
    store = WalletRpcCatchupStoreV1(path)
    stream = create_stream(store, cursor_number=100)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    enqueue_page(store, generation, tuple(
        discovered(number) for number in range(10, 0, -1)))
    seal(store, generation)
    ordered = store.list_pending_obligations(
        generation_id=generation.generation_id)
    assert [item.signature for item in ordered] == [
        signature(number) for number in range(1, 11)]
    for item in ordered[:3]:
        store.mark_obligation_done(
            item.obligation_id, now_utc=NOW, completion_code="OBSERVED",
            required_receipts=(effect_receipt(item),))
    assert store.get_stream(stream.stream_id).processed_high_signature == signature(100)
    assert not store.generation_can_advance(generation.generation_id)
    store.close()

    with WalletRpcCatchupStoreV1(path) as restarted:
        pending = restarted.list_pending_obligations(
            generation_id=generation.generation_id)
        assert [item.signature for item in pending] == [
            signature(number) for number in range(4, 11)]
        assert restarted.get_stream(
            stream.stream_id).processed_high_signature == signature(100)
        with pytest.raises(WalletRpcCatchupStateError, match="pending"):
            commit(restarted, generation, now_utc=LATER)


def test_generation_can_persist_more_than_one_thousand_signatures(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = create_stream(store, cursor_number=5000)
        generation = store.open_generation(stream.stream_id, now_utc=NOW)
        numbers = list(range(1100, 0, -1))
        before = None
        for offset in range(0, len(numbers), 100):
            page = tuple(discovered(number) for number in numbers[offset:offset + 100])
            enqueue_page(store, generation, page, before=before)
            before = page[-1].signature
        sealed = seal(store, generation)
        assert sealed.discovered_count == 1100
        assert store.generation_signature_count(generation.generation_id) == 1100
        assert len(store.list_pending_obligations(
            generation_id=generation.generation_id)) == 1100


def test_multiple_wallets_have_independent_generations_and_watermarks(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        busy = create_stream(store, wallet_number=1, cursor_number=100)
        idle = create_stream(store, wallet_number=2, cursor_number=200)
        busy_generation = store.open_generation(busy.stream_id, now_utc=NOW)
        idle_generation = store.open_generation(idle.stream_id, now_utc=NOW)
        enqueue_page(store, busy_generation, (discovered(101),))
        enqueue_page(store, idle_generation, (
            discovered(201, obligations=(obligation(scope_key=wallet(2)),)),))
        seal(store, busy_generation)
        seal(store, idle_generation)

        busy_work = store.list_pending_obligations(
            generation_id=busy_generation.generation_id)[0]
        store.mark_obligation_done(
            busy_work.obligation_id, now_utc=NOW,
            completion_code="OBSERVED",
            required_receipts=(effect_receipt(busy_work),))
        commit(store, busy_generation, now_utc=LATER)

        assert store.get_stream(busy.stream_id).processed_high_signature == signature(101)
        assert store.get_stream(idle.stream_id).processed_high_signature == signature(200)
        assert len(store.list_pending_obligations(
            generation_id=idle_generation.generation_id)) == 1


def test_new_activity_forms_a_later_generation_without_overtaking_backlog(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = create_stream(store, cursor_number=100)
        backlog = store.open_generation(stream.stream_id, now_utc=NOW)
        enqueue_page(store, backlog, (discovered(110), discovered(109)))
        seal(store, backlog)

        live = store.open_generation(stream.stream_id, now_utc=LATER)
        assert live.low_boundary_signature == signature(110)
        enqueue_page(store, live, (discovered(111),))

        # Finishing the old generation cannot hide the active scan.
        for item in store.list_pending_obligations(
                generation_id=backlog.generation_id):
            store.mark_obligation_done(
                item.obligation_id, now_utc=LATER,
                completion_code="OBSERVED",
                required_receipts=(effect_receipt(item),))
        commit(store, backlog, now_utc=LATER)
        persisted = store.get_stream(stream.stream_id)
        assert persisted.state == "SCANNING"
        assert persisted.processed_high_signature == signature(110)
        assert persisted.scan_before_signature == signature(111)

        seal(store, live)
        live_work = store.list_pending_obligations(
            generation_id=live.generation_id)[0]
        store.mark_obligation_done(
            live_work.obligation_id, now_utc=LATER,
            completion_code="OBSERVED",
            required_receipts=(effect_receipt(live_work),))
        assert store.generation_can_advance(live.generation_id)
        commit(store, live, now_utc=LATER)
        assert store.get_stream(
            stream.stream_id).processed_high_signature == signature(111)


def test_later_complete_generation_cannot_overtake_prior_pending_generation(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = create_stream(store, cursor_number=100)
        prior = store.open_generation(stream.stream_id, now_utc=NOW)
        enqueue_page(store, prior, (discovered(110),))
        seal(store, prior)
        later = store.open_generation(stream.stream_id, now_utc=LATER)
        enqueue_page(store, later, (discovered(111),))
        seal(store, later)
        later_work = store.list_pending_obligations(
            generation_id=later.generation_id)[0]
        store.mark_obligation_done(
            later_work.obligation_id, now_utc=LATER,
            completion_code="OBSERVED",
            required_receipts=(effect_receipt(later_work),))

        assert not store.generation_can_advance(later.generation_id)
        with pytest.raises(WalletRpcCatchupStateError, match="prior"):
            commit(store, later, now_utc=LATER)
        assert store.get_stream(
            stream.stream_id).processed_high_signature == signature(100)


def test_shared_signature_deduplicates_hydration_not_functional_obligations(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        seed = create_stream(store, purpose="SEED")
        lineage = create_stream(store, purpose="LINEAGE_LIVE")
        seed_generation = store.open_generation(seed.stream_id, now_utc=NOW)
        lineage_generation = store.open_generation(lineage.stream_id, now_utc=NOW)
        shared = signature(42)
        enqueue_page(store, seed_generation, (
            discovered(42, obligations=(
                obligation("SEED_TRADE", "seed:alpha", "LIVE"),)),))
        enqueue_page(store, lineage_generation, (
            discovered(42, obligations=(
                obligation("LINEAGE", "lineage:alpha"),)),))

        assert store.signature_count() == 1
        obligations = store.list_pending_obligations(wallet_address=wallet(1))
        assert {(item.kind, item.scope_key) for item in obligations} == {
            ("SEED_TRADE", "seed:alpha"),
            ("LINEAGE", "lineage:alpha"),
        }
        store.mark_signature_hydrated(
            chain=CHAIN, commitment="confirmed", signature=shared, now_utc=NOW)
        assert store.get_signature(
            chain=CHAIN, commitment="confirmed",
            signature=shared).rpc_attempt_count == 1
        assert len(store.list_pending_obligations(wallet_address=wallet(1))) == 2


def test_retry_wait_survives_restart_and_requires_eligibility(tmp_path):
    path = tmp_path / "queue.sqlite3"
    store = WalletRpcCatchupStoreV1(path)
    stream = create_stream(store)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    enqueue_page(store, generation, (discovered(1),))
    seal(store, generation)
    work = store.list_pending_obligations(
        generation_id=generation.generation_id)[0]
    store.mark_signature_retry(
        chain=CHAIN, commitment="confirmed", signature=work.signature,
        now_utc=NOW, next_attempt_at_utc=RETRY_AT, error_code="RPC_429")
    store.mark_obligation_retry(
        work.obligation_id, now_utc=NOW, next_attempt_at_utc=RETRY_AT,
        error_code="RPC_429")
    store.close()

    with WalletRpcCatchupStoreV1(path) as restarted:
        pending = restarted.list_pending_obligations(
            generation_id=generation.generation_id)
        assert len(pending) == 1 and pending[0].state == "RETRY_WAIT"
        with pytest.raises(WalletRpcCatchupStateError, match="not yet eligible"):
            restarted.release_obligation_retry(work.obligation_id, now_utc=NOW)
        restarted.release_obligation_retry(work.obligation_id, now_utc=LATER)
        assert restarted.list_pending_obligations(
            generation_id=generation.generation_id)[0].state == "PENDING"


def test_legacy_cursor_initialization_is_explicit_idempotent_and_non_destructive(tmp_path):
    path = tmp_path / "queue.sqlite3"
    cursor = SolanaWalletActivityCursorV1(
        wallet(1), signature(100), 100, "confirmed", NOW)
    with WalletRpcCatchupStoreV1(path) as store:
        first = store.initialize_stream_from_legacy_cursor(
            cursor, purpose="SEED", now_utc=NOW)
        again = store.initialize_stream_from_legacy_cursor(
            cursor, purpose="SEED", now_utc=LATER)
        assert again == first

        generation = store.open_generation(first.stream_id, now_utc=NOW)
        enqueue_page(store, generation, (discovered(101),))
        pending_before = store.list_pending_obligations(
            generation_id=generation.generation_id)
        same = store.initialize_stream_from_legacy_cursor(
            cursor, purpose="SEED", now_utc=LATER)
        assert same.processed_high_signature == signature(100)
        assert store.list_pending_obligations(
            generation_id=generation.generation_id) == pending_before


def test_blocked_obligation_blocks_generation_stream_and_cursor(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        stream = create_stream(store)
        generation = store.open_generation(stream.stream_id, now_utc=NOW)
        enqueue_page(store, generation, (discovered(1),))
        seal(store, generation)
        work = store.list_pending_obligations(
            generation_id=generation.generation_id)[0]
        store.mark_obligation_blocked(
            work.obligation_id, now_utc=NOW, error_code="SLOT_CONTRADICTION")

        assert store.get_generation(generation.generation_id).state == "BLOCKED"
        assert store.get_stream(stream.stream_id).state == "BLOCKED"
        assert not store.generation_can_advance(generation.generation_id)
        with pytest.raises(WalletRpcCatchupStateError, match="pending"):
            commit(store, generation, now_utc=LATER)


def test_backlog_metrics_distinguish_pending_blocked_and_lanes(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "queue.sqlite3") as store:
        live_stream = create_stream(store, wallet_number=1)
        backlog_stream = create_stream(store, wallet_number=2)
        live_generation = store.open_generation(live_stream.stream_id, now_utc=NOW)
        backlog_generation = store.open_generation(
            backlog_stream.stream_id, now_utc=NOW)
        enqueue_page(store, live_generation, (
            discovered(1, obligations=(
                obligation("SEED_TRADE", "seed:live", "LIVE"),)),))
        enqueue_page(store, backlog_generation, (
            discovered(2, obligations=(
                obligation("ACTIVITY", wallet(2), "BACKLOG"),)),))
        seal(store, live_generation)
        seal(store, backlog_generation)
        live_work = store.list_pending_obligations(
            generation_id=live_generation.generation_id)[0]
        store.mark_obligation_blocked(
            live_work.obligation_id, now_utc=NOW, error_code="CONTRADICTION")

        metrics = store.backlog_metrics(now_utc=LATER)
        assert metrics["backlog_pending"] == 1
        assert metrics["backlog_blocked"] == 1
        assert metrics["wallets_with_backlog"] == 2
        assert metrics["live_pending"] == 0
        assert metrics["backlog_lane_pending"] == 1
        assert metrics["oldest_backlog_age_seconds"] == 60
        assert metrics["generations"] == {"BLOCKED": 1, "SEALED": 1}
