"""Adversarial V6.5.1e proof-authority and completion semantics tests."""
from __future__ import annotations

import sqlite3

import pytest

from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.ingestion.solana.wallet_rpc_mode_transition_v1 import (
    _rollback_targets,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    project_v6_processed_watermark_to_legacy_cursor,
)
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.functional_effect_receipt_v1 import (
    FunctionalEffectReceiptV1, _receipt_hash, canonical_effect_digest,
    functional_effect_provenance,
)
from m3m3.storage.database_identity_v1 import DatabaseIdentityV1
from m3m3.storage.prospective_campaign_v1 import campaign_maintenance_guard
from m3m3.storage.wallet_rpc_catchup_v1 import (
    COMPLETION_CODE_CATALOG,
    SCHEMA_VERSION,
    WalletRpcBoundaryPromotionEvidenceV1,
    WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)
from m3m3.storage.wallet_rpc_mode_authority_v1 import (
    WalletRpcModeTransitionError,
)


NOW = "2026-09-24T15:00:00.000000Z"
LATER = "2026-09-24T15:01:00.000000Z"


def effect_receipts(obligation, code):
    kind = obligation.kind
    role = ({"ACTIVITY": "activity", "SEED_TRADE": "trades"}.get(kind)
            if code in {"OBSERVED", "TRADE"} else None)
    if role is None:
        return ()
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
    return (FunctionalEffectReceiptV1(
        database_id, role, 1, identity, effect_kind, digest,
        None, receipt_hash, NOW, provenance),)


class FixtureEffectStore:
    def __init__(self, role, receipts):
        self.database_identity = DatabaseIdentityV1(role, "a" * 32, NOW)
        self.role = role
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
        effect_receipts(
            store.get_obligation(item.obligation_id),
            store.get_obligation(item.obligation_id).completion_code)[0]
        for item in store.required_functional_receipts(
            generation_id=generation.generation_id))
    with campaign_maintenance_guard(
            f"{store.database_path}.campaign.json") as authority:
        return store.commit_generation(
            generation.generation_id, now_utc=now_utc,
            maintenance_authority=authority,
            functional_stores={
                role: FixtureEffectStore(role, receipts)
                for role in ("activity", "trades")})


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


def completion_for(kind):
    return {
        "ACTIVITY": "OBSERVED",
        "SEED_TRADE": "NO_CANDIDATE",
        "LINEAGE": "PROCESSED",
    }[kind]


def add_assumed_generation(
        store, *, stream=None, number=101, kind="ACTIVITY",
        purpose="SEED", scope_key="", wallet_number=1, cursor_number=100):
    address = wallet(wallet_number)
    if stream is None:
        stream = store.create_stream(
            chain=CHAIN, wallet_address=address, commitment="confirmed",
            purpose=purpose, scope_key=scope_key, now_utc=NOW,
            processed_high_signature=signature(cursor_number),
            processed_high_slot=cursor_number)
    obligation_scope = (
        scope_key if kind == "LINEAGE" else
        f"seed:{wallet_number}" if kind == "SEED_TRADE" else address)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    discovered = WalletRpcDiscoveredSignatureV1(
        signature(number), number,
        obligations=(WalletRpcObligationSpecV1(
            kind, obligation_scope, "BACKLOG"),))
    store.enqueue_discovery_page(
        generation.generation_id, (discovered,),
        page_before_signature=None,
        next_before_signature=discovered.signature, now_utc=NOW)
    store.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
        now_utc=NOW)
    return stream, generation


def finish(store, generation, *, code=None):
    obligation = store.list_obligations(
        generation_id=generation.generation_id)[0]
    completion = code or completion_for(obligation.kind)
    store.mark_obligation_done(
        obligation.obligation_id, now_utc=NOW,
        completion_code=completion,
        required_receipts=effect_receipts(obligation, completion))
    return obligation


def promote(store, generation, *, digest="a" * 64):
    return store.promote_boundary_proof(
        generation.generation_id,
        WalletRpcBoundaryPromotionEvidenceV1(
            WalletRpcBoundaryProofV1(
                "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
            digest, signature=generation.low_boundary_signature),
        now_utc=LATER)


def test_provider_assumed_effects_complete_but_not_authoritative(tmp_path):
    path = tmp_path / "work.sqlite"
    with WalletRpcCatchupStoreV1(path) as store:
        stream, generation = add_assumed_generation(
            store, kind="SEED_TRADE")
        finish(store, generation, code="NO_CANDIDATE")

        authoritative = store.generation_readiness(
            generation.generation_id, authority_policy="AUTHORITATIVE")
        shadow = store.generation_readiness(
            generation.generation_id, authority_policy="SHADOW")
        assert authoritative.functional_complete
        assert not authoritative.boundary_verified
        assert not authoritative.authority_eligible
        assert not authoritative.committable
        assert shadow.policy_complete
        assert store.generation_functionally_complete(
            generation.generation_id)
        assert not store.generation_can_advance(generation.generation_id)
        with pytest.raises(WalletRpcCatchupStateError, match="verified"):
            commit(store, generation, now_utc=LATER)
        with pytest.raises(sqlite3.IntegrityError, match="verified"):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_generation_v1 SET state='COMMITTED',
                           committed_at_utc=? WHERE generation_id=?
                """, (LATER, generation.generation_id))
        assert store.get_stream(
            stream.stream_id).processed_high_signature == signature(100)

    with WalletRpcCatchupStoreV1(path) as restarted:
        readiness = restarted.generation_readiness(
            generation.generation_id, authority_policy="AUTHORITATIVE")
        assert readiness.functional_complete
        assert not readiness.committable


def test_promotion_is_atomic_audited_idempotent_and_restart_safe(tmp_path):
    path = tmp_path / "work.sqlite"
    with WalletRpcCatchupStoreV1(path) as store:
        _stream, generation = add_assumed_generation(store)
        original = store.get_generation(generation.generation_id)
        promoted = promote(store, generation)
        assert promoted.boundary_proof_kind == "EXPLICIT_SIGNATURE_BOUNDARY"
        assert promoted.boundary_proof_confidence == "VERIFIED"
        assert promoted.boundary_proof_page_id == original.boundary_proof_page_id
        audit = store.get_boundary_promotion(generation.generation_id)
        assert audit.prior_proof_kind == "EMPTY_UNTIL_RESPONSE"
        assert audit.prior_proof_confidence == "PROVIDER_ASSUMED"
        assert audit.prior_proof_page_id == original.boundary_proof_page_id
        assert audit.evidence_signature == generation.low_boundary_signature
        assert promote(store, generation) == promoted

    with WalletRpcCatchupStoreV1(path) as restarted:
        assert restarted.get_generation(
            generation.generation_id).boundary_proof_confidence == "VERIFIED"
        assert restarted.get_boundary_promotion(
            generation.generation_id).evidence_digest == "a" * 64


def test_invalid_or_contradictory_promotion_and_downgrade_are_rejected(
        tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as store:
        _stream, generation = add_assumed_generation(store)
        prior_digest = store.list_discovery_pages(
            generation.generation_id)[-1].response_ordered_digest
        with pytest.raises(WalletRpcCatchupStateError, match="new corroborating"):
            store.promote_boundary_proof(
                generation.generation_id,
                WalletRpcBoundaryPromotionEvidenceV1(
                    WalletRpcBoundaryProofV1(
                        "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                    prior_digest,
                    signature=generation.low_boundary_signature),
                now_utc=LATER)
        with pytest.raises(WalletRpcCatchupStateError, match="contradicts"):
            store.promote_boundary_proof(
                generation.generation_id,
                WalletRpcBoundaryPromotionEvidenceV1(
                    WalletRpcBoundaryProofV1(
                        "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                    "b" * 64, signature=signature(999)),
                now_utc=LATER)
        promote(store, generation)
        with pytest.raises(WalletRpcCatchupStateError, match="contradictory"):
            store.promote_boundary_proof(
                generation.generation_id,
                WalletRpcBoundaryPromotionEvidenceV1(
                    WalletRpcBoundaryProofV1(
                        "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                    "c" * 64, signature=generation.low_boundary_signature),
                now_utc=LATER)
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_generation_v1
                       SET boundary_proof_kind='EMPTY_UNTIL_RESPONSE',
                           boundary_proof_confidence='PROVIDER_ASSUMED'
                     WHERE generation_id=?
                """, (generation.generation_id,))


def test_promotion_then_commit_projection_and_rollback_are_allowed(tmp_path):
    activity = SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite")
    store = WalletRpcCatchupStoreV1(tmp_path / "work.sqlite")
    try:
        activity.append_batch_and_advance((), SolanaWalletActivityCursorV1(
            wallet(), signature(100), 100, "confirmed", NOW))
        stream, generation = add_assumed_generation(
            store, kind="SEED_TRADE")
        finish(store, generation, code="NO_CANDIDATE")
        with pytest.raises(WalletRpcModeTransitionError, match="unverified"):
            _rollback_targets(store, "activation:test")
        with campaign_maintenance_guard(
                f"{store.database_path}.campaign.json") as authority:
            assert project_v6_processed_watermark_to_legacy_cursor(
                store, activity, stream_id=stream.stream_id,
                now_utc=NOW,
                maintenance_authority=authority).action == "UNCHANGED"
        assert activity.get_cursor(
            chain=CHAIN, wallet_address=wallet(),
            commitment="confirmed").newest_seen_signature == signature(100)

        promote(store, generation)
        assert store.generation_can_advance(generation.generation_id)
        commit(store, generation, now_utc=LATER)
        with campaign_maintenance_guard(
                f"{store.database_path}.campaign.json") as authority:
            projection = project_v6_processed_watermark_to_legacy_cursor(
                store, activity, stream_id=stream.stream_id, now_utc=LATER,
                maintenance_authority=authority)
        assert projection.action == "REPAIRED"
        assert projection.signature == signature(101)
        assert _rollback_targets(store, "activation:test")[
            0].target_signature == signature(101)
    finally:
        store.close()
        activity.close()


def test_verified_generation_cannot_overtake_assumed_predecessor(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as store:
        stream, first = add_assumed_generation(store, number=101)
        finish(store, first)
        promote(store, first, digest="1" * 64)
        commit(store, first, now_utc=LATER)

        _stream, assumed = add_assumed_generation(
            store, stream=stream, number=102)
        finish(store, assumed)
        _stream, later = add_assumed_generation(
            store, stream=stream, number=103)
        finish(store, later)
        promote(store, later, digest="3" * 64)

        assert store.generation_functionally_complete(assumed.generation_id)
        assert not store.generation_can_advance(assumed.generation_id)
        readiness = store.generation_readiness(later.generation_id)
        assert readiness.boundary_verified
        assert not readiness.predecessors_committed
        assert not readiness.committable
        with pytest.raises(WalletRpcCatchupStateError, match="prior"):
            commit(store, later, now_utc=LATER)


def test_boundary_authority_is_isolated_between_lineage_scopes(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as store:
        _one_stream, one = add_assumed_generation(
            store, kind="LINEAGE", purpose="LINEAGE_LIVE",
            scope_key="lineage:one", cursor_number=100, number=101)
        _two_stream, two = add_assumed_generation(
            store, kind="LINEAGE", purpose="LINEAGE_LIVE",
            scope_key="lineage:two", cursor_number=200, number=201)
        finish(store, one)
        finish(store, two)
        promote(store, one)
        assert store.generation_can_advance(one.generation_id)
        assert not store.generation_can_advance(two.generation_id)
        assert store.get_generation(
            two.generation_id).boundary_proof_confidence == "PROVIDER_ASSUMED"


def test_lineage_completion_and_boundary_authority_are_independent(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as store:
        stream, generation = add_assumed_generation(
            store, kind="LINEAGE", purpose="LINEAGE_LIVE",
            scope_key="lineage:one", cursor_number=100, number=101)
        obligation = finish(store, generation, code="PROCESSED")

        assert store.get_obligation(obligation.obligation_id).state == "DONE"
        assert store.generation_functionally_complete(generation.generation_id)
        assert not store.generation_can_advance(generation.generation_id)
        with pytest.raises(WalletRpcCatchupStateError, match="verified"):
            commit(store, generation, now_utc=LATER)

        promote(store, generation)
        assert store.generation_can_advance(generation.generation_id)
        commit(store, generation, now_utc=LATER)
        committed = store.get_generation(generation.generation_id)
        assert committed.state == "COMMITTED"
        assert store.get_stream(
            stream.stream_id).processed_high_signature == signature(101)
        assert store.processed_watermark_is_authoritative(stream.stream_id)


def test_imported_legacy_cursor_is_historical_authority(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as store:
        stream = store.initialize_stream_from_legacy_cursor(
            SolanaWalletActivityCursorV1(
                wallet(), signature(100), 100, "confirmed", NOW),
            purpose="SEED", now_utc=NOW)
        assert stream.activation_proof_kind is None
        assert store.processed_watermark_is_authoritative(stream.stream_id)


def test_boundary_proof_kind_and_confidence_pairs_are_explicit():
    assert WalletRpcBoundaryProofV1(
        "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED").confidence == "VERIFIED"
    assert WalletRpcBoundaryProofV1(
        "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED").confidence == \
        "PROVIDER_ASSUMED"
    with pytest.raises(ValueError, match="must be verified"):
        WalletRpcBoundaryProofV1(
            "EXPLICIT_SIGNATURE_BOUNDARY", "PROVIDER_ASSUMED")
    with pytest.raises(ValueError, match="must remain assumed"):
        WalletRpcBoundaryProofV1("EMPTY_UNTIL_RESPONSE", "VERIFIED")


@pytest.mark.parametrize("kind,code", [
    ("ACTIVITY", "OBSERVED"),
    ("SEED_TRADE", "TRADE"),
    ("LINEAGE", "PROCESSED"),
    ("LINEAGE", "LINEAGE_AFTER_EXPIRY"),
])
def test_completion_catalog_accepts_only_codes_for_their_kind(
        tmp_path, kind, code):
    purpose = "LINEAGE_LIVE" if kind == "LINEAGE" else "SEED"
    scope = "lineage:one" if kind == "LINEAGE" else ""
    with WalletRpcCatchupStoreV1(
            tmp_path / f"{kind}-{code}.sqlite") as store:
        _stream, generation = add_assumed_generation(
            store, kind=kind, purpose=purpose, scope_key=scope)
        obligation = finish(store, generation, code=code)
        persisted = store.get_obligation(obligation.obligation_id)
        assert persisted.state == "DONE"
        assert persisted.completion_code == code
        store.mark_obligation_done(
            obligation.obligation_id, now_utc=LATER,
            completion_code=code,
            required_receipts=effect_receipts(obligation, code))
        different = {
            "ACTIVITY": "LINEAGE_AFTER_EXPIRY",
            "SEED_TRADE": (
                "NO_CANDIDATE" if code != "NO_CANDIDATE" else "TRADE"),
            "LINEAGE": (
                "LINEAGE_AFTER_EXPIRY"
                if code != "LINEAGE_AFTER_EXPIRY" else "PROCESSED"),
        }[kind]
        with pytest.raises(
                WalletRpcCatchupStateError, match="invalid|different"):
            store.mark_obligation_done(
                obligation.obligation_id, now_utc=LATER,
                completion_code=different)


@pytest.mark.parametrize("kind,invalid", [
    ("ACTIVITY", "LINEAGE_AFTER_EXPIRY"),
    ("SEED_TRADE", "OBSERVED"),
    ("LINEAGE", "TRADE"),
    ("ACTIVITY", "UNKNOWN_CODE"),
])
def test_invalid_completion_code_is_rejected_by_api_and_sql(
        tmp_path, kind, invalid):
    purpose = "LINEAGE_LIVE" if kind == "LINEAGE" else "SEED"
    scope = "lineage:one" if kind == "LINEAGE" else ""
    with WalletRpcCatchupStoreV1(
            tmp_path / f"{kind}-{invalid}.sqlite") as store:
        _stream, generation = add_assumed_generation(
            store, kind=kind, purpose=purpose, scope_key=scope)
        obligation = store.list_obligations(
            generation_id=generation.generation_id)[0]
        with pytest.raises(WalletRpcCatchupStateError, match="invalid"):
            store.mark_obligation_done(
                obligation.obligation_id, now_utc=NOW,
                completion_code=invalid)
        with pytest.raises(sqlite3.IntegrityError, match="invalid"):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_obligation_v1
                       SET state='DONE',completion_code=?,completed_at_utc=?
                     WHERE obligation_id=?
                """, (invalid, NOW, obligation.obligation_id))
        assert store.get_obligation(obligation.obligation_id).state == "PENDING"


def test_done_without_code_retry_and_blocked_semantics_are_durable(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as store:
        _stream, generation = add_assumed_generation(store)
        obligation = store.list_obligations(
            generation_id=generation.generation_id)[0]
        with pytest.raises(sqlite3.IntegrityError):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_obligation_v1
                       SET state='DONE',completed_at_utc=?
                     WHERE obligation_id=?
                """, (NOW, obligation.obligation_id))
        store.mark_obligation_retry(
            obligation.obligation_id, now_utc=NOW,
            next_attempt_at_utc=LATER, error_code="TEMPORARY")
        retried = store.get_obligation(obligation.obligation_id)
        assert retried.completion_code is None
        assert retried.completed_at_utc is None
        store.mark_obligation_blocked(
            obligation.obligation_id, now_utc=LATER,
            error_code="CONTRADICTION")
        blocked = store.get_obligation(obligation.obligation_id)
        assert blocked.completion_code is None
        assert blocked.completed_at_utc is None


def test_verified_boundary_cannot_compensate_invalid_completion(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as store:
        _stream, generation = add_assumed_generation(store)
        promote(store, generation)
        obligation = store.list_obligations(
            generation_id=generation.generation_id)[0]
        with pytest.raises(sqlite3.IntegrityError, match="invalid"):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_obligation_v1
                       SET state='DONE',completion_code='LINEAGE_AFTER_EXPIRY',
                           completed_at_utc=?
                     WHERE obligation_id=?
                """, (NOW, obligation.obligation_id))
        assert not store.generation_can_advance(generation.generation_id)
        with pytest.raises(sqlite3.IntegrityError, match="pending"):
            with store._connection:
                store._connection.execute("""
                    UPDATE wallet_rpc_generation_v1 SET state='COMMITTED',
                           committed_at_utc=? WHERE generation_id=?
                """, (NOW, generation.generation_id))


def test_completion_catalog_and_schema_version_are_exact_and_immutable(tmp_path):
    path = tmp_path / "work.sqlite"
    with WalletRpcCatchupStoreV1(path) as store:
        catalog = tuple(tuple(row) for row in store._connection.execute("""
            SELECT kind,completion_code,semantic_class,requires_effects
              FROM wallet_rpc_completion_code_v1
             ORDER BY kind,completion_code
        """))
        assert catalog == tuple(sorted(COMPLETION_CODE_CATALOG))
        metadata = store._connection.execute("""
            SELECT schema_version FROM wallet_rpc_schema_metadata_v1
        """).fetchone()[0]
        assert metadata == SCHEMA_VERSION
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            with store._connection:
                store._connection.execute("""
                    INSERT INTO wallet_rpc_completion_code_v1(
                        kind,completion_code,semantic_class,requires_effects,
                        schema_version)
                    VALUES('ACTIVITY','ARBITRARY','SCOPE_NOOP',0,?)
                """, (SCHEMA_VERSION,))


def test_previous_experimental_schema_is_rejected_without_automigration(
        tmp_path):
    path = tmp_path / "old.sqlite"
    connection = sqlite3.connect(path)
    connection.execute("""
        CREATE TABLE wallet_rpc_discovery_stream_v1(
            stream_id TEXT PRIMARY KEY,
            schema_version TEXT NOT NULL DEFAULT
                'm3m3-wallet-rpc-catchup/v1')
    """)
    connection.commit()
    connection.close()
    with pytest.raises(ValueError, match="offline migration"):
        WalletRpcCatchupStoreV1(path)
