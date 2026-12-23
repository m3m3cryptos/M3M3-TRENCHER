"""V6.5.1i functional-receipt provenance and obligation binding tests."""
from __future__ import annotations

from dataclasses import replace
import sqlite3

import pytest

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import (
    SolanaWalletActivityCursorV1, SolanaWalletActivityObservationV1,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    project_v6_processed_watermark_to_legacy_cursor,
)
from m3m3.storage.canonical_wallet_trade_v1 import (
    CanonicalWalletTradeStoreV1,
)
from m3m3.storage.functional_effect_receipt_v1 import (
    ensure_functional_effect_receipt_schema, functional_effect_provenance,
)
from m3m3.storage.live_downstream_lineage_v1 import (
    LiveTokenLineageWatchStoreV1,
)
from m3m3.storage.prospective_campaign_v1 import campaign_maintenance_guard
from m3m3.storage.solana_wallet_activity_v1 import (
    SolanaWalletActivityStoreV1,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    SCHEMA_VERSION,
    WalletRpcBoundaryPromotionEvidenceV1,
    WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)


NOW = "2026-09-26T10:00:00.000000Z"
LATER = "2026-09-26T10:01:00.000000Z"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
MINT = "So11111111111111111111111111111111111111112"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
TARGET = CanonicalAssetReferenceV1.token(MINT)


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def observation(number, wallet=A):
    return SolanaWalletActivityObservationV1(
        wallet, b58(number), number, NOW, True, "legacy", "confirmed",
        True, True, f"{number:064x}", f"{number + 1:064x}",
        0, None, (), NOW, "fixture:receipt-binding")


def trade(number, wallet=A):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, b58(number), wallet, NOW, "BUY",
        CanonicalAssetAmountV1.from_raw(TARGET, 1_000, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(USDC), 20, 6),
        marker, marker, "fixture:receipt-binding", marker)


def maintenance(work):
    return campaign_maintenance_guard(f"{work.database_path}.campaign.json")


def add_verified_obligation(
        work, *, number, kind, wallet=A, scope_key=None, purpose=None,
        cursor_number=10):
    if purpose is None:
        purpose = "LINEAGE_LIVE" if kind == "LINEAGE" else "SEED"
    stream_scope = scope_key if purpose != "SEED" else ""
    stream = work.create_stream(
        chain=CHAIN, wallet_address=wallet, commitment="confirmed",
        purpose=purpose, scope_key=stream_scope, now_utc=NOW,
        processed_high_signature=b58(cursor_number),
        processed_high_slot=cursor_number)
    generation = work.open_generation(stream.stream_id, now_utc=NOW)
    obligation_scope = (
        wallet if kind == "ACTIVITY" else
        scope_key if kind == "LINEAGE" else "seed:receipt-binding")
    discovered = WalletRpcDiscoveredSignatureV1(
        b58(number), number, obligations=(
            WalletRpcObligationSpecV1(kind, obligation_scope, "LIVE"),))
    work.enqueue_discovery_page(
        generation.generation_id, (discovered,), page_before_signature=None,
        next_before_signature=discovered.signature, now_utc=NOW)
    work.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"), now_utc=NOW)
    work.promote_boundary_proof(
        generation.generation_id,
        WalletRpcBoundaryPromotionEvidenceV1(
            WalletRpcBoundaryProofV1(
                "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
            "a" * 64, signature=generation.low_boundary_signature),
        now_utc=NOW)
    obligation = work.list_obligations(
        generation_id=generation.generation_id)[0]
    return stream, generation, obligation


def test_activity_s10_receipt_cannot_complete_s11_or_advance_authority(
        tmp_path):
    activity_path = tmp_path / "activity.sqlite"
    work_path = tmp_path / "work.sqlite"
    with SolanaWalletActivityStoreV1(activity_path) as activity:
        with activity.capture_functional_effect_receipts() as receipts:
            activity.append_batch_and_advance(
                (observation(10),),
                SolanaWalletActivityCursorV1(
                    A, b58(10), 10, "confirmed", NOW))
        receipt_s10 = receipts[0]
        with WalletRpcCatchupStoreV1(work_path) as work:
            stream, generation, obligation = add_verified_obligation(
                work, number=11, kind="ACTIVITY")
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION"):
                work.mark_obligation_done(
                    obligation.obligation_id, now_utc=NOW,
                    completion_code="OBSERVED",
                    required_receipts=(receipt_s10,))

            assert work.get_obligation(obligation.obligation_id).state == \
                "PENDING"
            assert work.required_functional_receipts(
                obligation_id=obligation.obligation_id) == ()
            assert not work.generation_can_advance(generation.generation_id)
            with maintenance(work) as authority:
                with pytest.raises(WalletRpcCatchupStateError, match="pending"):
                    work.commit_generation(
                        generation.generation_id, now_utc=LATER,
                        maintenance_authority=authority,
                        functional_stores={"activity": activity})
            assert work.get_generation(generation.generation_id).state != \
                "COMMITTED"
            assert work.get_stream(
                stream.stream_id).processed_high_signature == b58(10)
            with maintenance(work) as authority:
                projected = project_v6_processed_watermark_to_legacy_cursor(
                    work, activity, stream_id=stream.stream_id,
                    now_utc=LATER, maintenance_authority=authority,
                    functional_stores={"activity": activity})
            assert projected.action == "UNCHANGED"
            assert activity.get_cursor(
                chain=CHAIN, wallet_address=A,
                commitment="confirmed").newest_seen_signature == b58(10)
            assert activity.get_observation(
                chain=CHAIN, wallet_address=A, signature=b58(11)) is None


def test_activity_binding_rejects_other_wallet_and_direct_sql_contradiction(
        tmp_path):
    with SolanaWalletActivityStoreV1(
            tmp_path / "activity.sqlite") as activity:
        with activity.capture_functional_effect_receipts() as receipts:
            activity.append_observations((observation(11, B),))
        receipt = receipts[0]
        with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as work:
            _stream, _generation, obligation = add_verified_obligation(
                work, number=11, kind="ACTIVITY")
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION"):
                work.mark_obligation_done(
                    obligation.obligation_id, now_utc=NOW,
                    completion_code="OBSERVED", required_receipts=(receipt,))

            with pytest.raises(sqlite3.IntegrityError, match="provenance"):
                with work._connection:
                    work._connection.execute("""
                        INSERT INTO wallet_rpc_obligation_required_receipt_v1(
                            obligation_id,functional_role,
                            database_instance_id,receipt_sequence,receipt_hash,
                            effect_kind,source_chain,source_signature,
                            source_wallets_json,source_scope_key,schema_version)
                        VALUES(?,?,?,?,?,?,?,?,?,?,?)
                    """, (
                        obligation.obligation_id, receipt.role,
                        receipt.database_instance_id, receipt.receipt_sequence,
                        receipt.receipt_hash, receipt.effect_kind,
                        receipt.provenance.source_chain, b58(12),
                        f'["{A}"]', None, SCHEMA_VERSION,
                    ))
            assert work.required_functional_receipts(
                obligation_id=obligation.obligation_id) == ()


def test_seed_trade_cross_signature_rejected_but_no_effect_is_valid(tmp_path):
    with CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite") as trades:
        with trades.capture_functional_effect_receipts() as receipts:
            trades.append(trade(10))
        with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as work:
            _stream, generation, obligation = add_verified_obligation(
                work, number=11, kind="SEED_TRADE")
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION"):
                work.mark_obligation_done(
                    obligation.obligation_id, now_utc=NOW,
                    completion_code="TRADE", required_receipts=receipts)
            assert work.get_obligation(obligation.obligation_id).state == \
                "PENDING"
            work.mark_obligation_done(
                obligation.obligation_id, now_utc=NOW,
                completion_code="NO_CANDIDATE")
            assert work.get_obligation(obligation.obligation_id).state == "DONE"
            assert work.required_functional_receipts(
                obligation_id=obligation.obligation_id) == ()
            assert work.generation_can_advance(generation.generation_id)


def test_lineage_receipt_rejects_cross_signature_and_cross_scope(tmp_path):
    with LiveTokenLineageWatchStoreV1(
            tmp_path / "lineage.sqlite") as lineage:
        first = lineage.register_root_buy(
            trade(10), now_utc=NOW, root_slot=10)
        with lineage.capture_functional_effect_receipts() as receipts:
            lineage.add_child(
                first.lineage_id, wallet_address=B, parent_wallet=A,
                transfer_id="d" * 64, hop_depth=1, start_slot=11,
                start_timestamp_utc=NOW, source_signature=b58(11))
        member_receipt = receipts[0]
        second = lineage.register_root_buy(
            trade(20), now_utc=NOW, root_slot=20)
        with WalletRpcCatchupStoreV1(
                tmp_path / "cross-signature.sqlite") as work:
            _stream, _generation, obligation = add_verified_obligation(
                work, number=12, kind="LINEAGE",
                scope_key=first.lineage_id)
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION"):
                work.mark_obligation_done(
                    obligation.obligation_id, now_utc=NOW,
                    completion_code="PROCESSED",
                    required_receipts=(member_receipt,))
        with WalletRpcCatchupStoreV1(
                tmp_path / "cross-scope.sqlite") as work:
            _stream, _generation, obligation = add_verified_obligation(
                work, number=11, kind="LINEAGE",
                scope_key=second.lineage_id)
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_RECEIPT_PROVENANCE_CONTRADICTION"):
                work.mark_obligation_done(
                    obligation.obligation_id, now_utc=NOW,
                    completion_code="PROCESSED",
                    required_receipts=(member_receipt,))


def test_global_trade_receipt_can_be_shared_by_seed_and_lineage(tmp_path):
    with CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite") as trades:
        with trades.capture_functional_effect_receipts() as receipts:
            trades.append(trade(11))
        receipt = receipts[0]
        with WalletRpcCatchupStoreV1(tmp_path / "work.sqlite") as work:
            _seed_stream, seed_generation, seed = add_verified_obligation(
                work, number=11, kind="SEED_TRADE")
            _lineage_stream, lineage_generation, lineage = \
                add_verified_obligation(
                    work, number=11, kind="LINEAGE",
                    scope_key="lineage:shared")
            work.mark_obligation_done(
                seed.obligation_id, now_utc=NOW, completion_code="TRADE",
                required_receipts=(receipt,))
            work.mark_obligation_done(
                lineage.obligation_id, now_utc=NOW,
                completion_code="PROCESSED", required_receipts=(receipt,))
            assert work.get_obligation(seed.obligation_id).state == "DONE"
            assert work.get_obligation(lineage.obligation_id).state == "DONE"
            with maintenance(work) as authority:
                work.commit_generation(
                    seed_generation.generation_id, now_utc=NOW,
                    maintenance_authority=authority,
                    functional_stores={"trades": trades})
            with maintenance(work) as authority:
                work.commit_generation(
                    lineage_generation.generation_id, now_utc=NOW,
                    maintenance_authority=authority,
                    functional_stores={"trades": trades})


def test_provenance_is_hash_bound_and_cannot_be_tampered(tmp_path):
    with SolanaWalletActivityStoreV1(
            tmp_path / "activity.sqlite") as activity:
        with activity.capture_functional_effect_receipts() as receipts:
            activity.append_observations((observation(11),))
        receipt = receipts[0]
        changed = functional_effect_provenance(
            source_chain=CHAIN, source_signature=b58(12),
            source_wallets=(A,))
        with pytest.raises(ValueError, match="receipt hash mismatch"):
            replace(receipt, provenance=changed)


def test_previous_functional_receipt_schema_requires_offline_migration(
        tmp_path):
    connection = sqlite3.connect(tmp_path / "old-functional.sqlite")
    try:
        connection.execute("""
            CREATE TABLE functional_effect_receipt_v1(
                receipt_sequence INTEGER PRIMARY KEY,
                database_instance_id TEXT NOT NULL,
                role TEXT NOT NULL,
                effect_identity TEXT NOT NULL,
                effect_kind TEXT NOT NULL,
                effect_digest TEXT NOT NULL,
                previous_receipt_hash TEXT,
                receipt_hash TEXT NOT NULL,
                created_at_utc TEXT NOT NULL,
                receipt_version TEXT NOT NULL)
        """)
        with pytest.raises(ValueError, match="offline migration"):
            ensure_functional_effect_receipt_schema(connection)
    finally:
        connection.close()


def test_crash_before_done_replays_same_receipt_and_survives_restart(tmp_path):
    activity_path = tmp_path / "activity.sqlite"
    work_path = tmp_path / "work.sqlite"
    activity = SolanaWalletActivityStoreV1(activity_path)
    work = WalletRpcCatchupStoreV1(work_path)
    _stream, generation, obligation = add_verified_obligation(
        work, number=11, kind="ACTIVITY")
    with activity.capture_functional_effect_receipts() as first_capture:
        activity.append_observations((observation(11),))
    first = first_capture[0]
    assert work.get_obligation(obligation.obligation_id).state == "PENDING"
    activity.close()
    work.close()

    activity = SolanaWalletActivityStoreV1(activity_path)
    work = WalletRpcCatchupStoreV1(work_path)
    with activity.capture_functional_effect_receipts() as replay_capture:
        activity.append_observations((observation(11),))
    replay = replay_capture[0]
    assert replay.receipt_sequence == first.receipt_sequence
    assert replay.receipt_hash == first.receipt_hash
    assert replay.provenance == first.provenance
    assert activity.functional_effect_receipt_count() == 1
    work.mark_obligation_done(
        obligation.obligation_id, now_utc=LATER, completion_code="OBSERVED",
        required_receipts=(replay,))
    work.close()
    activity.close()

    with SolanaWalletActivityStoreV1(activity_path) as activity:
        with WalletRpcCatchupStoreV1(work_path) as work:
            assert work.get_obligation(obligation.obligation_id).state == \
                "DONE"
            required = work.validate_required_functional_receipts(
                {"activity": activity}, generation_id=generation.generation_id)
            assert len(required) == 1
            assert required[0].provenance == first.provenance
