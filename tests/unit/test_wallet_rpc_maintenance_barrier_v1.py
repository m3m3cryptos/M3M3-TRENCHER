"""V6.5.1h maintenance exclusion around authority advancement."""
from __future__ import annotations

import sqlite3
import threading

import pytest

from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import (
    SolanaWalletActivityCursorV1, SolanaWalletActivityObservationV1,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    project_v6_processed_watermark_to_legacy_cursor,
)
from m3m3.storage.prospective_campaign_v1 import (
    CampaignAlreadyRunningError, CampaignMaintenanceAuthorityError,
    campaign_maintenance_guard,
)
from m3m3.storage.solana_wallet_activity_v1 import (
    SolanaWalletActivityStoreV1,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryPromotionEvidenceV1, WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError, WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1, WalletRpcObligationSpecV1,
)


NOW = "2026-09-25T12:00:00.000000Z"
LATER = "2026-09-25T12:01:00.000000Z"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def observation(number=11):
    return SolanaWalletActivityObservationV1(
        A, b58(number), number, NOW, True, "legacy", "confirmed",
        True, True, f"{number:064x}", f"{number + 1:064x}",
        0, None, (), NOW, "fixture:maintenance-barrier")


def sqlite_backup(source, destination):
    """Copy one coherent SQLite image; callers own maintenance exclusion."""
    with sqlite3.connect(source) as source_connection:
        with sqlite3.connect(destination) as destination_connection:
            source_connection.backup(destination_connection)


def completed_fixture(tmp_path, prefix):
    activity_path = tmp_path / f"{prefix}-activity.sqlite"
    old_activity_path = tmp_path / f"{prefix}-activity-old.sqlite"
    activity = SolanaWalletActivityStoreV1(activity_path)
    activity.append_batch_and_advance((), SolanaWalletActivityCursorV1(
        A, b58(10), 10, "confirmed", NOW))
    sqlite_backup(activity_path, old_activity_path)

    with activity.capture_functional_effect_receipts() as receipts:
        activity.append_observations((observation(),))

    work = WalletRpcCatchupStoreV1(tmp_path / f"{prefix}-work.sqlite")
    stream = work.create_stream(
        chain=CHAIN, wallet_address=A, commitment="confirmed",
        purpose="SEED", now_utc=NOW,
        processed_high_signature=b58(10), processed_high_slot=10)
    generation = work.open_generation(stream.stream_id, now_utc=NOW)
    discovered = WalletRpcDiscoveredSignatureV1(
        b58(11), 11, obligations=(
            WalletRpcObligationSpecV1("ACTIVITY", A, "LIVE"),))
    work.enqueue_discovery_page(
        generation.generation_id, (discovered,),
        page_before_signature=None,
        next_before_signature=discovered.signature, now_utc=NOW)
    work.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
        now_utc=NOW)
    work.promote_boundary_proof(
        generation.generation_id,
        WalletRpcBoundaryPromotionEvidenceV1(
            WalletRpcBoundaryProofV1(
                "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
            "b" * 64, signature=generation.low_boundary_signature),
        now_utc=NOW)
    obligation = work.list_obligations(
        generation_id=generation.generation_id)[0]
    work.mark_obligation_done(
        obligation.obligation_id, now_utc=NOW,
        completion_code="OBSERVED", required_receipts=tuple(receipts))
    return {
        "activity": activity,
        "activity_path": activity_path,
        "old_activity_path": old_activity_path,
        "functional_stores": {"activity": activity},
        "work": work,
        "stream": stream,
        "generation": generation,
        "campaign_path": tmp_path / f"{prefix}-campaign.json",
    }


def inject_supported_maintenance_attempt(monkeypatch, fixture):
    """Attempt coordinated restore after receipt validation, before return."""
    activity = fixture["activity"]
    original = activity.validate_functional_effect_receipt
    outcomes = []

    def validate_then_attempt_restore(**kwargs):
        result = original(**kwargs)

        def attempt_restore():
            try:
                with campaign_maintenance_guard(fixture["campaign_path"]):
                    sqlite_backup(
                        fixture["old_activity_path"],
                        fixture["activity_path"])
                outcomes.append("RESTORED")
            except BaseException as error:
                outcomes.append(error)

        worker = threading.Thread(target=attempt_restore)
        worker.start()
        worker.join(timeout=10)
        assert not worker.is_alive()
        return result

    monkeypatch.setattr(
        activity, "validate_functional_effect_receipt",
        validate_then_attempt_restore)
    return outcomes


def close_fixture(fixture):
    fixture["work"].close()
    fixture["activity"].close()


def test_supported_restore_cannot_enter_receipt_to_commit_window(
        monkeypatch, tmp_path):
    fixture = completed_fixture(tmp_path, "commit")
    outcomes = inject_supported_maintenance_attempt(monkeypatch, fixture)
    try:
        with campaign_maintenance_guard(
                fixture["campaign_path"]) as authority:
            committed = fixture["work"].commit_generation(
                fixture["generation"].generation_id, now_utc=LATER,
                maintenance_authority=authority,
                functional_stores=fixture["functional_stores"])
        assert committed.state == "COMMITTED"
        assert fixture["work"].get_stream(
            fixture["stream"].stream_id).processed_high_signature == b58(11)
        assert len(outcomes) == 1
        assert isinstance(outcomes[0], CampaignAlreadyRunningError)

        # Once the authority section ends, supported maintenance may proceed.
        with campaign_maintenance_guard(fixture["campaign_path"]):
            sqlite_backup(
                fixture["old_activity_path"], fixture["activity_path"])
        with pytest.raises(
                WalletRpcCatchupStateError,
                match="FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE"):
            fixture["work"].validate_required_functional_receipts(
                fixture["functional_stores"])
    finally:
        close_fixture(fixture)


def test_supported_restore_cannot_enter_validation_to_projection_window(
        monkeypatch, tmp_path):
    fixture = completed_fixture(tmp_path, "projection")
    try:
        with campaign_maintenance_guard(
                fixture["campaign_path"]) as authority:
            fixture["work"].commit_generation(
                fixture["generation"].generation_id, now_utc=LATER,
                maintenance_authority=authority,
                functional_stores=fixture["functional_stores"])

        outcomes = inject_supported_maintenance_attempt(monkeypatch, fixture)
        with campaign_maintenance_guard(
                fixture["campaign_path"]) as authority:
            projected = project_v6_processed_watermark_to_legacy_cursor(
                fixture["work"], fixture["activity"],
                stream_id=fixture["stream"].stream_id, now_utc=LATER,
                maintenance_authority=authority,
                functional_stores=fixture["functional_stores"])
        assert projected.action == "REPAIRED"
        assert projected.signature == b58(11)
        assert len(outcomes) == 1
        assert isinstance(outcomes[0], CampaignAlreadyRunningError)
    finally:
        close_fixture(fixture)


def test_authority_commit_requires_live_same_thread_maintenance_credential(
        tmp_path):
    fixture = completed_fixture(tmp_path, "credential")
    try:
        with pytest.raises(CampaignMaintenanceAuthorityError, match="required"):
            fixture["work"].commit_generation(
                fixture["generation"].generation_id, now_utc=LATER,
                maintenance_authority=None,
                functional_stores=fixture["functional_stores"])

        with campaign_maintenance_guard(
                fixture["campaign_path"]) as expired:
            pass
        with pytest.raises(
                CampaignMaintenanceAuthorityError, match="stale|owned"):
            fixture["work"].commit_generation(
                fixture["generation"].generation_id, now_utc=LATER,
                maintenance_authority=expired,
                functional_stores=fixture["functional_stores"])
        assert fixture["work"].get_generation(
            fixture["generation"].generation_id).state == "SEALED"
    finally:
        close_fixture(fixture)


def test_authority_commit_exception_releases_maintenance_barrier(
        monkeypatch, tmp_path):
    fixture = completed_fixture(tmp_path, "exception")

    def fail_validation(**_kwargs):
        raise RuntimeError("synthetic receipt validation failure")

    monkeypatch.setattr(
        fixture["activity"], "validate_functional_effect_receipt",
        fail_validation)
    try:
        with pytest.raises(RuntimeError, match="synthetic"):
            with campaign_maintenance_guard(
                    fixture["campaign_path"]) as authority:
                fixture["work"].commit_generation(
                    fixture["generation"].generation_id, now_utc=LATER,
                    maintenance_authority=authority,
                    functional_stores=fixture["functional_stores"])
        with campaign_maintenance_guard(fixture["campaign_path"]):
            pass
        assert fixture["work"].get_generation(
            fixture["generation"].generation_id).state == "SEALED"
    finally:
        close_fixture(fixture)


def test_raw_sqlite_replacement_ignoring_guard_is_detected_next_validation(
        monkeypatch, tmp_path):
    """Document the boundary: raw filesystem mutation bypasses exclusion."""
    fixture = completed_fixture(tmp_path, "raw-bypass")
    activity = fixture["activity"]
    original = activity.validate_functional_effect_receipt
    replaced = []

    def validate_then_raw_replace(**kwargs):
        result = original(**kwargs)
        sqlite_backup(
            fixture["old_activity_path"], fixture["activity_path"])
        replaced.append(True)
        return result

    monkeypatch.setattr(
        activity, "validate_functional_effect_receipt",
        validate_then_raw_replace)
    try:
        with campaign_maintenance_guard(
                fixture["campaign_path"]) as authority:
            committed = fixture["work"].commit_generation(
                fixture["generation"].generation_id, now_utc=LATER,
                maintenance_authority=authority,
                functional_stores=fixture["functional_stores"])
        assert committed.state == "COMMITTED"
        assert replaced == [True]

        # A raw writer deliberately ignored the supported protocol.  Receipts
        # still fail closed at the next continuity/authority boundary.
        with campaign_maintenance_guard(
                fixture["campaign_path"]) as authority:
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE"):
                project_v6_processed_watermark_to_legacy_cursor(
                    fixture["work"], fixture["activity"],
                    stream_id=fixture["stream"].stream_id, now_utc=LATER,
                    maintenance_authority=authority,
                    functional_stores=fixture["functional_stores"])
        assert fixture["activity"].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(10)
    finally:
        close_fixture(fixture)
