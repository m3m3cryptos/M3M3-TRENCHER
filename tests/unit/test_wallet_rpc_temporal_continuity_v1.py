"""Adversarial temporal-continuity tests for Wallet RPC V6.5.1f."""
from __future__ import annotations

import shutil
import sqlite3

import pytest

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.downstream_token_flow_v1 import (
    CanonicalWalletAssetTransferV1,
)
from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import (
    SolanaWalletActivityCursorV1, SolanaWalletActivityObservationV1,
)
from m3m3.ingestion.solana.wallet_rpc_mode_transition_v1 import (
    activate_wallet_rpc_v6, assert_wallet_rpc_mode_selection,
    assert_wallet_rpc_mode_startup, reconcile_wallet_rpc_v6_activation,
    snapshot_wallet_rpc_legacy_state,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    project_v6_processed_watermark_to_legacy_cursor,
)
from m3m3.market_watch.targeted_v1 import register_trade_market_watch
from m3m3.storage.canonical_asset_transfer_v1 import (
    CanonicalWalletAssetTransferStoreV1,
)
from m3m3.storage.canonical_wallet_trade_v1 import (
    CanonicalWalletTradeStoreV1,
)
from m3m3.storage.live_downstream_lineage_v1 import (
    LiveTokenLineageWatchStoreV1,
)
from m3m3.storage.prospective_campaign_v1 import campaign_maintenance_guard
from m3m3.storage.solana_wallet_activity_v1 import (
    SolanaWalletActivityStoreV1,
)
from m3m3.storage.targeted_market_watch_v1 import (
    TargetedMarketWatchStoreV1,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryPromotionEvidenceV1, WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1, WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)
from m3m3.storage.wallet_rpc_mode_authority_v1 import (
    WalletRpcModeAuthorityStoreV1, WalletRpcModeTransitionError,
    wallet_rpc_authority_domain_path,
)


NOW = "2026-09-25T10:00:00.000000Z"
LATER = "2026-09-25T10:01:00.000000Z"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
MINT = "So11111111111111111111111111111111111111112"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
TARGET = CanonicalAssetReferenceV1.token(MINT)
ROLES = ("activity", "trades", "transfers", "lineage", "market_watch")


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def trade(number=11):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, b58(number), A, NOW, "BUY",
        CanonicalAssetAmountV1.from_raw(TARGET, 1_000, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(USDC), 20, 6),
        marker, marker, "fixture:temporal-continuity", marker)


def observation(number=11):
    return SolanaWalletActivityObservationV1(
        A, b58(number), number, NOW, True, "legacy", "confirmed",
        True, True, f"{number:064x}", f"{number + 1:064x}",
        0, None, (), NOW, "fixture:temporal-continuity")


def transfer(number=11):
    marker = f"{number:064x}"
    return CanonicalWalletAssetTransferV1.from_raw(
        chain=CHAIN, tx_hash=b58(number), block_timestamp_utc=NOW,
        asset=TARGET, raw_amount=500, decimals=6, source_wallet=A,
        destination_wallet=B, source_asset_account="source-token-account",
        destination_asset_account="destination-token-account",
        source_event_reference="instruction:0", source_evidence_id=marker,
        raw_evidence_hash=marker, source_identifier="fixture:transfer",
        evidence_coverage="COMPLETE", reason_codes=())


def open_functional_stores(tmp_path, prefix="continuity"):
    paths = {
        "activity": tmp_path / f"{prefix}-activity.sqlite",
        "trades": tmp_path / f"{prefix}-trades.sqlite",
        "transfers": tmp_path / f"{prefix}-transfers.sqlite",
        "lineage": tmp_path / f"{prefix}-lineage.sqlite",
        "market_watch": tmp_path / f"{prefix}-market.sqlite",
    }
    stores = {
        "activity": SolanaWalletActivityStoreV1(paths["activity"]),
        "trades": CanonicalWalletTradeStoreV1(paths["trades"]),
        "transfers": CanonicalWalletAssetTransferStoreV1(paths["transfers"]),
        "lineage": LiveTokenLineageWatchStoreV1(paths["lineage"]),
        "market_watch": TargetedMarketWatchStoreV1(paths["market_watch"]),
    }
    return paths, stores


def close_stores(stores):
    for store in stores.values():
        store.close()


def maintenance(work):
    binding = work.activation_binding()
    return campaign_maintenance_guard(
        f"{work.database_path}.campaign.json",
        domain_identity=None if binding is None else binding.campaign_id)


def capture_effects(stores):
    captured = []
    with stores["activity"].capture_functional_effect_receipts() as receipts:
        stores["activity"].append_observations((observation(),))
    captured.extend(receipts)
    canonical_trade = trade()
    with stores["trades"].capture_functional_effect_receipts() as receipts:
        stores["trades"].append(canonical_trade)
    captured.extend(receipts)
    with stores["transfers"].capture_functional_effect_receipts() as receipts:
        stores["transfers"].append(transfer())
    captured.extend(receipts)
    with stores["lineage"].capture_functional_effect_receipts() as receipts:
        stores["lineage"].register_root_buy(
            canonical_trade, now_utc=NOW, root_slot=11)
    captured.extend(receipts)
    with stores["market_watch"].capture_functional_effect_receipts() as receipts:
        register_trade_market_watch(
            canonical_trade, stores["market_watch"], now_utc=NOW)
    captured.extend(receipts)
    return tuple(captured)


def committed_generation(work, receipts, functional_stores):
    stream = work.create_stream(
        chain=CHAIN, wallet_address=A, commitment="confirmed",
        purpose="SEED", now_utc=NOW,
        processed_high_signature=b58(10), processed_high_slot=10)
    generation = work.open_generation(stream.stream_id, now_utc=NOW)
    roles = {item.role for item in receipts}
    lineage_scope = next((
        item.provenance.source_scope_key for item in receipts
        if item.role == "lineage"), "lineage:test")
    obligation_specs = []
    if "activity" in roles:
        obligation_specs.append(
            WalletRpcObligationSpecV1("ACTIVITY", A, "LIVE"))
    if "trades" in roles:
        obligation_specs.append(WalletRpcObligationSpecV1(
            "SEED_TRADE", "seed:test", "LIVE"))
    if "transfers" in roles:
        obligation_specs.append(WalletRpcObligationSpecV1(
            "LINEAGE", lineage_scope, "LIVE"))
    discovered = WalletRpcDiscoveredSignatureV1(
        b58(11), 11, obligations=tuple(obligation_specs))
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
            "c" * 64, signature=generation.low_boundary_signature),
        now_utc=NOW)
    obligations = work.list_obligations(
        generation_id=generation.generation_id)
    effect_kinds = {
        "ACTIVITY": {"ACTIVITY_OBSERVATION"},
        "SEED_TRADE": {
            "CANONICAL_TRADE", "MARKET_WATCH_TRIGGER", "LINEAGE_ROOT",
            "LINEAGE_BALANCE",
        },
        "LINEAGE": {"CANONICAL_TRANSFER"},
    }
    completion_codes = {
        "ACTIVITY": "OBSERVED",
        "SEED_TRADE": "TRADE",
        "LINEAGE": "PROCESSED",
    }
    for obligation in obligations:
        work.mark_obligation_done(
            obligation.obligation_id, now_utc=NOW,
            completion_code=completion_codes[obligation.kind],
            required_receipts=tuple(
                item for item in receipts
                if item.effect_kind in effect_kinds[obligation.kind]))
    with maintenance(work) as authority:
        work.commit_generation(
            generation.generation_id, now_utc=NOW,
            maintenance_authority=authority,
            functional_stores=functional_stores)
    return stream, generation, obligations


@pytest.mark.parametrize("restored_role", ROLES)
def test_partial_old_functional_restore_is_detected_for_every_role(
        tmp_path, restored_role):
    paths, stores = open_functional_stores(tmp_path, restored_role)
    work = WalletRpcCatchupStoreV1(tmp_path / f"{restored_role}-work.sqlite")
    backups = {}
    try:
        stores["activity"].append_batch_and_advance((),
            SolanaWalletActivityCursorV1(
                A, b58(10), 10, "confirmed", NOW))
        for role, path in paths.items():
            backup = tmp_path / f"{restored_role}-{role}-old.sqlite"
            # Stores commit schema/identity eagerly; this is a coherent old
            # snapshot with the same database_instance_id and no V6 effect.
            shutil.copyfile(path, backup)
            backups[role] = backup
        receipts = capture_effects(stores)
        stream, _generation, _obligation = committed_generation(
            work, receipts, stores)
        stores[restored_role].close()
        shutil.copyfile(backups[restored_role], paths[restored_role])
        constructors = {
            "activity": SolanaWalletActivityStoreV1,
            "trades": CanonicalWalletTradeStoreV1,
            "transfers": CanonicalWalletAssetTransferStoreV1,
            "lineage": LiveTokenLineageWatchStoreV1,
            "market_watch": TargetedMarketWatchStoreV1,
        }
        stores[restored_role] = constructors[restored_role](
            paths[restored_role])
        with pytest.raises(
                WalletRpcCatchupStateError,
                match="FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE"):
            work.validate_required_functional_receipts(stores)
        if restored_role == "activity":
            assert stores["activity"].get_observation(
                chain=CHAIN, wallet_address=A, signature=b58(11)) is None
            with maintenance(work) as authority:
                with pytest.raises(
                        WalletRpcCatchupStateError,
                        match="FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE"):
                    project_v6_processed_watermark_to_legacy_cursor(
                        work, stores["activity"], stream_id=stream.stream_id,
                        now_utc=LATER, maintenance_authority=authority,
                        functional_stores=stores)
            assert stores["activity"].get_cursor(
                chain=CHAIN, wallet_address=A,
                commitment="confirmed").newest_seen_signature == b58(10)
        if restored_role == "transfers":
            assert stores["transfers"].query() == []
    finally:
        work.close()
        close_stores(stores)


def test_newer_functional_history_and_exact_replay_are_accepted(tmp_path):
    _paths, stores = open_functional_stores(tmp_path, "newer")
    work = WalletRpcCatchupStoreV1(tmp_path / "newer-work.sqlite")
    try:
        receipts = capture_effects(stores)
        _stream, _generation, _obligation = committed_generation(
            work, receipts, stores)
        initial_count = stores["activity"].functional_effect_receipt_count()
        with stores["activity"].capture_functional_effect_receipts() as replay:
            stores["activity"].append_observations((observation(),))
        assert replay == [next(
            item for item in receipts if item.role == "activity")]
        assert stores["activity"].functional_effect_receipt_count() == initial_count
        stores["activity"].append_observations((observation(12),))
        assert stores["activity"].functional_effect_receipt_count() == \
            initial_count + 1
        assert work.validate_required_functional_receipts(stores) == \
            work.required_functional_receipts()
    finally:
        work.close()
        close_stores(stores)


def test_effect_and_receipt_share_one_local_transaction(monkeypatch, tmp_path):
    path = tmp_path / "activity.sqlite"
    store = SolanaWalletActivityStoreV1(path)
    try:
        original = store._record_functional_effect

        def crash_before_receipt(*_args, **_kwargs):
            raise RuntimeError("simulated receipt write crash")

        monkeypatch.setattr(store, "_record_functional_effect",
                            crash_before_receipt)
        with pytest.raises(RuntimeError, match="receipt write crash"):
            store.append_observations((observation(),))
        assert store.get_observation(
            chain=CHAIN, wallet_address=A, signature=b58(11)) is None
        assert store.functional_effect_receipt_count() == 0
        monkeypatch.setattr(store, "_record_functional_effect", original)
        store.append_observations((observation(),))
        assert store.get_observation(
            chain=CHAIN, wallet_address=A, signature=b58(11)) is not None
        assert store.functional_effect_receipt_count() == 1
    finally:
        store.close()


def test_done_and_required_receipts_are_atomic_and_replay_exact(tmp_path):
    _paths, stores = open_functional_stores(tmp_path, "done-atomic")
    work = WalletRpcCatchupStoreV1(tmp_path / "done-atomic-work.sqlite")
    try:
        with stores["activity"].capture_functional_effect_receipts() as receipts:
            stores["activity"].append_observations((observation(),))
        stream = work.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="SEED", now_utc=NOW,
            processed_high_signature=b58(10), processed_high_slot=10)
        generation = work.open_generation(stream.stream_id, now_utc=NOW)
        row = WalletRpcDiscoveredSignatureV1(
            b58(11), 11, obligations=(
                WalletRpcObligationSpecV1("ACTIVITY", A, "LIVE"),))
        work.enqueue_discovery_page(
            generation.generation_id, (row,), page_before_signature=None,
            next_before_signature=row.signature, now_utc=NOW)
        work.seal_generation(
            generation.generation_id, reason="LOW_BOUNDARY_REACHED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"), now_utc=NOW)
        obligation = work.list_obligations(
            generation_id=generation.generation_id)[0]
        with pytest.raises(
                WalletRpcCatchupStateError, match="requires"):
            work.mark_obligation_done(
                obligation.obligation_id, now_utc=NOW,
                completion_code="OBSERVED")
        assert work.required_functional_receipts(
            obligation_id=obligation.obligation_id) == ()

        work._connection.execute("""
            CREATE TRIGGER fixture_abort_done
            BEFORE UPDATE OF state ON wallet_rpc_obligation_v1
            WHEN NEW.state='DONE'
            BEGIN SELECT RAISE(ABORT,'fixture abort before DONE'); END
        """)
        with pytest.raises(sqlite3.IntegrityError, match="fixture abort"):
            work.mark_obligation_done(
                obligation.obligation_id, now_utc=NOW,
                completion_code="OBSERVED", required_receipts=receipts)
        assert work.get_obligation(obligation.obligation_id).state == "PENDING"
        assert work.required_functional_receipts(
            obligation_id=obligation.obligation_id) == ()
        work._connection.execute("DROP TRIGGER fixture_abort_done")
        work.mark_obligation_done(
            obligation.obligation_id, now_utc=NOW,
            completion_code="OBSERVED", required_receipts=receipts)
        # Exact DONE replay is a no-op; a changed receipt set is rejected.
        work.mark_obligation_done(
            obligation.obligation_id, now_utc=LATER,
            completion_code="OBSERVED", required_receipts=receipts)
        stores["activity"].append_observations((observation(12),))
        later = stores["activity"].functional_effect_receipt(2)
        with pytest.raises(
                WalletRpcCatchupStateError,
                match="PROVENANCE_CONTRADICTION|different functional"):
            work.mark_obligation_done(
                obligation.obligation_id, now_utc=LATER,
                completion_code="OBSERVED",
                required_receipts=(*receipts, later))
        assert len(work.required_functional_receipts(
            obligation_id=obligation.obligation_id)) == 1
    finally:
        work.close()
        close_stores(stores)


def test_receipt_hash_chain_and_contradictory_effect_identity(tmp_path):
    store = CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite")
    try:
        first_trade = trade(11)
        second_trade = trade(12)
        store.append(first_trade)
        store.append(second_trade)
        first = store.functional_effect_receipt(1)
        second = store.functional_effect_receipt(2)
        assert first.previous_receipt_hash is None
        assert second.previous_receipt_hash == first.receipt_hash
        assert second.receipt_sequence == first.receipt_sequence + 1
        with pytest.raises(sqlite3.IntegrityError, match="conflicting"):
            with store._connection:
                store._record_functional_effect(
                    "CANONICAL_TRADE", first_trade.event_id,
                    {"contradictory": True}, created_at_utc=NOW)
        assert store.functional_effect_receipt_count() == 2
    finally:
        store.close()


def activate_empty_v6(tmp_path, prefix="authority", *, wallets=()):
    paths, stores = open_functional_stores(tmp_path, prefix)
    work = WalletRpcCatchupStoreV1(tmp_path / f"{prefix}-work.sqlite")
    campaign_path = tmp_path / f"{prefix}-campaign.json"
    authority_path = tmp_path / f"{prefix}-authority.sqlite"
    authority = WalletRpcModeAuthorityStoreV1(
        authority_path, campaign_state_path=campaign_path)
    authority.initialize_pristine_legacy_authority(now_utc=NOW)
    if A in wallets:
        stores["activity"].append_batch_and_advance((),
            SolanaWalletActivityCursorV1(
                A, b58(10), 10, "confirmed", NOW))
    snapshot_wallet_rpc_legacy_state(
        authority, work, *(stores[role] for role in ROLES), wallets=wallets,
        now_utc=NOW)
    reconcile_wallet_rpc_v6_activation(
        authority, work, *(stores[role] for role in ROLES), now_utc=NOW)
    activate_wallet_rpc_v6(
        authority, work, *(stores[role] for role in ROLES), now_utc=NOW)
    return paths, stores, work, authority, authority_path, campaign_path


def test_deleted_sidecar_cannot_reactivate_legacy(tmp_path):
    paths, stores, work, authority, authority_path, campaign_path = \
        activate_empty_v6(tmp_path, "deleted")
    del paths
    try:
        stream = work.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="SEED", now_utc=NOW)
        generation = work.open_generation(stream.stream_id, now_utc=NOW)
        work.enqueue_discovery_page(
            generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                b58(11), 11, obligations=(
                    WalletRpcObligationSpecV1(
                        "ACTIVITY", A, "LIVE"),)),),
            page_before_signature=None, next_before_signature=b58(11),
            now_utc=NOW)
        authority.close()
        authority_path.unlink()
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path, campaign_state_path=campaign_path)
        with pytest.raises(WalletRpcModeTransitionError, match="uninitialized"):
            assert_wallet_rpc_mode_selection("legacy", authority, None)
        with pytest.raises(
                WalletRpcModeTransitionError, match="anchor exists"):
            authority.initialize_pristine_legacy_authority(now_utc=LATER)
    finally:
        authority.close()
        work.close()
        close_stores(stores)


def test_old_sidecar_epoch_and_cross_campaign_sidecar_are_rejected(tmp_path):
    # Old-epoch restore.
    campaign = tmp_path / "old-campaign.json"
    sidecar = tmp_path / "old-authority.sqlite"
    authority = WalletRpcModeAuthorityStoreV1(
        sidecar, campaign_state_path=campaign)
    authority.initialize_pristine_legacy_authority(now_utc=NOW)
    old_copy = tmp_path / "old-authority-copy.sqlite"
    shutil.copyfile(sidecar, old_copy)
    authority.begin_activation(
        work_db_path=tmp_path / "work.sqlite",
        work_db_schema_version="fixture-work/v1", now_utc=LATER)
    authority.close()
    shutil.copyfile(old_copy, sidecar)
    restored = WalletRpcModeAuthorityStoreV1(
        sidecar, campaign_state_path=campaign)
    try:
        with pytest.raises(WalletRpcModeTransitionError, match="divergence"):
            restored.authority()
    finally:
        restored.close()

    # A sidecar from a different campaign cannot match the surviving anchor.
    campaign_a = tmp_path / "campaign-a.json"
    campaign_b = tmp_path / "campaign-b.json"
    sidecar_a = tmp_path / "authority-a.sqlite"
    sidecar_b = tmp_path / "authority-b.sqlite"
    authority_a = WalletRpcModeAuthorityStoreV1(
        sidecar_a, campaign_state_path=campaign_a)
    authority_b = WalletRpcModeAuthorityStoreV1(
        sidecar_b, campaign_state_path=campaign_b)
    authority_a.initialize_pristine_legacy_authority(now_utc=NOW)
    authority_b.initialize_pristine_legacy_authority(now_utc=NOW)
    authority_a.close()
    authority_b.close()
    shutil.copyfile(sidecar_b, sidecar_a)
    foreign = WalletRpcModeAuthorityStoreV1(
        sidecar_a, campaign_state_path=campaign_a)
    try:
        with pytest.raises(WalletRpcModeTransitionError, match="divergence"):
            foreign.authority()
    finally:
        foreign.close()


def test_pristine_bootstrap_is_explicit_and_transition_crash_recovers(
        monkeypatch, tmp_path):
    campaign = tmp_path / "campaign.json"
    sidecar = tmp_path / "authority.sqlite"
    authority = WalletRpcModeAuthorityStoreV1(
        sidecar, campaign_state_path=campaign)
    with pytest.raises(WalletRpcModeTransitionError, match="uninitialized"):
        authority.authority()
    initialized = authority.initialize_pristine_legacy_authority(now_utc=NOW)
    assert initialized.state == "LEGACY_ACTIVE"
    original = authority._mirror_authority_domain_forward
    calls = 0

    class Crash(BaseException):
        pass

    def crash_after_sidecar_commit():
        nonlocal calls
        calls += 1
        if calls == 2:
            raise Crash()
        return original()

    monkeypatch.setattr(
        authority, "_mirror_authority_domain_forward",
        crash_after_sidecar_commit)
    with pytest.raises(Crash):
        authority.begin_activation(
            work_db_path=tmp_path / "work.sqlite",
            work_db_schema_version="fixture-work/v1", now_utc=LATER)
    authority.close()

    restarted = WalletRpcModeAuthorityStoreV1(
        sidecar, campaign_state_path=campaign)
    try:
        with pytest.raises(WalletRpcModeTransitionError, match="divergence"):
            restarted.authority()
        manifest = restarted.begin_activation(
            work_db_path=tmp_path / "work.sqlite",
            work_db_schema_version="fixture-work/v1", now_utc=LATER)
        assert manifest.state == "CREATED"
        assert restarted.authority().state == "V6_PENDING_ACTIVATION"
        assert (restarted.authority().authority_epoch ==
                restarted.authority_domain().authority_epoch == 1)
        # Recovery is idempotent.
        assert restarted.begin_activation(
            work_db_path=tmp_path / "work.sqlite",
            work_db_schema_version="fixture-work/v1",
            now_utc=LATER) == manifest
    finally:
        restarted.close()


def test_correct_anchor_restart_and_full_coherent_restore_are_valid(tmp_path):
    paths, stores, work, authority, authority_path, campaign_path = \
        activate_empty_v6(tmp_path, "coherent")
    anchor_path = wallet_rpc_authority_domain_path(campaign_path)
    backups = {}
    try:
        receipts = capture_effects(stores)
        committed_generation(work, receipts, stores)
        assert_wallet_rpc_mode_startup(
            "v6", authority, work, *(stores[role] for role in ROLES),
            wallets=())
        authority.close()
        work.close()
        close_stores(stores)

        all_paths = {
            **paths, "work": tmp_path / "coherent-work.sqlite",
            "authority": authority_path, "anchor": anchor_path,
        }
        for role, path in all_paths.items():
            backup = tmp_path / f"snapshot-{role}.sqlite"
            shutil.copyfile(path, backup)
            backups[role] = backup

        # Reopen, extend one functional history, then restore every authority
        # member to the same coherent point.
        paths, stores = open_functional_stores(tmp_path, "coherent")
        work = WalletRpcCatchupStoreV1(tmp_path / "coherent-work.sqlite")
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path, campaign_state_path=campaign_path)
        stores["activity"].append_observations((observation(12),))
        authority.close()
        work.close()
        close_stores(stores)
        for role, path in all_paths.items():
            shutil.copyfile(backups[role], path)

        paths, stores = open_functional_stores(tmp_path, "coherent")
        work = WalletRpcCatchupStoreV1(tmp_path / "coherent-work.sqlite")
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path, campaign_state_path=campaign_path)
        token = assert_wallet_rpc_mode_startup(
            "v6", authority, work, *(stores[role] for role in ROLES),
            wallets=())
        assert token.mode == "v6"
        assert work.validate_required_functional_receipts(stores)
    finally:
        authority.close()
        work.close()
        close_stores(stores)


def test_old_work_db_with_newer_projected_cursor_fails_closed(tmp_path):
    paths, stores, work, authority, authority_path, campaign_path = \
        activate_empty_v6(tmp_path, "old-work", wallets=(A,))
    del paths
    work_path = tmp_path / "old-work-work.sqlite"
    old_work = tmp_path / "old-work-snapshot.sqlite"
    try:
        shutil.copyfile(work_path, old_work)
        with stores["activity"].capture_functional_effect_receipts() as receipts:
            stores["activity"].append_observations((observation(),))
        stream, _generation, _obligation = committed_generation(
            work, tuple(receipts), stores)
        with maintenance(work) as maintenance_authority:
            project_v6_processed_watermark_to_legacy_cursor(
                work, stores["activity"], stream_id=stream.stream_id,
                now_utc=LATER,
                maintenance_authority=maintenance_authority,
                functional_stores=stores)
        assert stores["activity"].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(11)
        work.close()
        shutil.copyfile(old_work, work_path)
        work = WalletRpcCatchupStoreV1(work_path)
        with pytest.raises(
                WalletRpcModeTransitionError, match="ahead|divergent"):
            assert_wallet_rpc_mode_startup(
                "v6", authority, work,
                *(stores[role] for role in ROLES), wallets=(A,))
    finally:
        authority.close()
        work.close()
        close_stores(stores)
