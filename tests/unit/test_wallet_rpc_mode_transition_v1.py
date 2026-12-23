"""Adversarial tests for Wallet RPC V6.5.1c mode authority."""
from __future__ import annotations

from pathlib import Path
import shutil
import sqlite3
import threading

import pytest

from m3m3.campaign.wallet_intelligence_v1 import (
    ProspectiveWalletIntelligenceCampaignV1,
)
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.downstream_token_flow_v1 import WalletAssetBalanceEvidenceV1
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    WalletRpcDiscoveryBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydrationBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_mode_transition_v1 import (
    activate_wallet_rpc_v6,
    assert_wallet_rpc_mode_startup,
    begin_wallet_rpc_legacy_rollback,
    begin_wallet_rpc_v6_activation,
    complete_wallet_rpc_legacy_rollback,
    reconcile_wallet_rpc_legacy_rollback,
    reconcile_wallet_rpc_v6_activation,
    snapshot_wallet_rpc_legacy_state,
    validate_wallet_rpc_v6_activation,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    WalletRpcPipelineConfigV1,
)
from m3m3.storage.canonical_asset_transfer_v1 import (
    CanonicalWalletAssetTransferStoreV1,
)
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import (
    LiveTokenLineageWatchStoreV1,
)
from m3m3.storage.prospective_campaign_v1 import (
    CampaignAlreadyRunningError, ProspectiveCampaignStateStoreV1,
    ProspectiveCampaignWriterGuardV1, campaign_maintenance_guard,
)
from m3m3.storage.shadow_v1 import open_shadow_v1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryPromotionEvidenceV1,
    WalletRpcBoundaryProofV1,
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)
from m3m3.storage.wallet_rpc_mode_authority_v1 import (
    WalletRpcModeAuthorityStoreV1,
    WalletRpcModeTransitionError,
)


NOW = "2026-09-24T12:00:00.000000Z"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
C = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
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


def cursor(activity, wallet, number, *, slot=None):
    activity.append_batch_and_advance((), SolanaWalletActivityCursorV1(
        wallet, b58(number), number if slot is None else slot,
        "confirmed", NOW))


def root_buy(number, *, wallet=A):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, b58(number), wallet, NOW, "BUY",
        CanonicalAssetAmountV1.from_raw(TARGET, 1_000, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(USDC), 20, 6),
        marker, marker, "fixture:v6.5.1c-root", marker)


def add_lineage(lineages, number, *, wallet=A, slot=100,
                bootstrap_complete=False):
    trade = root_buy(number, wallet=wallet)
    balance = WalletAssetBalanceEvidenceV1(
        CHAIN, wallet, TARGET, NOW, 1_000, 6,
        f"{number:064x}", "fixture:v6.5.1c-balance")
    watch = lineages.register_root_buy(
        trade, now_utc=NOW, root_slot=slot, root_balance=balance)
    if bootstrap_complete:
        lineages.mark_member_bootstrap_complete(watch.lineage_id, wallet)
    return watch


def open_transition_stores(tmp_path, prefix="transition"):
    activity = SolanaWalletActivityStoreV1(
        tmp_path / f"{prefix}-activity.sqlite")
    trades = CanonicalWalletTradeStoreV1(
        tmp_path / f"{prefix}-trades.sqlite")
    transfers = CanonicalWalletAssetTransferStoreV1(
        tmp_path / f"{prefix}-transfers.sqlite")
    lineages = LiveTokenLineageWatchStoreV1(
        tmp_path / f"{prefix}-lineages.sqlite")
    watches = TargetedMarketWatchStoreV1(
        tmp_path / f"{prefix}-watches.sqlite")
    work = WalletRpcCatchupStoreV1(tmp_path / f"{prefix}-work.sqlite")
    authority = WalletRpcModeAuthorityStoreV1(
        tmp_path / f"{prefix}-authority.sqlite",
        campaign_state_path=tmp_path / f"{prefix}-campaign.json")
    authority.initialize_pristine_legacy_authority(now_utc=NOW)
    return activity, trades, transfers, lineages, watches, work, authority


def close_all(*values):
    for value in values:
        value.close()


def activate(activity, trades, transfers, lineages, watches, work, authority,
             *, wallets=(A,), max_streams=None):
    snapshot_wallet_rpc_legacy_state(
        authority, work, activity, trades, transfers, lineages, watches,
        wallets=wallets,
        now_utc=NOW)
    while True:
        progress = reconcile_wallet_rpc_v6_activation(
            authority, work, activity, trades, transfers, lineages, watches,
            max_streams=max_streams, now_utc=NOW)
        if (progress.seeds_reconciled == progress.seeds_total and
                progress.lineage_scopes_reconciled ==
                progress.lineage_scopes_total):
            break
    validate_wallet_rpc_v6_activation(
        authority, work, activity, trades, transfers, lineages, watches,
        now_utc=NOW)
    return activate_wallet_rpc_v6(
        authority, work, activity, trades, transfers, lineages, watches,
        now_utc=NOW)


def advance_seed_generation(work, wallet, number, *, complete=True):
    stream = work.get_stream(work.stream_id(
        CHAIN, wallet, "confirmed", "SEED", ""))
    generation = work.open_generation(stream.stream_id, now_utc=NOW)
    row = WalletRpcDiscoveredSignatureV1(
        b58(number), number,
        obligations=(WalletRpcObligationSpecV1(
            "SEED_TRADE", f"seed:{wallet}", "LIVE"),))
    work.enqueue_discovery_page(
        generation.generation_id, (row,), page_before_signature=None,
        next_before_signature=row.signature, now_utc=NOW)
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
    if complete:
        obligation = work.list_obligations(
            generation_id=generation.generation_id)[0]
        work.mark_obligation_done(
            obligation.obligation_id, now_utc=NOW,
            completion_code="NO_CANDIDATE")
        binding = work.activation_binding()
        with campaign_maintenance_guard(
                f"{work.database_path}.campaign.json",
                domain_identity=(None if binding is None
                                 else binding.campaign_id)) as authority:
            work.commit_generation(
                generation.generation_id, now_utc=NOW,
                maintenance_authority=authority)
    return generation


def test_clean_legacy_activation_is_scope_audited_and_idempotent(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        cursor(activity, A, 10)
        first = activate(activity, trades, transfers, lineages, watches,
                         work, authority)
        second = activate(activity, trades, transfers, lineages, watches,
                          work, authority)
        assert first.activation_id == second.activation_id
        assert authority.authority().state == "V6_ACTIVE"
        manifest = authority.get_manifest()
        assert manifest.validation_status == "VALIDATED"
        assert manifest.source_mode == "legacy"
        assert manifest.target_mode == "v6"
        assert manifest.work_db_schema_version == work.schema_version
        assert manifest.legacy_cursor_snapshot_digest is not None
        assert manifest.lineage_scope_snapshot_digest is not None
        stream = work.get_stream(work.stream_id(
            CHAIN, A, "confirmed", "SEED", ""))
        assert stream.processed_high_signature == b58(10)
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_partial_legacy_lineage_never_imports_shared_activity_cursor(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        watch = add_lineage(
            lineages, 1, slot=70, bootstrap_complete=True)
        cursor(activity, A, 10, slot=110)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority, wallets=(C,))
        scope = authority.list_activation_lineage_scopes(
            authority.get_manifest().activation_id)[0]
        stream = work.get_stream(scope.expected_stream_id)
        generation = work.get_scanning_generation(stream.stream_id)
        assert scope.lineage_id == watch.lineage_id
        assert scope.legacy_activity_cursor_signature == b58(10)
        assert scope.safe_frontier_kind == "WATCH_START_RESCAN"
        assert stream.processed_high_signature is None
        assert generation.low_boundary_signature is None
        assert stream.boundary_slot == 70
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_same_wallet_two_lineages_keep_independent_activation_boundaries(
        tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        one = add_lineage(lineages, 1, slot=70, bootstrap_complete=True)
        two = add_lineage(lineages, 2, slot=90, bootstrap_complete=False)
        cursor(activity, A, 10, slot=110)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority, wallets=(C,))
        streams = {
            row.scope_key: row for row in
            work.list_streams(purpose="LINEAGE_BOOTSTRAP")}
        assert set(streams) == {one.lineage_id, two.lineage_id}
        assert streams[one.lineage_id].boundary_slot == 70
        assert streams[two.lineage_id].boundary_slot == 90
        assert all(row.processed_high_signature is None
                   for row in streams.values())
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_activation_restarts_after_manifest_snapshot_and_partial_streams(
        tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    authority_path = tmp_path / "transition-authority.sqlite"
    work_path = tmp_path / "transition-work.sqlite"
    try:
        add_lineage(lineages, 1, slot=70, bootstrap_complete=True)
        cursor(activity, A, 10)
        created = begin_wallet_rpc_v6_activation(
            authority, work, now_utc=NOW)
        authority.close()
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path,
            campaign_state_path=tmp_path / "transition-campaign.json")
        assert authority.get_manifest(created.activation_id).state == "CREATED"

        snapshot_wallet_rpc_legacy_state(
            authority, work, activity, trades, transfers, lineages, watches,
            wallets=(A,), now_utc=NOW)
        authority.close()
        work.close()
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path,
            campaign_state_path=tmp_path / "transition-campaign.json")
        work = WalletRpcCatchupStoreV1(work_path)
        assert authority.get_manifest().state == "SNAPSHOTTED"

        progress = reconcile_wallet_rpc_v6_activation(
            authority, work, activity, trades, transfers, lineages, watches,
            max_streams=1, now_utc=NOW)
        assert progress.seeds_reconciled + progress.lineage_scopes_reconciled == 1
        authority.close()
        work.close()
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path,
            campaign_state_path=tmp_path / "transition-campaign.json")
        work = WalletRpcCatchupStoreV1(work_path)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority, wallets=(A,),
                 max_streams=1)
        assert authority.authority().state == "V6_ACTIVE"
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_activation_blocks_a_legacy_cursor_change_after_snapshot(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        cursor(activity, A, 10)
        snapshot_wallet_rpc_legacy_state(
            authority, work, activity, trades, transfers, lineages, watches,
            wallets=(A,), now_utc=NOW)
        cursor(activity, A, 11)
        with pytest.raises(WalletRpcModeTransitionError, match="changed"):
            reconcile_wallet_rpc_v6_activation(
                authority, work, activity, trades, transfers, lineages,
                watches, now_utc=NOW)
        assert authority.authority().state == "BLOCKED"
        assert authority.get_manifest().validation_status == "BLOCKED"
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_v6_requested_without_manifest_is_rejected_before_rpc(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        with pytest.raises(WalletRpcModeTransitionError, match="without"):
            assert_wallet_rpc_mode_startup(
                "v6", None, work, activity, trades, transfers, lineages,
                watches, wallets=(A,))
        with pytest.raises(WalletRpcModeTransitionError, match="before"):
            assert_wallet_rpc_mode_startup(
                "v6", authority, work, activity, trades, transfers,
                lineages, watches, wallets=(A,))
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_legacy_requested_while_v6_active_is_rejected(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        cursor(activity, A, 10)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority)
        with pytest.raises(WalletRpcModeTransitionError, match="V6_ACTIVE"):
            assert_wallet_rpc_mode_startup(
                "legacy", authority, None, activity, trades, transfers,
                lineages, watches, wallets=(A,))
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_pending_v6_work_rejects_rollback_without_changing_authority(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        cursor(activity, A, 10)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority)
        advance_seed_generation(work, A, 11, complete=False)
        with pytest.raises(WalletRpcModeTransitionError, match="pending"):
            begin_wallet_rpc_legacy_rollback(
                authority, work, activity, trades, transfers, lineages,
                watches, now_utc=NOW)
        assert authority.authority().state == "V6_ACTIVE"
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_drained_v6_rollback_repairs_cursor_and_is_repeatable(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        cursor(activity, A, 10)
        manifest = activate(activity, trades, transfers, lineages, watches,
                            work, authority)
        advance_seed_generation(work, A, 11, complete=True)
        begin_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)
        first = reconcile_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            max_cursors=1, now_utc=NOW)
        assert first.cursors_reconciled == 1
        assert activity.get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(11)
        state = complete_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)
        assert state.state == "LEGACY_ACTIVE"
        repeated = begin_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)
        assert repeated.activation_id == manifest.activation_id
        assert repeated.state == "ROLLED_BACK"
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_divergent_legacy_seed_cursor_blocks_v6_startup(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        cursor(activity, A, 10)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority)
        cursor(activity, A, 99)
        with pytest.raises(WalletRpcModeTransitionError, match="divergent"):
            assert_wallet_rpc_mode_startup(
                "v6", authority, work, activity, trades, transfers,
                lineages, watches, wallets=(A,))
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_active_manifest_cannot_be_used_with_a_different_work_db(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    other = WalletRpcCatchupStoreV1(tmp_path / "other-work.sqlite")
    try:
        cursor(activity, A, 10)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority)
        with pytest.raises(WalletRpcModeTransitionError, match="work DB"):
            assert_wallet_rpc_mode_startup(
                "v6", authority, other, activity, trades, transfers,
                lineages, watches, wallets=(A,))
    finally:
        close_all(other, authority, work, watches, lineages, transfers,
                  trades, activity)


def test_legacy_cursor_behind_committed_v6_is_repairable_not_authority(
        tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        cursor(activity, A, 10)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority)
        advance_seed_generation(work, A, 11, complete=True)
        assert_wallet_rpc_mode_startup(
            "v6", authority, work, activity, trades, transfers, lineages,
            watches, wallets=(A,))
        assert activity.get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(10)
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_nonempty_unowned_or_incompatible_v6_db_is_not_adopted(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    incompatible = tmp_path / "incompatible.sqlite"
    try:
        work.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="SEED", now_utc=NOW,
            processed_high_signature=b58(10), processed_high_slot=10)
        with pytest.raises(WalletRpcModeTransitionError, match="nonempty"):
            begin_wallet_rpc_v6_activation(authority, work, now_utc=NOW)
        assert authority.authority().state == "BLOCKED"
        assert authority.get_manifest().reason == "UNOWNED_V6_WORK_STATE"
        connection = sqlite3.connect(incompatible)
        connection.execute("CREATE TABLE experimental_schema(value TEXT)")
        connection.commit()
        connection.close()
        with pytest.raises(ValueError, match="dedicated"):
            WalletRpcCatchupStoreV1(incompatible)
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_rollback_restart_after_partial_cursor_reconciliation(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    authority_path = tmp_path / "transition-authority.sqlite"
    try:
        cursor(activity, A, 10)
        cursor(activity, B, 20)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority, wallets=(A, B))
        begin_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)
        progress = reconcile_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            max_cursors=1, now_utc=NOW)
        assert progress.cursors_reconciled == 1
        authority.close()
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path,
            campaign_state_path=tmp_path / "transition-campaign.json")
        assert authority.authority().state == "ROLLBACK_PENDING"
        reconcile_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            max_cursors=1, now_utc=NOW)
        complete_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)
        assert authority.authority().state == "LEGACY_ACTIVE"
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_rollback_crash_after_cursor_write_replays_idempotently(
        monkeypatch, tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    authority_path = tmp_path / "transition-authority.sqlite"
    try:
        cursor(activity, A, 10)
        activate(activity, trades, transfers, lineages, watches, work,
                 authority)
        advance_seed_generation(work, A, 11, complete=True)
        begin_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)

        class Crash(BaseException):
            pass

        monkeypatch.setattr(
            authority, "mark_rollback_cursor_reconciled",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(Crash()))
        with pytest.raises(Crash):
            reconcile_wallet_rpc_legacy_rollback(
                authority, work, activity, trades, transfers, lineages,
                watches, now_utc=NOW)
        assert activity.get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(11)

        authority.close()
        authority = WalletRpcModeAuthorityStoreV1(
            authority_path,
            campaign_state_path=tmp_path / "transition-campaign.json")
        reconcile_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)
        complete_wallet_rpc_legacy_rollback(
            authority, work, activity, trades, transfers, lineages, watches,
            now_utc=NOW)
        assert authority.authority().state == "LEGACY_ACTIVE"
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


class NoRpc:
    def __init__(self):
        self.calls = 0

    def get_signatures_for_address(self, *_args, **_kwargs):
        self.calls += 1
        raise AssertionError("RPC must not run before mode validation")

    def get_transaction(self, *_args, **_kwargs):
        self.calls += 1
        raise AssertionError("RPC must not run before mode validation")


def test_campaign_constructor_rejects_incomplete_activation_without_rpc(
        tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    shadow = open_shadow_v1(tmp_path / "shadow.sqlite")
    rpc = NoRpc()
    try:
        snapshot_wallet_rpc_legacy_state(
            authority, work, activity, trades, transfers, lineages, watches,
            wallets=(A,), now_utc=NOW)
        with pytest.raises(WalletRpcModeTransitionError, match="before"):
            ProspectiveWalletIntelligenceCampaignV1(
                wallets=(A,), rpc=rpc, activity_store=activity,
                trade_store=trades, transfer_store=transfers,
                lineage_store=lineages, market_watch_store=watches,
                shadow_connection=shadow,
                state_store=ProspectiveCampaignStateStoreV1(
                    tmp_path / "campaign.json", tmp_path / "campaign.jsonl"),
                quote_policy=SolanaTradeDetectionPolicyV1.create(
                    spl_mints=(USDC,), require_wallet_signer=False),
                wallet_rpc_mode="v6", wallet_rpc_store=work,
                wallet_rpc_config=WalletRpcPipelineConfigV1(
                    WalletRpcDiscoveryBudgetV1(1, 10, 10),
                    WalletRpcHydrationBudgetV1(1, 1, 1, 0)),
                wallet_rpc_mode_authority=authority)
        assert rpc.calls == 0
    finally:
        close_all(shadow, watches, transfers, trades, authority, work,
                  lineages, activity)


def test_mode_selector_never_changes_durable_authority(tmp_path):
    activity, trades, transfers, lineages, watches, work, authority = (
        open_transition_stores(tmp_path))
    try:
        before = authority.authority()
        assert_wallet_rpc_mode_startup(
            "legacy", authority, None, activity, trades, transfers, lineages,
            watches, wallets=(A,))
        after = authority.authority()
        assert after == before
        with pytest.raises(WalletRpcModeTransitionError):
            assert_wallet_rpc_mode_startup(
                "v6", authority, work, activity, trades, transfers,
                lineages, watches, wallets=(A,))
        assert authority.authority() == before
    finally:
        close_all(authority, work, watches, lineages, transfers, trades,
                  activity)


def test_foreign_work_db_from_another_activation_is_rejected(tmp_path):
    a = list(open_transition_stores(tmp_path, "binding-a"))
    b = list(open_transition_stores(tmp_path, "binding-b"))
    try:
        cursor(a[0], A, 10)
        cursor(b[0], A, 10)
        activate(*a)
        activate(*b)
        advance_seed_generation(b[5], A, 11, complete=True)
        assert a[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(10)

        a[5].close()
        b[5].close()
        shutil.copy2(
            tmp_path / "binding-b-work.sqlite",
            tmp_path / "binding-a-work.sqlite")
        a[5] = WalletRpcCatchupStoreV1(
            tmp_path / "binding-a-work.sqlite")

        with pytest.raises(WalletRpcModeTransitionError, match="binding"):
            assert_wallet_rpc_mode_startup(
                "v6", a[6], a[5], *a[:5], wallets=(A,))
        assert a[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(10)
    finally:
        close_all(*reversed(a))
        close_all(*reversed(b))


@pytest.mark.parametrize(("role", "index", "store_type"), (
    ("activity", 0, SolanaWalletActivityStoreV1),
    ("lineage", 3, LiveTokenLineageWatchStoreV1),
))
def test_foreign_functional_database_is_rejected_at_same_path(
        tmp_path, role, index, store_type):
    values = list(open_transition_stores(tmp_path, f"foreign-{role}"))
    try:
        cursor(values[0], A, 10)
        activate(*values)
        target = tmp_path / f"foreign-{role}-{role}s.sqlite"
        if role == "activity":
            target = tmp_path / "foreign-activity-activity.sqlite"
        foreign_path = tmp_path / f"replacement-{role}.sqlite"
        foreign = store_type(foreign_path)
        foreign.close()
        values[index].close()
        shutil.copy2(foreign_path, target)
        values[index] = store_type(target)

        with pytest.raises(WalletRpcModeTransitionError, match="binding"):
            assert_wallet_rpc_mode_startup(
                "v6", values[6], values[5], *values[:5], wallets=(A,))
    finally:
        close_all(*reversed(values))


def test_binding_survives_restart_and_is_immutable(tmp_path):
    values = list(open_transition_stores(tmp_path, "binding-restart"))
    try:
        cursor(values[0], A, 10)
        activate(*values)
        binding = values[6].activation_binding()
        token = assert_wallet_rpc_mode_startup(
            "v6", values[6], values[5], *values[:5], wallets=(A,))
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            values[5]._connection.execute("""
                UPDATE wallet_rpc_activation_binding_v1
                   SET campaign_id='00000000000000000000000000000000'
            """)
        values[5]._connection.rollback()
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            values[6]._connection.execute("""
                UPDATE wallet_rpc_activation_binding_v1
                   SET campaign_id='00000000000000000000000000000000'
            """)
        values[6]._connection.rollback()
        close_all(*reversed(values))

        values = list(open_transition_stores(tmp_path, "binding-restart"))
        assert values[6].activation_binding() == binding
        assert assert_wallet_rpc_mode_startup(
            "v6", values[6], values[5], *values[:5], wallets=(A,)) == token
    finally:
        close_all(*reversed(values))


def test_crash_between_authority_and_work_binding_recovers_idempotently(
        monkeypatch, tmp_path):
    values = list(open_transition_stores(tmp_path, "binding-crash"))
    original = values[5].bind_activation

    class Crash(BaseException):
        pass

    try:
        monkeypatch.setattr(
            values[5], "bind_activation",
            lambda _binding: (_ for _ in ()).throw(Crash()))
        with pytest.raises(Crash):
            snapshot_wallet_rpc_legacy_state(
                values[6], values[5], *values[:5], wallets=(A,),
                now_utc=NOW)
        assert values[6].activation_binding() is not None
        assert values[5].activation_binding() is None
        assert values[6].authority().state == "V6_PENDING_ACTIVATION"

        monkeypatch.setattr(values[5], "bind_activation", original)
        snapshot_wallet_rpc_legacy_state(
            values[6], values[5], *values[:5], wallets=(A,), now_utc=NOW)
        assert values[5].activation_binding() == values[6].activation_binding()
    finally:
        close_all(*reversed(values))


def _direct_campaign(tmp_path, values, rpc, *, mode):
    shadow = open_shadow_v1(tmp_path / f"{mode}-stale-shadow.sqlite")
    campaign_state = Path(values[6].campaign_state_path)
    campaign = ProspectiveWalletIntelligenceCampaignV1(
        wallets=(A,), rpc=rpc, activity_store=values[0],
        trade_store=values[1], transfer_store=values[2],
        lineage_store=values[3], market_watch_store=values[4],
        shadow_connection=shadow,
        state_store=ProspectiveCampaignStateStoreV1(
            campaign_state, Path(f"{campaign_state}.jsonl")),
        quote_policy=SolanaTradeDetectionPolicyV1.create(
            spl_mints=(USDC,), require_wallet_signer=False),
        wallet_rpc_mode=mode,
        wallet_rpc_store=(values[5] if mode == "v6" else None),
        wallet_rpc_config=(
            WalletRpcPipelineConfigV1(
                WalletRpcDiscoveryBudgetV1(1, 10, 10),
                WalletRpcHydrationBudgetV1(1, 1, 1, 0))
            if mode == "v6" else None),
        wallet_rpc_mode_authority=values[6])
    return campaign, shadow


class TransitionDuringRpc:
    def __init__(self, transition):
        self.transition = transition
        self.calls = 0
        self.result = None

    def get_signatures_for_address(self, *_args, **_kwargs):
        self.calls += 1

        def attempt_transition():
            try:
                self.result = self.transition()
            except BaseException as error:
                self.result = error

        worker = threading.Thread(target=attempt_transition)
        worker.start()
        worker.join(timeout=10)
        assert not worker.is_alive()
        return ()

    def get_transaction(self, *_args, **_kwargs):
        raise AssertionError("empty discovery must not hydrate")


def _transition_in_fresh_connections(tmp_path, prefix, transition):
    values = list(open_transition_stores(tmp_path, prefix))
    try:
        return transition(values)
    finally:
        close_all(*reversed(values))


def test_direct_legacy_cycle_excludes_v6_activation_during_rpc(tmp_path):
    prefix = "cycle-transition-legacy"
    values = list(open_transition_stores(tmp_path, prefix))
    rpc = TransitionDuringRpc(lambda: _transition_in_fresh_connections(
        tmp_path, prefix,
        lambda reopened: begin_wallet_rpc_v6_activation(
            reopened[6], reopened[5], now_utc=NOW)))
    campaign, shadow = _direct_campaign(tmp_path, values, rpc, mode="legacy")
    try:
        epoch_before = values[6].authority().authority_epoch
        campaign.cycle()
        assert rpc.calls == 1
        assert isinstance(rpc.result, WalletRpcModeTransitionError)
        assert "writer" in str(rpc.result)
        assert values[6].authority().state == "LEGACY_ACTIVE"
        assert values[6].authority().authority_epoch == epoch_before

        manifest = begin_wallet_rpc_v6_activation(
            values[6], values[5], now_utc=NOW)
        assert manifest.state == "CREATED"
        assert values[6].authority().state == "V6_PENDING_ACTIVATION"
        assert values[6].authority().authority_epoch == epoch_before + 1
    finally:
        shadow.close()
        close_all(*reversed(values))


def test_direct_cycle_exception_releases_writer_guard(
        monkeypatch, tmp_path):
    values = list(open_transition_stores(tmp_path, "cycle-exception"))
    campaign, shadow = _direct_campaign(
        tmp_path, values, NoRpc(), mode="legacy")

    def fail_cycle(*, backfill_limit=None, maintenance_authority=None):
        del backfill_limit, maintenance_authority
        raise RuntimeError("synthetic cycle failure")

    monkeypatch.setattr(campaign, "_cycle_unlocked", fail_cycle)
    try:
        with pytest.raises(RuntimeError, match="synthetic cycle failure"):
            campaign.cycle()
        assert not campaign._writer_guard.lock_path.exists()
        manifest = begin_wallet_rpc_v6_activation(
            values[6], values[5], now_utc=NOW)
        assert manifest.state == "CREATED"
    finally:
        shadow.close()
        close_all(*reversed(values))


def test_two_direct_campaign_cycles_cannot_execute_concurrently(tmp_path):
    values = list(open_transition_stores(tmp_path, "two-cycles"))
    second, second_shadow = _direct_campaign(
        tmp_path, values, NoRpc(), mode="legacy")
    rpc = TransitionDuringRpc(lambda: second.cycle())
    first, first_shadow = _direct_campaign(
        tmp_path, values, rpc, mode="legacy")
    try:
        first.cycle()
        assert isinstance(rpc.result, CampaignAlreadyRunningError)
        assert rpc.calls == 1
    finally:
        first_shadow.close()
        second_shadow.close()
        close_all(*reversed(values))


def test_direct_v6_cycle_excludes_rollback_transition_during_rpc(tmp_path):
    prefix = "cycle-transition-v6"
    values = list(open_transition_stores(tmp_path, prefix))
    shadow = None
    try:
        cursor(values[0], A, 10)
        activate(*values)
        rpc = TransitionDuringRpc(lambda: _transition_in_fresh_connections(
            tmp_path, prefix,
            lambda reopened: begin_wallet_rpc_legacy_rollback(
                reopened[6], reopened[5], *reopened[:5], now_utc=NOW)))
        campaign, shadow = _direct_campaign(
            tmp_path, values, rpc, mode="v6")
        epoch_before = values[6].authority().authority_epoch
        campaign.cycle()
        assert rpc.calls >= 1
        assert isinstance(rpc.result, WalletRpcModeTransitionError)
        assert "writer" in str(rpc.result)
        assert values[6].authority().state == "V6_ACTIVE"
        assert values[6].authority().authority_epoch == epoch_before

        manifest = begin_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        assert manifest.state == "ROLLBACK_PENDING"
    finally:
        if shadow is not None:
            shadow.close()
        close_all(*reversed(values))


def test_constructed_legacy_campaign_is_revoked_by_v6_activation(tmp_path):
    values = list(open_transition_stores(tmp_path, "stale-legacy"))
    rpc = NoRpc()
    campaign, shadow = _direct_campaign(
        tmp_path, values, rpc, mode="legacy")
    try:
        cursor(values[0], A, 10)
        activate(*values)
        with pytest.raises(WalletRpcModeTransitionError, match="legacy"):
            campaign.cycle()
        assert rpc.calls == 0
        assert values[1].count() == values[2].count() == 0
    finally:
        shadow.close()
        close_all(*reversed(values))


def test_constructed_v6_campaign_is_revoked_by_completed_rollback(tmp_path):
    values = list(open_transition_stores(tmp_path, "stale-v6"))
    rpc = NoRpc()
    shadow = None
    try:
        cursor(values[0], A, 10)
        activate(*values)
        campaign, shadow = _direct_campaign(
            tmp_path, values, rpc, mode="v6")
        begin_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        reconcile_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        complete_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        with pytest.raises(WalletRpcModeTransitionError, match="V6"):
            campaign.cycle()
        assert rpc.calls == 0
    finally:
        if shadow is not None:
            shadow.close()
        close_all(*reversed(values))


def test_authority_epoch_increments_only_when_authorized_mode_changes(
        tmp_path):
    values = list(open_transition_stores(tmp_path, "authority-epoch"))
    try:
        cursor(values[0], A, 10)
        assert values[6].authority().authority_epoch == 0
        begin_wallet_rpc_v6_activation(values[6], values[5], now_utc=NOW)
        assert values[6].authority().authority_epoch == 1
        snapshot_wallet_rpc_legacy_state(
            values[6], values[5], *values[:5], wallets=(A,), now_utc=NOW)
        reconcile_wallet_rpc_v6_activation(
            values[6], values[5], *values[:5], now_utc=NOW)
        validate_wallet_rpc_v6_activation(
            values[6], values[5], *values[:5], now_utc=NOW)
        assert values[6].authority().authority_epoch == 1
        activate_wallet_rpc_v6(
            values[6], values[5], *values[:5], now_utc=NOW)
        assert values[6].authority().authority_epoch == 2
        begin_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        assert values[6].authority().authority_epoch == 3
        reconcile_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        complete_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        assert values[6].authority().authority_epoch == 4
        complete_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        assert values[6].authority().authority_epoch == 4
    finally:
        close_all(*reversed(values))


def test_transition_is_rejected_while_campaign_writer_guard_is_active(
        tmp_path):
    values = list(open_transition_stores(tmp_path, "writer-exclusion"))
    guard = ProspectiveCampaignWriterGuardV1(
        values[6].campaign_state_path)
    try:
        guard.acquire()
        with pytest.raises(WalletRpcModeTransitionError, match="writer"):
            begin_wallet_rpc_v6_activation(
                values[6], values[5], now_utc=NOW)
        assert values[6].authority().state == "LEGACY_ACTIVE"
        assert values[6].authority().authority_epoch == 0
    finally:
        guard.release()
        close_all(*reversed(values))


def test_supported_maintenance_excludes_activation_and_rollback(
        monkeypatch, tmp_path):
    values = list(open_transition_stores(tmp_path, "maintenance-transition"))
    campaign_path = values[6].campaign_state_path
    campaign_id = values[6].authority().campaign_id
    try:
        cursor(values[0], A, 10)
        # The one maintenance domain covers authority sidecar/anchor, work DB,
        # and functional-set restore/replacement operations.
        with campaign_maintenance_guard(
                campaign_path, domain_identity=campaign_id):
            with pytest.raises(WalletRpcModeTransitionError, match="writer"):
                begin_wallet_rpc_v6_activation(
                    values[6], values[5], now_utc=NOW)
        assert values[6].authority().state == "LEGACY_ACTIVE"

        activate(*values)
        with campaign_maintenance_guard(
                campaign_path, domain_identity=campaign_id):
            with pytest.raises(WalletRpcModeTransitionError, match="writer"):
                begin_wallet_rpc_legacy_rollback(
                    values[6], values[5], *values[:5], now_utc=NOW)
        assert values[6].authority().state == "V6_ACTIVE"

        original = values[5].validate_required_functional_receipts
        maintenance_during_rollback = []

        def validate_then_attempt_maintenance(*args, **kwargs):
            result = original(*args, **kwargs)
            try:
                with campaign_maintenance_guard(
                        campaign_path, domain_identity=campaign_id):
                    maintenance_during_rollback.append("ACQUIRED")
            except BaseException as error:
                maintenance_during_rollback.append(error)
            return result

        monkeypatch.setattr(
            values[5], "validate_required_functional_receipts",
            validate_then_attempt_maintenance)
        manifest = begin_wallet_rpc_legacy_rollback(
            values[6], values[5], *values[:5], now_utc=NOW)
        assert manifest.state == "ROLLBACK_PENDING"
        assert len(maintenance_during_rollback) == 1
        assert isinstance(
            maintenance_during_rollback[0], CampaignAlreadyRunningError)
    finally:
        close_all(*reversed(values))


def test_direct_v6_cycle_excludes_supported_database_maintenance(tmp_path):
    prefix = "cycle-maintenance-v6"
    values = list(open_transition_stores(tmp_path, prefix))
    shadow = None
    try:
        cursor(values[0], A, 10)
        activate(*values)
        campaign_id = values[6].authority().campaign_id

        def attempt_supported_restore():
            with campaign_maintenance_guard(
                    values[6].campaign_state_path,
                    domain_identity=campaign_id):
                return "MAINTENANCE_ACQUIRED"

        rpc = TransitionDuringRpc(attempt_supported_restore)
        campaign, shadow = _direct_campaign(
            tmp_path, values, rpc, mode="v6")
        campaign.cycle()
        assert rpc.calls >= 1
        assert isinstance(rpc.result, CampaignAlreadyRunningError)

        # Work/functional/sidecar/anchor maintenance is available only after
        # the complete cycle authority section releases the shared barrier.
        with campaign_maintenance_guard(
                values[6].campaign_state_path,
                domain_identity=campaign_id):
            pass
    finally:
        if shadow is not None:
            shadow.close()
        close_all(*reversed(values))


def test_campaign_rejects_replaced_work_db_before_rpc_or_projection(tmp_path):
    a = list(open_transition_stores(tmp_path, "cycle-bind-a"))
    b = list(open_transition_stores(tmp_path, "cycle-bind-b"))
    rpc = NoRpc()
    shadow = None
    try:
        cursor(a[0], A, 10)
        cursor(b[0], A, 10)
        activate(*a)
        activate(*b)
        advance_seed_generation(b[5], A, 11, complete=True)
        campaign, shadow = _direct_campaign(tmp_path, a, rpc, mode="v6")

        a[5].close()
        b[5].close()
        shutil.copy2(
            tmp_path / "cycle-bind-b-work.sqlite",
            tmp_path / "cycle-bind-a-work.sqlite")
        a[5] = WalletRpcCatchupStoreV1(
            tmp_path / "cycle-bind-a-work.sqlite")
        campaign.wallet_rpc_store = a[5]

        with pytest.raises(WalletRpcModeTransitionError, match="binding"):
            campaign.cycle()
        assert rpc.calls == 0
        assert a[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(10)
        assert a[1].count() == a[2].count() == 0
    finally:
        if shadow is not None:
            shadow.close()
        close_all(*reversed(a))
        close_all(*reversed(b))


def test_full_coherent_database_set_restore_at_same_paths_is_valid(tmp_path):
    prefix = "coherent-restore"
    values = list(open_transition_stores(tmp_path, prefix))
    paths = (
        tmp_path / f"{prefix}-activity.sqlite",
        tmp_path / f"{prefix}-trades.sqlite",
        tmp_path / f"{prefix}-transfers.sqlite",
        tmp_path / f"{prefix}-lineages.sqlite",
        tmp_path / f"{prefix}-watches.sqlite",
        tmp_path / f"{prefix}-work.sqlite",
        tmp_path / f"{prefix}-authority.sqlite",
    )
    backup = tmp_path / "coherent-backup"
    backup.mkdir()
    try:
        cursor(values[0], A, 10)
        activate(*values)
        expected = assert_wallet_rpc_mode_startup(
            "v6", values[6], values[5], *values[:5], wallets=(A,))
        close_all(*reversed(values))
        for path in paths:
            shutil.copy2(path, backup / path.name)

        # A complete restore preserves every durable instance ID, campaign
        # identity, activation ID and both copies of the binding digest.
        for path in paths:
            shutil.copy2(backup / path.name, path)
        values = list(open_transition_stores(tmp_path, prefix))
        assert assert_wallet_rpc_mode_startup(
            "v6", values[6], values[5], *values[:5],
            wallets=(A,)) == expected
    finally:
        close_all(*reversed(values))
