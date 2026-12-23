"""Explicit, restart-safe Wallet RPC legacy/V6 transition protocol.

These helpers are maintenance operations.  Campaign startup only validates the
durable authority; it never creates, validates, activates, or rolls back a
manifest implicitly.
"""
from __future__ import annotations

from dataclasses import dataclass
from functools import wraps

from m3m3.events.live_downstream_lineage_v1 import (
    OBSERVABLE_LINEAGE_STATES, OBSERVABLE_WALLET_STATES,
)
from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.storage.wallet_rpc_catchup_v1 import (
    SCHEMA_VERSION as WORK_SCHEMA_VERSION,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
)
from m3m3.storage.wallet_rpc_binding_v1 import (
    create_activation_binding,
    functional_database_set,
)
from m3m3.storage.wallet_rpc_mode_authority_v1 import (
    WalletRpcActivationLineageScopeV1,
    WalletRpcActivationSeedV1,
    WalletRpcModeAuthorityStoreV1,
    WalletRpcModeTransitionError,
    WalletRpcRollbackCursorV1,
)
from m3m3.storage.prospective_campaign_v1 import (
    CampaignAlreadyRunningError, ProspectiveCampaignWriterGuardV1,
)


@dataclass(frozen=True)
class WalletRpcActivationProgressV1:
    activation_id: str
    state: str
    seeds_total: int
    seeds_reconciled: int
    lineage_scopes_total: int
    lineage_scopes_reconciled: int


@dataclass(frozen=True)
class WalletRpcRollbackProgressV1:
    activation_id: str
    state: str
    cursors_total: int
    cursors_reconciled: int


@dataclass(frozen=True)
class WalletRpcCampaignAuthorityTokenV1:
    mode: str
    campaign_id: str
    activation_id: str | None
    authority_epoch: int
    binding_digest: str | None
    functional_set_id: str


def _require_stores(authority_store, work_store):
    if not isinstance(authority_store, WalletRpcModeAuthorityStoreV1):
        raise ValueError("wallet RPC mode authority store required")
    if not isinstance(work_store, WalletRpcCatchupStoreV1):
        raise ValueError("wallet RPC catch-up store required")


def _exclusive_transition(function):
    """Serialize authority transitions against the campaign writer guard."""
    @wraps(function)
    def guarded(authority_store, *args, **kwargs):
        if not isinstance(authority_store, WalletRpcModeAuthorityStoreV1):
            raise ValueError("wallet RPC mode authority store required")
        guard = ProspectiveCampaignWriterGuardV1(
            authority_store.campaign_state_path)
        try:
            guard.acquire()
        except CampaignAlreadyRunningError as exc:
            raise WalletRpcModeTransitionError(
                "wallet RPC mode transition rejected while a campaign "
                "writer is active") from exc
        try:
            guard.bind_maintenance_domain(
                authority_store.authority().campaign_id)
            return function(authority_store, *args, **kwargs)
        finally:
            guard.release()
    return guarded


def _functional_set(activity_store, trade_store, transfer_store,
                    lineage_store, market_watch_store):
    return functional_database_set(
        activity_store=activity_store, trade_store=trade_store,
        transfer_store=transfer_store, lineage_store=lineage_store,
        market_watch_store=market_watch_store)


def _functional_store_roles(activity_store, trade_store, transfer_store,
                            lineage_store, market_watch_store):
    return {
        "activity": activity_store,
        "trades": trade_store,
        "transfers": transfer_store,
        "lineage": lineage_store,
        "market_watch": market_watch_store,
    }


def _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store):
    _require_stores(authority_store, work_store)
    authority = authority_store.authority()
    if authority.active_manifest_id is None:
        raise WalletRpcModeTransitionError(
            "wallet RPC activation binding has no active manifest")
    binding = authority_store.activation_binding(
        authority.active_manifest_id)
    if binding is None:
        raise WalletRpcModeTransitionError(
            "wallet RPC activation binding is missing")
    current_set = _functional_set(
        activity_store, trade_store, transfer_store, lineage_store,
        market_watch_store)
    expected = create_activation_binding(
        activation_id=authority.active_manifest_id,
        campaign_id=authority.campaign_id,
        functional_set=current_set,
        work_schema_version=work_store.schema_version,
        created_at_utc=binding.created_at_utc)
    authority_store.validate_activation_binding(expected)
    try:
        work_store.validate_activation_binding(expected)
        work_store.validate_required_functional_receipts(
            _functional_store_roles(
                activity_store, trade_store, transfer_store,
                lineage_store, market_watch_store))
    except WalletRpcCatchupStateError as exc:
        raise WalletRpcModeTransitionError(str(exc)) from exc
    return expected


def _create_or_validate_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *, now_utc):
    authority = authority_store.authority()
    activation_id = authority.active_manifest_id
    if activation_id is None:
        raise WalletRpcModeTransitionError(
            "wallet RPC activation has no durable manifest")
    functional_set = _functional_set(
        activity_store, trade_store, transfer_store, lineage_store,
        market_watch_store)
    existing = authority_store.activation_binding(activation_id)
    created_at = (utc_timestamp(now_utc) if existing is None else
                  existing.created_at_utc)
    expected = create_activation_binding(
        activation_id=activation_id, campaign_id=authority.campaign_id,
        functional_set=functional_set,
        work_schema_version=work_store.schema_version,
        created_at_utc=created_at)
    authority_store.bind_activation(expected)
    try:
        work_store.bind_activation(expected)
    except WalletRpcCatchupStateError as exc:
        raise WalletRpcModeTransitionError(str(exc)) from exc
    return _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store)


def _cursor_identity(cursor):
    return (None, None) if cursor is None else (
        cursor.newest_seen_signature, cursor.newest_seen_slot)


def _activation_progress(authority_store, activation_id):
    manifest = authority_store.get_manifest(activation_id)
    seeds = authority_store.list_activation_seeds(activation_id)
    scopes = authority_store.list_activation_lineage_scopes(activation_id)
    return WalletRpcActivationProgressV1(
        activation_id, manifest.state, len(seeds),
        sum(row.reconciliation_state == "READY" for row in seeds),
        len(scopes),
        sum(row.reconciliation_state == "READY" for row in scopes),
    )


@_exclusive_transition
def begin_wallet_rpc_v6_activation(
        authority_store, work_store, *, now_utc):
    """Create or resume a manifest, without importing any legacy boundary."""
    _require_stores(authority_store, work_store)
    authority = authority_store.authority()
    unowned_work = (
        authority.state == "LEGACY_ACTIVE" and
        work_store.has_durable_state())
    manifest = authority_store.begin_activation(
        work_db_path=work_store.database_path,
        work_db_schema_version=work_store.schema_version,
        now_utc=now_utc)
    if unowned_work:
        authority_store.block_activation(
            manifest.activation_id, reason="UNOWNED_V6_WORK_STATE",
            now_utc=now_utc)
        raise WalletRpcModeTransitionError(
            "nonempty V6 work DB has no activation authority; explicit "
            "offline reconciliation is required")
    return manifest


@_exclusive_transition
def snapshot_wallet_rpc_legacy_state(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *, wallets,
        commitment="confirmed", now_utc):
    """Atomically snapshot seed cursors and observable lineage scopes."""
    _require_stores(authority_store, work_store)
    manifest = begin_wallet_rpc_v6_activation.__wrapped__(
        authority_store, work_store, now_utc=now_utc)
    _create_or_validate_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store,
        now_utc=now_utc)
    if manifest.state == "ACTIVE":
        return _activation_progress(authority_store, manifest.activation_id)
    if manifest.state != "CREATED":
        try:
            _assert_legacy_snapshot_unchanged(
                authority_store, activity_store, lineage_store,
                manifest.activation_id)
        except WalletRpcModeTransitionError:
            authority_store.block_activation(
                manifest.activation_id,
                reason="LEGACY_STATE_CHANGED_DURING_ACTIVATION",
                now_utc=now_utc)
            raise
        return _activation_progress(authority_store, manifest.activation_id)

    seeds = []
    for wallet in sorted(set(wallets)):
        cursor = activity_store.get_cursor(
            chain=CHAIN, wallet_address=wallet, commitment=commitment)
        signature, slot = _cursor_identity(cursor)
        seeds.append(WalletRpcActivationSeedV1(
            manifest.activation_id, CHAIN, wallet, commitment,
            signature, slot,
            work_store.stream_id(CHAIN, wallet, commitment, "SEED", "")))

    scopes = []
    for member in lineage_store.list_wallets():
        lineage = lineage_store.get_lineage(member.lineage_id)
        if (member.state not in OBSERVABLE_WALLET_STATES or
                lineage is None or
                lineage.state not in OBSERVABLE_LINEAGE_STATES):
            continue
        cursor = activity_store.get_cursor(
            chain=member.chain, wallet_address=member.wallet_address,
            commitment=commitment)
        signature, slot = _cursor_identity(cursor)
        scopes.append(WalletRpcActivationLineageScopeV1(
            manifest.activation_id, member.chain, member.wallet_address,
            commitment, member.lineage_id, lineage.state,
            lineage.expires_at_utc, member.state,
            member.bootstrap_complete, member.watch_start_slot,
            member.watch_start_timestamp_utc, signature, slot,
            "WATCH_START_RESCAN",
            work_store.stream_id(
                member.chain, member.wallet_address, commitment,
                "LINEAGE_BOOTSTRAP", member.lineage_id)))

    authority_store.snapshot_activation(
        manifest.activation_id, seeds=tuple(seeds),
        lineage_scopes=tuple(scopes), now_utc=now_utc)
    return _activation_progress(authority_store, manifest.activation_id)


def _assert_legacy_snapshot_unchanged(
        authority_store, activity_store, lineage_store, activation_id):
    for row in authority_store.list_activation_seeds(activation_id):
        current = activity_store.get_cursor(
            chain=row.chain, wallet_address=row.wallet_address,
            commitment=row.commitment)
        if _cursor_identity(current) != (
                row.legacy_cursor_signature, row.legacy_cursor_slot):
            raise WalletRpcModeTransitionError(
                "legacy seed cursor changed during V6 activation")

    expected = {
        (row.chain, row.wallet_address, row.commitment, row.lineage_id): row
        for row in authority_store.list_activation_lineage_scopes(activation_id)
    }
    current = {}
    commitments = {row.commitment for row in expected.values()}
    for member in lineage_store.list_wallets():
        lineage = lineage_store.get_lineage(member.lineage_id)
        if (member.state not in OBSERVABLE_WALLET_STATES or
                lineage is None or
                lineage.state not in OBSERVABLE_LINEAGE_STATES):
            continue
        for commitment in commitments or {"confirmed"}:
            key = (member.chain, member.wallet_address, commitment,
                   member.lineage_id)
            current[key] = member
    if set(current) != set(expected):
        raise WalletRpcModeTransitionError(
            "observable lineage scopes changed during V6 activation")
    for key, member in current.items():
        row = expected[key]
        cursor = activity_store.get_cursor(
            chain=row.chain, wallet_address=row.wallet_address,
            commitment=row.commitment)
        if (_cursor_identity(cursor) != (
                row.legacy_activity_cursor_signature,
                row.legacy_activity_cursor_slot) or
                member.state != row.member_state or
                lineage_store.get_lineage(row.lineage_id).state !=
                row.lineage_state or
                lineage_store.get_lineage(row.lineage_id).expires_at_utc !=
                row.lineage_expires_at_utc or
                member.bootstrap_complete != row.bootstrap_complete or
                member.watch_start_slot != row.watch_start_slot or
                member.watch_start_timestamp_utc !=
                row.watch_start_timestamp_utc):
            raise WalletRpcModeTransitionError(
                "legacy lineage scope changed during V6 activation")


@_exclusive_transition
def reconcile_wallet_rpc_v6_activation(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *,
        max_streams=None, now_utc):
    """Build scope-specific V6 authorities; no RPC or functional effects."""
    _require_stores(authority_store, work_store)
    _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store)
    authority = authority_store.authority()
    if authority.state == "V6_ACTIVE":
        return _activation_progress(
            authority_store, authority.active_manifest_id)
    if authority.state != "V6_PENDING_ACTIVATION":
        raise WalletRpcModeTransitionError("V6 activation is not pending")
    manifest = authority_store.get_manifest()
    if manifest.state == "CREATED":
        raise WalletRpcModeTransitionError(
            "legacy state must be snapshotted before reconciliation")
    try:
        _assert_legacy_snapshot_unchanged(
            authority_store, activity_store, lineage_store,
            manifest.activation_id)
    except WalletRpcModeTransitionError:
        authority_store.block_activation(
            manifest.activation_id,
            reason="LEGACY_STATE_CHANGED_DURING_ACTIVATION",
            now_utc=now_utc)
        raise
    authority_store.begin_reconciliation(manifest.activation_id)
    if max_streams is not None and (
            type(max_streams) is not int or max_streams < 1):
        raise ValueError("max streams must be a positive integer or None")

    pending = [
        ("SEED", row) for row in
        authority_store.list_activation_seeds(manifest.activation_id)
        if row.reconciliation_state == "PENDING"
    ] + [
        ("LINEAGE", row) for row in
        authority_store.list_activation_lineage_scopes(
            manifest.activation_id)
        if row.reconciliation_state == "PENDING"
    ]
    if max_streams is not None:
        pending = pending[:max_streams]
    for kind, row in pending:
        try:
            if kind == "SEED":
                _reconcile_activation_seed(
                    authority_store, work_store, manifest.activation_id,
                    row, now_utc)
            else:
                _reconcile_activation_lineage_scope(
                    authority_store, work_store, manifest.activation_id,
                    row, now_utc)
        except (WalletRpcModeTransitionError, WalletRpcCatchupStateError):
            authority_store.block_activation(
                manifest.activation_id,
                reason="V6_QUEUE_RECONCILIATION_CONTRADICTION",
                now_utc=now_utc)
            raise

    try:
        _validate_activation_queue(
            authority_store, work_store, manifest.activation_id,
            require_all_ready=False)
    except (WalletRpcModeTransitionError, WalletRpcCatchupStateError):
        authority_store.block_activation(
            manifest.activation_id,
            reason="V6_QUEUE_RECONCILIATION_CONTRADICTION",
            now_utc=now_utc)
        raise
    return _activation_progress(authority_store, manifest.activation_id)


def _reconcile_activation_seed(
        authority_store, work_store, activation_id, row, now_utc):
    if row.legacy_cursor_signature is None:
        stream = work_store.prepare_from_now_stream(
            chain=row.chain, wallet_address=row.wallet_address,
            commitment=row.commitment, purpose="SEED", now_utc=now_utc)
    else:
        cursor = SolanaWalletActivityCursorV1(
            row.wallet_address, row.legacy_cursor_signature,
            row.legacy_cursor_slot, row.commitment,
            utc_timestamp(now_utc), row.chain)
        stream = work_store.initialize_stream_from_legacy_cursor(
            cursor, purpose="SEED", now_utc=now_utc)
    if stream.stream_id != row.expected_stream_id:
        raise WalletRpcModeTransitionError(
            "seed stream identity contradicts activation manifest")
    authority_store.mark_seed_reconciled(
        activation_id, chain=row.chain, wallet_address=row.wallet_address,
        commitment=row.commitment, now_utc=now_utc)


def _reconcile_activation_lineage_scope(
        authority_store, work_store, activation_id, row, now_utc):
    # A lineage scope never inherits the shared activity cursor.  Even a
    # legacy bootstrap_complete member is replayed from its own watch boundary
    # so a pre-crash activity cursor cannot erase lineage work.
    stream = work_store.create_stream(
        chain=row.chain, wallet_address=row.wallet_address,
        commitment=row.commitment, purpose="LINEAGE_BOOTSTRAP",
        scope_key=row.lineage_id, now_utc=now_utc)
    generation = work_store.open_generation(
        stream.stream_id, now_utc=now_utc,
        boundary_slot=row.watch_start_slot,
        boundary_time_utc=(
            None if row.watch_start_slot is not None else
            row.watch_start_timestamp_utc))
    if (stream.stream_id != row.expected_stream_id or
            generation.low_boundary_signature is not None):
        raise WalletRpcModeTransitionError(
            "lineage activation must start from a scope-local rescan")
    authority_store.mark_lineage_scope_reconciled(
        activation_id, chain=row.chain, wallet_address=row.wallet_address,
        commitment=row.commitment, lineage_id=row.lineage_id,
        now_utc=now_utc)


def _validate_activation_queue(
        authority_store, work_store, activation_id, *, require_all_ready):
    seeds = authority_store.list_activation_seeds(activation_id)
    scopes = authority_store.list_activation_lineage_scopes(activation_id)
    expected_ids = {row.expected_stream_id for row in seeds + scopes}
    actual_ids = {row.stream_id for row in work_store.list_streams()}
    if actual_ids - expected_ids:
        raise WalletRpcModeTransitionError(
            "V6 work DB contains streams outside the activation manifest")
    for row in seeds:
        if row.reconciliation_state != "READY":
            if require_all_ready:
                raise WalletRpcModeTransitionError(
                    "seed activation reconciliation is incomplete")
            continue
        stream = work_store.get_stream(row.expected_stream_id)
        if stream is None:
            raise WalletRpcModeTransitionError(
                "reconciled seed stream is missing")
        if work_store.list_generations(stream_id=stream.stream_id):
            raise WalletRpcModeTransitionError(
                "seed stream performed work before V6 activation")
        if row.legacy_cursor_signature is None:
            if (stream.processed_high_signature is not None or
                    stream.activation_proof_kind !=
                    "FROM_NOW_PENDING_HEAD"):
                raise WalletRpcModeTransitionError(
                    "new seed activation fence is contradictory")
        elif ((stream.processed_high_signature,
               stream.processed_high_slot) !=
              (row.legacy_cursor_signature, row.legacy_cursor_slot)):
            raise WalletRpcModeTransitionError(
                "seed V6 watermark contradicts legacy snapshot")
    for row in scopes:
        if row.reconciliation_state != "READY":
            if require_all_ready:
                raise WalletRpcModeTransitionError(
                    "lineage activation reconciliation is incomplete")
            continue
        stream = work_store.get_stream(row.expected_stream_id)
        generation = (
            None if stream is None else
            work_store.get_scanning_generation(stream.stream_id))
        if (stream is None or stream.purpose != "LINEAGE_BOOTSTRAP" or
                stream.scope_key != row.lineage_id or
                stream.processed_high_signature is not None or
                stream.discovered_high_signature is not None or
                generation is None or
                generation.low_boundary_signature is not None or
                generation.discovered_count != 0 or
                stream.scan_before_signature is not None or
                work_store.list_discovery_pages(
                    generation.generation_id) or
                work_store.list_obligations(
                    generation_id=generation.generation_id) or
                stream.boundary_slot != row.watch_start_slot or
                (row.watch_start_slot is None and
                 stream.boundary_time_utc != row.watch_start_timestamp_utc)):
            raise WalletRpcModeTransitionError(
                "lineage scope lacks its safe watch-start rescan authority")


@_exclusive_transition
def validate_wallet_rpc_v6_activation(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *, now_utc):
    _require_stores(authority_store, work_store)
    _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store)
    authority = authority_store.authority()
    if authority.state == "V6_ACTIVE":
        return authority_store.get_manifest()
    if authority.state != "V6_PENDING_ACTIVATION":
        raise WalletRpcModeTransitionError("V6 activation is not pending")
    manifest = authority_store.get_manifest()
    try:
        _assert_legacy_snapshot_unchanged(
            authority_store, activity_store, lineage_store,
            manifest.activation_id)
        _validate_activation_queue(
            authority_store, work_store, manifest.activation_id,
            require_all_ready=True)
    except (WalletRpcModeTransitionError, WalletRpcCatchupStateError):
        authority_store.block_activation(
            manifest.activation_id,
            reason="ACTIVATION_VALIDATION_CONTRADICTION",
            now_utc=now_utc)
        raise
    return authority_store.mark_activation_validated(
        manifest.activation_id, now_utc=now_utc)


@_exclusive_transition
def activate_wallet_rpc_v6(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *, now_utc):
    manifest = validate_wallet_rpc_v6_activation.__wrapped__(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store,
        now_utc=now_utc)
    if manifest.state == "ACTIVE":
        return manifest
    return authority_store.activate_v6(
        manifest.activation_id, now_utc=now_utc)


def _seed_cursor_is_compatible(work_store, stream, current):
    if stream.processed_high_signature is None:
        return current is None
    if current is None:
        return True
    target = (stream.processed_high_signature, stream.processed_high_slot)
    if _cursor_identity(current) == target:
        return True
    boundaries = {
        value for generation in work_store.list_generations(
            stream_id=stream.stream_id, states=("COMMITTED",))
        for value in (generation.low_boundary_signature,
                      generation.high_signature)
        if value is not None
    }
    return current.newest_seen_signature in boundaries


def assert_wallet_rpc_mode_startup(
        requested_mode, authority_store, work_store, activity_store,
        trade_store, transfer_store, lineage_store, market_watch_store, *,
        wallets, commitment="confirmed"):
    """Reject an unsafe selector before campaign code can issue RPC."""
    authority = assert_wallet_rpc_mode_selection(
        requested_mode, authority_store, work_store)
    if authority is None:
        raise WalletRpcModeTransitionError(
            "campaign startup requires durable wallet RPC mode authority")
    functional_set = _functional_set(
        activity_store, trade_store, transfer_store, lineage_store,
        market_watch_store)
    if requested_mode == "legacy":
        return WalletRpcCampaignAuthorityTokenV1(
            "legacy", authority.campaign_id, None,
            authority.authority_epoch, None,
            functional_set.functional_set_id)
    binding = _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store)
    manifest = authority_store.get_manifest()
    seeds = authority_store.list_activation_seeds(manifest.activation_id)
    expected_wallets = {
        row.wallet_address for row in seeds
        if row.chain == CHAIN and row.commitment == commitment}
    if expected_wallets != set(wallets):
        raise WalletRpcModeTransitionError(
            "configured seed wallets contradict the activation manifest")
    for row in seeds:
        stream = work_store.get_stream(row.expected_stream_id)
        if stream is None:
            raise WalletRpcModeTransitionError(
                "authoritative seed stream is missing")
        current = activity_store.get_cursor(
            chain=row.chain, wallet_address=row.wallet_address,
            commitment=row.commitment)
        if not _seed_cursor_is_compatible(work_store, stream, current):
            raise WalletRpcModeTransitionError(
                "legacy seed cursor is ahead of or divergent from V6 authority")
    for row in authority_store.list_activation_lineage_scopes(
            manifest.activation_id):
        if work_store.get_stream(row.expected_stream_id) is None:
            raise WalletRpcModeTransitionError(
                "authoritative lineage rescan stream is missing")
    return WalletRpcCampaignAuthorityTokenV1(
        "v6", authority.campaign_id, manifest.activation_id,
        authority.authority_epoch, binding.binding_digest,
        functional_set.functional_set_id)


def revalidate_wallet_rpc_campaign_authority(
        expected, authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *, wallets,
        commitment="confirmed"):
    if not isinstance(expected, WalletRpcCampaignAuthorityTokenV1):
        raise ValueError("wallet RPC campaign authority token required")
    current = assert_wallet_rpc_mode_startup(
        expected.mode, authority_store, work_store, activity_store,
        trade_store, transfer_store, lineage_store, market_watch_store,
        wallets=wallets, commitment=commitment)
    if current != expected:
        raise WalletRpcModeTransitionError(
            "wallet RPC campaign authority was revoked or replaced")
    return current


def assert_wallet_rpc_mode_selection(
        requested_mode, authority_store, work_store):
    """Validate selector versus durable authority without functional stores."""
    if requested_mode not in {"legacy", "v6"}:
        raise ValueError("wallet RPC mode must be legacy or v6")
    if authority_store is None:
        if requested_mode == "legacy":
            return None
        raise WalletRpcModeTransitionError(
            "V6 requested without a durable activation manifest")
    if not isinstance(authority_store, WalletRpcModeAuthorityStoreV1):
        raise ValueError("wallet RPC mode authority store required")
    authority = authority_store.authority()
    if requested_mode == "legacy":
        if authority.state != "LEGACY_ACTIVE":
            raise WalletRpcModeTransitionError(
                f"legacy requested while durable authority is {authority.state}")
        return authority

    _require_stores(authority_store, work_store)
    manifest = authority_store.get_manifest()
    if (authority.state != "V6_ACTIVE" or manifest is None or
            manifest.state != "ACTIVE" or
            manifest.validation_status != "VALIDATED"):
        raise WalletRpcModeTransitionError(
            "V6 requested before activation is complete and authoritative")
    if (authority.work_db_path != work_store.database_path or
            authority.work_db_schema_version != work_store.schema_version or
            manifest.work_db_path != work_store.database_path or
            manifest.work_db_schema_version != WORK_SCHEMA_VERSION):
        raise WalletRpcModeTransitionError(
            "requested V6 work DB contradicts the activation manifest")
    binding = authority_store.activation_binding(manifest.activation_id)
    if binding is None:
        raise WalletRpcModeTransitionError(
            "V6 authority lacks its durable activation binding")
    authority_store.validate_activation_binding(binding)
    try:
        work_store.validate_activation_binding(binding)
    except WalletRpcCatchupStateError as exc:
        raise WalletRpcModeTransitionError(str(exc)) from exc
    return authority


def _rollback_targets(work_store, activation_id):
    obligations = work_store.list_obligations()
    if any(row.state != "DONE" for row in obligations):
        raise WalletRpcModeTransitionError(
            "rollback rejected while V6 obligations remain pending")
    generations = work_store.list_generations()
    if any(row.boundary_proof_confidence != "VERIFIED"
           for row in generations):
        raise WalletRpcModeTransitionError(
            "rollback rejected because V6 boundary authority is unverified")
    if any(row.state != "COMMITTED" for row in generations):
        raise WalletRpcModeTransitionError(
            "rollback rejected while a V6 generation is incomplete")
    streams = work_store.list_streams()
    if any(row.state != "IDLE" for row in streams):
        raise WalletRpcModeTransitionError(
            "rollback rejected while a V6 stream is not idle")
    authoritative = [row for row in streams if row.purpose == "SEED"]
    lineage_by_scope = {}
    for stream in streams:
        if stream.purpose not in {"LINEAGE_BOOTSTRAP", "LINEAGE_LIVE"}:
            continue
        key = (stream.chain, stream.wallet_address, stream.commitment,
               stream.scope_key)
        current = lineage_by_scope.get(key)
        if current is None or (
                current.purpose == "LINEAGE_BOOTSTRAP" and
                stream.purpose == "LINEAGE_LIVE"):
            lineage_by_scope[key] = stream
    authoritative.extend(lineage_by_scope.values())
    grouped = {}
    for stream in authoritative:
        if stream.processed_high_signature is None:
            raise WalletRpcModeTransitionError(
                "rollback requires a processed watermark for every V6 stream")
        if not work_store.processed_watermark_is_authoritative(
                stream.stream_id):
            raise WalletRpcModeTransitionError(
                "rollback rejected because a V6 watermark is unverified")
        key = (stream.chain, stream.wallet_address, stream.commitment)
        grouped.setdefault(key, []).append(stream)
    targets = []
    for (chain, wallet, commitment), rows in sorted(grouped.items()):
        identities = {
            (row.processed_high_signature, row.processed_high_slot)
            for row in rows}
        if len(identities) != 1:
            raise WalletRpcModeTransitionError(
                "rollback rejected because wallet scope watermarks diverge")
        signature, slot = identities.pop()
        representative = sorted(rows, key=lambda row: (
            row.purpose != "SEED", row.stream_id))[0]
        targets.append(WalletRpcRollbackCursorV1(
            activation_id, chain, wallet, commitment, signature, slot,
            representative.stream_id))
    return tuple(targets)


@_exclusive_transition
def begin_wallet_rpc_legacy_rollback(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *, now_utc):
    _require_stores(authority_store, work_store)
    authority = authority_store.authority()
    if authority.state == "LEGACY_ACTIVE":
        latest = authority_store.latest_manifest()
        if latest is not None and latest.state == "ROLLED_BACK":
            rows = authority_store.list_rollback_cursors(
                latest.activation_id)
            return WalletRpcRollbackProgressV1(
                latest.activation_id, latest.state, len(rows), len(rows))
    _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store)
    if authority.state == "ROLLBACK_PENDING":
        manifest = authority_store.get_manifest()
        return WalletRpcRollbackProgressV1(
            manifest.activation_id, manifest.state,
            len(authority_store.list_rollback_cursors(manifest.activation_id)),
            sum(row.reconciliation_state == "READY" for row in
                authority_store.list_rollback_cursors(
                    manifest.activation_id)))
    if authority.state != "V6_ACTIVE":
        raise WalletRpcModeTransitionError(
            "V6 is not authoritative for rollback")
    manifest = authority_store.get_manifest()
    targets = _rollback_targets(work_store, manifest.activation_id)
    authority_store.begin_rollback(
        manifest.activation_id, cursors=targets, now_utc=now_utc)
    return WalletRpcRollbackProgressV1(
        manifest.activation_id, "ROLLBACK_PENDING", len(targets), 0)


@_exclusive_transition
def reconcile_wallet_rpc_legacy_rollback(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *,
        max_cursors=None, now_utc):
    _require_stores(authority_store, work_store)
    authority = authority_store.authority()
    if authority.state == "LEGACY_ACTIVE":
        manifest = authority_store.get_manifest()
        return WalletRpcRollbackProgressV1(
            "" if manifest is None else manifest.activation_id,
            "ROLLED_BACK", 0, 0)
    _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store)
    if authority.state != "ROLLBACK_PENDING":
        raise WalletRpcModeTransitionError(
            "wallet RPC rollback is not pending")
    if max_cursors is not None and (
            type(max_cursors) is not int or max_cursors < 1):
        raise ValueError("max cursors must be a positive integer or None")
    manifest = authority_store.get_manifest()
    expected = _rollback_targets(work_store, manifest.activation_id)
    durable = authority_store.list_rollback_cursors(manifest.activation_id)
    if {(r.chain, r.wallet_address, r.commitment, r.target_signature,
         r.target_slot, r.representative_stream_id) for r in expected} != {
            (r.chain, r.wallet_address, r.commitment, r.target_signature,
             r.target_slot, r.representative_stream_id) for r in durable}:
        raise WalletRpcModeTransitionError(
            "V6 authority changed after rollback preparation")
    pending = [row for row in durable
               if row.reconciliation_state == "PENDING"]
    if max_cursors is not None:
        pending = pending[:max_cursors]
    for row in pending:
        cursor = SolanaWalletActivityCursorV1(
            row.wallet_address, row.target_signature, row.target_slot,
            row.commitment, utc_timestamp(now_utc), row.chain)
        # The drained V6 consensus is now the authority.  This explicit repair
        # may move an old shared legacy cursor in either direction; it is never
        # used to advance V6 state.
        activity_store.append_batch_and_advance((), cursor)
        authority_store.mark_rollback_cursor_reconciled(
            manifest.activation_id, chain=row.chain,
            wallet_address=row.wallet_address,
            commitment=row.commitment, now_utc=now_utc)
    rows = authority_store.list_rollback_cursors(manifest.activation_id)
    return WalletRpcRollbackProgressV1(
        manifest.activation_id, manifest.state, len(rows),
        sum(row.reconciliation_state == "READY" for row in rows))


@_exclusive_transition
def complete_wallet_rpc_legacy_rollback(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store, *, now_utc):
    _require_stores(authority_store, work_store)
    authority = authority_store.authority()
    if authority.state == "LEGACY_ACTIVE":
        return authority
    _validate_current_binding(
        authority_store, work_store, activity_store, trade_store,
        transfer_store, lineage_store, market_watch_store)
    if authority.state != "ROLLBACK_PENDING":
        raise WalletRpcModeTransitionError(
            "wallet RPC rollback is not pending")
    manifest = authority_store.get_manifest()
    expected = _rollback_targets(work_store, manifest.activation_id)
    durable = authority_store.list_rollback_cursors(manifest.activation_id)
    if (len(expected) != len(durable) or
            any(row.reconciliation_state != "READY" for row in durable)):
        raise WalletRpcModeTransitionError(
            "wallet RPC rollback reconciliation is incomplete")
    for row in durable:
        cursor = activity_store.get_cursor(
            chain=row.chain, wallet_address=row.wallet_address,
            commitment=row.commitment)
        if _cursor_identity(cursor) != (row.target_signature, row.target_slot):
            raise WalletRpcModeTransitionError(
                "legacy cursor is not reconciled to drained V6 authority")
    authority_store.complete_rollback(
        manifest.activation_id, now_utc=now_utc)
    return authority_store.authority()
