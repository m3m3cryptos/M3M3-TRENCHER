"""Bounded signature discovery into the persistent wallet RPC V6 queue.

This component performs only ``getSignaturesForAddress`` discovery.  It does
not hydrate transactions, execute functional effects, project legacy cursors,
or participate in the live runtime.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from m3m3.events.solana_transaction_v1 import (
    CHAIN, solana_address, solana_signature,
)
from m3m3.events.solana_wallet_activity_v1 import (
    COMMITMENTS, SolanaWalletActivityCursorV1,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.ingestion.solana.wallet_activity_v1 import (
    MAX_DISCOVERY_LIMIT, SolanaActivityRpcError, SolanaSignatureInfoV1,
)
from m3m3.storage.wallet_rpc_catchup_v1 import (
    STREAM_PURPOSES,
    WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveryPageItemV1,
    WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)


BOOTSTRAP_FROM_NOW = "FROM_NOW"
BOOTSTRAP_BOUNDED_HISTORY = "BOUNDED_HISTORY"
BOOTSTRAP_POLICIES = frozenset({BOOTSTRAP_FROM_NOW, BOOTSTRAP_BOUNDED_HISTORY})


def _now_utc():
    return datetime.now(timezone.utc).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def _positive_int(value, name, maximum=None):
    if type(value) is not int or value < 1 or (
            maximum is not None and value > maximum):
        suffix = "" if maximum is None else f" and <= {maximum}"
        raise ValueError(f"{name} must be a positive integer{suffix}")
    return value


def _boundary_epoch(value):
    normalized = utc_timestamp(value)
    return datetime.fromisoformat(
        normalized.replace("Z", "+00:00")).timestamp()


@dataclass(frozen=True)
class WalletRpcDiscoveryBudgetV1:
    max_pages: int
    page_limit: int = MAX_DISCOVERY_LIMIT
    max_signatures: int | None = None

    def __post_init__(self):
        _positive_int(self.max_pages, "maximum pages")
        _positive_int(self.page_limit, "page limit", MAX_DISCOVERY_LIMIT)
        if self.max_signatures is not None:
            _positive_int(self.max_signatures, "maximum signatures")


@dataclass(frozen=True)
class WalletRpcDiscoveryResultV1:
    stream_id: str | None
    generation_id: str | None
    generation_state: str | None
    pages_requested: int
    signatures_received: int
    signatures_new: int
    signatures_replayed: int
    boundary_signatures_excluded: int
    generations_opened: int
    generations_sealed: int
    boundary_reached: bool
    boundary_proof_kind: str | None
    boundary_proof_confidence: str | None
    scan_checkpoint: str | None
    pending_obligations: int
    bootstrap_policy: str
    bootstrap_anchored: bool
    budget_exhausted: bool

    def to_dict(self):
        return asdict(self)


def _validate_page(page, *, commitment, request_limit):
    if type(page) is not tuple or any(
            not isinstance(item, SolanaSignatureInfoV1) for item in page):
        raise SolanaActivityRpcError(
            "getSignaturesForAddress must return validated immutable rows")
    if len(page) > request_limit:
        raise SolanaActivityRpcError("signature page exceeds requested limit")
    signatures = [item.signature for item in page]
    if len(signatures) != len(set(signatures)):
        raise SolanaActivityRpcError("signature page contains duplicates")
    for item in page:
        try:
            solana_signature(item.signature)
        except ValueError:
            raise SolanaActivityRpcError(
                "signature page contains an invalid signature") from None
        if type(item.slot) is not int or item.slot < 0:
            raise SolanaActivityRpcError(
                "signature page contains an invalid slot")
        if item.block_time is not None and (
                type(item.block_time) is not int or item.block_time < 0):
            raise SolanaActivityRpcError(
                "signature page contains an invalid blockTime")
        if item.transaction_index is not None and (
                type(item.transaction_index) is not int or
                item.transaction_index < 0):
            raise SolanaActivityRpcError(
                "signature page contains an invalid transactionIndex")
        if item.memo is not None and not isinstance(item.memo, str):
            raise SolanaActivityRpcError(
                "signature page contains an invalid memo")
        if item.confirmation_status not in {None, "confirmed", "finalized"}:
            raise SolanaActivityRpcError(
                "signature page contains an invalid finality")
        if commitment == "finalized" and item.confirmation_status not in {
                None, "finalized"}:
            raise SolanaActivityRpcError(
                "signature finality is below requested commitment")
    if any(page[index].slot < page[index + 1].slot
           for index in range(len(page) - 1)):
        raise SolanaActivityRpcError(
            "signature page is not provider newest-to-oldest order")


def _partition_page(page, *, low_boundary_signature, boundary_slot,
                    boundary_time_utc, from_now_empty_anchor):
    """Classify rows and return an explicit boundary proof when one exists.

    A short nonempty page is deliberately not a proof.  Provider exhaustion is
    accepted only after an actual empty response and remains labelled
    PROVIDER_ASSUMED because Solana RPC does not supply a cryptographic range
    completeness proof.
    """
    if not page:
        if low_boundary_signature is not None:
            return (
                (), True, "LOW_BOUNDARY_REACHED",
                WalletRpcBoundaryProofV1(
                    "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
                0,
            )
        if boundary_slot is not None or boundary_time_utc is not None:
            return (
                (), True, "PROVIDER_EXHAUSTED",
                WalletRpcBoundaryProofV1(
                    "EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
                0,
            )
        if from_now_empty_anchor:
            return (
                (), True, "FROM_NOW_ACTIVATION_FENCE",
                WalletRpcBoundaryProofV1(
                    "FROM_NOW_ACTIVATION_FENCE_EXHAUSTION",
                    "PROVIDER_ASSUMED"),
                0,
            )
        raise WalletRpcCatchupStateError(
            "historical discovery has no durable boundary")

    if low_boundary_signature is not None:
        matches = [index for index, item in enumerate(page)
                   if item.signature == low_boundary_signature]
        if matches:
            index = matches[0]
            if index != len(page) - 1:
                raise SolanaActivityRpcError(
                    "provider returned rows older than the exclusive boundary")
            return (
                page[:index], True, "LOW_BOUNDARY_REACHED",
                WalletRpcBoundaryProofV1(
                    "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                1,
            )
        return page, False, None, None, 0

    if boundary_slot is not None:
        for index, item in enumerate(page):
            if item.slot < boundary_slot:
                return (
                    page[:index], True, "SLOT_BOUNDARY_REACHED",
                    WalletRpcBoundaryProofV1(
                        "EXPLICIT_SLOT_BOUNDARY", "VERIFIED"),
                    len(page) - index,
                )
        return page, False, None, None, 0

    if boundary_time_utc is not None:
        epoch = _boundary_epoch(boundary_time_utc)
        for index, item in enumerate(page):
            if item.block_time is None:
                raise SolanaActivityRpcError(
                    "time-bounded discovery requires blockTime on every row")
            if item.block_time < epoch:
                return (
                    page[:index], True, "TIME_BOUNDARY_REACHED",
                    WalletRpcBoundaryProofV1(
                        "EXPLICIT_TIME_BOUNDARY", "VERIFIED"),
                    len(page) - index,
                )
        return page, False, None, None, 0

    if from_now_empty_anchor:
        return page, False, None, None, 0

    raise WalletRpcCatchupStateError(
        "historical discovery requires a slot or time boundary")


def _result(store, *, stream_id, generation_id, pages_requested,
            signatures_received, signatures_new, signatures_replayed,
            boundary_signatures_excluded, generations_opened,
            generations_sealed, boundary_reached, bootstrap_policy,
            bootstrap_anchored, budget_exhausted,
            boundary_proof_kind=None, boundary_proof_confidence=None):
    stream = None if stream_id is None else store.get_stream(stream_id)
    generation = (None if generation_id is None else
                  store.get_generation(generation_id))
    pending = 0 if stream is None else len(store.list_pending_obligations(
        stream_id=stream.stream_id))
    return WalletRpcDiscoveryResultV1(
        stream_id=None if stream is None else stream.stream_id,
        generation_id=None if generation is None else generation.generation_id,
        generation_state=None if generation is None else generation.state,
        pages_requested=pages_requested,
        signatures_received=signatures_received,
        signatures_new=signatures_new,
        signatures_replayed=signatures_replayed,
        boundary_signatures_excluded=boundary_signatures_excluded,
        generations_opened=generations_opened,
        generations_sealed=generations_sealed,
        boundary_reached=boundary_reached,
        boundary_proof_kind=(
            generation.boundary_proof_kind
            if generation is not None and generation.boundary_proof_kind
            else boundary_proof_kind),
        boundary_proof_confidence=(
            generation.boundary_proof_confidence
            if generation is not None and generation.boundary_proof_confidence
            else boundary_proof_confidence),
        scan_checkpoint=None if stream is None else stream.scan_before_signature,
        pending_obligations=pending,
        bootstrap_policy=bootstrap_policy,
        bootstrap_anchored=bootstrap_anchored,
        budget_exhausted=budget_exhausted,
    )


def _validate_open_generation_obligations(store, generation_id, obligations):
    existing = store.list_obligations(generation_id=generation_id)
    if not existing:
        return
    expected = {(item.kind, item.scope_key, item.lane) for item in obligations}
    by_signature = {}
    for item in existing:
        by_signature.setdefault(item.signature, set()).add(
            (item.kind, item.scope_key, item.lane))
    if any(actual != expected for actual in by_signature.values()):
        raise WalletRpcCatchupStateError(
            "open generation obligations contradict discovery configuration")


def discover_wallet_rpc_signatures_once(
        rpc, store, *, wallet, purpose, obligations, budget,
        commitment="confirmed", legacy_cursor=None,
        bootstrap_policy=BOOTSTRAP_FROM_NOW, boundary_slot=None,
        boundary_time_utc=None, stream_scope_key="", now=_now_utc,
        progress_callback=None):
    """Discover and atomically queue a deterministic bounded number of pages."""
    if not isinstance(store, WalletRpcCatchupStoreV1):
        raise ValueError("wallet RPC catch-up store required")
    if not hasattr(rpc, "get_signatures_for_address"):
        raise ValueError("compatible Solana signature RPC required")
    wallet = solana_address(wallet, "wallet address")
    if purpose not in STREAM_PURPOSES:
        raise ValueError("unsupported discovery stream purpose")
    if commitment not in COMMITMENTS:
        raise ValueError("commitment must be confirmed or finalized")
    if not isinstance(budget, WalletRpcDiscoveryBudgetV1):
        raise ValueError("validated discovery budget required")
    if bootstrap_policy not in BOOTSTRAP_POLICIES:
        raise ValueError("unsupported bootstrap policy")
    obligations = tuple(obligations)
    if not obligations or any(
            not isinstance(item, WalletRpcObligationSpecV1)
            for item in obligations):
        raise ValueError("nonempty validated discovery obligations required")
    obligation_identities = [(item.kind, item.scope_key) for item in obligations]
    if len(obligation_identities) != len(set(obligation_identities)):
        raise ValueError("duplicate discovery obligation identity")
    if not callable(now):
        raise ValueError("UTC clock callable required")
    if not isinstance(stream_scope_key, str):
        raise ValueError("stream scope key must be a string")
    if progress_callback is not None and not callable(progress_callback):
        raise ValueError("progress callback must be callable or None")
    if boundary_slot is not None and (
            type(boundary_slot) is not int or boundary_slot < 0):
        raise ValueError("boundary slot must be a nonnegative integer or None")
    if boundary_time_utc is not None:
        boundary_time_utc = utc_timestamp(boundary_time_utc)
    if bootstrap_policy == BOOTSTRAP_BOUNDED_HISTORY:
        if purpose != "LINEAGE_BOOTSTRAP":
            raise ValueError("bounded history is reserved for lineage bootstrap")
    elif boundary_slot is not None or boundary_time_utc is not None:
        raise ValueError("FROM_NOW bootstrap does not accept historical boundaries")

    stream_id = store.stream_id(
        CHAIN, wallet, commitment, purpose, stream_scope_key)
    stream = store.get_stream(stream_id)
    if legacy_cursor is not None:
        if not isinstance(legacy_cursor, SolanaWalletActivityCursorV1):
            raise ValueError("validated legacy cursor required")
        if (legacy_cursor.wallet_address != wallet or
                legacy_cursor.commitment != commitment or
                legacy_cursor.chain != CHAIN):
            raise ValueError("legacy cursor contradicts discovery stream")
        if stream is None:
            stream = store.initialize_stream_from_legacy_cursor(
                legacy_cursor, purpose=purpose, scope_key=stream_scope_key,
                now_utc=now())

    if (bootstrap_policy == BOOTSTRAP_BOUNDED_HISTORY and stream is None and
            boundary_slot is None and boundary_time_utc is None):
        raise ValueError("lineage bootstrap requires a slot or time boundary")

    pages_requested = 0
    signatures_received = 0
    signatures_new = 0
    signatures_replayed = 0
    boundary_signatures_excluded = 0
    generations_opened = 0
    generations_sealed = 0
    boundary_reached = False
    boundary_proof = None
    bootstrap_anchored = False
    generation = None

    if stream is None and bootstrap_policy == BOOTSTRAP_FROM_NOW:
        # The local fence is committed before RPC.  If the process exits after
        # receiving a response but before finalization, restart conservatively
        # treats current history as work instead of risking a silent gap.
        stream = store.prepare_from_now_stream(
            chain=CHAIN, wallet_address=wallet, commitment=commitment,
            purpose=purpose, scope_key=stream_scope_key, now_utc=now())
        stream_id = stream.stream_id
        if progress_callback is not None:
            progress_callback()
        try:
            page = tuple(rpc.get_signatures_for_address(
                wallet, limit=1, commitment=commitment))
        finally:
            if progress_callback is not None:
                progress_callback()
        pages_requested = 1
        signatures_received = len(page)
        _validate_page(page, commitment=commitment, request_limit=1)
        if page:
            head = page[0]
            stream = store.complete_from_now_nonempty_activation(
                stream.stream_id, head_signature=head.signature,
                head_slot=head.slot, now_utc=now())
            boundary_reached = True
            bootstrap_anchored = True
        else:
            stream = store.complete_from_now_empty_activation(
                stream.stream_id, now_utc=now())
            boundary_reached = True
            bootstrap_anchored = True
            boundary_proof = WalletRpcBoundaryProofV1(
                "FROM_NOW_EMPTY_HEAD", "PROVIDER_ASSUMED")
        return _result(
            store, stream_id=None if stream is None else stream.stream_id,
            generation_id=None, pages_requested=pages_requested,
            signatures_received=signatures_received,
            signatures_new=0, signatures_replayed=0,
            boundary_signatures_excluded=0, generations_opened=0,
            generations_sealed=0, boundary_reached=boundary_reached,
            bootstrap_policy=bootstrap_policy,
            bootstrap_anchored=bootstrap_anchored, budget_exhausted=False,
            boundary_proof_kind=(
                None if boundary_proof is None else boundary_proof.kind),
            boundary_proof_confidence=(
                None if boundary_proof is None else boundary_proof.confidence))

    if stream is None:
        stream = store.create_stream(
            chain=CHAIN, wallet_address=wallet, commitment=commitment,
            purpose=purpose, scope_key=stream_scope_key, now_utc=now())
        stream_id = stream.stream_id
    elif (stream.discovered_high_signature is None and
          bootstrap_policy != BOOTSTRAP_BOUNDED_HISTORY and
          stream.activation_proof_kind not in {
              "FROM_NOW_PENDING_HEAD", "FROM_NOW_EMPTY_HEAD"}):
        raise WalletRpcCatchupStateError(
            "unanchored stream requires bounded historical bootstrap")

    while pages_requested < budget.max_pages:
        if (budget.max_signatures is not None and
                signatures_received >= budget.max_signatures):
            break
        stream = store.get_stream(stream.stream_id)
        generation = store.get_scanning_generation(stream.stream_id)
        if generation is not None:
            if (boundary_slot is not None and
                    boundary_slot != stream.boundary_slot):
                raise WalletRpcCatchupStateError(
                    "slot boundary contradicts open generation")
            if (boundary_time_utc is not None and
                    boundary_time_utc != stream.boundary_time_utc):
                raise WalletRpcCatchupStateError(
                    "time boundary contradicts open generation")
            _validate_open_generation_obligations(
                store, generation.generation_id, obligations)
        before = None if generation is None else stream.scan_before_signature
        low_boundary = (stream.discovered_high_signature if generation is None
                        else generation.low_boundary_signature)
        active_boundary_slot = (
            boundary_slot if generation is None else stream.boundary_slot)
        active_boundary_time = (
            boundary_time_utc if generation is None else stream.boundary_time_utc)
        from_now_empty_anchor = bool(
            low_boundary is None and active_boundary_slot is None and
            active_boundary_time is None and
            stream.activation_proof_kind in {
                "FROM_NOW_PENDING_HEAD", "FROM_NOW_EMPTY_HEAD"})
        if (low_boundary is None and active_boundary_slot is None and
                active_boundary_time is None and
                not from_now_empty_anchor):
            raise WalletRpcCatchupStateError(
                "historical discovery has no durable slot or time boundary")
        remaining = (budget.page_limit if budget.max_signatures is None else
                     min(budget.page_limit,
                         budget.max_signatures - signatures_received))
        if progress_callback is not None:
            progress_callback()
        try:
            page = tuple(rpc.get_signatures_for_address(
                wallet, limit=remaining, before=before, until=low_boundary,
                commitment=commitment))
        finally:
            if progress_callback is not None:
                progress_callback()
        pages_requested += 1
        signatures_received += len(page)
        _validate_page(page, commitment=commitment, request_limit=remaining)
        checkpoint_replay = bool(
            generation is not None and page and before is not None and
            page[-1].signature == before)
        if generation is not None and page and before is not None and not checkpoint_replay:
            checkpoint = store.get_signature(
                chain=stream.chain, commitment=stream.commitment,
                signature=before)
            if checkpoint is None:
                raise WalletRpcCatchupStateError(
                    "durable scan checkpoint has no signature fact")
            if page[0].slot > checkpoint.slot:
                raise SolanaActivityRpcError(
                    "signature pagination regressed toward newer history")
        relevant, reached, seal_reason, page_boundary_proof, excluded = _partition_page(
            page,
            low_boundary_signature=low_boundary,
            boundary_slot=active_boundary_slot,
            boundary_time_utc=active_boundary_time,
            from_now_empty_anchor=from_now_empty_anchor)
        boundary_signatures_excluded += excluded

        provider_page = tuple(WalletRpcDiscoveryPageItemV1(
            signature=item.signature, slot=item.slot,
            block_time=item.block_time,
            transaction_index=item.transaction_index,
            error=item.error, memo=item.memo,
            confirmation_status=item.confirmation_status) for item in page)

        if relevant:
            if generation is None:
                identity_resolver = getattr(
                    rpc, "generation_identity_material", None)
                identity_material = (
                    identity_resolver(
                        wallet, purpose=purpose, scope_key=stream_scope_key,
                        low_boundary_signature=low_boundary,
                        boundary_slot=active_boundary_slot,
                        boundary_time_utc=active_boundary_time)
                    if callable(identity_resolver) else {
                        "provider_page": tuple(
                            item.digest_payload() for item in provider_page),
                        "queued_prefix": tuple(
                            (item.signature, item.slot, item.block_time,
                             item.transaction_index)
                            for item in relevant),
                    })
                generation = store.open_generation(
                    stream.stream_id, now_utc=now(),
                    boundary_slot=active_boundary_slot,
                    boundary_time_utc=active_boundary_time,
                    identity_material=identity_material)
                generations_opened += 1
                stream = store.get_stream(stream.stream_id)
                before = stream.scan_before_signature
            before_count = store.generation_signature_count(
                generation.generation_id)
            queued = tuple(WalletRpcDiscoveredSignatureV1(
                signature=item.signature, slot=item.slot,
                block_time=item.block_time,
                transaction_index=item.transaction_index,
                obligations=obligations) for item in relevant)
            store.enqueue_discovery_page(
                generation.generation_id, queued,
                page_before_signature=before,
                next_before_signature=queued[-1].signature,
                page_items=provider_page,
                boundary_proof=page_boundary_proof if reached else None,
                seal_reason=seal_reason if reached else None,
                now_utc=now())
            after_count = store.generation_signature_count(
                generation.generation_id)
            added = after_count - before_count
            signatures_new += added
            signatures_replayed += len({item.signature for item in relevant}) - added

        elif reached and generation is not None:
            store.enqueue_discovery_page(
                generation.generation_id, (),
                page_before_signature=before,
                next_before_signature=before,
                page_items=provider_page,
                boundary_proof=page_boundary_proof,
                seal_reason=seal_reason, now_utc=now())
        elif (reached and generation is None and
              from_now_empty_anchor and not page):
            if stream.activation_proof_kind == "FROM_NOW_PENDING_HEAD":
                store.complete_from_now_empty_activation(
                    stream.stream_id, now_utc=now())
            else:
                store.record_from_now_empty_observation(
                    stream.stream_id, now_utc=now())

        boundary_reached = reached
        if reached:
            boundary_proof = page_boundary_proof
        if reached:
            if generation is not None:
                generations_sealed += 1
                generation = store.get_generation(generation.generation_id)
            break

    budget_exhausted = not boundary_reached and (
        pages_requested >= budget.max_pages or
        (budget.max_signatures is not None and
         signatures_received >= budget.max_signatures))
    return _result(
        store, stream_id=stream.stream_id,
        generation_id=None if generation is None else generation.generation_id,
        pages_requested=pages_requested,
        signatures_received=signatures_received,
        signatures_new=signatures_new,
        signatures_replayed=signatures_replayed,
        boundary_signatures_excluded=boundary_signatures_excluded,
        generations_opened=generations_opened,
        generations_sealed=generations_sealed,
        boundary_reached=boundary_reached,
        bootstrap_policy=bootstrap_policy,
        bootstrap_anchored=bootstrap_anchored,
        budget_exhausted=budget_exhausted,
        boundary_proof_kind=(
            None if boundary_proof is None else boundary_proof.kind),
        boundary_proof_confidence=(
            None if boundary_proof is None else boundary_proof.confidence))
