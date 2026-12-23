"""V6.6.1 deterministic Wallet RPC replay harness.

Replay is an offline shadow workflow.  It constructs every writable database
inside an explicit output directory, uses only :class:`ReplayRpcProviderV1`,
and has no imports or callbacks for signing, transaction submission, swaps, or
live order execution.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import time

import psutil

from m3m3.events.live_downstream_lineage_v1 import (
    OBSERVABLE_LINEAGE_STATES, OBSERVABLE_WALLET_STATES,
)
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import CHAIN, solana_address
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    WalletRpcDiscoveryBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydrationBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    WalletRpcPipelineConfigV1, run_wallet_rpc_pipeline_once,
)
from m3m3.ingestion.solana.wallet_rpc_processing_v1 import (
    WalletRpcFunctionalRetryPolicyV1,
)
from m3m3.ingestion.solana.wallet_rpc_replay_v1 import (
    REPLAY_BUNDLE_SCHEMA, ReplayBoundaryV1, ReplayQuotePolicyV1,
    ReplayRpcProviderV1,
    ReplaySignatureV1, ReplaySourceV1, ReplayWalletHistoryV1,
    WalletRpcReplayBundleV1, load_replay_bundle, write_replay_bundle,
)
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
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1, WalletRpcDiscoveryPageItemV1,
    WalletRpcObligationSpecV1,
)


REPLAY_REPORT_SCHEMA = "m3m3-wallet-rpc-replay-report/v1"
REPLAY_MODE = "SHADOW_REPLAY_ONLY"
RESTART_POINTS = frozenset({
    "AFTER_DISCOVERY", "AFTER_HYDRATION", "AFTER_FUNCTIONAL_EFFECT",
    "BEFORE_GENERATION_COMMIT", "AFTER_GENERATION_COMMIT",
})
_RUNTIME_KEYS = frozenset({
    "attempted_at_utc", "committed_at_utc", "completed_at_utc",
    "created_at_utc", "discovered_at_utc", "hydrated_at_utc",
    "last_attempt_at_utc", "last_rpc_attempt_at_utc",
    "last_success_at_utc", "next_attempt_at_utc", "next_due_at_utc",
    "observed_at_utc", "registered_at_utc", "sealed_at_utc",
    "updated_at_utc",
})


@dataclass(frozen=True)
class ReplayBudgetsV1:
    discovery_pages: int = 20
    discovery_page_limit: int = 100
    discovery_signatures: int = 2000
    hydration: int = 2000
    per_wallet: int = 2000
    live_quota: int = 0
    backlog_quota: int = 0
    processing: int = 2000
    max_cycles: int = 100

    def __post_init__(self):
        for name in (
                "discovery_pages", "discovery_page_limit",
                "discovery_signatures", "hydration", "per_wallet",
                "processing", "max_cycles"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        for name in ("live_quota", "backlog_quota"):
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
        effective = min(self.hydration, self.processing)
        if self.live_quota + self.backlog_quota > effective:
            raise ValueError(
                "reserved replay quotas exceed hydration/processing budget")

    def pipeline_config(self):
        admitted = min(self.hydration, self.processing)
        return WalletRpcPipelineConfigV1(
            WalletRpcDiscoveryBudgetV1(
                self.discovery_pages, self.discovery_page_limit,
                self.discovery_signatures),
            WalletRpcHydrationBudgetV1(
                admitted, min(self.per_wallet, admitted),
                self.live_quota, self.backlog_quota,
                retry_base_seconds=1, retry_max_seconds=1),
            WalletRpcFunctionalRetryPolicyV1(
                retry_base_seconds=1, retry_max_seconds=1),
            service_rounds=1,
        )


class ReplayInterrupted(BaseException):
    """Synthetic process interruption used only by replay restart tests."""


@dataclass
class _ReplayStores:
    activity: SolanaWalletActivityStoreV1
    trades: CanonicalWalletTradeStoreV1
    transfers: CanonicalWalletAssetTransferStoreV1
    lineage: LiveTokenLineageWatchStoreV1
    watches: TargetedMarketWatchStoreV1
    work: WalletRpcCatchupStoreV1

    @classmethod
    def open(cls, output):
        return cls(
            SolanaWalletActivityStoreV1(output / "activity.sqlite3"),
            CanonicalWalletTradeStoreV1(output / "trades.sqlite3"),
            CanonicalWalletAssetTransferStoreV1(
                output / "transfers.sqlite3"),
            LiveTokenLineageWatchStoreV1(output / "lineage.sqlite3"),
            TargetedMarketWatchStoreV1(output / "market-watches.sqlite3"),
            WalletRpcCatchupStoreV1(output / "wallet-rpc-work.sqlite3"),
        )

    def functional(self):
        return {
            "activity": self.activity,
            "trades": self.trades,
            "transfers": self.transfers,
            "lineage": self.lineage,
            "market_watch": self.watches,
        }

    def close(self):
        self.work.close()
        self.watches.close()
        self.lineage.close()
        self.transfers.close()
        self.trades.close()
        self.activity.close()


def _repo_root():
    return Path(__file__).resolve().parents[3]


def _is_within(path, parent):
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def validate_replay_output_directory(path):
    """Reject known production trees before creating any replay file."""
    output = Path(path).resolve()
    root = _repo_root()
    replay_root = (root / "data" / "replay" / "v6_6_1").resolve()
    forbidden = tuple((root / value).resolve() for value in (
        "data/trenches.db", "data/prospective", "data/runtime",
        "data/shadow", "data/db_backups"))
    if any(output == value or _is_within(output, value)
           for value in forbidden):
        raise ValueError("replay output cannot target a production data path")
    if _is_within(output, root / "data") and not _is_within(
            output, replay_root):
        raise ValueError(
            "repository replay output is restricted to data/replay/v6_6_1")
    if output.exists() and not output.is_dir():
        raise ValueError("replay output must be a directory")
    return output


def _seed_sandbox(bundle, stores):
    for wallet in bundle.wallets:
        if wallet.boundary is None:
            continue
        stores.activity.append_batch_and_advance((),
            SolanaWalletActivityCursorV1(
                wallet.wallet_address, wallet.boundary.signature,
                wallet.boundary.slot, bundle.commitment,
                bundle.replay_time_utc, bundle.chain))
    with stores.lineage._connection:
        for scope in bundle.lineage_scopes:
            stores.trades.append(scope.root_trade)
            stores.lineage._save_lineage(scope.lineage)
            for member in scope.members:
                stores.lineage._save_wallet(member)


_OBLIGATION_KIND_ORDER = {"ACTIVITY": 0, "SEED_TRADE": 1, "LINEAGE": 2}
_STREAM_PURPOSE_ORDER = {
    # A SEED trade creates the lineage whose bootstrap work is derived in a
    # later live phase.  Captured clocks can be identical in fast/fake-clock
    # runs, so purpose must preserve that causal barrier explicitly.
    "SEED": 0,
    "LINEAGE_BOOTSTRAP": 1,
    "LINEAGE_LIVE": 2,
}


def _chronology_state(bundle, table):
    if bundle.chronology is None:
        return ()
    return bundle.chronology.state[table]


def _semantic_observation_times(bundle):
    return {
        (row["wallet_address"], row["signature"]): row["observed_at_utc"]
        for row in _chronology_state(
            bundle, "wallet_rpc_activity_observation_time_v1")
    }


def _semantic_chronology_order(bundle):
    streams = {
        row["stream_id"]: row
        for row in _chronology_state(
            bundle, "wallet_rpc_discovery_stream_v1")
    }
    generations = {
        row["generation_id"]: row
        for row in _chronology_state(bundle, "wallet_rpc_generation_v1")
    }
    signatures = {
        (row["chain"], row["commitment"], row["signature"]): row
        for row in _chronology_state(bundle, "wallet_rpc_signature_v1")
    }
    result = {}
    for row in _chronology_state(bundle, "wallet_rpc_obligation_v1"):
        stream = streams.get(row["stream_id"])
        generation = generations.get(row["generation_id"])
        signature = signatures.get(
            (row["chain"], row["commitment"], row["signature"]))
        if stream is None or generation is None or signature is None:
            raise ValueError(
                "durable chronology obligation references missing state")
        if generation["stream_id"] != row["stream_id"]:
            raise ValueError(
                "durable chronology obligation generation contradicts stream")
        timestamp = (
            row["completed_at_utc"] if row["state"] == "DONE" and
            row["completed_at_utc"] is not None else
            row["discovered_at_utc"])
        transaction_index = signature["transaction_index"]
        result[row["obligation_id"]] = (
            timestamp,
            # Obligations completed in one live service pass share a clock.
            # Reproduce the persisted transaction order before using purpose
            # to break a same-transaction phase tie.  Otherwise a later SEED
            # fact can overtake an earlier LINEAGE fact merely because SEED
            # has the lower purpose rank.
            signature["slot"],
            -1 if transaction_index is None else transaction_index,
            row["signature"],
            _STREAM_PURPOSE_ORDER[stream["purpose"]],
            generation["generation_number"],
            -row["history_position"],
            _OBLIGATION_KIND_ORDER[row["kind"]],
            row["wallet_address"],
            row["scope_key"],
            row["stream_id"],
            row["obligation_id"])
    return result


def _restore_durable_chronology(bundle, stores):
    """Re-enact archived pages without deriving authority from final history."""
    if bundle.chronology is None:
        return
    if stores.work.has_operational_state():
        raise ValueError("chronology replay requires an empty work store")
    state = bundle.chronology.state
    streams = {
        row["stream_id"]: row
        for row in state["wallet_rpc_discovery_stream_v1"]
    }
    generations = sorted(
        state["wallet_rpc_generation_v1"],
        key=lambda row: (row["stream_id"], row["generation_number"]))
    generations_by_stream = {}
    for row in generations:
        generations_by_stream.setdefault(row["stream_id"], []).append(row)
    signature_rows = {
        row["signature"]: row
        for row in state["wallet_rpc_signature_v1"]
    }
    signature_slots = {
        signature: row["slot"] for signature, row in signature_rows.items()
    }
    for wallet in bundle.wallets:
        for item in wallet.signatures:
            signature_slots.setdefault(item.signature, item.slot)
        if wallet.boundary is not None:
            signature_slots.setdefault(
                wallet.boundary.signature, wallet.boundary.slot)

    obligations = state["wallet_rpc_obligation_v1"]
    obligation_specs = {}
    source_obligations = {}
    for row in obligations:
        key = (row["generation_id"], row["signature"])
        obligation_specs.setdefault(key, []).append(
            WalletRpcObligationSpecV1(
                row["kind"], row["scope_key"], row["lane"]))
        source_obligations[row["obligation_id"]] = row
    for values in obligation_specs.values():
        values.sort(key=lambda item: (
            _OBLIGATION_KIND_ORDER[item.kind], item.scope_key, item.lane))

    # Materialize only the durable stream activation envelope first.  Page and
    # generation actions are then replayed globally by captured time; sorting
    # per stream would preserve final rows but lose cross-wallet chronology.
    for stream_id, source in sorted(streams.items()):
        stream_generations = generations_by_stream.get(stream_id, ())
        first_low = (
            stream_generations[0]["low_boundary_signature"]
            if stream_generations else source["processed_high_signature"])
        activation = source["activation_proof_kind"]
        if activation is None:
            initial_slot = (
                None if first_low is None else signature_slots.get(first_low))
            if first_low is not None and initial_slot is None:
                raise ValueError(
                    "chronology low boundary lacks its durable slot")
            stream = stores.work.create_stream(
                chain=source["chain"],
                wallet_address=source["wallet_address"],
                commitment=source["commitment"], purpose=source["purpose"],
                scope_key=source["scope_key"],
                processed_high_signature=first_low,
                processed_high_slot=initial_slot,
                now_utc=(source["updated_at_utc"] if not stream_generations
                         else stream_generations[0]["created_at_utc"]))
        else:
            fence_at = source["activation_fence_at_utc"]
            if fence_at is None:
                raise ValueError("chronology activation lacks durable fence")
            stream = stores.work.prepare_from_now_stream(
                chain=source["chain"],
                wallet_address=source["wallet_address"],
                commitment=source["commitment"], purpose=source["purpose"],
                scope_key=source["scope_key"], now_utc=fence_at)
            if activation == "FROM_NOW_NONEMPTY_HEAD":
                head = first_low or source["processed_high_signature"]
                if head is None or head not in signature_slots:
                    raise ValueError(
                        "nonempty activation lacks durable head fact")
                stream = stores.work.complete_from_now_nonempty_activation(
                    stream.stream_id, head_signature=head,
                    head_slot=signature_slots[head],
                    now_utc=source["activation_observed_at_utc"])
            elif activation == "FROM_NOW_EMPTY_HEAD":
                stream = stores.work.complete_from_now_empty_activation(
                    stream.stream_id,
                    now_utc=source["activation_observed_at_utc"])
                for _ in range(max(
                        0, source["empty_head_observation_count"] - 1)):
                    stream = stores.work.record_from_now_empty_observation(
                        stream.stream_id, now_utc=source["updated_at_utc"])
            elif activation not in {
                    "FROM_NOW_PENDING_HEAD", "FROM_NOW_RECOVERED_FENCE"}:
                raise ValueError("unsupported durable activation proof")
        if stream.stream_id != stream_id:
            raise ValueError("chronology stream identity mismatch")

    actions = []
    generation_sources = {
        row["generation_id"]: row for row in generations
    }
    for source_generation in generations:
        actions.append((
            source_generation["created_at_utc"], 0,
            source_generation["stream_id"],
            source_generation["generation_number"], "OPEN",
            source_generation))
    for source_page in state["wallet_rpc_discovery_page_v1"]:
        source_generation = generation_sources[source_page["generation_id"]]
        actions.append((
            source_page["received_at_utc"], 1,
            source_generation["stream_id"], source_page["page_ordinal"],
            "PAGE", source_page))
    actions.sort(key=lambda item: item[:4])
    opened = {}
    for _observed_at, _priority, stream_id, _ordinal, kind, source_row in actions:
        source_stream = streams[stream_id]
        if kind == "OPEN":
            source_generation = source_row
            generation = stores.work.open_generation(
                stream_id,
                now_utc=source_generation["created_at_utc"],
                boundary_slot=source_stream["boundary_slot"],
                boundary_time_utc=source_stream["boundary_time_utc"],
                durable_generation_id=source_generation["generation_id"])
            if (generation.generation_number !=
                    source_generation["generation_number"] or
                    generation.low_boundary_signature !=
                    source_generation["low_boundary_signature"]):
                raise ValueError("chronology generation interval mismatch")
            opened[generation.generation_id] = generation
            continue

        source_page = source_row
        source_generation = generation_sources[source_page["generation_id"]]
        generation = opened.get(source_generation["generation_id"])
        if generation is None:
            raise ValueError("chronology page precedes generation open")
        provider_items = tuple(WalletRpcDiscoveryPageItemV1(
            item["signature"], item["slot"],
            item.get("block_time"), item.get("transaction_index"),
            item.get("error"), item.get("memo"),
            item.get("confirmation_status"))
            for item in source_page["response_items"])
        queued = tuple(WalletRpcDiscoveredSignatureV1(
            item.signature, item.slot, item.block_time,
            item.transaction_index,
            tuple(obligation_specs[(
                generation.generation_id, item.signature)]))
            for item in provider_items[
                :source_page["queued_signature_count"]])
        proof = (None if source_page["boundary_proof_kind"] is None
                 else WalletRpcBoundaryProofV1(
                     source_page["boundary_proof_kind"],
                     source_page["boundary_proof_confidence"]))
        stores.work.enqueue_discovery_page(
            generation.generation_id, queued,
            page_before_signature=source_page[
                "requested_before_signature"],
            next_before_signature=source_page[
                "outgoing_before_signature"],
            page_items=provider_items, boundary_proof=proof,
            seal_reason=(source_generation["seal_reason"]
                         if proof is not None else None),
            now_utc=source_page["received_at_utc"])
        actual_page = stores.work.list_discovery_pages(
            generation.generation_id)[-1]
        expected_page = {
            key: value for key, value in source_page.items()
            if key not in {"schema_version", "response_items"}}
        if asdict(actual_page) != expected_page:
            raise ValueError("replayed page contradicts durable chronology")

    for source_promotion in state[
            "wallet_rpc_boundary_proof_promotion_v1"]:
        evidence = WalletRpcBoundaryPromotionEvidenceV1(
            WalletRpcBoundaryProofV1(
                source_promotion["promoted_proof_kind"],
                source_promotion["promoted_proof_confidence"]),
            source_promotion["evidence_digest"],
            signature=source_promotion["evidence_signature"],
            slot=source_promotion["evidence_slot"],
            time_utc=source_promotion["evidence_time_utc"])
        stores.work.promote_boundary_proof(
            source_promotion["generation_id"], evidence,
            now_utc=source_promotion["promoted_at_utc"])
        actual_promotion = stores.work.get_boundary_promotion(
            source_promotion["generation_id"])
        expected_promotion = {
            key: value for key, value in source_promotion.items()
            if key != "schema_version"}
        if asdict(actual_promotion) != expected_promotion:
            raise ValueError(
                "replayed boundary promotion contradicts durable chronology")

    for source_generation in generations:
        actual_generation = stores.work.get_generation(
            source_generation["generation_id"])
        if source_generation["state"] == "DRAINING":
            stores.work.mark_generation_draining(
                source_generation["generation_id"])
            actual_generation = stores.work.get_generation(
                source_generation["generation_id"])
        elif source_generation["state"] not in {
                "SCANNING", "SEALED", "COMMITTED"}:
            raise ValueError(
                "unsupported source generation state for replay")
        if (actual_generation.high_signature !=
                source_generation["high_signature"] or
                actual_generation.high_slot !=
                source_generation["high_slot"] or
                actual_generation.discovered_count !=
                source_generation["discovered_count"] or
                actual_generation.boundary_proof_kind !=
                source_generation["boundary_proof_kind"] or
                actual_generation.boundary_proof_confidence !=
                source_generation["boundary_proof_confidence"]):
            raise ValueError(
                "replayed generation contradicts durable chronology")

    actual_obligations = {
        item.obligation_id: item for item in stores.work.list_obligations()}
    if set(actual_obligations) != set(source_obligations):
        raise ValueError("replayed obligation identities contradict chronology")
    for obligation_id, actual in actual_obligations.items():
        source = source_obligations[obligation_id]
        for name in (
                "generation_id", "stream_id", "chain", "commitment",
                "signature", "wallet_address", "kind", "scope_key", "lane",
                "history_position", "discovered_at_utc"):
            if getattr(actual, name) != source[name]:
                raise ValueError(
                    "replayed obligation ordering contradicts chronology")


def _assert_authority_ceiling(bundle, stores):
    """Fail closed if offline work exceeds captured live authority."""
    if bundle.chronology is None:
        return
    source_generations = {
        row["generation_id"]: row for row in _chronology_state(
            bundle, "wallet_rpc_generation_v1")
    }
    by_stream = {}
    for row in source_generations.values():
        by_stream.setdefault(row["stream_id"], []).append(row)
    source_streams = {
        row["stream_id"]: row for row in _chronology_state(
            bundle, "wallet_rpc_discovery_stream_v1")
    }
    for generation in stores.work.list_generations():
        source = source_generations.get(generation.generation_id)
        if source is None:
            raise ValueError("replay created a generation beyond chronology")
        if (generation.boundary_proof_kind !=
                source["boundary_proof_kind"] or
                generation.boundary_proof_confidence !=
                source["boundary_proof_confidence"]):
            raise ValueError("replay changed durable boundary authority")
        if (generation.state == "COMMITTED" and
                source["state"] != "COMMITTED"):
            raise ValueError("replay committed beyond durable authority")
    for stream in stores.work.list_streams():
        source = source_streams.get(stream.stream_id)
        if source is None:
            raise ValueError("replay created a stream beyond chronology")
        source_chain = sorted(
            by_stream.get(stream.stream_id, ()),
            key=lambda row: row["generation_number"])
        allowed = {source_chain[0]["low_boundary_signature"]} if source_chain else {
            source["processed_high_signature"]}
        allowed.update(
            row["high_signature"] for row in source_chain
            if row["state"] == "COMMITTED")
        if stream.processed_high_signature not in allowed:
            raise ValueError("replay watermark exceeds durable authority")
        if (source["processed_high_signature"] is None and
                stream.processed_high_signature is not None):
            raise ValueError("replay projected unproven watermark authority")
    seed_streams = {
        row["wallet_address"]: row for row in source_streams.values()
        if row["purpose"] == "SEED" and row["scope_key"] == ""
    }
    for row in stores.activity._connection.execute("""
            SELECT wallet_address,newest_seen_signature
              FROM wallet_activity_cursor WHERE chain=? AND commitment=?
    """, (bundle.chain, bundle.commitment)):
        source = seed_streams.get(row[0])
        if source is None:
            raise ValueError("replay cursor has no durable seed stream")
        source_chain = sorted(
            by_stream.get(source["stream_id"], ()),
            key=lambda item: item["generation_number"])
        allowed = {source_chain[0]["low_boundary_signature"]} if source_chain else {
            source["processed_high_signature"]}
        allowed.update(item["high_signature"] for item in source_chain
                       if item["state"] == "COMMITTED")
        if row[1] not in allowed:
            raise ValueError("replay cursor exceeds durable authority")


def _quote_policy(bundle):
    policy = bundle.quote_policy
    return SolanaTradeDetectionPolicyV1.create(
        spl_mints=policy.spl_mints,
        include_native=policy.include_native,
        require_wallet_signer=policy.require_wallet_signer)


def _checkpoint_ready(name, stores):
    if name == "AFTER_DISCOVERY":
        return bool(stores.work.list_generations(states=("SEALED", "DRAINING")))
    if name == "AFTER_HYDRATION":
        row = stores.work._connection.execute("""
            SELECT 1 FROM wallet_rpc_signature_v1
             WHERE last_hydrated_at_utc IS NOT NULL LIMIT 1
        """).fetchone()
        return row is not None
    if name == "AFTER_FUNCTIONAL_EFFECT":
        return any(store.functional_effect_receipt_count()
                   for store in stores.functional().values())
    if name == "BEFORE_GENERATION_COMMIT":
        return any(stores.work.generation_can_advance(item.generation_id)
                   for item in stores.work.list_generations(
                       states=("SEALED", "DRAINING")))
    if name == "AFTER_GENERATION_COMMIT":
        return bool(stores.work.list_generations(states=("COMMITTED",)))
    return False


class _RestartCheckpoint:
    def __init__(self, target, stores):
        if target is not None and target not in RESTART_POINTS:
            raise ValueError("unsupported replay restart point")
        self.target = target
        self.stores = stores
        self.triggered = False

    def __call__(self, name):
        if (not self.triggered and name == self.target and
                _checkpoint_ready(name, self.stores)):
            self.triggered = True
            raise ReplayInterrupted(name)


def _operational_marker(work):
    return hashlib.sha256(canonical_json({
        "streams": [asdict(item) for item in work.list_streams()],
        "generations": [asdict(item) for item in work.list_generations()],
        "obligations": [asdict(item) for item in work.list_obligations()],
        "receipts": [asdict(item)
                     for item in work.required_functional_receipts()],
    })).hexdigest()


def _required_discovery_stream_ids(bundle, stores):
    """Return streams implied by the current durable discovery topology."""
    required = {
        stores.work.stream_id(
            bundle.chain, wallet, bundle.commitment, "SEED", "")
        for wallet in bundle.wallet_addresses
    }
    observable_lineages = {
        item.lineage_id for item in stores.lineage.list_lineages()
        if item.state in OBSERVABLE_LINEAGE_STATES
    }
    for member in stores.lineage.list_wallets():
        if (member.state not in OBSERVABLE_WALLET_STATES or
                member.lineage_id not in observable_lineages):
            continue
        bootstrap_id = stores.work.stream_id(
            bundle.chain, member.wallet_address, bundle.commitment,
            "LINEAGE_BOOTSTRAP", member.lineage_id)
        bootstrap = stores.work.get_stream(bootstrap_id)
        purpose = "LINEAGE_BOOTSTRAP"
        if (bootstrap is not None and
                stores.work.lineage_bootstrap_can_handoff(bootstrap_id)):
            purpose = "LINEAGE_LIVE"
        required.add(stores.work.stream_id(
            bundle.chain, member.wallet_address, bundle.commitment,
            purpose, member.lineage_id))
    return frozenset(required)


def _terminal(bundle, stores):
    work = stores.work
    obligations = work.list_obligations()
    generations = work.list_generations()
    streams = work.list_streams()
    if bundle.chronology is not None:
        source_generations = {
            row["generation_id"]: row for row in _chronology_state(
                bundle, "wallet_rpc_generation_v1")
        }
        source_streams = {
            row["stream_id"]: row for row in _chronology_state(
                bundle, "wallet_rpc_discovery_stream_v1")
        }
        source_obligations = {
            row["obligation_id"]: row for row in _chronology_state(
                bundle, "wallet_rpc_obligation_v1")
        }
        return (
            set(source_generations) == {
                item.generation_id for item in generations} and
            set(source_streams) == {item.stream_id for item in streams} and
            set(source_obligations) == {
                item.obligation_id for item in obligations} and
            all(
                (item.state == "COMMITTED") ==
                (source_generations[item.generation_id]["state"] ==
                 "COMMITTED") and
                (item.state in {"SEALED", "DRAINING"}) ==
                (source_generations[item.generation_id]["state"] in {
                    "SEALED", "DRAINING"})
                for item in generations) and
            all(
                item.state == "DONE" or
                source_obligations[item.obligation_id]["state"] != "DONE"
                for item in obligations))
    materialized = {item.stream_id for item in streams}
    return (
        _required_discovery_stream_ids(bundle, stores) <= materialized and
        all(item.state in {"DONE", "BLOCKED"} for item in obligations) and
        all(item.state in {"COMMITTED", "BLOCKED"}
            for item in generations) and
        all(item.state in {"IDLE", "BLOCKED"} for item in streams))


def _normalize(value):
    if isinstance(value, dict):
        return {key: _normalize(item) for key, item in sorted(value.items())
                if key not in _RUNTIME_KEYS}
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    return value


def _semantic_receipts(stores):
    result = []
    functional = stores.functional()
    for required in stores.work.required_functional_receipts():
        receipt = functional[required.functional_role].functional_effect_receipt(
            required.receipt_sequence)
        if receipt is None:
            continue
        result.append({
            "obligation_id": required.obligation_id,
            "functional_role": required.functional_role,
            "effect_identity": receipt.effect_identity,
            "effect_kind": receipt.effect_kind,
            "effect_digest": receipt.effect_digest,
            "provenance": (
                None if receipt.provenance is None else
                receipt.provenance.to_dict()),
        })
    return sorted(result, key=lambda item: canonical_json(item))


def _payload_rows(connection, table):
    return [json.loads(row[0]) for row in connection.execute(
        f"SELECT payload_json FROM {table} ORDER BY payload_json")]


def _as_payload(value):
    return value.to_dict() if hasattr(value, "to_dict") else value


def _semantic_streams(streams):
    result = [_normalize(asdict(item)) for item in streams]
    return sorted(result, key=canonical_json)


def _semantic_categories(stores):
    generations = []
    for item in stores.work.list_generations():
        value = _normalize(asdict(item))
        # Page identity depends on the configured page size; the verified
        # boundary kind/confidence and resulting high/low bounds do not.
        value.pop("boundary_proof_page_id", None)
        generations.append(value)
    generations.sort(key=canonical_json)
    obligations = []
    for item in stores.work.list_obligations():
        value = _normalize(asdict(item))
        value.pop("attempt_count", None)
        obligations.append(value)
    obligations.sort(key=canonical_json)
    streams = stores.work.list_streams()
    cursors = [{
        "chain": row[0], "wallet_address": row[1],
        "commitment": row[2], "newest_seen_signature": row[3],
        "newest_seen_slot": row[4], "schema_version": row[5],
    } for row in stores.activity._connection.execute("""
        SELECT chain,wallet_address,commitment,newest_seen_signature,
               newest_seen_slot,schema_version
          FROM wallet_activity_cursor
         ORDER BY chain,wallet_address,commitment
    """)]
    watermarks = [{
        "chain": item.chain,
        "wallet_address": item.wallet_address,
        "commitment": item.commitment,
        "purpose": item.purpose,
        "scope_key": item.scope_key,
        "processed_high_signature": item.processed_high_signature,
        "processed_high_slot": item.processed_high_slot,
        "state": item.state,
    } for item in streams]
    watermarks.sort(key=canonical_json)
    categories = {
        "generations": generations,
        "obligations": obligations,
        "receipts": _semantic_receipts(stores),
        "activity": _payload_rows(
            stores.activity._connection, "wallet_activity_observation"),
        "trades": [item.to_dict() for item in stores.trades.query()],
        "transfers": [item.to_dict() for item in stores.transfers.query()],
        "lineage": {
            "lineages": [item.to_dict()
                         for item in stores.lineage.list_lineages()],
            "wallets": [item.to_dict()
                        for item in stores.lineage.list_wallets()],
            "balances": [item.to_dict()
                         for item in stores.lineage.list_balances()],
        },
        "market_watches": {
            "watches": [item.to_dict()
                        for item in stores.watches.list_watches()],
            "triggers": [_as_payload(item)
                         for item in stores.watches.list_triggers()],
            "attempts": [_as_payload(item)
                         for item in stores.watches.list_attempts()],
        },
        "cursors_watermarks": {
            "cursors": cursors,
            "watermarks": watermarks,
            "streams": _semantic_streams(streams),
        },
    }
    return _normalize(categories)


def _digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def _count_by(values, attribute):
    return dict(sorted(Counter(
        getattr(item, attribute) for item in values).items()))


def _code_head():
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=_repo_root(),
            capture_output=True, text=True, timeout=5, check=True)
        value = result.stdout.strip()
        return value if len(value) == 40 else "UNKNOWN"
    except (OSError, subprocess.SubprocessError):
        return "UNKNOWN"


def _report(bundle, stores, budgets, *, bundle_hash, duration_seconds,
            peak_rss_bytes, cycles, restart_at, warnings):
    categories = _semantic_categories(stores)
    category_digests = {
        name: _digest(value) for name, value in sorted(categories.items())}
    semantic_digest = _digest(category_digests)
    obligations = stores.work.list_obligations()
    generations = stores.work.list_generations()
    streams = stores.work.list_streams()
    receipts = stores.work.required_functional_receipts()
    hydrated = stores.work._connection.execute("""
        SELECT COUNT(*) FROM wallet_rpc_signature_v1
         WHERE last_hydrated_at_utc IS NOT NULL
    """).fetchone()[0]
    missing = sorted({
        item.signature for wallet in bundle.wallets
        for item in wallet.signatures
        if item.evidence is None or item.hydration_error is not None})
    functional_counts = {
        role: store.functional_effect_receipt_count()
        for role, store in stores.functional().items()}
    cursors = categories["cursors_watermarks"]["cursors"]
    watermarks = sorted(({
        "chain": item.chain,
        "wallet_address": item.wallet_address,
        "commitment": item.commitment,
        "purpose": item.purpose,
        "scope_key": item.scope_key,
        "processed_high_signature": item.processed_high_signature,
        "processed_high_slot": item.processed_high_slot,
        "state": item.state,
    } for item in streams), key=canonical_json)
    db_sizes = {
        path.name: path.stat().st_size
        for path in sorted(Path(stores.work.database_path).parent.glob("*.sqlite3"))}
    duration = max(duration_seconds, 0.000001)
    operational_complete = _terminal(bundle, stores)
    operational_warnings = (
        set() if operational_complete else {"OPERATIONAL_WORK_REMAINS"})
    missing_warnings = (
        {"MISSING_INPUT:SOLANA_TRANSACTION_EVIDENCE"}
        if missing else set())
    all_warnings = tuple(sorted(
        set(bundle.warnings) | set(warnings) | operational_warnings |
        missing_warnings))
    blocked = sum(item.state == "BLOCKED" for item in obligations)
    pending = sum(item.state not in {"DONE", "BLOCKED"}
                  for item in obligations)
    report = {
        "schema_version": REPLAY_REPORT_SCHEMA,
        "replay_schema_version": bundle.schema_version,
        "mode": REPLAY_MODE,
        "execution_enabled": False,
        "source_bundle_id": bundle.bundle_id,
        "source_bundle_hash": bundle_hash,
        "code_head": _code_head(),
        "config": asdict(budgets),
        "restart_at": restart_at,
        "cycles": cycles,
        "wallets": list(bundle.wallet_addresses),
        "signatures": {
            "bundle": sum(len(item.signatures) for item in bundle.wallets),
            "discovered": stores.work.signature_count(),
            "hydrated": hydrated,
            "missing_input": len(missing),
        },
        "obligations": {
            "total": len(obligations),
            "by_kind": _count_by(obligations, "kind"),
            "by_state": _count_by(obligations, "state"),
            "completion_codes": dict(sorted(Counter(
                item.completion_code for item in obligations
                if item.completion_code is not None).items())),
            "done": sum(item.state == "DONE" for item in obligations),
            "pending": pending,
            "blocked": blocked,
        },
        "generations": {
            "total": len(generations),
            "by_state": _count_by(generations, "state"),
            "boundary_confidence": dict(sorted(Counter(
                item.boundary_proof_confidence or "NONE"
                for item in generations).items())),
        },
        "functional_effects": {
            "total": sum(functional_counts.values()),
            "by_role": dict(sorted(functional_counts.items())),
        },
        "required_receipts": {
            "total": len(receipts),
            "by_role": _count_by(receipts, "functional_role"),
        },
        "watermarks": watermarks,
        "cursors": cursors,
        "lineage": {
            "lineages": len(categories["lineage"]["lineages"]),
            "wallets": len(categories["lineage"]["wallets"]),
            "balances": len(categories["lineage"]["balances"]),
        },
        "market_watches": {
            "watches": len(categories["market_watches"]["watches"]),
            "triggers": len(categories["market_watches"]["triggers"]),
            "attempts": len(categories["market_watches"]["attempts"]),
        },
        "category_digests": category_digests,
        "semantic_digest": semantic_digest,
        "deterministic": True,
        "status": (
            "COMPLETE" if (
                operational_complete and pending == 0 and blocked == 0 and
                not missing)
            else "INCOMPLETE"),
        "duration_seconds": round(duration_seconds, 6),
        "performance": {
            "signatures_per_second": round(
                stores.work.signature_count() / duration, 3),
            "obligations_per_second": round(len(obligations) / duration, 3),
            "peakish_rss_bytes": peak_rss_bytes,
            "database_sizes_bytes": db_sizes,
        },
        "warnings": list(all_warnings),
        "missing_input": [{
            "signature": signature,
            "kind": "SOLANA_TRANSACTION_EVIDENCE",
            "status": "NOT_REPLAYABLE",
        } for signature in missing],
    }
    validate_replay_report(report)
    return report


def validate_replay_report(report):
    required = {
        "schema_version", "replay_schema_version", "mode",
        "execution_enabled", "source_bundle_id", "source_bundle_hash",
        "code_head", "config", "restart_at", "cycles", "wallets",
        "signatures", "obligations", "generations", "functional_effects",
        "required_receipts", "watermarks", "cursors", "lineage",
        "market_watches", "category_digests", "semantic_digest",
        "deterministic", "status", "duration_seconds", "performance",
        "warnings", "missing_input",
    }
    if not isinstance(report, dict) or set(report) != required:
        raise ValueError("replay report fields contradict schema")
    if (report["schema_version"] != REPLAY_REPORT_SCHEMA or
            report["mode"] != REPLAY_MODE or
            report["execution_enabled"] is not False):
        raise ValueError("replay report safety fields are invalid")
    if (not isinstance(report["semantic_digest"], str) or
            len(report["semantic_digest"]) != 64 or
            any(not isinstance(value, str) or len(value) != 64
                for value in report["category_digests"].values())):
        raise ValueError("replay report digest is invalid")
    canonical_json(report)
    return report


def run_replay(bundle, output_dir, *, budgets=ReplayBudgetsV1(),
               restart_at=None, bundle_hash=None):
    """Run one isolated replay, optionally simulating one hard restart."""
    if not isinstance(bundle, WalletRpcReplayBundleV1):
        raise ValueError("validated replay bundle required")
    if not isinstance(budgets, ReplayBudgetsV1):
        raise ValueError("validated replay budgets required")
    if restart_at is not None and restart_at not in RESTART_POINTS:
        raise ValueError("unsupported replay restart point")
    output = validate_replay_output_directory(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError("replay output directory must be empty")
    bundle_hash = bundle_hash or _digest(bundle.to_dict())
    started = time.perf_counter()
    process = psutil.Process()
    peak_rss = process.memory_info().rss
    stores = _ReplayStores.open(output)
    checkpoint = _RestartCheckpoint(restart_at, stores)
    cycles = 0
    warnings = []
    incomplete_source = any(
        item.evidence is None or item.hydration_error is not None
        for wallet in bundle.wallets for item in wallet.signatures)
    try:
        _seed_sandbox(bundle, stores)
        if bundle.chronology is not None:
            _restore_durable_chronology(bundle, stores)
            _assert_authority_ceiling(bundle, stores)
        previous_marker = None
        while cycles < budgets.max_cycles:
            provider = ReplayRpcProviderV1(bundle)
            try:
                with campaign_maintenance_guard(
                        output / "replay-campaign-state.json") as authority:
                    result = run_wallet_rpc_pipeline_once(
                        provider, stores.work,
                        wallets=bundle.wallet_addresses,
                        activity_store=stores.activity,
                        trade_store=stores.trades,
                        transfer_store=stores.transfers,
                        lineage_store=stores.lineage,
                        market_watch_store=stores.watches,
                        quote_policy=_quote_policy(bundle),
                        config=budgets.pipeline_config(),
                        commitment=bundle.commitment,
                        now=lambda: bundle.replay_time_utc,
                        maintenance_authority=authority,
                        checkpoint_callback=checkpoint,
                        discovery_mode=(
                            "DURABLE_CHRONOLOGY"
                            if bundle.chronology is not None else "NORMAL"),
                        semantic_observation_times=(
                            _semantic_observation_times(bundle)
                            if bundle.chronology is not None else None),
                        semantic_chronology_order=(
                            _semantic_chronology_order(bundle)
                            if bundle.chronology is not None else None),
                        authority_commit_generation_ids=(
                            frozenset(
                                row["generation_id"] for row in
                                _chronology_state(
                                    bundle, "wallet_rpc_generation_v1")
                                if row["state"] == "COMMITTED")
                            if bundle.chronology is not None else None))
                _assert_authority_ceiling(bundle, stores)
                warnings.extend(result.errors)
                cycles += 1
            except ReplayInterrupted:
                cycles += 1
                stores.close()
                stores = _ReplayStores.open(output)
                checkpoint.stores = stores
                _assert_authority_ceiling(bundle, stores)
                continue
            peak_rss = max(peak_rss, process.memory_info().rss)
            marker = _operational_marker(stores.work)
            # A functionally terminal pass can create new lineage scopes that
            # only become discovery streams on the following pass.  Require a
            # stable operational fixed point instead of stopping at the first
            # superficially terminal state.
            if (marker == previous_marker and
                    (_terminal(bundle, stores) or incomplete_source)):
                break
            previous_marker = marker
        else:
            warnings.append("MAX_CYCLES_REACHED")
        if restart_at is not None and not checkpoint.triggered:
            raise ValueError("requested replay restart point was not reached")
        _assert_authority_ceiling(bundle, stores)
        duration = time.perf_counter() - started
        report = _report(
            bundle, stores, budgets, bundle_hash=bundle_hash,
            duration_seconds=duration, peak_rss_bytes=peak_rss,
            cycles=cycles, restart_at=restart_at, warnings=warnings)
        report_path = output / "replay-report.json"
        report_path.write_bytes(canonical_json(report) + b"\n")
        return report
    finally:
        stores.close()


def _epoch(timestamp):
    if timestamp is None:
        return None
    return int(datetime.fromisoformat(
        timestamp.replace("Z", "+00:00")).timestamp())


def export_activity_history_bundle(
        activity_db, bundle_path, *, wallets, limit,
        quote_policy, commitment="confirmed"):
    """Export discovery chronology read-only from a legacy activity DB.

    Activity observations do not contain the complete normalized transaction,
    so every exported hydration input is explicitly unavailable.
    """
    source = Path(activity_db).resolve()
    destination = Path(bundle_path).resolve()
    if source == destination:
        raise ValueError("replay bundle cannot replace its source database")
    validate_replay_output_directory(destination.parent)
    if type(limit) is not int or limit < 1:
        raise ValueError("export limit must be positive")
    addresses = tuple(sorted({solana_address(item) for item in wallets}))
    if not addresses:
        raise ValueError("at least one export wallet is required")
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    uri = source.as_uri() + "?mode=ro&immutable=1"
    connection = sqlite3.connect(uri, uri=True)
    histories = []
    selected_times = []
    try:
        tables = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "wallet_activity_observation" not in tables:
            raise ValueError("source DB has no wallet activity observations")
        for wallet in addresses:
            rows = list(connection.execute("""
                SELECT payload_json FROM wallet_activity_observation
                 WHERE chain=? AND wallet_address=? AND commitment=?
                 ORDER BY slot DESC,rowid DESC LIMIT ?
            """, (CHAIN, wallet, commitment, limit + 1)))
            if len(rows) < 2:
                raise ValueError(
                    "historical export requires one replay row and one boundary")
            observations = [json.loads(row[0]) for row in rows]
            selected, boundary_row = observations[:-1], observations[-1]
            selected_times.extend(item["observed_at_utc"] for item in selected)
            boundary = ReplayBoundaryV1(
                boundary_row["signature"], boundary_row["slot"],
                _epoch(boundary_row.get("block_timestamp_utc")), None,
                "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED")
            signatures = tuple(ReplaySignatureV1(
                item["signature"], index, item["slot"],
                _epoch(item.get("block_timestamp_utc")), None, None, None,
                commitment, None, "UNAVAILABLE")
                for index, item in enumerate(selected))
            histories.append(ReplayWalletHistoryV1(
                wallet, boundary, signatures))
    finally:
        connection.close()
    after = hashlib.sha256(source.read_bytes()).hexdigest()
    if before != after:
        raise RuntimeError("source activity DB changed during read-only export")
    replay_time = max(selected_times)
    bundle = WalletRpcReplayBundleV1.create(
        commitment=commitment, replay_time_utc=replay_time,
        quote_policy=quote_policy, wallets=histories,
        source=ReplaySourceV1(
            "SQLITE_ACTIVITY_OBSERVATIONS", source.name, before,
            f"wallets={len(addresses)};limit={limit}"),
        warnings=(
            "MISSING_INPUT:SOLANA_TRANSACTION_EVIDENCE",
            "SOURCE_SUBSET:DISCOVERY_CHRONOLOGY_ONLY",
        ))
    write_replay_bundle(bundle, destination)
    return bundle


def _human_summary(report):
    watermark = ",".join(
        item["processed_high_signature"] or "none"
        for item in report["watermarks"]) or "none"
    lines = [
        "REPLAY COMPLETE" if report["status"] == "COMPLETE"
        else "REPLAY INCOMPLETE",
        f"bundle: {report['source_bundle_id']}",
        f"wallets: {len(report['wallets'])}",
        f"signatures: {report['signatures']['discovered']}",
        f"obligations: {report['obligations']['total']}",
        f"effects: {report['functional_effects']['total']}",
        f"lineage: {report['lineage']['lineages']}",
        f"watermark: {watermark}",
        f"semantic_digest: {report['semantic_digest']}",
        f"deterministic: {'yes' if report['deterministic'] else 'no'}",
    ]
    if report["status"] == "INCOMPLETE":
        reasons = {
            item["status"] for item in report["missing_input"]
        } | set(report["warnings"])
        if report["obligations"]["pending"]:
            reasons.add("PENDING_OBLIGATIONS")
        if report["obligations"]["blocked"]:
            reasons.add("BLOCKED_OBLIGATIONS")
        lines.append("reasons: " + ",".join(sorted(
            reasons or {"STATUS_INCOMPLETE"})))
    return "\n".join(lines)


def _budgets(args):
    return ReplayBudgetsV1(
        args.discovery_pages, args.discovery_page_limit,
        args.discovery_signatures, args.hydration_budget,
        args.per_wallet_budget, args.live_quota, args.backlog_quota,
        args.processing_budget, args.max_cycles)


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="run one isolated deterministic replay")
    run.add_argument("--bundle", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--restart-at", choices=sorted(RESTART_POINTS))
    run.add_argument("--discovery-pages", type=int, default=20)
    run.add_argument("--discovery-page-limit", type=int, default=100)
    run.add_argument("--discovery-signatures", type=int, default=2000)
    run.add_argument("--hydration-budget", type=int, default=2000)
    run.add_argument("--per-wallet-budget", type=int, default=2000)
    run.add_argument("--live-quota", type=int, default=0)
    run.add_argument("--backlog-quota", type=int, default=0)
    run.add_argument("--processing-budget", type=int, default=2000)
    run.add_argument("--max-cycles", type=int, default=100)

    export = sub.add_parser(
        "export-activity", help="export read-only discovery chronology")
    export.add_argument("--activity-db", type=Path, required=True)
    export.add_argument("--bundle-out", type=Path, required=True)
    export.add_argument("--wallet", action="append", required=True)
    export.add_argument("--limit", type=int, default=100)
    export.add_argument("--commitment", choices=("confirmed", "finalized"),
                        default="confirmed")
    export.add_argument("--quote-spl", action="append", default=[])
    export.add_argument("--quote-native", action="store_true")
    export.add_argument("--allow-nonsigner", action="store_true")
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    if args.command == "export-activity":
        quote = ReplayQuotePolicyV1(
            tuple(sorted(set(args.quote_spl))), args.quote_native,
            not args.allow_nonsigner)
        bundle = export_activity_history_bundle(
            args.activity_db, args.bundle_out, wallets=args.wallet,
            limit=args.limit, quote_policy=quote,
            commitment=args.commitment)
        print(f"REPLAY BUNDLE EXPORTED\nbundle: {bundle.bundle_id}\n"
              f"wallets: {len(bundle.wallets)}\n"
              "input: discovery chronology only\n"
              "hydration: NOT_REPLAYABLE / MISSING_INPUT")
        return 0
    raw = args.bundle.read_bytes()
    bundle = load_replay_bundle(args.bundle)
    report = run_replay(
        bundle, args.output, budgets=_budgets(args),
        restart_at=args.restart_at,
        bundle_hash=hashlib.sha256(raw).hexdigest())
    print(_human_summary(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
