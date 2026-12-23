"""Offline integration tests for Wallet RPC campaign wiring V6.5."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3

import pytest

import m3m3.campaign.wallet_intelligence_v1 as campaign_module
import m3m3.ingestion.solana.wallet_rpc_pipeline_v1 as pipeline_module
from m3m3.campaign.wallet_intelligence_v1 import (
    ProspectiveWalletIntelligenceCampaignV1, _parser,
)
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.downstream_token_flow_v1 import WalletAssetBalanceEvidenceV1
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import (
    CHAIN, SolanaInstructionV1, SolanaTokenBalanceV1,
    SolanaTokenDeltaV1,
)
from m3m3.events.solana_wallet_activity_v1 import SolanaWalletActivityCursorV1
from m3m3.ingestion.solana.live_trade_v1 import poll_solana_live_trades_once
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaSignatureInfoV1
from m3m3.ingestion.solana.wallet_rpc_discovery_v1 import (
    BOOTSTRAP_BOUNDED_HISTORY, WalletRpcDiscoveryBudgetV1,
    discover_wallet_rpc_signatures_once,
)
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydrationBudgetV1,
)
from m3m3.ingestion.solana.wallet_rpc_mode_transition_v1 import (
    activate_wallet_rpc_v6, reconcile_wallet_rpc_v6_activation,
    snapshot_wallet_rpc_legacy_state,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    WalletRpcAdmissionInvariantError, WalletRpcAdmissionPolicyV1,
    WalletRpcPipelineConfigV1,
    project_v6_processed_watermark_to_legacy_cursor,
    run_wallet_rpc_pipeline_once,
)
from m3m3.market_watch.pretrade_candidate_v1 import (
    PreTradeCandidateCoordinatorV1, manual_candidate,
)
from m3m3.storage.canonical_asset_transfer_v1 import (
    CanonicalWalletAssetTransferStoreV1,
)
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.functional_effect_receipt_v1 import (
    functional_effect_provenance,
)
from m3m3.storage.live_downstream_lineage_v1 import (
    LiveTokenLineageWatchStoreV1,
)
from m3m3.storage.prospective_campaign_v1 import (
    ProspectiveCampaignStateStoreV1, campaign_maintenance_guard,
)
from m3m3.storage.shadow_v1 import open_shadow_v1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryPromotionEvidenceV1, WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError,
    WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1, WalletRpcObligationSpecV1,
)
from m3m3.storage.wallet_rpc_mode_authority_v1 import (
    WalletRpcModeAuthorityStoreV1,
)
from m3m3.wallet_intelligence.live_lineage_v1 import poll_live_lineages_once


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
NOW = "2026-09-23T12:00:00.000000Z"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
C = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
ACCOUNT1 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
ACCOUNT2 = "SysvarRent111111111111111111111111111111111"
MINT = "So11111111111111111111111111111111111111112"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
TARGET = CanonicalAssetReferenceV1.token(MINT)
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def fixture_effect_receipt(activity_store, obligation):
    with activity_store._connection:
        return activity_store._record_functional_effect(
            "ACTIVITY_OBSERVATION", obligation.obligation_id,
            {"fixture": obligation.obligation_id}, created_at_utc=NOW,
            provenance=functional_effect_provenance(
                source_chain=obligation.chain,
                source_signature=obligation.signature,
                source_wallets=(obligation.wallet_address,)))


class SimulatedCrash(BaseException):
    pass


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def delta(index, account, mint, wallet, change):
    pre = 1000 if change >= 0 else 1000 - change
    post = pre + change
    return SolanaTokenDeltaV1(
        index, account, mint, wallet, wallet, pre, post, change, 6,
        "INCREASE" if change > 0 else "DECREASE" if change < 0 else "ZERO",
        "PERSISTING",
        "CONSISTENT")


def evidence(number, *, wallet=A, target=50, quote=-40, slot=None):
    base = parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier=f"fixture:v6.5:{number}")
    return replace(
        base, signature=b58(number), slot=number if slot is None else slot,
        block_time_utc=NOW,
        token_deltas=(
            delta(1, ACCOUNT1, MINT, wallet, target),
            delta(2, ACCOUNT2, USDC, wallet, quote),
        ), outer_instructions=(), inner_instructions=())


def transfer_evidence(number, *, source=A, destination=B, amount=600,
                      slot=120):
    base = parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier=f"fixture:v6.5:transfer:{number}")
    instruction = SolanaInstructionV1(
        0, None, None, "spl-token", TOKEN_PROGRAM,
        {"type": "transferChecked", "info": {
            "source": ACCOUNT1, "destination": ACCOUNT2, "mint": MINT,
            "tokenAmount": {"amount": str(amount), "decimals": 6,
                            "uiAmountString": "0.000600"}}}, (), None)
    return replace(
        base, signature=b58(number), slot=slot, block_time_utc=NOW,
        token_deltas=(
            SolanaTokenDeltaV1(
                1, ACCOUNT1, MINT, source, source, amount, 0, -amount, 6,
                "DECREASE", "PERSISTING", "CONSISTENT"),
            SolanaTokenDeltaV1(
                2, ACCOUNT2, MINT, destination, destination, 0, amount,
                amount, 6, "INCREASE", "PERSISTING", "CONSISTENT"),
        ),
        pre_token_balances=(
            SolanaTokenBalanceV1(
                1, ACCOUNT1, MINT, source, TOKEN_PROGRAM, amount, 6),
            SolanaTokenBalanceV1(
                2, ACCOUNT2, MINT, destination, TOKEN_PROGRAM, 0, 6),
        ),
        post_token_balances=(
            SolanaTokenBalanceV1(
                1, ACCOUNT1, MINT, source, TOKEN_PROGRAM, 0, 6),
            SolanaTokenBalanceV1(
                2, ACCOUNT2, MINT, destination, TOKEN_PROGRAM, amount, 6),
        ),
        outer_instructions=(instruction,), inner_instructions=())


def info(signature, slot, block_time=1_795_000_000):
    return SolanaSignatureInfoV1(
        signature, slot, None, None, block_time, "confirmed")


class HistoryRpc:
    def __init__(self, histories, evidence_rows=(), *, clock=None,
                 advance_seconds=0, include_until_boundary=False):
        self.histories = {wallet: list(rows) for wallet, rows in histories.items()}
        self.evidence = {item.signature: item for item in evidence_rows}
        self.signature_calls = []
        self.transaction_calls = []
        self.clock = clock
        self.advance_seconds = advance_seconds
        self.include_until_boundary = include_until_boundary

    def _advance(self):
        if self.clock is not None:
            self.clock.advance(self.advance_seconds)

    def get_signatures_for_address(self, wallet, **config):
        self._advance()
        self.signature_calls.append((wallet, dict(config)))
        rows = list(self.histories.get(wallet, ()))
        before = config.get("before")
        if before is not None:
            matches = [index for index, row in enumerate(rows)
                       if row.signature == before]
            if not matches:
                raise AssertionError("unknown pagination checkpoint")
            rows = rows[matches[0] + 1:]
        until = config.get("until")
        if until is not None:
            matches = [index for index, row in enumerate(rows)
                       if row.signature == until]
            if matches:
                stop = matches[0] + int(self.include_until_boundary)
                rows = rows[:stop]
        return tuple(rows[:config["limit"]])

    def get_transaction(self, signature, **_config):
        self._advance()
        self.transaction_calls.append(signature)
        return self.evidence[signature]


class SyntheticHistoryRpc(HistoryRpc):
    def __init__(self, histories, evidence_specs):
        super().__init__(histories)
        self.evidence_specs = dict(evidence_specs)

    def get_transaction(self, signature, **_config):
        self.transaction_calls.append(signature)
        number, wallet, slot = self.evidence_specs[signature]
        return evidence(
            number, wallet=wallet, slot=slot, target=0, quote=0)


class Clock:
    def __init__(self, value=NOW):
        self.value = datetime.fromisoformat(value.replace("Z", "+00:00"))

    def __call__(self):
        return self.value.astimezone(timezone.utc).isoformat(
            timespec="microseconds").replace("+00:00", "Z")

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


class ObservationProvider:
    def __init__(self):
        self.calls = 0

    def acquire(self, _watch, *, attempted_at_utc):
        self.calls += 1
        return f"v6-heartbeat-observation-{self.calls}:{attempted_at_utc}"


def quote_policy():
    return SolanaTradeDetectionPolicyV1.create(
        spl_mints=(USDC,), require_wallet_signer=False)


def root_buy(number, *, wallet=A, observed_at=NOW):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, b58(number), wallet, observed_at, "BUY",
        CanonicalAssetAmountV1.from_raw(TARGET, 1_000, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(USDC), 20, 6),
        marker, marker, "fixture:v6.5-root", marker)


def root_balance(number, *, wallet=A, observed_at=NOW):
    return WalletAssetBalanceEvidenceV1(
        CHAIN, wallet, TARGET, observed_at, 1_000, 6,
        f"{number:064x}", "fixture:v6.5-root-balance")


def register_root(stores, number, *, slot, wallet=A):
    trade = root_buy(number, wallet=wallet)
    stores[1].append(trade)
    return stores[3].register_root_buy(
        trade, now_utc=NOW, root_slot=slot,
        root_balance=root_balance(number, wallet=wallet))


def prepare_globally_ambiguous_root(stores):
    watch = register_root(stores, 900, slot=900)
    sell = CanonicalWalletTradeV1(
        CHAIN, b58(901), A, "2026-09-23T12:00:01.000000Z", "SELL",
        CanonicalAssetAmountV1.from_raw(TARGET, 2_000, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(USDC), 40, 6),
        "1" * 64, "2" * 64, "fixture:v6.5-global-sell", "3" * 64)
    stores[1].append(sell)
    return watch


def config(*, pages=2, page_limit=100, signatures=200, rpc_budget=20,
           per_wallet=5, live=12, backlog=8, rounds=1,
           admission_low=20, admission_high=40, admission_depth=2):
    return WalletRpcPipelineConfigV1(
        WalletRpcDiscoveryBudgetV1(pages, page_limit, signatures),
        WalletRpcHydrationBudgetV1(
            rpc_budget, per_wallet, live, backlog,
            retry_base_seconds=1, retry_max_seconds=4),
        service_rounds=rounds,
        admission=WalletRpcAdmissionPolicyV1(
            admission_low, admission_high, admission_depth))


def open_stores(tmp_path, prefix):
    return (
        SolanaWalletActivityStoreV1(tmp_path / f"{prefix}-activity.sqlite"),
        CanonicalWalletTradeStoreV1(tmp_path / f"{prefix}-trades.sqlite"),
        CanonicalWalletAssetTransferStoreV1(
            tmp_path / f"{prefix}-transfers.sqlite"),
        LiveTokenLineageWatchStoreV1(tmp_path / f"{prefix}-lineages.sqlite"),
        TargetedMarketWatchStoreV1(tmp_path / f"{prefix}-watches.sqlite"),
    )


def close_all(values):
    for value in values:
        value.close()


def maintenance(queue):
    binding = queue.activation_binding()
    return campaign_maintenance_guard(
        f"{queue.database_path}.campaign.json",
        domain_identity=None if binding is None else binding.campaign_id)


def anchor(activity, wallet, number, slot=None):
    activity.append_batch_and_advance((), SolanaWalletActivityCursorV1(
        wallet, b58(number), number if slot is None else slot,
        "confirmed", NOW))


def enqueue_activity_backlog(store, *, wallet, count, number_offset,
                             lane="BACKLOG"):
    stream = store.create_stream(
        chain=CHAIN, wallet_address=wallet, commitment="confirmed",
        purpose="SEED", now_utc=NOW,
        processed_high_signature=b58(number_offset + count + 10_000),
        processed_high_slot=0)
    generation = store.open_generation(stream.stream_id, now_utc=NOW)
    specs = (WalletRpcObligationSpecV1("ACTIVITY", wallet, lane),)
    rows = tuple(WalletRpcDiscoveredSignatureV1(
        b58(number_offset + slot), slot, obligations=specs)
        for slot in range(count, 0, -1))
    store.enqueue_discovery_page(
        generation.generation_id, rows, page_before_signature=None,
        next_before_signature=rows[-1].signature, now_utc=NOW)
    store.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
        now_utc=NOW)
    store.promote_boundary_proof(
        generation.generation_id,
        WalletRpcBoundaryPromotionEvidenceV1(
            WalletRpcBoundaryProofV1(
                "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
            "c" * 64, signature=generation.low_boundary_signature),
        now_utc=NOW)
    evidence_specs = {
        row.signature: (number_offset + row.slot, wallet, row.slot)
        for row in rows}
    return generation, evidence_specs


def build_campaign(tmp_path, rpc, *, wallets=(A,), prefix="v6", clock=None,
                   pipeline_config=None, market_provider=None,
                   legacy_cursor=None, verified_boundaries=True):
    if isinstance(rpc, HistoryRpc):
        rpc.include_until_boundary = verified_boundaries
    stores = open_stores(tmp_path, prefix)
    queue = WalletRpcCatchupStoreV1(tmp_path / f"{prefix}-work.sqlite")
    authority = WalletRpcModeAuthorityStoreV1(
        tmp_path / f"{prefix}-authority.sqlite",
        campaign_state_path=tmp_path / f"{prefix}-campaign.json")
    authority.initialize_pristine_legacy_authority(now_utc=NOW)
    shadow = open_shadow_v1(tmp_path / f"{prefix}-shadow.sqlite")
    if legacy_cursor is not None:
        signature, slot = legacy_cursor
        stores[0].append_batch_and_advance((), SolanaWalletActivityCursorV1(
            A, signature, slot, "confirmed", NOW))
    snapshot_wallet_rpc_legacy_state(
        authority, queue, *stores, wallets=wallets,
        now_utc=NOW)
    reconcile_wallet_rpc_v6_activation(
        authority, queue, *stores, now_utc=NOW)
    activate_wallet_rpc_v6(
        authority, queue, *stores, now_utc=NOW)
    campaign = ProspectiveWalletIntelligenceCampaignV1(
        wallets=wallets, rpc=rpc, activity_store=stores[0],
        trade_store=stores[1], transfer_store=stores[2],
        lineage_store=stores[3], market_watch_store=stores[4],
        shadow_connection=shadow,
        state_store=ProspectiveCampaignStateStoreV1(
            tmp_path / f"{prefix}-campaign.json",
            tmp_path / f"{prefix}-campaign.jsonl"),
        quote_policy=quote_policy(), market_provider=market_provider,
        now=clock or (lambda: NOW), wallet_rpc_mode="v6",
        wallet_rpc_store=queue,
        wallet_rpc_config=pipeline_config or config(),
        wallet_rpc_mode_authority=authority)
    return campaign, stores, queue, shadow, authority


def run_pipeline(rpc, queue, stores, *, wallets=(A,), pipeline_config=None,
                 clock=lambda: NOW, progress_callback=None,
                 discovery_mode="NORMAL"):
    if isinstance(rpc, HistoryRpc):
        rpc.include_until_boundary = True
    with maintenance(queue) as authority:
        return run_wallet_rpc_pipeline_once(
            rpc, queue, wallets=wallets, activity_store=stores[0],
            trade_store=stores[1], transfer_store=stores[2],
            lineage_store=stores[3], market_watch_store=stores[4],
            quote_policy=quote_policy(), config=pipeline_config or config(),
            now=clock, maintenance_authority=authority,
            progress_callback=progress_callback,
            discovery_mode=discovery_mode)


def test_durable_replay_defers_global_evaluation_behind_causal_lineage(
        tmp_path):
    queue = WalletRpcCatchupStoreV1(tmp_path / "frontier-work.sqlite")
    stores = open_stores(tmp_path, "frontier")
    try:
        watch = register_root(stores, 900, slot=900)
        predecessor = evidence(901, target=50, quote=-40, slot=901)
        causal_sell = replace(
            evidence(902, target=-2_000, quote=40, slot=902),
            block_time_utc="2026-09-23T12:00:01.000000Z")
        future_seed = replace(
            evidence(903, target=-3_000, quote=50, slot=903),
            block_time_utc="2026-09-23T12:00:02.000000Z")
        lineage_spec = (WalletRpcObligationSpecV1(
            "LINEAGE", watch.lineage_id, "BACKLOG"),)
        stream = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_LIVE", scope_key=watch.lineage_id,
            now_utc=NOW)
        generation = queue.open_generation(stream.stream_id, now_utc=NOW)
        queue.enqueue_discovery_page(
            generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                causal_sell.signature, causal_sell.slot,
                obligations=lineage_spec),
             WalletRpcDiscoveredSignatureV1(
                predecessor.signature, predecessor.slot,
                obligations=lineage_spec)),
            page_before_signature=None,
            next_before_signature=predecessor.signature, now_utc=NOW)
        queue.seal_generation(
            generation.generation_id, reason="PROVIDER_EXHAUSTED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
            now_utc=NOW)
        seed_stream = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="SEED", now_utc=NOW)
        seed_generation = queue.open_generation(
            seed_stream.stream_id, now_utc=NOW)
        queue.enqueue_discovery_page(
            seed_generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                future_seed.signature, future_seed.slot,
                obligations=(WalletRpcObligationSpecV1(
                    "SEED_TRADE", A, "BACKLOG"),)),),
            page_before_signature=None,
            next_before_signature=future_seed.signature, now_utc=NOW)
        queue.seal_generation(
            seed_generation.generation_id, reason="PROVIDER_EXHAUSTED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
            now_utc=NOW)
        obligations = {
            item.signature: item for item in queue.list_obligations()}
        chronology = {
            obligations[predecessor.signature].obligation_id:
                ("2026-09-23T12:00:00.000000Z",),
            obligations[causal_sell.signature].obligation_id:
                ("2026-09-23T12:00:01.000000Z",),
            obligations[future_seed.signature].obligation_id:
                ("2026-09-23T12:00:02.000000Z",),
        }
        rpc = HistoryRpc(
            {A: ()}, (predecessor, causal_sell, future_seed))

        with maintenance(queue) as authority:
            result = run_wallet_rpc_pipeline_once(
                rpc, queue, wallets=(A,),
                activity_store=stores[0], trade_store=stores[1],
                transfer_store=stores[2], lineage_store=stores[3],
                market_watch_store=stores[4], quote_policy=quote_policy(),
                config=config(
                    rpc_budget=1, per_wallet=1, live=0, backlog=1),
                now=lambda: NOW, maintenance_authority=authority,
                discovery_mode="DURABLE_CHRONOLOGY",
                semantic_chronology_order=chronology,
                authority_commit_generation_ids=frozenset())

        assert result.lineage.lineages_ambiguous == 0
        assert stores[3].get_lineage(watch.lineage_id).state == "ACTIVE"
        assert rpc.transaction_calls == [predecessor.signature]
        predecessor_row = queue.get_obligation(
            obligations[predecessor.signature].obligation_id)
        assert predecessor_row.state == "DONE"
        assert not [
            receipt for receipt in
            stores[3].functional_effect_receipts_for_source(
                source_chain=CHAIN,
                source_signature=predecessor.signature)
            if receipt.effect_kind == "LINEAGE_STATE_TRANSITION"]

        with maintenance(queue) as authority:
            run_wallet_rpc_pipeline_once(
                rpc, queue, wallets=(A,), activity_store=stores[0],
                trade_store=stores[1], transfer_store=stores[2],
                lineage_store=stores[3], market_watch_store=stores[4],
                quote_policy=quote_policy(),
                config=config(
                    rpc_budget=1, per_wallet=1, live=0, backlog=1),
                now=lambda: NOW, maintenance_authority=authority,
                discovery_mode="DURABLE_CHRONOLOGY",
                semantic_chronology_order=chronology,
                authority_commit_generation_ids=frozenset())

        transitions = [
            receipt for receipt in
            stores[3].functional_effect_receipts_for_source(
                source_chain=CHAIN, source_signature=causal_sell.signature)
            if receipt.effect_kind == "LINEAGE_STATE_TRANSITION"]
        assert rpc.transaction_calls == [
            predecessor.signature, causal_sell.signature]
        assert stores[3].get_lineage(watch.lineage_id).state == "AMBIGUOUS"
        assert len(transitions) == 1
        assert transitions[0].provenance.source_signature == \
            causal_sell.signature
        assert transitions[0].provenance.source_scope_key == watch.lineage_id
    finally:
        queue.close()
        close_all(stores)


def test_durable_replay_keeps_genuine_global_transition_without_provenance(
        tmp_path):
    queue = WalletRpcCatchupStoreV1(tmp_path / "global-work.sqlite")
    stores = open_stores(tmp_path, "global")
    try:
        watch = prepare_globally_ambiguous_root(stores)
        stores[3].mark_member_bootstrap_complete(watch.lineage_id, A)

        with maintenance(queue) as authority:
            result = run_wallet_rpc_pipeline_once(
                HistoryRpc({A: ()}), queue, wallets=(A,),
                activity_store=stores[0], trade_store=stores[1],
                transfer_store=stores[2], lineage_store=stores[3],
                market_watch_store=stores[4], quote_policy=quote_policy(),
                config=config(
                    rpc_budget=1, per_wallet=1, live=0, backlog=1),
                now=lambda: NOW, maintenance_authority=authority,
                discovery_mode="DURABLE_CHRONOLOGY",
                semantic_chronology_order={},
                authority_commit_generation_ids=frozenset())

        sequences = [row[0] for row in stores[3]._connection.execute("""
            SELECT receipt_sequence FROM functional_effect_receipt_v1
             WHERE effect_kind='LINEAGE_STATE_TRANSITION'
             ORDER BY receipt_sequence
        """)]
        receipts = [
            stores[3].functional_effect_receipt(sequence)
            for sequence in sequences]
        assert result.lineage.lineages_ambiguous == 1
        assert stores[3].get_lineage(watch.lineage_id).state == "AMBIGUOUS"
        assert len(receipts) == 1
        assert receipts[0].provenance is None
    finally:
        queue.close()
        close_all(stores)


@pytest.mark.parametrize(("rpc_budget", "restart_each_pass"), (
    (20, False),
    (1, True),
    (2, False),
))
def test_durable_replay_preserves_live_phase_order_before_future_lineage(
        tmp_path, rpc_budget, restart_each_pass):
    queue_path = tmp_path / f"phase-order-{rpc_budget}-work.sqlite"
    prefix = f"phase-order-{rpc_budget}"
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_stores(tmp_path, prefix)
    try:
        watch = register_root(stores, 900, slot=900)
        stores[3].mark_member_bootstrap_complete(watch.lineage_id, A)
        buy = replace(
            evidence(901, target=500, quote=-40, slot=901),
            block_time_utc="2026-09-23T12:00:01.000000Z")
        sell = replace(
            evidence(902, target=-2_000, quote=40, slot=902),
            block_time_utc="2026-09-23T12:00:02.000000Z")
        live_phase = "2026-09-23T12:00:01.000000Z"
        future_phase = "2026-09-23T12:00:03.000000Z"

        seed_stream = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="SEED", now_utc=NOW)
        seed_generation = queue.open_generation(
            seed_stream.stream_id, now_utc=NOW)
        queue.enqueue_discovery_page(
            seed_generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                sell.signature, sell.slot,
                obligations=(WalletRpcObligationSpecV1(
                    "SEED_TRADE", A, "BACKLOG"),)),
             WalletRpcDiscoveredSignatureV1(
                buy.signature, buy.slot,
                obligations=(WalletRpcObligationSpecV1(
                    "SEED_TRADE", A, "BACKLOG"),))),
            page_before_signature=None,
            next_before_signature=buy.signature, now_utc=NOW)
        queue.seal_generation(
            seed_generation.generation_id, reason="PROVIDER_EXHAUSTED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
            now_utc=NOW)

        lineage_stream = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_LIVE", scope_key=watch.lineage_id,
            now_utc=NOW)
        lineage_generation = queue.open_generation(
            lineage_stream.stream_id, now_utc=NOW)
        lineage_spec = (WalletRpcObligationSpecV1(
            "LINEAGE", watch.lineage_id, "BACKLOG"),)
        queue.enqueue_discovery_page(
            lineage_generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                sell.signature, sell.slot, obligations=lineage_spec),),
            page_before_signature=None,
            next_before_signature=sell.signature, now_utc=future_phase)
        queue.enqueue_discovery_page(
            lineage_generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                buy.signature, buy.slot, obligations=lineage_spec),),
            page_before_signature=sell.signature,
            next_before_signature=buy.signature, now_utc=NOW)
        queue.seal_generation(
            lineage_generation.generation_id, reason="PROVIDER_EXHAUSTED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
            now_utc=NOW)

        obligations = {
            (row.kind, row.signature): row
            for row in queue.list_obligations()}
        future_lineage_id = obligations[
            ("LINEAGE", sell.signature)].obligation_id
        chronology = {
            obligations[("SEED_TRADE", buy.signature)].obligation_id:
                (live_phase, buy.slot, 0),
            obligations[("LINEAGE", buy.signature)].obligation_id:
                (live_phase, buy.slot, 1),
            obligations[("SEED_TRADE", sell.signature)].obligation_id:
                (live_phase, sell.slot, 0),
            future_lineage_id: (future_phase, sell.slot, 1),
        }
        rpc = HistoryRpc({A: ()}, (buy, sell))

        for _cycle in range(8):
            with maintenance(queue) as authority:
                run_wallet_rpc_pipeline_once(
                    rpc, queue, wallets=(A,),
                    activity_store=stores[0], trade_store=stores[1],
                    transfer_store=stores[2], lineage_store=stores[3],
                    market_watch_store=stores[4], quote_policy=quote_policy(),
                    config=config(
                        rpc_budget=rpc_budget, per_wallet=rpc_budget,
                        live=0, backlog=rpc_budget),
                    now=lambda: NOW, maintenance_authority=authority,
                    discovery_mode="DURABLE_CHRONOLOGY",
                    semantic_chronology_order=chronology,
                    authority_commit_generation_ids=frozenset())
            if all(row.state == "DONE" for row in queue.list_obligations()):
                break
            if restart_each_pass:
                queue.close()
                close_all(stores)
                queue = WalletRpcCatchupStoreV1(queue_path)
                stores = open_stores(tmp_path, prefix)

        assert all(row.state == "DONE" for row in queue.list_obligations())
        transition_rows = stores[3]._connection.execute("""
            SELECT receipt_sequence FROM functional_effect_receipt_v1
             WHERE effect_kind='LINEAGE_STATE_TRANSITION'
             ORDER BY receipt_sequence
        """).fetchall()
        transitions = tuple(
            stores[3].functional_effect_receipt(row[0])
            for row in transition_rows)
        assert len(transitions) == 1
        assert transitions[0].provenance is None
        assert not [
            receipt for receipt in queue.required_functional_receipts()
            if receipt.effect_kind == "LINEAGE_STATE_TRANSITION"]
    finally:
        queue.close()
        close_all(stores)


def test_new_lineage_bootstrap_frontier_precedes_global_evaluation(tmp_path):
    queue = WalletRpcCatchupStoreV1(tmp_path / "new-root-work.sqlite")
    stores = open_stores(tmp_path, "new-root")
    try:
        watch = prepare_globally_ambiguous_root(stores)

        with maintenance(queue) as authority:
            result = run_wallet_rpc_pipeline_once(
                HistoryRpc({A: ()}), queue, wallets=(A,),
                activity_store=stores[0], trade_store=stores[1],
                transfer_store=stores[2], lineage_store=stores[3],
                market_watch_store=stores[4], quote_policy=quote_policy(),
                config=config(
                    rpc_budget=1, per_wallet=1, live=0, backlog=1),
                now=lambda: NOW, maintenance_authority=authority,
                discovery_mode="DURABLE_CHRONOLOGY",
                semantic_chronology_order={},
                authority_commit_generation_ids=frozenset())

        transitions = stores[3]._connection.execute("""
            SELECT COUNT(*) FROM functional_effect_receipt_v1
             WHERE effect_kind='LINEAGE_STATE_TRANSITION'
        """).fetchone()[0]
        assert result.lineage.lineages_ambiguous == 0
        assert stores[3].get_lineage(watch.lineage_id).state == "ACTIVE"
        assert transitions == 0
    finally:
        queue.close()
        close_all(stores)


def test_shared_lineage_frontier_is_scope_selective_and_restart_safe(
        tmp_path):
    queue_path = tmp_path / "shared-frontier-work.sqlite"
    prefix = "shared-frontier"
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_stores(tmp_path, prefix)
    try:
        causal_watch = prepare_globally_ambiguous_root(stores)
        global_watch = register_root(stores, 910, slot=910)
        stores[3].mark_member_bootstrap_complete(global_watch.lineage_id, A)
        causal = evidence(902, target=0, quote=0, slot=902)
        filler = evidence(903, wallet=B, target=0, quote=0, slot=903)

        lineage_stream = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_LIVE", scope_key=causal_watch.lineage_id,
            now_utc=NOW)
        lineage_generation = queue.open_generation(
            lineage_stream.stream_id, now_utc=NOW)
        queue.enqueue_discovery_page(
            lineage_generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                causal.signature, causal.slot,
                obligations=(WalletRpcObligationSpecV1(
                    "LINEAGE", causal_watch.lineage_id, "BACKLOG"),)),),
            page_before_signature=None,
            next_before_signature=causal.signature, now_utc=NOW)
        queue.seal_generation(
            lineage_generation.generation_id, reason="PROVIDER_EXHAUSTED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
            now_utc=NOW)

        filler_stream = queue.create_stream(
            chain=CHAIN, wallet_address=B, commitment="confirmed",
            purpose="SEED", now_utc=NOW)
        filler_generation = queue.open_generation(
            filler_stream.stream_id, now_utc=NOW)
        queue.enqueue_discovery_page(
            filler_generation.generation_id,
            (WalletRpcDiscoveredSignatureV1(
                filler.signature, filler.slot,
                obligations=(WalletRpcObligationSpecV1(
                    "ACTIVITY", B, "LIVE"),)),),
            page_before_signature=None,
            next_before_signature=filler.signature, now_utc=NOW)
        queue.seal_generation(
            filler_generation.generation_id, reason="PROVIDER_EXHAUSTED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_PROVIDER_EXHAUSTION", "PROVIDER_ASSUMED"),
            now_utc=NOW)
        lineage_obligation = next(
            item for item in queue.list_obligations()
            if item.kind == "LINEAGE")
        rpc = HistoryRpc({A: (), B: ()}, (causal, filler))

        with maintenance(queue) as authority:
            result = run_wallet_rpc_pipeline_once(
                rpc, queue, wallets=(A, B),
                activity_store=stores[0], trade_store=stores[1],
                transfer_store=stores[2], lineage_store=stores[3],
                market_watch_store=stores[4], quote_policy=quote_policy(),
                config=config(
                    rpc_budget=1, per_wallet=1, live=1, backlog=0),
                now=lambda: NOW, maintenance_authority=authority,
                discovery_mode="DURABLE_CHRONOLOGY",
                authority_commit_generation_ids=frozenset())

        assert rpc.transaction_calls == [filler.signature]
        assert result.lineage.lineages_ambiguous == 1
        assert stores[3].get_lineage(causal_watch.lineage_id).state == \
            "ACTIVE"
        assert stores[3].get_lineage(global_watch.lineage_id).state == \
            "AMBIGUOUS"
        transition_sequences = [
            row[0] for row in stores[3]._connection.execute("""
                SELECT receipt_sequence FROM functional_effect_receipt_v1
                 WHERE effect_kind='LINEAGE_STATE_TRANSITION'
                 ORDER BY receipt_sequence
            """)]
        transitions = [
            stores[3].functional_effect_receipt(sequence)
            for sequence in transition_sequences]
        assert len(transitions) == 1
        assert transitions[0].provenance is None

        queue.close()
        close_all(stores)
        queue = WalletRpcCatchupStoreV1(queue_path)
        stores = open_stores(tmp_path, prefix)

        with maintenance(queue) as authority:
            run_wallet_rpc_pipeline_once(
                rpc, queue, wallets=(A, B),
                activity_store=stores[0], trade_store=stores[1],
                transfer_store=stores[2], lineage_store=stores[3],
                market_watch_store=stores[4], quote_policy=quote_policy(),
                config=config(
                    rpc_budget=1, per_wallet=1, live=0, backlog=1),
                now=lambda: NOW, maintenance_authority=authority,
                discovery_mode="DURABLE_CHRONOLOGY",
                authority_commit_generation_ids=frozenset())

        assert stores[3].get_lineage(causal_watch.lineage_id).state == \
            "AMBIGUOUS"
        causal_receipts = [
            receipt for receipt in
            queue.required_functional_receipts(
                obligation_id=lineage_obligation.obligation_id)
            if receipt.effect_kind == "LINEAGE_STATE_TRANSITION"]
        assert len(causal_receipts) == 1
        assert causal_receipts[0].source_signature == causal.signature
        assert causal_receipts[0].source_wallets_json == f'["{A}"]'
        assert causal_receipts[0].source_scope_key == causal_watch.lineage_id

        queue.close()
        close_all(stores)
        queue = WalletRpcCatchupStoreV1(queue_path)
        stores = open_stores(tmp_path, prefix)
        with maintenance(queue) as authority:
            run_wallet_rpc_pipeline_once(
                rpc, queue, wallets=(A, B),
                activity_store=stores[0], trade_store=stores[1],
                transfer_store=stores[2], lineage_store=stores[3],
                market_watch_store=stores[4], quote_policy=quote_policy(),
                config=config(
                    rpc_budget=1, per_wallet=1, live=0, backlog=1),
                now=lambda: NOW, maintenance_authority=authority,
                discovery_mode="DURABLE_CHRONOLOGY",
                authority_commit_generation_ids=frozenset())
        assert len([
            receipt for receipt in queue.required_functional_receipts(
                obligation_id=lineage_obligation.obligation_id)
            if receipt.effect_kind == "LINEAGE_STATE_TRANSITION"
        ]) == 1
    finally:
        queue.close()
        close_all(stores)


def discover_lineage_bootstrap(rpc, queue, watch, *, wallet=A, pages=4,
                               page_limit=100, boundary_slot=100,
                               now=lambda: NOW):
    return discover_wallet_rpc_signatures_once(
        rpc, queue, wallet=wallet, purpose="LINEAGE_BOOTSTRAP",
        stream_scope_key=watch.lineage_id,
        obligations=_lineage_test_obligations(wallet, watch.lineage_id),
        budget=WalletRpcDiscoveryBudgetV1(
            pages, page_limit, pages * page_limit),
        bootstrap_policy=BOOTSTRAP_BOUNDED_HISTORY,
        boundary_slot=boundary_slot, now=now)


def _lineage_test_obligations(wallet, lineage_id):
    return (
        WalletRpcObligationSpecV1("ACTIVITY", wallet, "BACKLOG"),
        WalletRpcObligationSpecV1("LINEAGE", lineage_id, "BACKLOG"),
    )


def test_cli_defaults_to_legacy_and_requires_explicit_v6_database(tmp_path):
    common = [
        "once", "--wallet", A, "--activity-db", str(tmp_path / "a"),
        "--trade-db", str(tmp_path / "t"), "--transfer-db", str(tmp_path / "x"),
        "--lineage-db", str(tmp_path / "l"), "--targeted-watch-db",
        str(tmp_path / "w"), "--shadow-db", str(tmp_path / "s"),
        "--campaign-state", str(tmp_path / "state"), "--campaign-log",
        str(tmp_path / "log"),
    ]
    assert _parser().parse_args(common).wallet_rpc_mode == "legacy"
    args = _parser().parse_args([*common, "--wallet-rpc-mode", "v6"])
    assert args.wallet_rpc_work_db is None


def test_scoped_lineage_streams_keep_independent_boundaries(tmp_path):
    with WalletRpcCatchupStoreV1(tmp_path / "scope.sqlite") as store:
        one = store.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_BOOTSTRAP", scope_key="lineage:one",
            now_utc=NOW)
        two = store.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_BOOTSTRAP", scope_key="lineage:two",
            now_utc=NOW)
        assert one.stream_id != two.stream_id
        assert {item.scope_key for item in store.list_streams()} == {
            "lineage:one", "lineage:two"}


def test_pre_scope_work_database_requires_explicit_offline_migration(tmp_path):
    path = tmp_path / "pre-scope.sqlite"
    connection = sqlite3.connect(path)
    try:
        connection.execute(
            "CREATE TABLE wallet_rpc_discovery_stream_v1 (stream_id TEXT)")
        connection.commit()
    finally:
        connection.close()
    with pytest.raises(ValueError, match="offline migration"):
        WalletRpcCatchupStoreV1(path)


def test_same_wallet_lineage_scopes_keep_distinct_watch_boundaries(tmp_path):
    rows = tuple(evidence(number, slot=slot) for number, slot in (
        (250, 250), (200, 200), (150, 150), (100, 100), (90, 90)))
    rpc = HistoryRpc(
        {A: tuple(info(item.signature, item.slot) for item in rows)}, rows)
    stores = open_stores(tmp_path, "scoped-boundaries")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "scoped-boundaries-work.sqlite")
    try:
        older = register_root(stores, 900, slot=100)
        newer = register_root(stores, 901, slot=200)
        result = run_pipeline(
            rpc, queue, stores, wallets=(),
            pipeline_config=config(
                pages=10, page_limit=2, signatures=20,
                rpc_budget=1, per_wallet=1, live=0, backlog=1))

        streams = {item.scope_key: item for item in queue.list_streams(
            wallet_address=A, purpose="LINEAGE_BOOTSTRAP")}
        assert set(streams) == {older.lineage_id, newer.lineage_id}
        assert streams[older.lineage_id].boundary_slot == 100
        assert streams[newer.lineage_id].boundary_slot == 200
        generations = {
            scope: queue.list_generations(stream_id=stream.stream_id)[0]
            for scope, stream in streams.items()}
        signatures = {
            scope: tuple(item.slot for item in
                         queue.list_generation_signatures(generation.generation_id))
            for scope, generation in generations.items()}
        assert signatures[older.lineage_id] == (250, 200, 150, 100)
        assert signatures[newer.lineage_id] == (250, 200)
        for scope, stream in streams.items():
            lineage_scopes = {
                item.scope_key for item in queue.list_obligations(
                    stream_id=stream.stream_id) if item.kind == "LINEAGE"}
            assert lineage_scopes == {scope}
        assert result.discovery["pages"] == 5
        assert result.discovery["pages"] <= 10
    finally:
        queue.close()
        close_all(stores)


def test_scoped_lineages_share_signature_hydration_but_not_obligations(
        tmp_path):
    row = evidence(310, slot=310)
    history = (info(row.signature, row.slot), info(b58(299), 299))
    rpc = HistoryRpc({A: history}, (row,))
    stores = open_stores(tmp_path, "scoped-shared")
    queue = WalletRpcCatchupStoreV1(tmp_path / "scoped-shared-work.sqlite")
    try:
        one = register_root(stores, 910, slot=300)
        two = register_root(stores, 911, slot=300)
        result = run_pipeline(
            rpc, queue, stores, wallets=(),
            pipeline_config=config(
                pages=4, page_limit=2, signatures=8,
                rpc_budget=1, per_wallet=1, live=0, backlog=1))

        assert rpc.transaction_calls == [row.signature]
        assert result.hydration["shared_signature_hits"] >= 1
        lineage_rows = [item for item in queue.list_obligations()
                        if item.kind == "LINEAGE"]
        assert {item.scope_key for item in lineage_rows} == {
            one.lineage_id, two.lineage_id}
        assert len({item.obligation_id for item in lineage_rows}) == 2
    finally:
        queue.close()
        close_all(stores)


def test_new_lineage_scope_after_prior_bootstrap_cannot_regress_watermark(
        tmp_path):
    rows = tuple(evidence(number, slot=slot) for number, slot in (
        (250, 250), (200, 200), (150, 150), (100, 100), (90, 90)))
    history = tuple(info(item.signature, item.slot) for item in rows)
    rpc = HistoryRpc({A: history}, rows)
    stores = open_stores(tmp_path, "late-lineage")
    queue_path = tmp_path / "late-lineage-work.sqlite"
    try:
        first_watch = register_root(stores, 920, slot=100)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            first = run_pipeline(
                rpc, queue, stores, wallets=(),
                pipeline_config=config(
                    pages=4, page_limit=100, signatures=400,
                    rpc_budget=4, per_wallet=4, live=0, backlog=4,
                    rounds=4))
            first_stream = queue.get_stream(queue.stream_id(
                CHAIN, A, "confirmed", "LINEAGE_BOOTSTRAP",
                first_watch.lineage_id))
            assert first.cursor["generations_committed"] == 1
            assert first_stream.processed_high_signature == b58(250)
        assert stores[3].get_wallet(
            first_watch.lineage_id, A).bootstrap_complete is True

        second_watch = register_root(stores, 921, slot=200)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            second = run_pipeline(
                rpc, queue, stores, wallets=(),
                pipeline_config=config(
                    pages=4, page_limit=100, signatures=400,
                    rpc_budget=2, per_wallet=2, live=0, backlog=2,
                    rounds=2))
            unchanged_first = queue.get_stream(queue.stream_id(
                CHAIN, A, "confirmed", "LINEAGE_BOOTSTRAP",
                first_watch.lineage_id))
            second_stream = queue.get_stream(queue.stream_id(
                CHAIN, A, "confirmed", "LINEAGE_BOOTSTRAP",
                second_watch.lineage_id))
            assert unchanged_first.processed_high_signature == b58(250)
            assert second_stream.processed_high_signature == b58(250)
            assert second_stream.boundary_slot == 200
            assert queue.generation_signature_count(
                queue.list_generations(
                    stream_id=second_stream.stream_id)[0].generation_id) == 2
        cursor = stores[0].get_cursor(
            chain=CHAIN, wallet_address=A, commitment="confirmed")
        assert cursor.newest_seen_signature == b58(250)
        assert second.cursor["legacy_projections_repaired"] == 0
        assert stores[3].get_wallet(
            second_watch.lineage_id, A).bootstrap_complete is True
    finally:
        close_all(stores)


def test_lineage_live_handoff_uses_scoped_watermark_not_ahead_seed_cursor(
        tmp_path):
    rows = tuple(evidence(number, slot=number, target=0, quote=0)
                 for number in (12, 11))
    history = tuple(info(item.signature, item.slot) for item in rows) + (
        info(b58(10), 10),)
    rpc = HistoryRpc({A: history}, rows)
    stores = open_stores(tmp_path, "scoped-handoff")
    queue = WalletRpcCatchupStoreV1(tmp_path / "scoped-handoff-work.sqlite")
    try:
        watch = register_root(stores, 930, slot=5)
        queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_BOOTSTRAP", scope_key=watch.lineage_id,
            now_utc=NOW, processed_high_signature=b58(10),
            processed_high_slot=10)
        stores[3].mark_member_bootstrap_complete(watch.lineage_id, A)
        anchor(stores[0], A, 12)

        run_pipeline(
            rpc, queue, stores,
            pipeline_config=config(
                pages=2, page_limit=100, signatures=200,
                rpc_budget=1, per_wallet=1, live=1, backlog=0))

        live_stream = queue.get_stream(queue.stream_id(
            CHAIN, A, "confirmed", "LINEAGE_LIVE", watch.lineage_id))
        generation = queue.list_generations(
            stream_id=live_stream.stream_id)[0]
        assert generation.low_boundary_signature == b58(10)
        assert tuple(item.signature for item in
                     queue.list_generation_signatures(
                         generation.generation_id)) == (b58(12), b58(11))
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(12)
    finally:
        queue.close()
        close_all(stores)


def test_expired_lineage_finishes_durable_scanning_work_without_discard(
        tmp_path):
    rows = (
        transfer_evidence(1_020, slot=120),
        evidence(1_010, slot=110, target=0, quote=0),
    )
    history = tuple(info(item.signature, item.slot) for item in rows) + (
        info(b58(999), 90),)
    rpc = HistoryRpc({A: history}, rows)
    stores = open_stores(tmp_path, "expired-lineage")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "expired-lineage-work.sqlite")
    try:
        watch = register_root(stores, 940, slot=100)
        first = run_pipeline(
            rpc, queue, stores, wallets=(),
            pipeline_config=config(
                pages=1, page_limit=1, signatures=1,
                rpc_budget=1, per_wallet=1, live=0, backlog=1))
        stream = queue.get_stream(queue.stream_id(
            CHAIN, A, "confirmed", "LINEAGE_BOOTSTRAP", watch.lineage_id))
        assert stream.state == "SCANNING"
        assert first.queue["backlog_pending"] == 2

        expired_now = "2026-09-25T12:00:00.000000Z"
        second = run_pipeline(
            rpc, queue, stores, wallets=(),
            pipeline_config=config(
                pages=5, page_limit=1, signatures=5,
                rpc_budget=2, per_wallet=2, live=0, backlog=2,
                rounds=2),
            clock=lambda: expired_now)
        generation = queue.list_generations(stream_id=stream.stream_id)[0]
        assert stores[3].get_lineage(watch.lineage_id).state == "EXPIRED"
        assert generation.discovered_count == 2
        assert generation.state == "COMMITTED"
        assert queue.list_pending_obligations(stream_id=stream.stream_id) == ()
        assert second.processing["lineage_processed"] == 2
        assert second.cursor["generations_committed"] == 1
        assert stores[2].count() == 1
        child = stores[3].get_wallet(watch.lineage_id, B)
        assert child is not None
        assert child.state == "EXPIRED"
        obligations = queue.list_obligations(stream_id=stream.stream_id)
        assert all(item.state == "DONE" for item in obligations)
        assert {item.completion_code for item in obligations
                if item.kind == "LINEAGE"} == {"PROCESSED"}
    finally:
        queue.close()
        close_all(stores)


def test_expired_lineage_drains_more_than_one_hundred_admitted_transactions(
        tmp_path):
    rows = tuple(
        transfer_evidence(2_000 + slot, amount=1, slot=slot)
        for slot in range(201, 100, -1))
    history = tuple(info(item.signature, item.slot) for item in rows) + (
        info(b58(1_999), 99),)
    rpc = HistoryRpc({A: history}, rows)
    stores = open_stores(tmp_path, "expired-multicycle")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "expired-multicycle-work.sqlite")
    try:
        watch = register_root(stores, 941, slot=100)
        discovery = discover_lineage_bootstrap(
            rpc, queue, watch, pages=3, page_limit=50)
        assert discovery.generations_sealed == 1
        assert len(queue.list_pending_obligations()) == 202

        post_expiry = replace(
            transfer_evidence(9_999, amount=1, slot=202),
            block_time_utc="2026-09-24T12:00:01.000000Z")
        rpc.histories[A].insert(
            0, info(post_expiry.signature, post_expiry.slot))
        rpc.evidence[post_expiry.signature] = post_expiry

        cycles = 0
        expired_now = "2026-09-25T12:00:00.000000Z"
        while queue.list_pending_obligations():
            run_pipeline(
                rpc, queue, stores, wallets=(),
                pipeline_config=config(
                    pages=1, page_limit=10, signatures=10,
                    rpc_budget=10, per_wallet=10,
                    live=0, backlog=10),
                clock=lambda: expired_now)
            cycles += 1
            assert cycles <= 110

        generation = queue.list_generations()[0]
        assert 100 <= cycles <= 110
        assert generation.state == "COMMITTED"
        assert stores[2].count() == 101
        assert stores[3].get_wallet(watch.lineage_id, B).state == "EXPIRED"
        assert queue.get_signature(
            chain=CHAIN, commitment="confirmed",
            signature=post_expiry.signature) is None
        assert post_expiry.signature not in rpc.transaction_calls
    finally:
        queue.close()
        close_all(stores)


def test_bootstrap_handoff_rejects_committed_prefix_with_pending_generation(
        tmp_path):
    stores = open_stores(tmp_path, "bootstrap-handoff")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "bootstrap-handoff-work.sqlite")
    try:
        watch = register_root(stores, 942, slot=100)
        stream = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_BOOTSTRAP", scope_key=watch.lineage_id,
            now_utc=NOW, processed_high_signature=b58(90),
            processed_high_slot=90)
        specs = _lineage_test_obligations(A, watch.lineage_id)

        first = queue.open_generation(stream.stream_id, now_utc=NOW)
        first_row = WalletRpcDiscoveredSignatureV1(
            b58(100), 100, obligations=specs)
        queue.enqueue_discovery_page(
            first.generation_id, (first_row,), page_before_signature=None,
            next_before_signature=first_row.signature, now_utc=NOW)
        queue.seal_generation(
            first.generation_id, reason="LOW_BOUNDARY_REACHED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
            now_utc=NOW)
        queue.promote_boundary_proof(
            first.generation_id,
            WalletRpcBoundaryPromotionEvidenceV1(
                WalletRpcBoundaryProofV1(
                    "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                "d" * 64, signature=first.low_boundary_signature),
            now_utc=NOW)
        for obligation in queue.list_obligations(
                generation_id=first.generation_id):
            queue.mark_obligation_done(
                obligation.obligation_id, now_utc=NOW,
                completion_code=("OBSERVED" if obligation.kind == "ACTIVITY"
                                 else "PROCESSED"),
                required_receipts=(fixture_effect_receipt(
                    stores[0], obligation),)
                if obligation.kind == "ACTIVITY" else ())
        with maintenance(queue) as authority:
            queue.commit_generation(
                first.generation_id, now_utc=NOW,
                maintenance_authority=authority,
                functional_stores=dict(zip(
                    ("activity", "trades", "transfers", "lineage",
                     "market_watch"), stores)))

        second = queue.open_generation(stream.stream_id, now_utc=NOW)
        second_row = WalletRpcDiscoveredSignatureV1(
            b58(110), 110, obligations=specs)
        queue.enqueue_discovery_page(
            second.generation_id, (second_row,), page_before_signature=None,
            next_before_signature=second_row.signature, now_utc=NOW)
        queue.seal_generation(
            second.generation_id, reason="LOW_BOUNDARY_REACHED",
            proof=WalletRpcBoundaryProofV1(
                "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
            now_utc=NOW)
        queue.promote_boundary_proof(
            second.generation_id,
            WalletRpcBoundaryPromotionEvidenceV1(
                WalletRpcBoundaryProofV1(
                    "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
                "e" * 64, signature=second.low_boundary_signature),
            now_utc=NOW)

        assert not queue.lineage_bootstrap_can_handoff(stream.stream_id)
        assert pipeline_module._finalize_committed_bootstraps(
            queue, stores[3], frozenset()) == 0
        assert stores[3].get_wallet(
            watch.lineage_id, A).bootstrap_complete is False

        # Reproduce the stale flag from the audit: queue authority still keeps
        # the scope in BOOTSTRAP and cannot duplicate it into LIVE.
        stores[3].mark_member_bootstrap_complete(watch.lineage_id, A)
        tasks = pipeline_module._discovery_tasks(
            (), queue, stores[0], stores[3], "confirmed")
        lineage_tasks = [item for item in tasks
                         if item.scope_key == watch.lineage_id]
        assert len(lineage_tasks) == 1
        assert lineage_tasks[0].purpose == "LINEAGE_BOOTSTRAP"
        assert queue.get_stream(queue.stream_id(
            CHAIN, A, "confirmed", "LINEAGE_LIVE", watch.lineage_id)) is None

        for obligation in queue.list_obligations(
                generation_id=second.generation_id):
            queue.mark_obligation_done(
                obligation.obligation_id, now_utc=NOW,
                completion_code=("OBSERVED" if obligation.kind == "ACTIVITY"
                                 else "PROCESSED"),
                required_receipts=(fixture_effect_receipt(
                    stores[0], obligation),)
                if obligation.kind == "ACTIVITY" else ())
        with maintenance(queue) as authority:
            queue.commit_generation(
                second.generation_id, now_utc=NOW,
                maintenance_authority=authority,
                functional_stores=dict(zip(
                    ("activity", "trades", "transfers", "lineage",
                     "market_watch"), stores)))
        assert queue.lineage_bootstrap_can_handoff(stream.stream_id)
        tasks = pipeline_module._discovery_tasks(
            (), queue, stores[0], stores[3], "confirmed")
        assert [item.purpose for item in tasks
                if item.scope_key == watch.lineage_id] == ["LINEAGE_LIVE"]

        live = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_LIVE", scope_key=watch.lineage_id,
            now_utc=NOW, processed_high_signature=second_row.signature,
            processed_high_slot=second_row.slot)
        duplicate = queue.open_generation(live.stream_id, now_utc=NOW)
        with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
            queue.enqueue_discovery_page(
                duplicate.generation_id, (second_row,),
                page_before_signature=None,
                next_before_signature=second_row.signature, now_utc=NOW)
        assert queue.generation_signature_count(
            duplicate.generation_id) == 0
    finally:
        queue.close()
        close_all(stores)


def test_continuous_and_crash_expiry_restart_have_same_lineage_effects(
        tmp_path):
    def run(prefix, *, restart_after_discovery):
        row = transfer_evidence(3_000, amount=400, slot=120)
        history = (info(row.signature, row.slot), info(b58(2_999), 99))
        rpc = HistoryRpc({A: history}, (row,))
        stores = open_stores(tmp_path, prefix)
        queue_path = tmp_path / f"{prefix}-work.sqlite"
        queue = WalletRpcCatchupStoreV1(queue_path)
        try:
            watch = register_root(stores, 943, slot=100)
            if restart_after_discovery:
                discover_lineage_bootstrap(rpc, queue, watch)
                queue.close()
                queue = WalletRpcCatchupStoreV1(queue_path)
                run_pipeline(
                    rpc, queue, stores, wallets=(),
                    pipeline_config=config(
                        pages=2, page_limit=100, signatures=200,
                        rpc_budget=2, per_wallet=2,
                        live=0, backlog=2),
                    clock=lambda: "2026-09-25T12:00:00.000000Z")
            else:
                run_pipeline(
                    rpc, queue, stores, wallets=(),
                    pipeline_config=config(
                        pages=2, page_limit=100, signatures=200,
                        rpc_budget=2, per_wallet=2,
                        live=0, backlog=2),
                    clock=lambda: NOW)
                stores[3].expire("2026-09-25T12:00:00.000000Z")

            generation = queue.list_generations()[0]
            assert generation.state == "COMMITTED"
            return {
                "transfers": tuple(item.to_dict()
                                   for item in stores[2].query()),
                "lineages": tuple(item.to_dict()
                                  for item in stores[3].list_lineages()),
                "members": tuple(item.to_dict()
                                 for item in stores[3].list_wallets()),
                "balances": tuple(
                    {**item.__dict__, "asset": item.asset.to_dict()}
                    for item in stores[3].list_balances()),
                "watches": tuple(item.to_dict()
                                 for item in stores[4].list_watches()),
            }
        finally:
            queue.close()
            close_all(stores)

    continuous = run("expiry-continuous", restart_after_discovery=False)
    restarted = run("expiry-restarted", restart_after_discovery=True)
    assert restarted == continuous


def test_seed_campaign_v6_processes_commits_projects_and_reports_status(tmp_path):
    row = evidence(110)
    old = info(b58(100), 100)
    rpc = HistoryRpc({A: (info(row.signature, row.slot), old)}, (row,))
    campaign, stores, queue, shadow, authority = build_campaign(
        tmp_path, rpc, legacy_cursor=(b58(100), 100))
    try:
        status = campaign.cycle()
        stream = queue.get_stream(queue.stream_id(
            CHAIN, A, "confirmed", "SEED"))
        assert status["wallet_rpc_mode"] == "v6"
        assert status["wallet_rpc_mode_authority"] == "V6_ACTIVE"
        assert status["cycle"]["wallet_rpc_v6"]["discovery"][
            "signatures_new"] == 1
        assert status["cycle"]["wallet_rpc_v6"]["hydration"][
            "rpc_admitted"] == 1
        assert status["cycle"]["wallet_rpc_v6"]["processing"][
            "obligations_done"] == 2
        assert set(status["cycle"]["wallet_rpc_v6"]["timings_ms"]) == {
            "lineage_prepare", "cursor_projection", "discovery",
            "hydration", "processing", "generation_commit",
            "lineage_evaluation"}
        assert status["cycle"]["wallet_rpc_v6"]["queue"][
            "generations_open"] == 0
        assert stream.processed_high_signature == row.signature
        assert queue.list_generations()[0].state == "COMMITTED"
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == row.signature
        assert len(stores[0].list_observations(
            chain=CHAIN, wallet_address=A)) == 1
        assert stores[1].count() == 1
    finally:
        close_all((*stores, queue, shadow, authority))


def test_v6_preserves_market_heartbeat_around_discovery_and_hydration(
        tmp_path):
    clock = Clock()
    row = evidence(810, target=0, quote=0)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(800), 800))}, (row,),
        clock=clock, advance_seconds=61)
    provider = ObservationProvider()
    campaign, stores, queue, shadow, authority = build_campaign(
        tmp_path, rpc, prefix="v6-heartbeat", clock=clock,
        market_provider=provider,
        legacy_cursor=(b58(800), 800),
        verified_boundaries=False,
        pipeline_config=config(pages=2, page_limit=100, signatures=100,
                               rpc_budget=1, per_wallet=1,
                               live=1, backlog=0))
    try:
        PreTradeCandidateCoordinatorV1(stores[4]).register(
            manual_candidate(
                chain=CHAIN, asset_identifier=MINT,
                source_id="manual:v6-heartbeat", now_utc=NOW),
            now_utc=NOW)
        status = campaign.cycle()

        assert rpc.signature_calls and rpc.transaction_calls == [row.signature]
        assert provider.calls == 4
        assert status["cycle"]["market"]["service_passes"] == 4
        assert status["cycle"]["wallet_rpc_v6"]["discovery"]["pages"] == 2
        assert status["cycle"]["wallet_rpc_v6"]["hydration"][
            "rpc_admitted"] == 1
    finally:
        close_all((*stores, queue, shadow, authority))


def test_v6_campaign_never_enters_legacy_seed_or_lineage_rpc_paths(
        monkeypatch, tmp_path):
    row = evidence(850, target=0, quote=0)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(840), 840))}, (row,))
    campaign, stores, queue, shadow, authority = build_campaign(
        tmp_path, rpc, prefix="v6-no-legacy",
        legacy_cursor=(b58(840), 840))

    def forbidden(*_args, **_kwargs):
        raise AssertionError("legacy RPC poller entered in V6 mode")

    monkeypatch.setattr(
        campaign_module, "poll_solana_live_trades_once", forbidden)
    monkeypatch.setattr(campaign_module, "poll_live_lineages_once", forbidden)
    try:
        status = campaign.cycle()
        assert status["campaign"]["degraded"] is False
        assert status["cycle"]["wallet_rpc_v6"]["hydration"][
            "rpc_success"] == 1
    finally:
        close_all((*stores, queue, shadow, authority))


def test_committed_before_projection_is_repaired_and_divergence_is_rejected(
        tmp_path):
    row = evidence(110)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(100), 100))},
        (row,), include_until_boundary=True)
    stores = open_stores(tmp_path, "projection")
    queue = WalletRpcCatchupStoreV1(tmp_path / "projection-work.sqlite")
    try:
        anchor(stores[0], A, 100)
        result = run_pipeline(rpc, queue, stores)
        assert result.cursor["legacy_projections_repaired"] == 1

        stream = queue.get_stream(queue.stream_id(
            CHAIN, A, "confirmed", "SEED"))
        with maintenance(queue) as authority:
            again = project_v6_processed_watermark_to_legacy_cursor(
                queue, stores[0], stream_id=stream.stream_id, now_utc=NOW,
                maintenance_authority=authority,
                functional_stores=dict(zip(
                    ("activity", "trades", "transfers", "lineage",
                     "market_watch"), stores)))
        assert again.action == "UNCHANGED"

        stores[0].append_batch_and_advance((), SolanaWalletActivityCursorV1(
            A, b58(999), 999, "confirmed", NOW))
        with maintenance(queue) as authority:
            with pytest.raises(
                    WalletRpcCatchupStateError, match="ahead|divergent"):
                project_v6_processed_watermark_to_legacy_cursor(
                    queue, stores[0], stream_id=stream.stream_id, now_utc=NOW,
                    maintenance_authority=authority,
                    functional_stores=dict(zip(
                        ("activity", "trades", "transfers", "lineage",
                         "market_watch"), stores)))
    finally:
        queue.close()
        close_all(stores)


def test_restart_after_integrated_discovery_resumes_hydration(monkeypatch,
                                                              tmp_path):
    row = evidence(410)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(400), 400))}, (row,))
    stores = open_stores(tmp_path, "crash-discovery")
    queue_path = tmp_path / "crash-discovery-work.sqlite"
    anchor(stores[0], A, 400)
    original = pipeline_module.hydrate_wallet_rpc_once

    def crash_after_discovery(*_args, **_kwargs):
        raise SimulatedCrash()

    try:
        monkeypatch.setattr(
            pipeline_module, "hydrate_wallet_rpc_once", crash_after_discovery)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            with pytest.raises(SimulatedCrash):
                run_pipeline(rpc, queue, stores)
            generation = queue.list_generations()[0]
            assert generation.state == "SEALED"
            assert queue.generation_signature_count(
                generation.generation_id) == 1
            assert all(item.state == "PENDING"
                       for item in queue.list_obligations())

        monkeypatch.setattr(
            pipeline_module, "hydrate_wallet_rpc_once", original)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            result = run_pipeline(rpc, queue, stores)
            assert queue.list_generations()[0].state == "COMMITTED"
        assert result.processing["obligations_done"] == 2
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == row.signature
    finally:
        close_all(stores)


def test_restart_after_hydration_refetches_lost_in_memory_payload(
        monkeypatch, tmp_path):
    row = evidence(510)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(500), 500))}, (row,))
    stores = open_stores(tmp_path, "crash-hydration")
    queue_path = tmp_path / "crash-hydration-work.sqlite"
    anchor(stores[0], A, 500)
    original = pipeline_module.process_wallet_rpc_hydrated_once

    def crash_after_hydration(*_args, **_kwargs):
        raise SimulatedCrash()

    try:
        monkeypatch.setattr(
            pipeline_module, "process_wallet_rpc_hydrated_once",
            crash_after_hydration)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            with pytest.raises(SimulatedCrash):
                run_pipeline(rpc, queue, stores)
            signature = queue.get_signature(
                chain=CHAIN, commitment="confirmed", signature=row.signature)
            assert signature.last_hydrated_at_utc == NOW
            assert all(item.state == "PENDING"
                       for item in queue.list_obligations())

        monkeypatch.setattr(
            pipeline_module, "process_wallet_rpc_hydrated_once", original)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            run_pipeline(rpc, queue, stores)
            assert queue.list_generations()[0].state == "COMMITTED"
        assert rpc.transaction_calls == [row.signature, row.signature]
        assert len(stores[0].list_observations(
            chain=CHAIN, wallet_address=A)) == 1
        assert stores[1].count() == 1
    finally:
        close_all(stores)


def test_restart_after_functional_effect_before_done_replays_idempotently(
        monkeypatch, tmp_path):
    row = evidence(560, target=0, quote=0)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(550), 550))}, (row,))
    stores = open_stores(tmp_path, "crash-effect")
    queue_path = tmp_path / "crash-effect-work.sqlite"
    anchor(stores[0], A, 550)
    try:
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            def crash_before_done(*_args, **_kwargs):
                raise SimulatedCrash()

            monkeypatch.setattr(
                queue, "mark_obligation_done", crash_before_done)
            with pytest.raises(SimulatedCrash):
                run_pipeline(rpc, queue, stores)
            assert len(stores[0].list_observations(
                chain=CHAIN, wallet_address=A)) == 1
            assert all(item.state == "PENDING"
                       for item in queue.list_obligations())

        with WalletRpcCatchupStoreV1(queue_path) as queue:
            run_pipeline(rpc, queue, stores)
            assert all(item.state == "DONE"
                       for item in queue.list_obligations())
            assert queue.list_generations()[0].state == "COMMITTED"
        assert rpc.transaction_calls == [row.signature, row.signature]
        assert len(stores[0].list_observations(
            chain=CHAIN, wallet_address=A)) == 1
    finally:
        close_all(stores)


def test_restart_after_done_before_commit_does_not_repeat_functional_effects(
        monkeypatch, tmp_path):
    row = evidence(610, target=0, quote=0)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(600), 600))}, (row,))
    stores = open_stores(tmp_path, "crash-done")
    queue_path = tmp_path / "crash-done-work.sqlite"
    anchor(stores[0], A, 600)
    try:
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            def crash_before_commit(*_args, **_kwargs):
                raise SimulatedCrash()

            monkeypatch.setattr(queue, "commit_generation", crash_before_commit)
            with pytest.raises(SimulatedCrash):
                run_pipeline(rpc, queue, stores)
            assert all(item.state == "DONE"
                       for item in queue.list_obligations())
            assert queue.list_generations()[0].state == "SEALED"

        calls_before = len(rpc.transaction_calls)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            run_pipeline(rpc, queue, stores)
            assert queue.list_generations()[0].state == "COMMITTED"
        assert len(rpc.transaction_calls) == calls_before
        assert len(stores[0].list_observations(
            chain=CHAIN, wallet_address=A)) == 1
        assert stores[1].count() == 0
    finally:
        close_all(stores)


def test_restart_after_commit_before_projection_repairs_legacy_cursor(
        monkeypatch, tmp_path):
    row = evidence(710, target=0, quote=0)
    rpc = HistoryRpc(
        {A: (info(row.signature, row.slot), info(b58(700), 700))}, (row,))
    stores = open_stores(tmp_path, "crash-projection")
    queue_path = tmp_path / "crash-projection-work.sqlite"
    anchor(stores[0], A, 700)
    original = pipeline_module._project_authoritative_cursors
    calls = 0

    def crash_second_projection(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise SimulatedCrash()
        return original(*args, **kwargs)

    try:
        monkeypatch.setattr(
            pipeline_module, "_project_authoritative_cursors",
            crash_second_projection)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            with pytest.raises(SimulatedCrash):
                run_pipeline(rpc, queue, stores)
            assert queue.list_generations()[0].state == "COMMITTED"
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(700)

        monkeypatch.setattr(
            pipeline_module, "_project_authoritative_cursors", original)
        calls_before = len(rpc.transaction_calls)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            result = run_pipeline(rpc, queue, stores)
        assert result.cursor["legacy_projections_repaired"] == 1
        assert len(rpc.transaction_calls) == calls_before
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == row.signature
    finally:
        close_all(stores)


def functional_snapshot(stores, *, wallets=(A,)):
    return {
        "observations": tuple(
            item.to_dict() for wallet in sorted(wallets)
            for item in stores[0].list_observations(
                chain=CHAIN, wallet_address=wallet)),
        "trades": tuple(item.to_dict() for item in stores[1].query()),
        "transfers": tuple(item.to_dict() for item in stores[2].query()),
        "lineages": tuple(item.to_dict() for item in stores[3].list_lineages()),
        "members": tuple(item.to_dict() for item in stores[3].list_wallets()),
        "balances": tuple(
            {**item.__dict__, "asset": item.asset.to_dict()}
            for item in stores[3].list_balances()),
        "watches": tuple(item.to_dict() for item in stores[4].list_watches()),
        "triggers": tuple(stores[4].list_triggers()),
        "cursors": tuple(
            stores[0].get_cursor(
                chain=CHAIN, wallet_address=wallet,
                commitment="confirmed").to_dict()
            for wallet in sorted(wallets)),
    }


def run_legacy_seed_and_lineage_once(rpc, stores):
    captured = []
    poll_solana_live_trades_once(
        rpc, stores[0], stores[1], wallet=A, policy=quote_policy(),
        commitment="confirmed", discovery_limit=100, discovery_pages=10,
        now=lambda: NOW, market_watch_store=stores[4],
        lineage_watch_store=stores[3], evidence_consumer=captured.extend)
    shared = [(info(evidence.signature, evidence.slot), evidence)
              for evidence, _observation in captured]
    poll_live_lineages_once(
        rpc, stores[0], stores[1], stores[2], stores[3],
        quote_policy=quote_policy(), commitment="confirmed", now=lambda: NOW,
        market_watch_store=stores[4], shared_wallet_batches={A: shared})


def test_legacy_and_v6_seed_pipeline_converge_to_identical_functional_state(
        tmp_path):
    rows = (evidence(103, target=50, quote=-40),
            evidence(102, target=-25, quote=20),
            evidence(101, target=0, quote=0))
    history = tuple(info(item.signature, item.slot) for item in rows) + (
        info(b58(100), 100),)

    legacy = open_stores(tmp_path, "legacy")
    try:
        anchor(legacy[0], A, 100)
        poll_solana_live_trades_once(
            HistoryRpc({A: history}, rows), legacy[0], legacy[1],
            wallet=A, policy=quote_policy(), commitment="confirmed",
            discovery_limit=100, discovery_pages=10, now=lambda: NOW,
            market_watch_store=legacy[4], lineage_watch_store=legacy[3])
        legacy_snapshot = functional_snapshot(legacy)
    finally:
        close_all(legacy)

    v6 = open_stores(tmp_path, "differential-v6")
    queue_path = tmp_path / "differential-work.sqlite"
    try:
        anchor(v6[0], A, 100)
        for _ in range(5):
            with WalletRpcCatchupStoreV1(queue_path) as queue:
                run_pipeline(
                    HistoryRpc(
                        {A: history}, rows,
                        include_until_boundary=True),
                    queue, v6, wallets=(A,),
                    pipeline_config=config(
                        pages=1, page_limit=2, signatures=2,
                        rpc_budget=1, per_wallet=1,
                        live=1, backlog=0))
            cursor = v6[0].get_cursor(
                chain=CHAIN, wallet_address=A, commitment="confirmed")
            if cursor.newest_seen_signature == b58(103):
                break
        assert functional_snapshot(v6) == legacy_snapshot
    finally:
        close_all(v6)


def test_legacy_and_v6_converge_for_trade_transfer_child_and_live_generation(
        tmp_path):
    root = evidence(100, target=1_000, quote=-20, slot=100)
    activity_only = evidence(110, target=0, quote=0, slot=110)
    transfer = transfer_evidence(120, slot=120)
    noisy_activity = tuple(
        evidence(number, target=0, quote=0, slot=number)
        for number in range(121, 130))
    child_sell = evidence(
        130, wallet=B, target=-200, quote=50, slot=130)
    late_sell = evidence(140, target=-100, quote=25, slot=140)
    old_a = info(b58(90), 90)
    old_b = info(b58(119), 119)
    initial_a = (
        *(info(item.signature, item.slot)
          for item in reversed(noisy_activity)),
        info(transfer.signature, 120), info(activity_only.signature, 110),
        info(root.signature, 100), old_a)
    history_b = (
        info(child_sell.signature, 130), info(transfer.signature, 120), old_b)
    initial_evidence = (
        root, activity_only, transfer, *noisy_activity, child_sell)

    legacy = open_stores(tmp_path, "full-legacy")
    try:
        anchor(legacy[0], A, 90)
        legacy_rpc = HistoryRpc(
            {A: initial_a, B: history_b},
            (*initial_evidence, late_sell))
        for _ in range(4):
            run_legacy_seed_and_lineage_once(legacy_rpc, legacy)
        legacy_rpc.histories[A] = [
            info(late_sell.signature, 140), *legacy_rpc.histories[A]]
        for _ in range(3):
            run_legacy_seed_and_lineage_once(legacy_rpc, legacy)
        legacy_snapshot = functional_snapshot(legacy, wallets=(A, B))
    finally:
        close_all(legacy)

    v6 = open_stores(tmp_path, "full-v6")
    queue_path = tmp_path / "full-v6-work.sqlite"
    v6_rpc = HistoryRpc(
        {A: initial_a, B: history_b}, (*initial_evidence, late_sell))
    late_added = False
    try:
        anchor(v6[0], A, 90)
        small = config(
            pages=1, page_limit=2, signatures=2,
            rpc_budget=1, per_wallet=1, live=1, backlog=0)
        for _ in range(80):
            with WalletRpcCatchupStoreV1(queue_path) as queue:
                run_pipeline(
                    v6_rpc, queue, v6, pipeline_config=small)
                seed_stream = queue.get_stream(queue.stream_id(
                    CHAIN, A, "confirmed", "SEED"))
                child_processed = any(
                    item.tx_hash == child_sell.signature
                    for item in v6[1].query())
                if (not late_added and seed_stream is not None and
                        child_processed):
                    v6_rpc.histories[A] = [
                        info(late_sell.signature, 140),
                        *v6_rpc.histories[A]]
                    late_added = True
                pending = queue.list_pending_obligations()
                scanning = queue.list_generations(states=("SCANNING",))
            if (late_added and not pending and not scanning and
                    functional_snapshot(v6, wallets=(A, B)) ==
                    legacy_snapshot):
                break

        assert late_added is True
        assert functional_snapshot(v6, wallets=(A, B)) == legacy_snapshot
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            seed_generations = queue.list_generations(
                stream_id=queue.stream_id(CHAIN, A, "confirmed", "SEED"))
            assert len(seed_generations) >= 2
            assert all(item.state == "COMMITTED" for item in seed_generations)
            assert {item.lane for item in queue.list_obligations(
                stream_id=queue.stream_id(
                    CHAIN, A, "confirmed", "SEED"))} == {
                        "LIVE", "BACKLOG"}
    finally:
        close_all(v6)


def test_integrated_fairness_serves_900_2_and_15_wallet_backlogs(tmp_path):
    stores = open_stores(tmp_path, "fairness")
    queue_path = tmp_path / "fairness-work.sqlite"
    evidence_specs = {}
    with WalletRpcCatchupStoreV1(queue_path) as queue:
        for wallet, count, offset in ((A, 900, 10_000),
                                      (B, 2, 20_000),
                                      (C, 15, 30_000)):
            _generation, specs = enqueue_activity_backlog(
                queue, wallet=wallet, count=count, number_offset=offset)
            evidence_specs.update(specs)
    rpc = SyntheticHistoryRpc({A: (), B: (), C: ()}, evidence_specs)
    try:
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            first = run_pipeline(
                rpc, queue, stores, wallets=(A, B, C),
                pipeline_config=config(
                    pages=3, page_limit=1, signatures=3,
                    rpc_budget=6, per_wallet=2, live=0, backlog=6))
        assert first.hydration["rpc_admitted"] == 6
        assert first.hydration["per_wallet_admitted_count"] == {
            A: 2, B: 2, C: 2}
        assert first.hydration["wallets_serviced"] == 3

        calls_before = len(rpc.transaction_calls)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            second = run_pipeline(
                rpc, queue, stores, wallets=(A, B, C),
                pipeline_config=config(
                    pages=3, page_limit=1, signatures=3,
                    rpc_budget=3, per_wallet=1, live=0, backlog=3))
        # B is drained after the first pass; durable rotation still services
        # both remaining wallets instead of restarting forever at A.
        assert second.hydration["per_wallet_admitted_count"] == {A: 1, C: 1}
        assert len(rpc.transaction_calls) - calls_before == 2
    finally:
        close_all(stores)


def test_discovery_global_budget_rotates_durably_across_wallets(tmp_path):
    rows = {
        wallet: evidence(number, wallet=wallet, target=0, quote=0)
        for wallet, number in ((A, 1_110), (B, 2_110), (C, 3_110))}
    old = {A: 1_100, B: 2_100, C: 3_100}
    rpc = HistoryRpc({
        wallet: (info(row.signature, row.slot),
                 info(b58(old[wallet]), old[wallet]))
        for wallet, row in rows.items()
    }, tuple(rows.values()))
    stores = open_stores(tmp_path, "discovery-fairness")
    queue_path = tmp_path / "discovery-fairness-work.sqlite"
    try:
        for wallet in (A, B, C):
            anchor(stores[0], wallet, old[wallet])
        pages = []
        for _ in range(6):
            with WalletRpcCatchupStoreV1(queue_path) as queue:
                result = run_pipeline(
                    rpc, queue, stores, wallets=(A, B, C),
                    pipeline_config=config(
                        pages=1, page_limit=100, signatures=100,
                        rpc_budget=1, per_wallet=1, live=1, backlog=0))
                pages.append(result.discovery["pages"])
        assert pages == [1, 1, 1, 1, 1, 1]
        assert {wallet for wallet, _config in rpc.signature_calls} == {A, B, C}
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            assert {
                item.wallet_address: item.discovered_high_signature
                for item in queue.list_streams(purpose="SEED")
            } == {wallet: row.signature for wallet, row in rows.items()}
    finally:
        close_all(stores)


def _future_retry_all(queue, *, wallet):
    for obligation in queue.list_obligations(wallet_address=wallet):
        queue.mark_obligation_retry(
            obligation.obligation_id, now_utc=NOW,
            next_attempt_at_utc="2026-09-24T12:00:00.000000Z",
            error_code="FIXTURE_DEFERRED")


def test_admission_pause_is_wallet_scoped_durable_and_authority_safe(
        tmp_path):
    stores = open_stores(tmp_path, "admission-scope")
    queue_path = tmp_path / "admission-scope-work.sqlite"
    new_b = evidence(50_001, wallet=B, target=0, quote=0)
    try:
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            generation, specs = enqueue_activity_backlog(
                queue, wallet=A, count=4, number_offset=40_000)
            _future_retry_all(queue, wallet=A)
            stream = queue.get_stream(generation.stream_id)
            anchor(stores[0], A, 50_004, slot=0)
        anchor(stores[0], B, 50_000)
        rpc = SyntheticHistoryRpc({
            A: (),
            B: (info(new_b.signature, new_b.slot), info(b58(50_000), 50_000)),
        }, specs | {new_b.signature: (50_001, B, 50_001)})
        policy = config(
            pages=2, page_limit=10, signatures=20,
            rpc_budget=1, per_wallet=1, live=0, backlog=1,
            admission_low=2, admission_high=4, admission_depth=1)

        with WalletRpcCatchupStoreV1(queue_path) as queue:
            before = queue.get_stream(stream.stream_id)
            result = run_pipeline(
                rpc, queue, stores, wallets=(A, B),
                pipeline_config=policy)
            state = queue.get_admission_state(A)
            after = queue.get_stream(stream.stream_id)
            assert state.admission_state == "PAUSED"
            assert state.pause_count == 1
            assert state.retry_wait == 4
            assert result.discovery["admission"]["wallets_paused"] == 1
            assert before.scan_before_signature == after.scan_before_signature
            assert before.processed_high_signature == \
                after.processed_high_signature
            assert len(queue.list_obligations(wallet_address=A)) == 4

        assert {wallet for wallet, _config in rpc.signature_calls} == {B}
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(50_004)

        calls = len(rpc.signature_calls)
        with WalletRpcCatchupStoreV1(queue_path) as restarted:
            durable = restarted.get_admission_state(A)
            assert durable.admission_state == "PAUSED"
            run_pipeline(
                rpc, restarted, stores, wallets=(A, B),
                pipeline_config=policy)
            assert restarted.get_admission_state(A).pause_count == 1
        assert all(wallet == B for wallet, _config in rpc.signature_calls[calls:])
    finally:
        close_all(stores)


def test_admission_resumes_below_low_water_without_losing_history(tmp_path):
    stores = open_stores(tmp_path, "admission-resume")
    queue_path = tmp_path / "admission-resume-work.sqlite"
    clock = Clock()
    try:
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            generation, specs = enqueue_activity_backlog(
                queue, wallet=A, count=4, number_offset=60_000)
            _future_retry_all(queue, wallet=A)
            stream = queue.get_stream(generation.stream_id)
            anchor(stores[0], A, 70_004, slot=0)
        rpc = SyntheticHistoryRpc({A: ()}, specs)
        paused = config(
            pages=1, page_limit=10, signatures=10,
            rpc_budget=1, per_wallet=1, live=0, backlog=1,
            admission_low=2, admission_high=4, admission_depth=1)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            run_pipeline(
                rpc, queue, stores, pipeline_config=paused, clock=clock)
            assert queue.get_admission_state(A).admission_state == "PAUSED"

        clock.advance(86_401)
        drain_one = config(
            pages=1, page_limit=10, signatures=10,
            rpc_budget=1, per_wallet=1, live=0, backlog=1,
            admission_low=2, admission_high=4, admission_depth=1)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            run_pipeline(
                rpc, queue, stores, pipeline_config=drain_one, clock=clock)
            state = queue.get_admission_state(A)
            assert state.admitted_pending == 3
            assert state.admission_state == "PAUSED"

        drain = config(
            pages=1, page_limit=10, signatures=10,
            rpc_budget=2, per_wallet=2, live=0, backlog=2,
            admission_low=2, admission_high=4, admission_depth=1)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            run_pipeline(
                rpc, queue, stores, pipeline_config=drain, clock=clock)
            state = queue.get_admission_state(A)
            assert state.admitted_pending == 1
            assert state.admission_state == "NORMAL"
            boundary = queue.get_stream(stream.stream_id)

        newest = evidence(70_005, target=0, quote=0)
        rpc.evidence_specs[newest.signature] = (70_005, A, 70_005)
        rpc.histories[A] = [
            info(newest.signature, newest.slot),
            info(boundary.discovered_high_signature,
                 boundary.discovered_high_slot)]
        calls = len(rpc.signature_calls)
        clock.advance(1)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            run_pipeline(
                rpc, queue, stores, pipeline_config=drain, clock=clock)
            assert queue.get_signature(
                chain=CHAIN, commitment="confirmed",
                signature=newest.signature) is not None
            assert len(queue.list_obligations(wallet_address=A)) == 6
        assert len(rpc.signature_calls) > calls
    finally:
        close_all(stores)


def test_paused_scanning_generation_drains_with_positive_limit_after_restart(
        tmp_path):
    stores = open_stores(tmp_path, "paused-scanning-drain")
    queue_path = tmp_path / "paused-scanning-drain-work.sqlite"
    low = b58(91_000)
    rows = tuple(WalletRpcDiscoveredSignatureV1(
        b58(number), number, obligations=(
            WalletRpcObligationSpecV1("ACTIVITY", A, "BACKLOG"),
            WalletRpcObligationSpecV1(
                "SEED_TRADE", f"seed:{A}", "BACKLOG"),
        )) for number in (91_003, 91_002, 91_001))
    policy = config(
        pages=2, page_limit=10, signatures=20,
        rpc_budget=2, per_wallet=2, live=2, backlog=0,
        admission_low=4, admission_high=6, admission_depth=1)
    try:
        anchor(stores[0], A, 91_000)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            stream = queue.create_stream(
                chain=CHAIN, wallet_address=A, commitment="confirmed",
                purpose="SEED", now_utc=NOW,
                processed_high_signature=low, processed_high_slot=91_000)
            generation = queue.open_generation(
                stream.stream_id, now_utc=NOW)
            queue.enqueue_discovery_page(
                generation.generation_id, rows,
                page_before_signature=None,
                next_before_signature=rows[-1].signature, now_utc=NOW)
            paused = pipeline_module._wallet_admission_state(
                queue, A, policy.admission,
                normal_page_depth=policy.discovery.page_limit,
                now_utc=NOW)
            assert paused.admission_state == "PAUSED"
            assert paused.discovery_page_depth == 0

            for obligation in queue.list_obligations(
                    generation_id=generation.generation_id):
                if obligation.history_position != 0:
                    continue
                if obligation.kind == "ACTIVITY":
                    receipt = fixture_effect_receipt(stores[0], obligation)
                    queue.mark_obligation_done(
                        obligation.obligation_id, now_utc=NOW,
                        completion_code="OBSERVED",
                        required_receipts=(receipt,))
                else:
                    queue.mark_obligation_done(
                        obligation.obligation_id, now_utc=NOW,
                        completion_code="NO_CANDIDATE")
            for obligation in queue.list_obligations(wallet_address=A):
                if obligation.state != "DONE":
                    queue.mark_obligation_retry(
                        obligation.obligation_id, now_utc=NOW,
                        next_attempt_at_utc=(
                            "2026-09-24T12:00:00.000000Z"),
                        error_code="FIXTURE_DEFERRED")
            assert queue.wallet_admission_metrics(
                A, now_utc=NOW)["admitted_pending"] == 4

        rpc = SyntheticHistoryRpc({A: tuple(
            info(b58(number), number)
            for number in (91_003, 91_002, 91_001, 91_000))}, {})
        with WalletRpcCatchupStoreV1(queue_path) as restarted:
            before = restarted.get_stream(stream.stream_id)
            result = run_pipeline(
                rpc, restarted, stores, pipeline_config=policy,
                discovery_mode="EXISTING_ONLY")
            after = restarted.get_stream(stream.stream_id)
            durable = restarted.get_admission_state(A)

            assert before.state == "SCANNING"
            assert after.state == "SEALED"
            assert result.discovery["streams_scan_continuations"] == 1
            assert result.discovery["generations_opened"] == 0
            assert result.errors == ()
            assert durable.admission_state == "PAUSED"
            assert durable.discovery_page_depth == 0
            assert restarted.list_generations(
                stream_id=stream.stream_id)[-1].generation_number == 1
        assert [call[1]["limit"] for call in rpc.signature_calls] == [1]
        assert rpc.transaction_calls == []
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == low
    finally:
        close_all(stores)


def test_impossible_active_zero_page_depth_fails_before_provider(
        tmp_path, monkeypatch):
    stores = open_stores(tmp_path, "invalid-admission-depth")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "invalid-admission-depth-work.sqlite")
    rpc = HistoryRpc({A: ()})
    original = pipeline_module._wallet_admission_state

    def invalid_state(*args, **kwargs):
        return replace(
            original(*args, **kwargs),
            admission_state="NORMAL", discovery_page_depth=0)

    monkeypatch.setattr(
        pipeline_module, "_wallet_admission_state", invalid_state)
    try:
        with pytest.raises(
                WalletRpcAdmissionInvariantError,
                match="active admission requires a positive"):
            run_pipeline(rpc, queue, stores)
        assert rpc.signature_calls == []
        assert rpc.transaction_calls == []
    finally:
        queue.close()
        close_all(stores)


def test_admission_keeps_same_cycle_high_water_pause_until_below_low(
        tmp_path):
    stores = open_stores(tmp_path, "admission-same-cycle-hysteresis")
    queue_path = tmp_path / "admission-same-cycle-hysteresis-work.sqlite"
    try:
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            generation, specs = enqueue_activity_backlog(
                queue, wallet=A, count=2, number_offset=75_000)
            anchor(stores[0], A, 85_002, slot=0)
        newest = evidence(85_003, target=0, quote=0)
        rpc = SyntheticHistoryRpc({A: (
            info(newest.signature, newest.slot),
            info(generation.high_signature, generation.high_slot),
        )}, specs | {newest.signature: (85_003, A, 85_003)})
        policy = config(
            pages=1, page_limit=10, signatures=10,
            rpc_budget=1, per_wallet=1, live=0, backlog=1,
            admission_low=2, admission_high=4, admission_depth=1)

        with WalletRpcCatchupStoreV1(queue_path) as queue:
            result = run_pipeline(
                rpc, queue, stores, pipeline_config=policy)
            state = queue.get_admission_state(A)
            assert result.discovery["signatures_new"] == 1
            assert result.processing["obligations_done"] == 1
            assert state.admitted_pending == 3
            assert state.admission_state == "PAUSED"
            assert state.pause_count == 1
    finally:
        close_all(stores)


def test_admission_throttles_page_depth_and_bounds_long_synthetic_pressure(
        tmp_path):
    class TimeoutHydrationRpc(SyntheticHistoryRpc):
        def get_transaction(self, signature, **_config):
            self.transaction_calls.append(signature)
            raise TimeoutError("synthetic hot-wallet timeout")

    stores = open_stores(tmp_path, "admission-bounded")
    queue_path = tmp_path / "admission-bounded-work.sqlite"
    clock = Clock()
    try:
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            generation, specs = enqueue_activity_backlog(
                queue, wallet=A, count=2, number_offset=80_000)
            _future_retry_all(queue, wallet=A)
            stream = queue.get_stream(generation.stream_id)
            anchor(stores[0], A, 90_002, slot=0)
        newest = evidence(90_004, target=0, quote=0)
        older = evidence(90_003, target=0, quote=0)
        rpc = TimeoutHydrationRpc({A: (
            info(newest.signature, newest.slot),
            info(older.signature, older.slot),
            info(stream.discovered_high_signature,
                 stream.discovered_high_slot),
        )}, specs | {
            newest.signature: (90_004, A, 90_004),
            older.signature: (90_003, A, 90_003),
        })
        policy = config(
            pages=1, page_limit=10, signatures=10,
            rpc_budget=1, per_wallet=1, live=1, backlog=0,
            admission_low=2, admission_high=6, admission_depth=1)

        pressures = []
        for cycle_number in range(25):
            with WalletRpcCatchupStoreV1(queue_path) as queue:
                result = run_pipeline(
                    rpc, queue, stores, pipeline_config=policy, clock=clock)
                state = queue.get_admission_state(A)
                pressures.append((
                    cycle_number, state.admitted_pending,
                    state.admission_state, result.discovery["pages"],
                    state.arrival_rate, state.completion_rate))
            clock.advance(1)

        assert [call[1]["limit"] for call in rpc.signature_calls[:3]] == [1, 1, 1]
        assert pressures[0][1:4] == (4, "THROTTLED", 1)
        assert pressures[1][1:5] == (6, "PAUSED", 1, 2.0)
        assert max(item[1] for item in pressures) == 6
        assert pressures[-1][1:] == (6, "PAUSED", 0, 0.0, 0.0)
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            state = queue.get_admission_state(A)
            assert state.throttle_count == 1
            assert state.pause_count == 1
            assert queue.get_stream(stream.stream_id).state == "SEALED"
    finally:
        close_all(stores)


def test_failed_discovery_calls_still_consume_global_page_budget(tmp_path):
    class TimeoutRpc:
        def __init__(self):
            self.signature_calls = []
            self.transaction_calls = []

        def get_signatures_for_address(self, wallet, **_config):
            self.signature_calls.append(wallet)
            raise TimeoutError("fixture timeout")

        def get_transaction(self, signature, **_config):
            self.transaction_calls.append(signature)
            raise AssertionError("no hydration work expected")

    rpc = TimeoutRpc()
    stores = open_stores(tmp_path, "discovery-timeout-budget")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "discovery-timeout-budget-work.sqlite")
    try:
        for wallet, number in ((A, 1_000), (B, 2_000), (C, 3_000)):
            anchor(stores[0], wallet, number)
        result = run_pipeline(
            rpc, queue, stores, wallets=(A, B, C),
            pipeline_config=config(
                pages=2, page_limit=100, signatures=200,
                rpc_budget=1, per_wallet=1, live=1, backlog=0))
        assert len(rpc.signature_calls) == 2
        assert result.discovery["pages"] == 2
        assert result.discovery["streams_failed"] == 2
        assert len(result.errors) == 2
    finally:
        queue.close()
        close_all(stores)


def _activate_for_pipeline(authority, queue, stores, *, wallets):
    authority.initialize_pristine_legacy_authority(now_utc=NOW)
    snapshot_wallet_rpc_legacy_state(
        authority, queue, *stores, wallets=wallets,
        now_utc=NOW)
    reconcile_wallet_rpc_v6_activation(
        authority, queue, *stores, now_utc=NOW)
    activate_wallet_rpc_v6(
        authority, queue, *stores, now_utc=NOW)


def test_critical_3_partial_legacy_lineage_is_rescanned_and_processed(
        tmp_path):
    stores = open_stores(tmp_path, "activation-critical-3")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "activation-critical-3-work.sqlite")
    authority = WalletRpcModeAuthorityStoreV1(
        tmp_path / "activation-critical-3-authority.sqlite")
    try:
        watch = register_root(stores, 700, slot=100)
        stores[3].mark_member_bootstrap_complete(watch.lineage_id, A)

        # Reachable legacy crash state: the shared cursor says S10, although
        # the lineage effect carried by S7 was never persisted.
        signatures = [b58(number) for number in range(910, 906, -1)]
        anchor(stores[0], A, 910, slot=110)
        rows = tuple(
            info(signature, slot)
            for signature, slot in zip(signatures, (110, 109, 108, 107))
        ) + (info(b58(900), 100),)
        transactions = (
            evidence(910, target=0, quote=0, slot=110),
            evidence(909, target=0, quote=0, slot=109),
            evidence(908, target=0, quote=0, slot=108),
            transfer_evidence(907, source=A, destination=B, slot=107),
            evidence(900, target=0, quote=0, slot=100),
        )
        rpc = HistoryRpc({A: rows}, transactions)

        _activate_for_pipeline(authority, queue, stores, wallets=(A,))
        scope_stream = queue.get_stream(queue.stream_id(
            CHAIN, A, "confirmed", "LINEAGE_BOOTSTRAP",
            watch.lineage_id))
        assert scope_stream.processed_high_signature is None
        assert scope_stream.boundary_slot == 100

        result = run_pipeline(
            rpc, queue, stores, wallets=(A,),
            pipeline_config=config(
                pages=10, page_limit=100, signatures=100,
                rpc_budget=10, per_wallet=10, live=2, backlog=8,
                rounds=6))

        lineage_obligation = next(
            row for row in queue.list_obligations()
            if row.kind == "LINEAGE" and row.signature == b58(907))
        assert lineage_obligation.state == "DONE"
        assert lineage_obligation.completion_code == "PROCESSED"
        assert b58(907) in rpc.transaction_calls
        assert len(stores[2].query()) == 1
        assert stores[3].get_wallet(watch.lineage_id, B) is not None
        assert result.processing["transfers_written"] == 1
    finally:
        close_all((*stores, queue, authority))


def test_legacy_partial_crash_then_safe_v6_converges_with_continuous_legacy(
        tmp_path):
    def setup(prefix):
        stores = open_stores(tmp_path, prefix)
        watch = register_root(stores, 720, slot=100)
        stores[3].mark_member_bootstrap_complete(watch.lineage_id, A)
        return stores, watch

    rows = tuple(
        info(b58(number), slot)
        for number, slot in ((930, 110), (929, 109), (928, 108),
                             (927, 107), (900, 100)))
    transactions = (
        evidence(930, target=0, quote=0, slot=110),
        evidence(929, target=0, quote=0, slot=109),
        evidence(928, target=0, quote=0, slot=108),
        transfer_evidence(927, source=A, destination=B, slot=107),
        evidence(900, target=0, quote=0, slot=100),
    )

    legacy, legacy_watch = setup("activation-diff-legacy")
    v6, v6_watch = setup("activation-diff-v6")
    queue = WalletRpcCatchupStoreV1(
        tmp_path / "activation-diff-v6-work.sqlite")
    authority = WalletRpcModeAuthorityStoreV1(
        tmp_path / "activation-diff-v6-authority.sqlite")
    try:
        anchor(legacy[0], A, 900, slot=100)
        poll_live_lineages_once(
            HistoryRpc({A: rows}, transactions),
            legacy[0], legacy[1], legacy[2], legacy[3],
            quote_policy=quote_policy(), now=lambda: NOW,
            market_watch_store=legacy[4])

        # The crash variant advanced the shared activity cursor to S10 before
        # persisting the S7 lineage transfer.
        anchor(v6[0], A, 930, slot=110)
        _activate_for_pipeline(authority, queue, v6, wallets=(C,))
        run_pipeline(
            HistoryRpc({A: rows, C: ()}, transactions), queue, v6,
            wallets=(C,), pipeline_config=config(
                pages=10, page_limit=100, signatures=100,
                rpc_budget=10, per_wallet=10, live=2, backlog=8,
                rounds=6))

        assert legacy_watch.lineage_id == v6_watch.lineage_id
        assert v6[2].query() == legacy[2].query()
        assert v6[3].list_lineages() == legacy[3].list_lineages()
        assert v6[3].list_wallets() == legacy[3].list_wallets()
        assert v6[3].list_balances() == legacy[3].list_balances()
    finally:
        close_all((*legacy, *v6, queue, authority))


def test_integrated_2501_signature_catchup_progresses_across_restarts(
        tmp_path):
    boundary_number = 90_000
    rows = tuple(info(b58(number), number)
                 for number in range(2_501, 0, -1)) + (
                     info(b58(boundary_number), 0),)
    specs = {b58(number): (number, A, number)
             for number in range(1, 2_502)}
    rpc = SyntheticHistoryRpc({A: rows}, specs)
    stores = open_stores(tmp_path, "large-catchup")
    queue_path = tmp_path / "large-catchup-work.sqlite"
    try:
        anchor(stores[0], A, boundary_number, slot=0)
        pages_by_run = []
        result = None
        for _ in range(12):
            with WalletRpcCatchupStoreV1(queue_path) as queue:
                result = run_pipeline(
                    rpc, queue, stores, wallets=(A,),
                    pipeline_config=config(
                        pages=3, page_limit=100, signatures=300,
                        rpc_budget=1, per_wallet=1, live=1, backlog=0,
                        admission_low=9_000, admission_high=10_000))
                pages_by_run.append(result.discovery["pages"])
                generations = queue.list_generations()
                if generations and generations[0].state in {
                        "SEALED", "DRAINING", "COMMITTED"}:
                    break

        assert len(pages_by_run) > 1
        assert all(value <= 3 for value in pages_by_run)
        assert sum(pages_by_run) >= 26
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            generation = queue.list_generations()[0]
            assert generation.discovered_count == 2_501
            assert generation.state == "SEALED"
            assert queue.generation_signature_count(
                generation.generation_id) == 2_501
        assert result.hydration["rpc_admitted"] == 1
        assert result.hydration["backlog_selected"] == 1
        assert len(rpc.transaction_calls) == 1
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(
                boundary_number)

        # Activity arriving after the backlog generation sealed is discovered
        # from the durable discovered watermark into a separate LIVE
        # generation.  It receives service, while contiguous commit keeps the
        # processed cursor at the original boundary.
        live_rows = (info(b58(2_503), 2_503), info(b58(2_502), 2_502))
        rpc.histories[A] = [*live_rows, *rpc.histories[A]]
        rpc.evidence_specs.update({
            b58(number): (number, A, number) for number in (2_502, 2_503)})
        with WalletRpcCatchupStoreV1(queue_path) as queue:
            live_discovery = run_pipeline(
                rpc, queue, stores,
                pipeline_config=config(
                    pages=1, page_limit=100, signatures=100,
                    rpc_budget=1, per_wallet=1, live=1, backlog=0,
                    admission_low=9_000, admission_high=10_000))
            live_result = run_pipeline(
                rpc, queue, stores,
                pipeline_config=config(
                    pages=1, page_limit=100, signatures=100,
                    rpc_budget=1, per_wallet=1, live=1, backlog=0,
                    admission_low=9_000, admission_high=10_000))
            generations = queue.list_generations()
            assert len(generations) == 2
            assert generations[1].discovered_count == 2
            assert generations[0].state == "SEALED"
            assert generations[1].state == "SEALED"
        assert live_discovery.discovery["signatures_new"] == 2
        assert live_result.discovery["signatures_new"] == 0
        assert live_result.hydration["live_selected"] == 1
        assert rpc.transaction_calls[-2:] == [b58(2_502), b58(2_503)]
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == b58(
                boundary_number)
    finally:
        close_all(stores)
