"""Offline equivalence and crash/restart tests for V6.4 processing."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3

import pytest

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
from m3m3.ingestion.solana.asset_transfer_v1 import (
    extract_solana_wallet_asset_transfers,
)
from m3m3.ingestion.solana.live_trade_v1 import poll_solana_live_trades_once
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaSignatureInfoV1
from m3m3.ingestion.solana.wallet_rpc_hydration_v1 import (
    WalletRpcHydratedTransactionV1, WalletRpcHydrationBudgetV1,
    hydrate_wallet_rpc_once,
)
from m3m3.ingestion.solana.wallet_rpc_pipeline_v1 import (
    project_v6_processed_watermark_to_legacy_cursor,
)
from m3m3.ingestion.solana.wallet_rpc_processing_v1 import (
    WalletRpcFunctionalRetryPolicyV1, process_wallet_rpc_hydrated_once,
)
from m3m3.storage.canonical_asset_transfer_v1 import (
    CanonicalWalletAssetTransferStoreV1,
)
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import (
    LiveTokenLineageWatchStoreV1,
)
from m3m3.storage.prospective_campaign_v1 import campaign_maintenance_guard
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.wallet_rpc_catchup_v1 import (
    WalletRpcBoundaryPromotionEvidenceV1, WalletRpcBoundaryProofV1,
    WalletRpcCatchupStateError, WalletRpcCatchupStoreV1,
    WalletRpcDiscoveredSignatureV1,
    WalletRpcObligationSpecV1,
)
from m3m3.wallet_intelligence.live_lineage_v1 import poll_live_lineages_once
from m3m3.wallet_intelligence.downstream_token_flow_v1 import (
    LineageWatchPolicyV1,
)


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
SA = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
DA = "SysvarRent111111111111111111111111111111111"
ACCOUNT2 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
MINT = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TARGET = CanonicalAssetReferenceV1.token(MINT)
NOW = "2026-09-23T10:00:00.000000Z"


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big")
    value = int.from_bytes(raw, "big")
    encoded = ""
    while value:
        value, remainder = divmod(value, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + (encoded or "")


def ts(second):
    return f"2026-09-23T10:00:{second:02d}.000000Z"


def base_evidence():
    return parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier="fixture:v6.4")


def delta(index, account, mint, owner, pre, post):
    raw = post - pre
    return SolanaTokenDeltaV1(
        index, account, mint, owner, owner, pre, post, raw, 6,
        "INCREASE" if raw > 0 else "DECREASE" if raw < 0 else "ZERO",
        "PERSISTING", "CONSISTENT")


def seed_evidence(number=1, *, target=50, quote=-40):
    return replace(
        base_evidence(), signature=b58(number), slot=100 + number,
        block_time_utc=NOW,
        token_deltas=(
            delta(1, SA, MINT, A, 100, 100 + target),
            delta(2, ACCOUNT2, USDC, A, 100, 100 + quote),
        ),
        pre_token_balances=(
            SolanaTokenBalanceV1(1, SA, MINT, A, TOKEN_PROGRAM, 100, 6),
            SolanaTokenBalanceV1(
                2, ACCOUNT2, USDC, A, TOKEN_PROGRAM, 100, 6)),
        post_token_balances=(
            SolanaTokenBalanceV1(
                1, SA, MINT, A, TOKEN_PROGRAM, 100 + target, 6),
            SolanaTokenBalanceV1(
                2, ACCOUNT2, USDC, A, TOKEN_PROGRAM, 100 + quote, 6)),
        outer_instructions=(), inner_instructions=())


def transfer_evidence(number=10, *, amount=600, slot=110, second=10):
    instruction = SolanaInstructionV1(
        0, None, None, "spl-token", TOKEN_PROGRAM,
        {"type": "transferChecked", "info": {
            "source": SA, "destination": DA, "mint": MINT,
            "tokenAmount": {"amount": str(amount), "decimals": 6,
                            "uiAmountString": "0.000600"}}}, (), None)
    return replace(
        base_evidence(), signature=b58(number), slot=slot,
        block_time_utc=ts(second),
        token_deltas=(delta(1, SA, MINT, A, amount, 0),
                      delta(2, DA, MINT, B, 0, amount)),
        pre_token_balances=(
            SolanaTokenBalanceV1(1, SA, MINT, A, TOKEN_PROGRAM, amount, 6),
            SolanaTokenBalanceV1(2, DA, MINT, B, TOKEN_PROGRAM, 0, 6)),
        post_token_balances=(
            SolanaTokenBalanceV1(1, SA, MINT, A, TOKEN_PROGRAM, 0, 6),
            SolanaTokenBalanceV1(2, DA, MINT, B, TOKEN_PROGRAM, amount, 6)),
        outer_instructions=(instruction,), inner_instructions=())


def root_buy(number=900, raw=1000):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, b58(number), A, ts(1), "BUY",
        CanonicalAssetAmountV1.from_raw(TARGET, raw, 6),
        CanonicalAssetAmountV1.from_raw(
            CanonicalAssetReferenceV1.token(USDC), 20, 6),
        marker, marker, "fixture:root", marker)


def root_balance(marker="9"):
    return WalletAssetBalanceEvidenceV1(
        CHAIN, A, TARGET, ts(1), 1000, 6,
        marker * 64, "fixture:root-balance")


def quote_policy():
    return SolanaTradeDetectionPolicyV1.create(
        spl_mints=(USDC,), require_wallet_signer=False)


def specs(*kinds, lineage_id=None):
    result = []
    for kind in kinds:
        scope = (A if kind == "ACTIVITY" else
                 "seed:alpha" if kind == "SEED_TRADE" else lineage_id)
        result.append(WalletRpcObligationSpecV1(
            kind, scope, "LIVE" if kind == "SEED_TRADE" else "BACKLOG"))
    return tuple(result)


class Rpc:
    def __init__(self, evidence):
        self.evidence = {item.signature: item for item in evidence}
        self.calls = []

    def get_transaction(self, signature, *, commitment="confirmed"):
        self.calls.append((signature, commitment))
        return self.evidence[signature]


class LegacyRpc(Rpc):
    def __init__(self, evidence, wallet=A):
        super().__init__(evidence)
        self.wallet = wallet

    def get_signatures_for_address(self, wallet, **_config):
        if wallet != self.wallet:
            return ()
        return tuple(SolanaSignatureInfoV1(
            item.signature, item.slot, None, None, 1_795_000_000,
            "confirmed") for item in reversed(tuple(self.evidence.values())))


class Clock:
    def __init__(self, value=NOW):
        self.value = datetime.fromisoformat(value.replace("Z", "+00:00"))

    def __call__(self):
        return self.value.astimezone(timezone.utc).isoformat(
            timespec="microseconds").replace("+00:00", "Z")

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


class SimulatedCrash(BaseException):
    pass


def enqueue_generation(store, rows, *, wallet=A, purpose="SEED", now=NOW):
    rows = tuple(rows)
    lineage_scopes = {
        spec.scope_key for _evidence, obligations in rows
        for spec in obligations if spec.kind == "LINEAGE"}
    scope_key = ""
    if purpose in {"LINEAGE_BOOTSTRAP", "LINEAGE_LIVE"}:
        if len(lineage_scopes) != 1:
            raise ValueError("lineage test generation requires one scope")
        scope_key = next(iter(lineage_scopes))
    stream = store.create_stream(
        chain=CHAIN, wallet_address=wallet, commitment="confirmed",
        purpose=purpose, scope_key=scope_key, now_utc=now,
        processed_high_signature=b58(999_999), processed_high_slot=1)
    generation = store.open_generation(stream.stream_id, now_utc=now)
    discovered = tuple(WalletRpcDiscoveredSignatureV1(
        evidence.signature, evidence.slot,
        obligations=obligations) for evidence, obligations in rows)
    store.enqueue_discovery_page(
        generation.generation_id, discovered,
        page_before_signature=None,
        next_before_signature=discovered[-1].signature,
        now_utc=now)
    store.seal_generation(
        generation.generation_id, reason="LOW_BOUNDARY_REACHED",
        proof=WalletRpcBoundaryProofV1(
            "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
        now_utc=now)
    store.promote_boundary_proof(
        generation.generation_id,
        WalletRpcBoundaryPromotionEvidenceV1(
            WalletRpcBoundaryProofV1(
                "EXPLICIT_SIGNATURE_BOUNDARY", "VERIFIED"),
            "f" * 64, signature=generation.low_boundary_signature),
        now_utc=now)
    return generation


def hydrate(store, evidence, *, rehydrate=False, now=lambda: NOW):
    rpc = Rpc(evidence)
    result = hydrate_wallet_rpc_once(
        rpc, store,
        budget=WalletRpcHydrationBudgetV1(
            max(1, len(evidence)), max(1, len(evidence)),
            max(1, len(evidence)), 0),
        now=now, rehydrate_pending=rehydrate)
    return rpc, result


def functional_paths(tmp_path, prefix):
    return {
        "activity": tmp_path / f"{prefix}-activity.sqlite",
        "trades": tmp_path / f"{prefix}-trades.sqlite",
        "transfers": tmp_path / f"{prefix}-transfers.sqlite",
        "lineages": tmp_path / f"{prefix}-lineages.sqlite",
        "watches": tmp_path / f"{prefix}-watches.sqlite",
    }


def open_functional(paths):
    return (
        SolanaWalletActivityStoreV1(paths["activity"]),
        CanonicalWalletTradeStoreV1(paths["trades"]),
        CanonicalWalletAssetTransferStoreV1(paths["transfers"]),
        LiveTokenLineageWatchStoreV1(paths["lineages"]),
        TargetedMarketWatchStoreV1(paths["watches"]),
    )


def close_all(stores):
    for store in stores:
        store.close()


def functional_store_mapping(stores):
    return dict(zip(
        ("activity", "trades", "transfers", "lineage", "market_watch"),
        stores, strict=True))


def backup_sqlite(source_path, destination_path):
    with sqlite3.connect(source_path) as source:
        with sqlite3.connect(destination_path) as destination:
            source.backup(destination)


def maintenance(work):
    return campaign_maintenance_guard(f"{work.database_path}.campaign.json")


def process(hydrated, catchup, stores, **kwargs):
    activity, trades, transfers, lineages, watches = stores
    return process_wallet_rpc_hydrated_once(
        hydrated, catchup, activity_store=activity, trade_store=trades,
        transfer_store=kwargs.pop("transfer_store", transfers),
        lineage_store=kwargs.pop("lineage_store", lineages),
        market_watch_store=kwargs.pop("market_watch_store", watches),
        quote_policy=quote_policy(),
        now=kwargs.pop("now", lambda: NOW), **kwargs)


def snapshot(stores):
    activity, trades, transfers, lineages, watches = stores
    return {
        "observations": tuple(item.to_dict() for item in
                              activity.list_observations(
                                  chain=CHAIN, wallet_address=A)),
        "trades": tuple(item.to_dict() for item in trades.query()),
        "transfers": tuple(item.to_dict() for item in transfers.query()),
        "lineages": tuple(item.to_dict() for item in lineages.list_lineages()),
        "members": tuple(item.to_dict() for item in lineages.list_wallets()),
        "balances": tuple({**item.__dict__, "asset": item.asset.to_dict()}
                          for item in lineages.list_balances()),
        "watches": tuple(item.to_dict() for item in watches.list_watches()),
        "triggers": watches.list_triggers(),
    }


def prepare_root(stores):
    _activity, trades, _transfers, lineages, _watches = stores
    trade = root_buy()
    trades.append(trade)
    return lineages.register_root_buy(
        trade, now_utc=ts(2), root_slot=100,
        root_balance=root_balance())


def test_seed_pipeline_is_exactly_equivalent_to_legacy(tmp_path):
    evidence = seed_evidence()
    legacy_paths = functional_paths(tmp_path, "legacy")
    v6_paths = functional_paths(tmp_path, "v6")
    legacy = open_functional(legacy_paths)
    v6 = open_functional(v6_paths)
    queue = WalletRpcCatchupStoreV1(tmp_path / "work.sqlite")
    try:
        legacy_result = poll_solana_live_trades_once(
            LegacyRpc((evidence,)), legacy[0], legacy[1], wallet=A,
            policy=quote_policy(), backfill_limit=1, now=lambda: NOW,
            market_watch_store=legacy[4], lineage_watch_store=legacy[3])

        enqueue_generation(queue, ((evidence, specs("ACTIVITY", "SEED_TRADE")),))
        _rpc, hydrated = hydrate(queue, (evidence,))
        result = process(hydrated.hydrated_transactions, queue, v6)

        assert result.obligations_done == 2
        assert (result.observations_written, result.trades_written,
                result.lineages_created,
                result.market_watches_registered) == (1, 1, 1, 1)
        seed_result = next(
            item for item in result.obligation_results
            if item.kind == "SEED_TRADE")
        assert seed_result.functional_status == legacy_result.detections[0].status
        assert snapshot(v6) == snapshot(legacy)
        assert v6[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed") is None
        assert queue.generation_can_advance(
            queue.list_obligations()[0].generation_id)
    finally:
        queue.close()
        close_all(legacy)
        close_all(v6)


def test_lineage_pipeline_is_exactly_equivalent_to_legacy(tmp_path):
    evidence = transfer_evidence()
    legacy = open_functional(functional_paths(tmp_path, "legacy-lineage"))
    v6 = open_functional(functional_paths(tmp_path, "v6-lineage"))
    queue = WalletRpcCatchupStoreV1(tmp_path / "lineage-work.sqlite")
    try:
        legacy_watch = prepare_root(legacy)
        v6_watch = prepare_root(v6)
        assert legacy_watch.lineage_id == v6_watch.lineage_id
        # V6.4 compares functional processing on an already established live
        # lineage; discovery/bootstrap checkpoint projection remains V6.5.
        legacy[3].mark_wallet_bootstrap_complete(CHAIN, A)
        v6[3].mark_wallet_bootstrap_complete(CHAIN, A)
        poll_live_lineages_once(
            LegacyRpc((evidence,)), *legacy[:4], quote_policy=quote_policy(),
            now=lambda: NOW, market_watch_store=legacy[4])

        enqueue_generation(
            queue, ((evidence, specs(
                "ACTIVITY", "LINEAGE", lineage_id=v6_watch.lineage_id)),),
            purpose="LINEAGE_LIVE")
        _rpc, hydrated = hydrate(queue, (evidence,))
        result = process(hydrated.hydrated_transactions, queue, v6)

        assert result.obligations_done == 2
        assert (result.observations_written, result.transfers_written,
                result.lineage_members_added,
                result.balances_written) == (1, 1, 1, 1)
        assert snapshot(v6) == snapshot(legacy)
    finally:
        queue.close()
        close_all(legacy)
        close_all(v6)


def test_crash_before_effect_keeps_obligation_pending(tmp_path):
    evidence = seed_evidence()
    queue_path = tmp_path / "before-effect-work.sqlite"
    paths = functional_paths(tmp_path, "before-effect")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        enqueue_generation(queue, ((evidence, specs("ACTIVITY")),))
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                before_effect_callback=lambda *_: (_ for _ in ()).throw(
                    SimulatedCrash()))
        assert queue.list_obligations()[0].state == "PENDING"
        assert stores[0].count_observations(
            chain=CHAIN, wallet_address=A) == 0
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        result = process(hydrated.hydrated_transactions, queue, stores)
        assert result.obligations_done == result.observations_written == 1
    finally:
        queue.close()
        close_all(stores)


def test_transfer_effect_and_receipt_rollback_together(tmp_path, monkeypatch):
    evidence = transfer_evidence(11)
    transfer = extract_solana_wallet_asset_transfers(
        evidence, source_wallet=A, target_asset=TARGET,
        canonical_trades=())[0]
    store = CanonicalWalletAssetTransferStoreV1(
        tmp_path / "atomic-transfer.sqlite")
    try:
        def crash_before_receipt(*_args, **_kwargs):
            raise SimulatedCrash()

        monkeypatch.setattr(
            store, "_record_functional_effect", crash_before_receipt)
        with pytest.raises(SimulatedCrash):
            store.append(transfer)
        assert store.count() == 0
        assert store.functional_effect_receipt_count() == 0
    finally:
        store.close()


@pytest.mark.parametrize("kind", ["ACTIVITY", "SEED_TRADE"])
def test_crash_after_observation_or_trade_before_done_replays_once(
        tmp_path, kind):
    evidence = seed_evidence()
    queue_path = tmp_path / f"{kind}-work.sqlite"
    paths = functional_paths(tmp_path, kind)
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        enqueue_generation(queue, ((evidence, specs(kind)),))
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                # Isolate canonical trade from optional bridge effects here.
                market_watch_store=None,
                before_done_callback=lambda *_: (_ for _ in ()).throw(
                    SimulatedCrash()))
        assert queue.list_obligations()[0].state == "PENDING"
        assert (stores[0].count_observations(
            chain=CHAIN, wallet_address=A) if kind == "ACTIVITY"
                else stores[1].count()) == 1
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        result = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        assert result.obligations_done == 1
        assert result.replayed_effects >= 1
        assert (stores[0].count_observations(
            chain=CHAIN, wallet_address=A) if kind == "ACTIVITY"
                else stores[1].count()) == 1
    finally:
        queue.close()
        close_all(stores)


def test_crash_after_transfer_and_child_before_done_replays_once(tmp_path):
    evidence = transfer_evidence()
    queue_path = tmp_path / "transfer-work.sqlite"
    paths = functional_paths(tmp_path, "transfer-crash")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        watch = prepare_root(stores)
        enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id=watch.lineage_id)),),
            purpose="LINEAGE_LIVE")
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None,
                before_done_callback=lambda *_: (_ for _ in ()).throw(
                    SimulatedCrash()))
        assert stores[2].count() == 1
        assert len(stores[3].list_wallets()) == 2
        assert len(stores[3].list_balances(watch.lineage_id)) == 2
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        result = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        assert result.obligations_done == 1
        assert result.replayed_effects >= 3
        assert stores[2].count() == 1
        assert len(stores[3].list_wallets()) == 2
        assert len(stores[3].list_balances(watch.lineage_id)) == 2
    finally:
        queue.close()
        close_all(stores)


def test_limit_reached_crash_recovers_all_receipts_and_old_restore_fails_closed(
        tmp_path):
    evidence = transfer_evidence(11)
    queue_path = tmp_path / "limit-work.sqlite"
    paths = functional_paths(tmp_path, "limit")
    old_transfers_path = tmp_path / "limit-transfers-old.sqlite"
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        trade = root_buy()
        stores[1].append(trade)
        watch = stores[3].register_root_buy(
            trade, now_utc=ts(2), root_slot=100,
            policy=LineageWatchPolicyV1(max_wallets_per_lineage=1),
            root_balance=root_balance())
        backup_sqlite(paths["transfers"], old_transfers_path)
        generation = enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id=watch.lineage_id)),),
            purpose="LINEAGE_LIVE")
        stream = queue.get_stream(generation.stream_id)
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None,
                before_done_callback=lambda *_: (_ for _ in ()).throw(
                    SimulatedCrash()))
        assert stores[2].count() == 1
        assert stores[3].get_lineage(watch.lineage_id).state == \
            "LIMIT_REACHED"
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        _rpc, hydrated = hydrate(queue, (evidence,), rehydrate=True)
        restarted = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        obligation = queue.list_obligations()[0]
        required = queue.required_functional_receipts(
            obligation_id=obligation.obligation_id)
        assert restarted.obligations_done == 1
        assert restarted.obligation_results[0].functional_status == \
            "LINEAGE_FUNCTIONAL_SCOPE_CLOSED"
        assert obligation.state == "DONE"
        assert {receipt.effect_kind for receipt in required} == {
            "CANONICAL_TRANSFER", "LINEAGE_STATE_TRANSITION"}
        assert queue.validate_required_functional_receipts(
            functional_store_mapping(stores),
            generation_id=generation.generation_id) == required
        assert stores[2].count() == 1
        assert len(stores[3].list_wallets()) == 1
    finally:
        queue.close()
        close_all(stores)

    backup_sqlite(old_transfers_path, paths["transfers"])
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        obligation = queue.list_obligations()[0]
        assert obligation.state == "DONE"
        with pytest.raises(
                WalletRpcCatchupStateError,
                match="FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE"):
            queue.validate_required_functional_receipts(
                functional_store_mapping(stores),
                generation_id=generation.generation_id)
        with maintenance(queue) as authority:
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE"):
                queue.commit_generation(
                    generation.generation_id, now_utc=NOW,
                    maintenance_authority=authority,
                    functional_stores=functional_store_mapping(stores))
        with maintenance(queue) as authority:
            with pytest.raises(
                    WalletRpcCatchupStateError,
                    match="FUNCTIONAL_HISTORY_ROLLBACK_OR_DIVERGENCE"):
                project_v6_processed_watermark_to_legacy_cursor(
                    queue, stores[0], stream_id=stream.stream_id,
                    now_utc=NOW, maintenance_authority=authority,
                    functional_stores=functional_store_mapping(stores))
        assert queue.get_generation(generation.generation_id).state != \
            "COMMITTED"
        assert queue.get_stream(stream.stream_id).processed_high_signature == \
            b58(999_999)
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A, commitment="confirmed") is None
    finally:
        queue.close()
        close_all(stores)


def test_restart_after_receipt_before_scope_close_is_idempotent(tmp_path):
    evidence = transfer_evidence(11)
    queue_path = tmp_path / "before-close-work.sqlite"
    paths = functional_paths(tmp_path, "before-close")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        trade = root_buy()
        stores[1].append(trade)
        watch = stores[3].register_root_buy(
            trade, now_utc=ts(2), root_slot=100,
            policy=LineageWatchPolicyV1(max_wallets_per_lineage=1),
            root_balance=root_balance())
        enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id=watch.lineage_id)),),
            purpose="LINEAGE_LIVE")
        _rpc, _hydrated = hydrate(queue, (evidence,))
        transfer = extract_solana_wallet_asset_transfers(
            evidence, source_wallet=A, target_asset=TARGET,
            canonical_trades=())[0]
        stores[2].append(transfer)
        assert stores[2].count() == 1
        assert stores[2].functional_effect_receipt_count() == 1
        assert stores[3].get_lineage(watch.lineage_id).state == "ACTIVE"
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        _rpc, hydrated = hydrate(queue, (evidence,), rehydrate=True)
        restarted = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        obligation = queue.list_obligations()[0]
        required = queue.required_functional_receipts(
            obligation_id=obligation.obligation_id)
        assert restarted.obligations_done == 1
        assert stores[2].count() == 1
        assert stores[2].functional_effect_receipt_count() == 1
        assert stores[3].get_lineage(watch.lineage_id).state == \
            "LIMIT_REACHED"
        assert {receipt.effect_kind for receipt in required} == {
            "CANONICAL_TRANSFER", "LINEAGE_STATE_TRANSITION"}
    finally:
        queue.close()
        close_all(stores)


def test_closed_lineage_without_own_effect_does_not_recover_other_receipts(
        tmp_path):
    evidence = transfer_evidence(11)
    queue = WalletRpcCatchupStoreV1(tmp_path / "closed-work.sqlite")
    stores = open_functional(functional_paths(tmp_path, "closed"))
    try:
        first = prepare_root(stores)
        stores[3].set_lineage_state(
            first.lineage_id, "AMBIGUOUS", ("LINEAGE_AMOUNT_CONFLICT",),
            source_signature=b58(10), source_wallets=(A,))
        stores[3].set_lineage_state(
            first.lineage_id, "LIMIT_REACHED", ("WALLET_LIMIT_REACHED",),
            source_signature=evidence.signature, source_wallets=(B,))
        other_trade = root_buy(901)
        stores[1].append(other_trade)
        second = stores[3].register_root_buy(
            other_trade, now_utc=ts(2), root_slot=100)
        stores[3].set_lineage_state(
            second.lineage_id, "LIMIT_REACHED", ("WALLET_LIMIT_REACHED",),
            source_signature=evidence.signature, source_wallets=(A,))
        enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id=first.lineage_id)),),
            purpose="LINEAGE_LIVE")
        _rpc, hydrated = hydrate(queue, (evidence,))
        result = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        obligation = queue.list_obligations()[0]
        assert result.obligations_done == 1
        assert result.obligation_results[0].functional_status == \
            "LINEAGE_FUNCTIONAL_SCOPE_CLOSED"
        assert queue.required_functional_receipts(
            obligation_id=obligation.obligation_id) == ()
        assert stores[2].count() == 0
    finally:
        queue.close()
        close_all(stores)


def test_done_and_commit_restarts_preserve_receipts_and_watermark(tmp_path):
    evidence = transfer_evidence(11)
    queue_path = tmp_path / "done-commit-work.sqlite"
    paths = functional_paths(tmp_path, "done-commit")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        watch = prepare_root(stores)
        generation = enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id=watch.lineage_id)),),
            purpose="LINEAGE_LIVE")
        stream = queue.get_stream(generation.stream_id)
        _rpc, hydrated = hydrate(queue, (evidence,))
        processed = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        assert processed.obligations_done == 1
        assert queue.list_obligations()[0].state == "DONE"
        assert len(queue.required_functional_receipts(
            generation_id=generation.generation_id)) >= 3
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        required = queue.validate_required_functional_receipts(
            functional_store_mapping(stores),
            generation_id=generation.generation_id)
        assert len(required) >= 3
        with maintenance(queue) as authority:
            queue.commit_generation(
                generation.generation_id, now_utc=NOW,
                maintenance_authority=authority,
                functional_stores=functional_store_mapping(stores))
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        assert queue.get_generation(generation.generation_id).state == \
            "COMMITTED"
        assert queue.get_stream(stream.stream_id).processed_high_signature == \
            evidence.signature
        with maintenance(queue) as authority:
            projection = project_v6_processed_watermark_to_legacy_cursor(
                queue, stores[0], stream_id=stream.stream_id,
                now_utc=NOW, maintenance_authority=authority,
                functional_stores=functional_store_mapping(stores))
        assert projection.action == "CREATED"
        assert stores[0].get_cursor(
            chain=CHAIN, wallet_address=A,
            commitment="confirmed").newest_seen_signature == \
            evidence.signature
    finally:
        queue.close()
        close_all(stores)


def test_crash_after_root_lineage_before_done_repairs_without_duplicate(tmp_path):
    evidence = seed_evidence()
    queue_path = tmp_path / "root-work.sqlite"
    paths = functional_paths(tmp_path, "root-crash")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        enqueue_generation(queue, ((evidence, specs("SEED_TRADE")),))
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None,
                before_done_callback=lambda *_: (_ for _ in ()).throw(
                    SimulatedCrash()))
        assert len(stores[3].list_lineages()) == 1
        assert len(stores[3].list_wallets()) == 1
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        result = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        assert result.obligations_done == 1
        assert result.replayed_effects >= 2
        assert len(stores[3].list_lineages()) == 1
        assert len(stores[3].list_wallets()) == 1
    finally:
        queue.close()
        close_all(stores)


def test_crash_after_market_watch_before_done_does_not_renew_replay(tmp_path):
    evidence = seed_evidence()
    queue_path = tmp_path / "watch-work.sqlite"
    paths = functional_paths(tmp_path, "watch-crash")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        enqueue_generation(queue, ((evidence, specs("SEED_TRADE")),))
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                lineage_store=None,
                before_done_callback=lambda *_: (_ for _ in ()).throw(
                    SimulatedCrash()))
        before = stores[4].list_watches()[0]
        assert len(stores[4].list_triggers()) == 1
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        result = process(
            hydrated.hydrated_transactions, queue, stores,
            lineage_store=None)
        assert result.obligations_done == 1
        assert result.replayed_effects >= 2
        assert stores[4].list_watches()[0] == before
        assert len(stores[4].list_triggers()) == 1
    finally:
        queue.close()
        close_all(stores)


def test_done_obligation_is_not_functionally_selected_again(tmp_path):
    evidence = seed_evidence()
    queue = WalletRpcCatchupStoreV1(tmp_path / "done-work.sqlite")
    stores = open_functional(functional_paths(tmp_path, "done"))
    try:
        enqueue_generation(queue, ((evidence, specs("ACTIVITY")),))
        _rpc, hydrated = hydrate(queue, (evidence,))
        first = process(hydrated.hydrated_transactions, queue, stores)
        second = process(hydrated.hydrated_transactions, queue, stores)
        assert first.obligations_done == 1
        assert second.obligations_attempted == second.obligations_done == 0
        assert stores[0].count_observations(
            chain=CHAIN, wallet_address=A) == 1
    finally:
        queue.close()
        close_all(stores)


def test_shared_signature_completes_obligations_independently_across_restart(
        tmp_path):
    evidence = seed_evidence()
    queue_path = tmp_path / "shared-work.sqlite"
    paths = functional_paths(tmp_path, "shared")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        enqueue_generation(
            queue, ((evidence, specs("ACTIVITY", "SEED_TRADE")),))
        rpc, hydrated = hydrate(queue, (evidence,))
        assert len(rpc.calls) == 1

        def crash_before_seed(obligation, _evidence):
            if obligation.kind == "SEED_TRADE":
                raise SimulatedCrash()

        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None, lineage_store=None,
                before_effect_callback=crash_before_seed)
        states = {row.kind: row.state for row in queue.list_obligations()}
        assert states == {"ACTIVITY": "DONE", "SEED_TRADE": "PENDING"}
        assert stores[1].count() == 0
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        refetch_rpc, refetched = hydrate(
            queue, (evidence,), rehydrate=True)
        assert len(refetch_rpc.calls) == 1
        assert len(refetched.hydrated_transactions) == 1
        assert len(refetched.hydrated_transactions[0].obligation_ids) == 1
        result = process(
            refetched.hydrated_transactions, queue, stores,
            market_watch_store=None, lineage_store=None)
        assert result.seed_processed == result.obligations_done == 1
        assert stores[1].count() == 1
        assert {row.kind: row.state for row in queue.list_obligations()} == {
            "ACTIVITY": "DONE", "SEED_TRADE": "DONE"}
    finally:
        queue.close()
        close_all(stores)


def test_shared_seed_and_lineage_signature_complete_independently(tmp_path):
    evidence = seed_evidence(7, target=-50, quote=40)
    queue_path = tmp_path / "seed-lineage-work.sqlite"
    paths = functional_paths(tmp_path, "seed-lineage")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        watch = prepare_root(stores)
        enqueue_generation(
            queue, ((evidence, specs(
                "SEED_TRADE", "LINEAGE", lineage_id=watch.lineage_id)),))
        rpc, hydrated = hydrate(queue, (evidence,))
        assert len(rpc.calls) == 1

        def crash_before_lineage(obligation, _evidence):
            if obligation.kind == "LINEAGE":
                raise SimulatedCrash()

        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None,
                before_effect_callback=crash_before_lineage)
        assert {row.kind: row.state for row in queue.list_obligations()} == {
            "SEED_TRADE": "DONE", "LINEAGE": "PENDING"}
        assert stores[1].count() == 2  # root plus the shared SELL
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        refetch_rpc, refetched = hydrate(
            queue, (evidence,), rehydrate=True)
        assert len(refetch_rpc.calls) == 1
        assert refetched.shared_signature_hits == 0
        result = process(
            refetched.hydrated_transactions, queue, stores,
            market_watch_store=None)
        assert result.lineage_processed == result.obligations_done == 1
        assert result.replayed_effects >= 1
        assert stores[1].count() == 2
        assert all(row.state == "DONE" for row in queue.list_obligations())
    finally:
        queue.close()
        close_all(stores)


def test_hydrated_marker_without_payload_requires_explicit_refetch(tmp_path):
    evidence = seed_evidence()
    queue_path = tmp_path / "refetch-work.sqlite"
    queue = WalletRpcCatchupStoreV1(queue_path)
    try:
        enqueue_generation(queue, ((evidence, specs("ACTIVITY")),))
        first_rpc, first = hydrate(queue, (evidence,))
        assert len(first_rpc.calls) == len(first.hydrated_transactions) == 1
    finally:
        queue.close()

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(functional_paths(tmp_path, "refetch"))
    try:
        skipped_rpc, skipped = hydrate(queue, (evidence,))
        assert skipped_rpc.calls == []
        assert skipped.hydrated_transactions == ()
        refetch_rpc, refetched = hydrate(queue, (evidence,), rehydrate=True)
        assert len(refetch_rpc.calls) == len(refetched.hydrated_transactions) == 1
        result = process(refetched.hydrated_transactions, queue, stores)
        assert result.obligations_done == result.observations_written == 1
    finally:
        queue.close()
        close_all(stores)


def test_observation_uses_hydration_time_not_block_or_processing_time(tmp_path):
    evidence = seed_evidence()
    hydration_clock = Clock("2026-09-23T10:00:20.000000Z")
    processing_clock = Clock("2026-09-23T10:00:40.000000Z")
    queue = WalletRpcCatchupStoreV1(tmp_path / "timestamp-work.sqlite")
    stores = open_functional(functional_paths(tmp_path, "timestamp"))
    try:
        enqueue_generation(queue, ((evidence, specs("ACTIVITY")),))
        _rpc, hydrated = hydrate(queue, (evidence,), now=hydration_clock)
        process(
            hydrated.hydrated_transactions, queue, stores,
            now=processing_clock)
        observation = stores[0].list_observations(
            chain=CHAIN, wallet_address=A)[0]
        assert observation.block_timestamp_utc == evidence.block_time_utc
        assert observation.observed_at_utc == hydration_clock()
        assert observation.observed_at_utc != processing_clock()
    finally:
        queue.close()
        close_all(stores)


class FailingWatchStore:
    def get_by_asset(self, **_kwargs):
        raise sqlite3.OperationalError("database is locked")


def test_functional_transient_error_retries_without_losing_effects(tmp_path):
    evidence = seed_evidence()
    clock = Clock()
    queue = WalletRpcCatchupStoreV1(tmp_path / "retry-work.sqlite")
    stores = open_functional(functional_paths(tmp_path, "retry"))
    try:
        enqueue_generation(queue, ((evidence, specs("SEED_TRADE")),))
        _rpc, hydrated = hydrate(queue, (evidence,), now=clock)
        failed = process_wallet_rpc_hydrated_once(
            hydrated.hydrated_transactions, queue,
            activity_store=stores[0], trade_store=stores[1],
            transfer_store=stores[2], lineage_store=None,
            market_watch_store=FailingWatchStore(),
            quote_policy=quote_policy(), now=clock,
            retry_policy=WalletRpcFunctionalRetryPolicyV1(1, 4))
        assert failed.obligations_retry == failed.functional_errors == 1
        assert queue.list_obligations()[0].state == "RETRY_WAIT"
        assert stores[1].count() == 1
        assert not queue.generation_can_advance(
            queue.list_obligations()[0].generation_id)

        clock.advance(1)
        recovered = process(
            hydrated.hydrated_transactions, queue, stores,
            lineage_store=None, now=clock,
            retry_policy=WalletRpcFunctionalRetryPolicyV1(1, 4))
        assert recovered.obligations_done == 1
        assert recovered.replayed_effects >= 1
        assert stores[1].count() == 1
    finally:
        queue.close()
        close_all(stores)


class CrashAfterRootStore:
    def __init__(self, inner):
        self.inner = inner

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def register_root_buy(self, trade, **kwargs):
        kwargs = dict(kwargs)
        kwargs["root_balance"] = None
        self.inner.register_root_buy(trade, **kwargs)
        raise SimulatedCrash()


class CrashAfterChildStore:
    def __init__(self, inner):
        self.inner = inner

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def add_child(self, lineage_id, **kwargs):
        self.inner.add_child(lineage_id, **kwargs)
        raise SimulatedCrash()


def test_replay_repairs_root_balance_after_crash_between_lineage_commits(
        tmp_path):
    evidence = seed_evidence()
    queue_path = tmp_path / "root-balance-work.sqlite"
    paths = functional_paths(tmp_path, "root-balance")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        enqueue_generation(queue, ((evidence, specs("SEED_TRADE")),))
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None,
                lineage_store=CrashAfterRootStore(stores[3]))
        assert len(stores[3].list_lineages()) == 1
        assert len(stores[3].list_wallets()) == 1
        assert stores[3].list_balances() == ()
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        result = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        assert result.obligations_done == 1
        assert len(stores[3].list_lineages()) == 1
        assert len(stores[3].list_wallets()) == 1
        assert len(stores[3].list_balances()) == 1
    finally:
        queue.close()
        close_all(stores)


def test_replay_repairs_child_balance_after_crash_between_lineage_commits(
        tmp_path):
    evidence = transfer_evidence()
    queue_path = tmp_path / "child-balance-work.sqlite"
    paths = functional_paths(tmp_path, "child-balance")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        watch = prepare_root(stores)
        enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id=watch.lineage_id)),),
            purpose="LINEAGE_LIVE")
        _rpc, hydrated = hydrate(queue, (evidence,))
        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None,
                lineage_store=CrashAfterChildStore(stores[3]))
        assert len(stores[3].list_wallets()) == 2
        assert len(stores[3].list_balances(watch.lineage_id)) == 1
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        result = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None)
        assert result.obligations_done == 1
        assert len(stores[3].list_wallets()) == 2
        assert len(stores[3].list_balances(watch.lineage_id)) == 2
    finally:
        queue.close()
        close_all(stores)


def test_deterministic_lineage_scope_contradiction_blocks_generation(tmp_path):
    evidence = transfer_evidence()
    queue = WalletRpcCatchupStoreV1(tmp_path / "blocked-work.sqlite")
    stores = open_functional(functional_paths(tmp_path, "blocked"))
    try:
        enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id="missing-lineage")),),
            purpose="LINEAGE_LIVE")
        _rpc, hydrated = hydrate(queue, (evidence,))
        result = process(hydrated.hydrated_transactions, queue, stores)
        obligation = queue.list_obligations()[0]
        generation = queue.get_generation(obligation.generation_id)
        assert result.obligations_blocked == result.functional_errors == 1
        assert obligation.state == "BLOCKED"
        assert generation.state == "BLOCKED"
        assert not queue.generation_can_advance(generation.generation_id)
    finally:
        queue.close()
        close_all(stores)


def test_lineage_processing_cannot_overtake_pending_predecessor(tmp_path):
    older = transfer_evidence(20, amount=600, slot=110, second=10)
    newer = transfer_evidence(21, amount=500, slot=120, second=20)
    queue = WalletRpcCatchupStoreV1(tmp_path / "order-work.sqlite")
    stores = open_functional(functional_paths(tmp_path, "order"))
    try:
        watch = prepare_root(stores)
        obligation_specs = specs("LINEAGE", lineage_id=watch.lineage_id)
        enqueue_generation(
            queue,
            ((newer, obligation_specs), (older, obligation_specs)),
            purpose="LINEAGE_LIVE")
        obligations = {row.signature: row for row in queue.list_obligations()}
        newer_row = obligations[newer.signature]
        older_row = obligations[older.signature]
        newer_hydrated = WalletRpcHydratedTransactionV1(
            CHAIN, "confirmed", newer.signature, newer.slot, "BACKLOG",
            (newer_row.obligation_id,), (A,), newer, NOW)
        deferred = process((newer_hydrated,), queue, stores)
        assert deferred.obligations_deferred == 1
        assert queue.get_obligation(newer_row.obligation_id).state == "PENDING"
        assert stores[2].count() == 0

        older_hydrated = WalletRpcHydratedTransactionV1(
            CHAIN, "confirmed", older.signature, older.slot, "BACKLOG",
            (older_row.obligation_id,), (A,), older, NOW)
        first = process((older_hydrated,), queue, stores)
        second = process((newer_hydrated,), queue, stores)
        assert first.obligations_done == second.obligations_done == 1
        assert stores[2].count() == 2
        assert queue.generation_can_advance(older_row.generation_id)
    finally:
        queue.close()
        close_all(stores)


def test_expired_lineage_drains_admitted_transfer_but_records_post_expiry_noop(
        tmp_path):
    before = transfer_evidence(40, amount=400, slot=110, second=10)
    after = replace(
        transfer_evidence(41, amount=300, slot=120, second=20),
        block_time_utc="2026-09-24T10:00:02.000000Z")
    queue = WalletRpcCatchupStoreV1(tmp_path / "expiry-scope-work.sqlite")
    stores = open_functional(functional_paths(tmp_path, "expiry-scope"))
    try:
        watch = prepare_root(stores)
        obligation_specs = specs("LINEAGE", lineage_id=watch.lineage_id)
        enqueue_generation(
            queue, ((after, obligation_specs), (before, obligation_specs)),
            purpose="LINEAGE_LIVE")
        assert stores[3].expire("2026-09-25T10:00:00.000000Z") == 1

        _rpc, first_hydration = hydrate(queue, (before, after))
        first = process(
            first_hydration.hydrated_transactions, queue, stores,
            market_watch_store=None,
            now=lambda: "2026-09-25T10:00:00.000000Z")
        assert first.obligations_done == first.transfers_written == 1

        _rpc, second_hydration = hydrate(queue, (before, after))
        second = process(
            second_hydration.hydrated_transactions, queue, stores,
            market_watch_store=None,
            now=lambda: "2026-09-25T10:00:01.000000Z")
        assert second.obligations_done == 1
        assert second.transfers_written == 0
        assert second.obligation_results[0].functional_status == \
            "LINEAGE_AFTER_EXPIRY"
        assert stores[2].count() == 1
        assert stores[3].get_wallet(watch.lineage_id, B).state == "EXPIRED"
        completions = {
            item.signature: item.completion_code
            for item in queue.list_obligations()}
        assert completions == {
            before.signature: "PROCESSED",
            after.signature: "LINEAGE_AFTER_EXPIRY",
        }
        assert queue.generation_can_advance(
            queue.list_obligations()[0].generation_id)
    finally:
        queue.close()
        close_all(stores)


def test_crash_during_expired_lineage_drain_replays_effects_before_done(
        tmp_path):
    evidence = transfer_evidence(42, amount=400, slot=110, second=10)
    queue_path = tmp_path / "expiry-crash-work.sqlite"
    paths = functional_paths(tmp_path, "expiry-crash")
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        watch = prepare_root(stores)
        enqueue_generation(
            queue, ((evidence, specs(
                "LINEAGE", lineage_id=watch.lineage_id)),),
            purpose="LINEAGE_LIVE")
        stores[3].expire("2026-09-25T10:00:00.000000Z")
        _rpc, hydrated = hydrate(queue, (evidence,))

        def crash_after_effect(_obligation, _evidence):
            raise SimulatedCrash()

        with pytest.raises(SimulatedCrash):
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None,
                before_done_callback=crash_after_effect,
                now=lambda: "2026-09-25T10:00:00.000000Z")
        assert stores[2].count() == 1
        assert stores[3].get_wallet(watch.lineage_id, B).state == "EXPIRED"
        assert queue.list_obligations()[0].state == "PENDING"
    finally:
        queue.close()
        close_all(stores)

    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        _rpc, hydrated = hydrate(queue, (evidence,), rehydrate=True)
        replay = process(
            hydrated.hydrated_transactions, queue, stores,
            market_watch_store=None,
            now=lambda: "2026-09-25T10:00:01.000000Z")
        obligation = queue.list_obligations()[0]
        assert replay.obligations_done == 1
        assert replay.replayed_effects >= 1
        assert obligation.state == "DONE"
        assert obligation.completion_code == "PROCESSED"
        assert stores[2].count() == 1
        assert len(stores[3].list_wallets()) == 2
        required = queue.required_functional_receipts(
            obligation_id=obligation.obligation_id)
        assert {receipt.effect_kind for receipt in required} >= {
            "CANONICAL_TRANSFER", "LINEAGE_MEMBER", "LINEAGE_BALANCE"}
        assert queue.validate_required_functional_receipts(
            functional_store_mapping(stores),
            generation_id=obligation.generation_id) == required
    finally:
        queue.close()
        close_all(stores)


def test_later_lineage_generation_with_lower_slot_is_durably_blocked(tmp_path):
    first = transfer_evidence(50, amount=100, slot=100, second=10)
    regressed = transfer_evidence(51, amount=100, slot=90, second=20)
    queue = WalletRpcCatchupStoreV1(tmp_path / "slot-regression.sqlite")
    stores = open_functional(functional_paths(tmp_path, "slot-regression"))
    try:
        watch = prepare_root(stores)
        stream = queue.create_stream(
            chain=CHAIN, wallet_address=A, commitment="confirmed",
            purpose="LINEAGE_LIVE", scope_key=watch.lineage_id,
            now_utc=NOW, processed_high_signature=b58(999_999),
            processed_high_slot=1)
        obligation_specs = specs("LINEAGE", lineage_id=watch.lineage_id)
        generations = []
        for row in (first, regressed):
            generation = queue.open_generation(stream.stream_id, now_utc=NOW)
            queue.enqueue_discovery_page(
                generation.generation_id,
                (WalletRpcDiscoveredSignatureV1(
                    row.signature, row.slot, obligations=obligation_specs),),
                page_before_signature=None,
                next_before_signature=row.signature, now_utc=NOW)
            queue.seal_generation(
                generation.generation_id, reason="LOW_BOUNDARY_REACHED",
                proof=WalletRpcBoundaryProofV1(
                    "EMPTY_UNTIL_RESPONSE", "PROVIDER_ASSUMED"),
                now_utc=NOW)
            generations.append(generation)

        rpc, hydrated = hydrate(queue, (first, regressed))
        assert [call[0] for call in rpc.calls] == [first.signature]
        assert len(hydrated.hydrated_transactions) == 1
        assert queue.get_generation(generations[0].generation_id).state == \
            "SEALED"
        assert queue.get_generation(generations[1].generation_id).state == \
            "BLOCKED"
        blocked = queue.list_obligations(
            generation_id=generations[1].generation_id)[0]
        assert blocked.state == "BLOCKED"
        assert blocked.last_error_code == "LINEAGE_DURABLE_SLOT_REGRESSION"
    finally:
        queue.close()
        close_all(stores)


def test_expired_admitted_lineage_trade_matches_immediate_market_watch_effects(
        tmp_path):
    evidence = replace(
        seed_evidence(60, target=-50, quote=40),
        block_time_utc=ts(20))

    def run(prefix, *, expire_before_processing):
        queue = WalletRpcCatchupStoreV1(tmp_path / f"{prefix}-work.sqlite")
        stores = open_functional(functional_paths(tmp_path, prefix))
        try:
            watch = prepare_root(stores)
            enqueue_generation(
                queue, ((evidence, specs(
                    "LINEAGE", lineage_id=watch.lineage_id)),),
                purpose="LINEAGE_LIVE", now=ts(30))
            if expire_before_processing:
                stores[3].expire("2026-09-25T10:00:00.000000Z")
            _rpc, hydrated = hydrate(queue, (evidence,))
            result = process(
                hydrated.hydrated_transactions, queue, stores,
                now=(lambda: "2026-09-25T10:00:00.000000Z")
                if expire_before_processing else (lambda: ts(30)))
            if not expire_before_processing:
                stores[3].expire("2026-09-25T10:00:00.000000Z")
            assert result.obligations_done == 1
            assert queue.list_obligations()[0].completion_code == "PROCESSED"
            state = snapshot(stores)
            assert state["watches"]
            assert state["triggers"]
            return state
        finally:
            queue.close()
            close_all(stores)

    immediate = run("lineage-watch-immediate", expire_before_processing=False)
    delayed = run("lineage-watch-delayed", expire_before_processing=True)
    assert delayed == immediate


def run_seed_universe(tmp_path, prefix, *, restart_each=False):
    queue_path = tmp_path / f"{prefix}-work.sqlite"
    paths = functional_paths(tmp_path, prefix)
    evidence = (
        seed_evidence(31, target=50, quote=-40),
        seed_evidence(32, target=-25, quote=20),
        seed_evidence(33, target=75, quote=-60),
    )
    queue = WalletRpcCatchupStoreV1(queue_path)
    stores = open_functional(paths)
    try:
        obligation_specs = specs("ACTIVITY", "SEED_TRADE")
        enqueue_generation(
            queue, tuple((item, obligation_specs)
                         for item in reversed(evidence)))
        if not restart_each:
            rpc = Rpc(evidence)
            hydrated = hydrate_wallet_rpc_once(
                rpc, queue,
                budget=WalletRpcHydrationBudgetV1(3, 3, 3, 0),
                now=lambda: NOW)
            process(
                hydrated.hydrated_transactions, queue, stores,
                market_watch_store=None, lineage_store=None)
        else:
            for _ in evidence:
                rpc = Rpc(evidence)
                hydrated = hydrate_wallet_rpc_once(
                    rpc, queue,
                    budget=WalletRpcHydrationBudgetV1(1, 1, 1, 0),
                    now=lambda: NOW)
                assert len(hydrated.hydrated_transactions) == 1
                process(
                    hydrated.hydrated_transactions, queue, stores,
                    market_watch_store=None, lineage_store=None)
                queue.close()
                close_all(stores)
                queue = WalletRpcCatchupStoreV1(queue_path)
                stores = open_functional(paths)
        state = snapshot(stores)
        assert all(row.state == "DONE" for row in queue.list_obligations())
        return state
    finally:
        queue.close()
        close_all(stores)


def test_many_restarts_have_same_final_functional_state_as_continuous(tmp_path):
    continuous = run_seed_universe(tmp_path, "continuous")
    restarted = run_seed_universe(tmp_path, "restarted", restart_each=True)
    assert restarted == continuous


def test_v64_component_has_no_discovery_rpc_or_cursor_projection():
    source = (ROOT / "src/m3m3/ingestion/solana/"
              "wallet_rpc_processing_v1.py").read_text().lower()
    for forbidden in (
            "get_transaction(", "get_signatures_for_address(",
            "poll_solana_live_trades_once", "poll_live_lineages_once",
            "append_batch_and_advance", "commit_generation("):
        assert forbidden not in source
