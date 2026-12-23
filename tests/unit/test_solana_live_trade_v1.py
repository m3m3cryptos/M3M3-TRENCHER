"""Offline tests for conservative live Solana trade detection V1."""
from dataclasses import replace
from decimal import localcontext
import json
from pathlib import Path

import pytest

from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import CHAIN, SolanaLamportDeltaV1, SolanaTokenDeltaV1
from m3m3.events.solana_wallet_trade_v1 import SolanaAssetReferenceV1
from m3m3.ingestion.solana.live_trade_v1 import (
    detect_solana_live_trade, poll_solana_live_trades_once,
)
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import (
    SolanaSignatureInfoV1, observe_solana_wallet_activity,
    poll_solana_wallet_activity_once,
)
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
WALLET = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
OTHER_WALLET = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
ACCOUNT1 = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
ACCOUNT2 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
ACCOUNT3 = "8opHzTAnfzRpPEx21XtnrVTX28YQuCpAjcn1PczScKh"
MINT1 = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
MINT2 = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
MINT3 = "So11111111111111111111111111111111111111112"
NOW = "2026-09-17T10:00:00.000000Z"


def base58(value):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(value, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(value) - len(value.lstrip(b"\0"))) + encoded


def signature(number):
    return base58(number.to_bytes(64, "big"))


def token_delta(index, account, mint, delta, *, wallet=WALLET, decimals=6):
    pre, post = (100, 100 + delta) if delta >= 0 else (100 - delta, 100)
    return SolanaTokenDeltaV1(
        index, account, mint, wallet, wallet, pre, post, delta, decimals,
        "INCREASE" if delta > 0 else "DECREASE" if delta < 0 else "ZERO",
        "PERSISTING", "CONSISTENT")


def evidence(number=1, *, target=50, quote=-40, extra=None, failed=False,
             wallet=WALLET, native=None, block_time_utc=None):
    base = parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier=f"synthetic:{number}")
    deltas = [
        token_delta(1, ACCOUNT1, MINT1, target, wallet=wallet),
        token_delta(2, ACCOUNT2, MINT2, quote, wallet=wallet),
    ]
    if extra is not None:
        deltas.append(token_delta(5, ACCOUNT3, MINT3, extra, wallet=wallet))
    changes = {
        "signature": signature(number), "slot": 100 + number,
        "token_deltas": tuple(deltas), "outer_instructions": (),
        "inner_instructions": (),
    }
    if block_time_utc is not None:
        changes["block_time_utc"] = block_time_utc
    if failed:
        changes.update(success=False, error={"InstructionError": [0, "Custom"]})
    if native is not None:
        raw = native - base.fee_lamports
        payer = SolanaLamportDeltaV1(
            0, WALLET, 1_000_000_000, 1_000_000_000 + raw, raw, native)
        changes["lamport_deltas"] = (payer,) + base.lamport_deltas[1:]
        changes["token_deltas"] = (
            token_delta(1, ACCOUNT1, MINT1, target, wallet=wallet),)
    return replace(base, **changes)


def observation(value, wallet=WALLET):
    return observe_solana_wallet_activity(
        value, wallet, commitment="confirmed", observed_at_utc=NOW)


def usdc_policy(**kwargs):
    return SolanaTradeDetectionPolicyV1.create(spl_mints=(MINT2,), **kwargs)


class FakeRpc:
    def __init__(self, rows, evidence_by_signature):
        self.rows = tuple(rows)
        self.evidence = evidence_by_signature
        self.signature_calls = 0
        self.transaction_calls = []

    def get_signatures_for_address(self, wallet, **config):
        self.signature_calls += 1
        return self.rows

    def get_transaction(self, requested, **config):
        self.transaction_calls.append(requested)
        return self.evidence[requested]


def info(value):
    return SolanaSignatureInfoV1(
        value.signature, value.slot, None, None, 1700000000, "confirmed")


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values():
            assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            assert_no_float(item)
    else:
        assert not isinstance(value, float)


@pytest.mark.parametrize("target,quote,expected", [
    (50, -40, "BUY"), (-50, 40, "SELL"),
])
def test_exactly_one_spl_quote_and_target_delegates_direction_to_classifier(
        target, quote, expected):
    source = evidence(target=target, quote=quote)
    result, classification, canonical = detect_solana_live_trade(
        source, observation(source), usdc_policy())
    assert result.status == "TRADE" and result.classification == expected
    assert result.target_asset == SolanaAssetReferenceV1.spl(MINT1)
    assert result.quote_asset == SolanaAssetReferenceV1.spl(MINT2)
    assert classification.classification == expected
    assert canonical.trade_type == expected


def test_configured_quote_absent_is_no_candidate():
    source = replace(evidence(), token_deltas=(token_delta(1, ACCOUNT1, MINT1, 50),))
    result, classification, canonical = detect_solana_live_trade(
        source, observation(source), usdc_policy())
    assert result.status == "NO_CANDIDATE"
    assert "NO_CONFIGURED_QUOTE_DELTA" in result.reason_codes
    assert classification is canonical is None


def test_multiple_configured_quotes_are_ambiguous():
    source = evidence(extra=-5)
    policy = SolanaTradeDetectionPolicyV1.create(spl_mints=(MINT2, MINT3))
    result, _, canonical = detect_solana_live_trade(
        source, observation(source), policy)
    assert result.status == "AMBIGUOUS"
    assert "MULTIPLE_CONFIGURED_QUOTE_DELTAS" in result.reason_codes
    assert canonical is None


def test_multiple_non_quote_targets_are_ambiguous():
    source = evidence(extra=5)
    result, _, canonical = detect_solana_live_trade(
        source, observation(source), usdc_policy())
    assert result.status == "AMBIGUOUS"
    assert "MULTIPLE_NON_QUOTE_ASSET_DELTAS" in result.reason_codes
    assert canonical is None


def test_one_quote_asset_only_is_not_a_trade():
    source = replace(evidence(), token_deltas=(token_delta(2, ACCOUNT2, MINT2, -40),))
    result, _, canonical = detect_solana_live_trade(
        source, observation(source), usdc_policy())
    assert result.status == "NO_CANDIDATE"
    assert "NO_NON_QUOTE_ASSET_DELTA" in result.reason_codes
    assert canonical is None


def test_failed_transaction_and_wallet_not_signer_are_gated_before_classification():
    failed = evidence(failed=True)
    result, classification, canonical = detect_solana_live_trade(
        failed, observation(failed), usdc_policy())
    assert result.status == "FAILED_TRANSACTION"
    assert classification is canonical is None
    nonsigner = evidence(wallet=OTHER_WALLET)
    result, classification, canonical = detect_solana_live_trade(
        nonsigner, observation(nonsigner, OTHER_WALLET), usdc_policy())
    assert result.status == "WALLET_NOT_SIGNER"
    assert classification is canonical is None
    relaxed = SolanaTradeDetectionPolicyV1.create(
        spl_mints=(MINT2,), require_wallet_signer=False)
    result, classification, canonical = detect_solana_live_trade(
        nonsigner, observation(nonsigner, OTHER_WALLET), relaxed)
    assert result.status == "TRADE" and classification.classification == "BUY"
    assert canonical.wallet_address == OTHER_WALLET


@pytest.mark.parametrize("native,target,expected", [
    (-1000, 50, "BUY"), (1000, -50, "SELL"),
])
def test_native_quote_buy_and_sell(native, target, expected):
    source = evidence(native=native, target=target)
    policy = SolanaTradeDetectionPolicyV1.create(include_native=True)
    result, _, canonical = detect_solana_live_trade(
        source, observation(source), policy)
    assert result.status == "TRADE" and result.classification == expected
    assert result.quote_asset == SolanaAssetReferenceV1.native()
    assert canonical.quote.raw_amount == abs(native)


def test_classifier_unknown_is_propagated_without_canonical_trade():
    source = evidence(target=50, quote=40)
    result, classification, canonical = detect_solana_live_trade(
        source, observation(source), usdc_policy())
    assert result.status == "CLASSIFIER_UNKNOWN"
    assert result.classification == classification.classification == "UNKNOWN"
    assert "ASSET_DELTAS_HAVE_SAME_SIGN" in result.reason_codes
    assert result.canonical_trade_event_id is None and canonical is None


def test_detection_id_output_and_canonical_decimals_are_deterministic_without_floats():
    source = evidence(target=79803346560, quote=-4162261)
    with localcontext() as context:
        context.prec = 5
        first, _, trade = detect_solana_live_trade(
            source, observation(source), usdc_policy())
        second, _, _ = detect_solana_live_trade(
            source, observation(source), usdc_policy())
    assert first.detection_id == second.detection_id
    assert trade.target.to_dict()["amount"] == "79803.346560"
    assert trade.quote.to_dict()["amount"] == "4.162261"
    assert_no_float(first.to_dict())
    assert_no_float(trade.to_dict())


def test_canonical_store_is_idempotent_and_supports_required_queries(tmp_path):
    source = evidence()
    _, _, trade = detect_solana_live_trade(source, observation(source), usdc_policy())
    with CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as store:
        assert store.append(trade) == store.append(trade) == trade.event_id
        assert store.count() == 1
        filters = (
            {"wallet": WALLET}, {"target_kind": "TOKEN", "target_identifier": MINT1},
            {"chain": CHAIN}, {"tx_hash": source.signature},
            {"trade_type": "BUY"},
            {"start": "2023-11-14T22:13:20Z", "end": "2023-11-14T22:13:21Z"},
        )
        assert all(store.query(**values) == [trade] for values in filters)


def test_integrated_batch_is_chronological_and_calls_get_transaction_once_each(tmp_path):
    older, newer = evidence(1), evidence(2, target=-50, quote=40)
    rpc = FakeRpc([info(newer), info(older)], {
        older.signature: older, newer.signature: newer})
    with (SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite3") as activity_store,
          CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as trade_store):
        result = poll_solana_live_trades_once(
            rpc, activity_store, trade_store, wallet=WALLET,
            policy=usdc_policy(), backfill_limit=2, now=lambda: NOW)
        assert rpc.transaction_calls == [older.signature, newer.signature]
        assert result.get_transaction_calls == 2
        assert [item.signature for item in result.detections] == [
            older.signature, newer.signature]
        assert [item.tx_hash for item in trade_store.query()] == [
            older.signature, newer.signature]


class FailingTradeStore:
    def __init__(self, store):
        self.store, self.calls = store, 0
    def append(self, trade):
        self.calls += 1
        if self.calls == 2:
            raise sqlite_failure("synthetic trade persistence failure")
        return self.store.append(trade)


class sqlite_failure(Exception):
    pass


def test_partial_trade_persistence_keeps_safe_progress_and_retry_is_idempotent(tmp_path):
    older, newer = evidence(1), evidence(2, target=-50, quote=40)
    rows = [info(newer), info(older)]
    mapping = {older.signature: older, newer.signature: newer}
    activity_path, trade_path = tmp_path / "activity.sqlite3", tmp_path / "trades.sqlite3"
    with (SolanaWalletActivityStoreV1(activity_path) as activity_store,
          CanonicalWalletTradeStoreV1(trade_path) as trade_store):
        with pytest.raises(sqlite_failure):
            poll_solana_live_trades_once(
                FakeRpc(rows, mapping), activity_store, FailingTradeStore(trade_store),
                wallet=WALLET, policy=usdc_policy(), backfill_limit=2,
                now=lambda: NOW)
        assert trade_store.count() == 1
        assert activity_store.get_cursor(
            chain=CHAIN, wallet_address=WALLET, commitment="confirmed") is None
        assert activity_store.count_observations(
            chain=CHAIN, wallet_address=WALLET) == 1

    retry_rpc = FakeRpc(rows, mapping)
    with (SolanaWalletActivityStoreV1(activity_path) as activity_store,
          CanonicalWalletTradeStoreV1(trade_path) as trade_store):
        result = poll_solana_live_trades_once(
            retry_rpc, activity_store, trade_store, wallet=WALLET,
            policy=usdc_policy(), backfill_limit=2, now=lambda: NOW)
        assert result.cursor.newest_seen_signature == newer.signature
        assert trade_store.count() == 2
        assert activity_store.count_observations(
            chain=CHAIN, wallet_address=WALLET) == 2
        assert result.get_transaction_calls == 1
        assert retry_rpc.transaction_calls == [newer.signature]


def test_second_run_is_idempotent_and_activity_only_mode_remains_unchanged(tmp_path):
    source = evidence()
    rows, mapping = [info(source)], {source.signature: source}
    activity_path, trade_path = tmp_path / "activity.sqlite3", tmp_path / "trades.sqlite3"
    with (SolanaWalletActivityStoreV1(activity_path) as activity_store,
          CanonicalWalletTradeStoreV1(trade_path) as trade_store):
        poll_solana_live_trades_once(
            FakeRpc(rows, mapping), activity_store, trade_store, wallet=WALLET,
            policy=usdc_policy(), backfill_limit=1, now=lambda: NOW)
        second_rpc = FakeRpc([], mapping)
        second = poll_solana_live_trades_once(
            second_rpc, activity_store, trade_store, wallet=WALLET,
            policy=usdc_policy(), backfill_limit=1, now=lambda: NOW)
        assert second.signatures_discovered == second.get_transaction_calls == 0
        assert second.canonical_trades == () and trade_store.count() == 1
    activity_only_rpc = FakeRpc(rows, mapping)
    with SolanaWalletActivityStoreV1(tmp_path / "activity-only.sqlite3") as store:
        result = poll_solana_wallet_activity_once(
            activity_only_rpc, store, wallet=WALLET,
            backfill_limit=1, now=lambda: NOW)
        assert len(result.observations) == 1
        assert activity_only_rpc.transaction_calls == [source.signature]


def test_live_trade_can_register_targeted_watch_after_trade_persistence(tmp_path):
    source = evidence(block_time_utc=NOW)
    with (SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite3") as activity_store,
          CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as trade_store,
          TargetedMarketWatchStoreV1(tmp_path / "watches.sqlite3") as watch_store):
        result = poll_solana_live_trades_once(
            FakeRpc([info(source)], {source.signature: source}),
            activity_store, trade_store, wallet=WALLET, policy=usdc_policy(),
            backfill_limit=1, now=lambda: NOW, market_watch_store=watch_store)
        assert result.market_watch_errors == ()
        watches = watch_store.list_watches()
        assert len(watches) == 1
        assert watches[0].asset.identifier == MINT1
        assert watches[0].trigger_id == result.canonical_trades[0].event_id


def test_stale_backfill_trade_does_not_create_market_watch(tmp_path):
    source = evidence()
    with (SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite3") as activity_store,
          CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as trade_store,
          TargetedMarketWatchStoreV1(tmp_path / "watches.sqlite3") as watch_store):
        result = poll_solana_live_trades_once(
            FakeRpc([info(source)], {source.signature: source}),
            activity_store, trade_store, wallet=WALLET, policy=usdc_policy(),
            backfill_limit=1, now=lambda: NOW, market_watch_store=watch_store)
        assert len(result.canonical_trades) == 1
        assert result.market_watch_errors == ()
        assert watch_store.list_watches() == ()


class FailingWatchStore:
    def get_by_asset(self, **kwargs):
        raise RuntimeError("synthetic registry failure")


def test_watch_registry_failure_does_not_roll_back_canonical_trade(tmp_path):
    source = evidence(block_time_utc=NOW)
    with (SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite3") as activity_store,
          CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as trade_store):
        result = poll_solana_live_trades_once(
            FakeRpc([info(source)], {source.signature: source}),
            activity_store, trade_store, wallet=WALLET, policy=usdc_policy(),
            backfill_limit=1, now=lambda: NOW,
            market_watch_store=FailingWatchStore())
        assert trade_store.count() == 1
        assert len(result.canonical_trades) == 1
        assert result.market_watch_errors == (
            f"MARKET_WATCH_REGISTRATION_FAILED:{result.canonical_trades[0].event_id}",)


def test_omitted_watch_store_preserves_serialized_result_shape(tmp_path):
    source = evidence()
    with (SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite3") as activity_store,
          CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as trade_store):
        result = poll_solana_live_trades_once(
            FakeRpc([info(source)], {source.signature: source}),
            activity_store, trade_store, wallet=WALLET, policy=usdc_policy(),
            backfill_limit=1, now=lambda: NOW)
        assert "market_watch_errors" not in result.to_dict()
        assert "lineage_watch_errors" not in result.to_dict()


def test_live_buy_registers_lineage_after_trade_but_sell_does_not(tmp_path):
    buy, sell = evidence(1), evidence(2, target=-50, quote=40)
    with (SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite3") as activity_store,
          CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as trade_store,
          LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite3") as lineage_store):
        result = poll_solana_live_trades_once(
            FakeRpc([info(sell), info(buy)], {
                buy.signature: buy, sell.signature: sell}),
            activity_store, trade_store, wallet=WALLET, policy=usdc_policy(),
            backfill_limit=2, now=lambda: NOW,
            lineage_watch_store=lineage_store)
        assert len(result.canonical_trades) == 2
        assert len(lineage_store.list_lineages()) == 1
        assert lineage_store.list_lineages()[0].root_buy_event_id == \
            next(item.event_id for item in result.canonical_trades
                 if item.trade_type == "BUY")


class FailingLineageStore:
    def register_root_buy(self, trade, **kwargs):
        raise RuntimeError("synthetic lineage failure")


def test_lineage_registry_failure_does_not_invalidate_trade(tmp_path):
    source = evidence()
    with (SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite3") as activity_store,
          CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as trade_store):
        result = poll_solana_live_trades_once(
            FakeRpc([info(source)], {source.signature: source}),
            activity_store, trade_store, wallet=WALLET, policy=usdc_policy(),
            backfill_limit=1, now=lambda: NOW,
            lineage_watch_store=FailingLineageStore())
        assert trade_store.count() == 1
        assert result.lineage_watch_errors == (
            f"LINEAGE_WATCH_REGISTRATION_FAILED:{result.canonical_trades[0].event_id}",)


def test_policy_requires_explicit_unique_quote_assets():
    with pytest.raises(ValueError):
        SolanaTradeDetectionPolicyV1.create()
    with pytest.raises(ValueError):
        SolanaTradeDetectionPolicyV1((
            SolanaAssetReferenceV1.spl(MINT2),
            SolanaAssetReferenceV1.spl(MINT2)))
