"""Offline operational tests for Live Downstream Lineage Watch V1."""
from dataclasses import replace
from pathlib import Path

import pytest

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.events.downstream_token_flow_v1 import WalletAssetBalanceEvidenceV1
from m3m3.events.live_downstream_lineage_v1 import LiveLineagePollingPolicyV1
from m3m3.events.solana_live_trade_v1 import SolanaTradeDetectionPolicyV1
from m3m3.events.solana_transaction_v1 import (
    SolanaInstructionV1, SolanaLamportDeltaV1, SolanaTokenBalanceV1,
    SolanaTokenDeltaV1,
)
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import SolanaSignatureInfoV1
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.wallet_intelligence.downstream_token_flow_v1 import LineageWatchPolicyV1
from m3m3.wallet_intelligence.live_lineage_v1 import (
    _inbound_transfers, derive_pre_balance_evidence, detect_targeted_solana_trade,
    evaluate_live_lineage, poll_live_lineages_once,
)

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
C = "111111111111111111111111111111JE"
X = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
SA = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
DA = "SysvarRent111111111111111111111111111111111"
MINT = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TARGET = CanonicalAssetReferenceV1.token(MINT)


def b58(number, size=64):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    raw = number.to_bytes(size, "big"); n = int.from_bytes(raw, "big"); out = ""
    while n: n, r = divmod(n, 58); out = alphabet[r] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + out


def ts(second): return f"2026-09-18T00:00:{second:02d}.000000Z"


def root_buy(number=1, wallet=A, raw=1000):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        "solana:mainnet", b58(number), wallet, ts(1), "BUY",
        CanonicalAssetAmountV1.from_raw(TARGET, raw, 6),
        CanonicalAssetAmountV1.from_raw(CanonicalAssetReferenceV1.token(USDC), 20, 6),
        marker, marker, "fixture", marker)


def balance(wallet, raw, observed=0, marker="9"):
    return WalletAssetBalanceEvidenceV1(
        "solana:mainnet", wallet, TARGET, ts(observed), raw, 6,
        marker * 64, "fixture:balance")


def base():
    return parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier="fixture:getTransaction")


def delta(index, account, mint, owner, pre, post):
    raw = post - pre
    return SolanaTokenDeltaV1(
        index, account, mint, owner, owner, pre, post, raw, 6,
        "INCREASE" if raw > 0 else "DECREASE" if raw < 0 else "ZERO",
        "PERSISTING", "CONSISTENT")


def transfer_evidence(number, source=A, destination=B, amount=600, slot=110, second=10):
    instruction = SolanaInstructionV1(
        0, None, None, "spl-token", TOKEN_PROGRAM,
        {"type": "transferChecked", "info": {
            "source": SA, "destination": DA, "mint": MINT,
            "tokenAmount": {"amount": str(amount), "decimals": 6,
                            "uiAmountString": "0.000600"}}}, (), None)
    return replace(
        base(), signature=b58(number), slot=slot, block_time_utc=ts(second),
        token_deltas=(delta(1, SA, MINT, source, amount, 0),
                      delta(2, DA, MINT, destination, 0, amount)),
        pre_token_balances=(
            SolanaTokenBalanceV1(1, SA, MINT, source, TOKEN_PROGRAM, amount, 6),
            SolanaTokenBalanceV1(2, DA, MINT, destination, TOKEN_PROGRAM, 0, 6)),
        post_token_balances=(
            SolanaTokenBalanceV1(1, SA, MINT, source, TOKEN_PROGRAM, 0, 6),
            SolanaTokenBalanceV1(2, DA, MINT, destination, TOKEN_PROGRAM, amount, 6)),
        outer_instructions=(instruction,), inner_instructions=())


def trade_evidence(number, wallet=B, target=-200, quote=50, slot=120, second=20):
    return replace(
        base(), signature=b58(number), slot=slot, block_time_utc=ts(second),
        token_deltas=(delta(1, SA, MINT, wallet, 1000, 1000 + target),
                      delta(2, DA, USDC, wallet, 100, 100 + quote)),
        outer_instructions=(), inner_instructions=())


def native_sell_evidence(number, wallet=B, target=-40_020_000_000,
                         slot=130, second=30):
    original = base(); economic_native = 1_000_000
    raw_native = economic_native - original.fee_lamports
    keys = (replace(original.ordered_account_keys[0], address=wallet),
            *original.ordered_account_keys[1:])
    payer = SolanaLamportDeltaV1(
        0, wallet, 1_000_000_000, 1_000_000_000 + raw_native,
        raw_native, economic_native)
    return replace(
        original, signature=b58(number), slot=slot, block_time_utc=ts(second),
        ordered_account_keys=keys,
        signer_addresses=tuple(item.address for item in keys if item.signer),
        writable_addresses=tuple(item.address for item in keys if item.writable),
        fee_payer=wallet,
        pre_balances_lamports=(1_000_000_000, *original.pre_balances_lamports[1:]),
        post_balances_lamports=(1_000_000_000 + raw_native,
                               *original.post_balances_lamports[1:]),
        lamport_deltas=(payer, *original.lamport_deltas[1:]),
        token_deltas=(delta(1, SA, MINT, wallet, 50_000_000_000,
                            50_000_000_000 + target),),
        outer_instructions=(), inner_instructions=())


def quote_policy():
    return SolanaTradeDetectionPolicyV1.create(
        spl_mints=(USDC,), include_native=True, require_wallet_signer=False)


class FakeRpc:
    def __init__(self, rows_by_wallet, evidence):
        self.rows = rows_by_wallet; self.evidence = evidence
        self.signature_calls = []; self.transaction_calls = []

    def get_signatures_for_address(self, wallet, **kwargs):
        self.signature_calls.append((wallet, kwargs))
        return tuple(self.rows.get(wallet, ()))

    def get_transaction(self, signature, **kwargs):
        self.transaction_calls.append(signature)
        return self.evidence[signature]


def info(evidence):
    return SolanaSignatureInfoV1(
        evidence.signature, evidence.slot, None, None, 1789689620, "confirmed")


def stores(tmp_path):
    return (
        SolanaWalletActivityStoreV1(tmp_path / "activity.sqlite"),
        CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite"),
        CanonicalWalletAssetTransferStoreV1(tmp_path / "transfers.sqlite"),
        LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite"),
    )


def test_buy_creates_root_watch_but_sell_is_rejected_and_restart_safe(tmp_path):
    path = tmp_path / "lineages.sqlite"
    with LiveTokenLineageWatchStoreV1(path) as store:
        watch = store.register_root_buy(
            root_buy(), now_utc=ts(2), root_slot=100,
            root_balance=balance(A, 0))
        assert watch.active_wallet_count == 1
        root = store.list_wallets()[0]
        assert root.wallet_address == A and root.hop_depth == 0
        with pytest.raises(ValueError):
            store.register_root_buy(
                replace(root_buy(2), trade_type="SELL"), now_utc=ts(2))
    with LiveTokenLineageWatchStoreV1(path) as store:
        assert store.get_lineage(watch.lineage_id) == watch


def test_child_retransfer_limits_and_exact_membership(tmp_path):
    with LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite") as store:
        watch = store.register_root_buy(root_buy(), now_utc=ts(2), root_slot=100)
        child = store.add_child(
            watch.lineage_id, wallet_address=B, parent_wallet=A,
            transfer_id="a" * 64, hop_depth=1, start_slot=110,
            start_timestamp_utc=ts(10))
        grandchild = store.add_child(
            watch.lineage_id, wallet_address=C, parent_wallet=B,
            transfer_id="b" * 64, hop_depth=2, start_slot=120,
            start_timestamp_utc=ts(20))
        assert child.hop_depth == 1 and grandchild.hop_depth == 2
        assert store.get_lineage(watch.lineage_id).active_wallet_count == 3
        assert store.add_child(
            watch.lineage_id, wallet_address=X, parent_wallet=C,
            transfer_id="c" * 64, hop_depth=4, start_slot=130,
            start_timestamp_utc=ts(30)) is None
        assert store.get_lineage(watch.lineage_id).state == "LIMIT_REACHED"


def test_target_specific_buy_sell_and_unknown_are_classifier_owned():
    sell_classification, sell = detect_targeted_solana_trade(
        trade_evidence(4), wallet=B, target_asset=TARGET,
        quote_policy=quote_policy())
    buy_classification, buy = detect_targeted_solana_trade(
        trade_evidence(5, target=500, quote=-70), wallet=B,
        target_asset=TARGET, quote_policy=quote_policy())
    _, unknown = detect_targeted_solana_trade(
        trade_evidence(6, target=-20, quote=-10), wallet=B,
        target_asset=TARGET, quote_policy=quote_policy())
    assert (sell_classification.classification, sell.trade_type) == ("SELL", "SELL")
    assert (buy_classification.classification, buy.trade_type) == ("BUY", "BUY")
    assert unknown is None


def test_receipt_prebalance_is_exact_or_unknown():
    evidence = transfer_evidence(10)
    row = derive_pre_balance_evidence(evidence, wallet=B, target_asset=TARGET)
    assert row.raw_balance == 0 and row.source_evidence_id == evidence.evidence_id
    assert derive_pre_balance_evidence(evidence, wallet=C, target_asset=TARGET) is None


def test_inbound_swap_routing_of_canonical_buy_is_not_competing_transfer():
    evidence = transfer_evidence(9, source=X, destination=A, amount=600)
    evidence = replace(evidence, token_deltas=evidence.token_deltas + (
        delta(3, X, USDC, A, 100, 80),))
    classification, canonical = detect_targeted_solana_trade(
        evidence, wallet=A, target_asset=TARGET,
        quote_policy=quote_policy())
    assert classification.classification == "BUY"
    assert _inbound_transfers(evidence, A, TARGET, (canonical,)) == ()


def test_poll_transfer_adds_child_and_swap_sell_is_not_transfer(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(); trades.append(buy)
        watch = lineages.register_root_buy(
            buy, now_utc=ts(2), root_slot=100, root_balance=balance(A, 0))
        evidence = transfer_evidence(10)
        rpc = FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence})
        metrics = poll_live_lineages_once(
            rpc, activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(30))
        assert metrics.children_added == 1 and transfers.count() == 1
        assert lineages.get_wallet(watch.lineage_id, B).hop_depth == 1
        assert lineages.list_balances(watch.lineage_id)[-1].raw_balance == 0
        sell_ev = trade_evidence(11)
        rpc = FakeRpc({B: (info(sell_ev),), A: ()}, {sell_ev.signature: sell_ev})
        metrics = poll_live_lineages_once(
            rpc, activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(40))
        assert metrics.canonical_trades == 1
        assert transfers.count() == 1
        evaluation = evaluate_live_lineage(
            lineages.get_lineage(watch.lineage_id), trades, transfers, lineages)
        child = next(n for n in evaluation.nodes if n.wallet_address == B)
        assert child.downstream_sell_attribution == "STRONG"
        assert child.remaining_observed_raw == 400
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


def test_shared_wallet_and_signature_are_polled_and_fetched_once(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        roots = (root_buy(1, A), root_buy(2, X))
        for item in roots: trades.append(item)
        watches = [lineages.register_root_buy(
            item, now_utc=ts(2), root_slot=100,
            root_balance=balance(item.wallet_address, 0, marker=str(i + 1)))
            for i, item in enumerate(roots)]
        for watch, parent in zip(watches, (A, X)):
            lineages.add_child(
                watch.lineage_id, wallet_address=B, parent_wallet=parent,
                transfer_id=("a" if parent == A else "b") * 64,
                hop_depth=1, start_slot=110, start_timestamp_utc=ts(10))
        evidence = trade_evidence(20)
        rpc = FakeRpc({A: (), X: (), B: (info(evidence),)},
                      {evidence.signature: evidence})
        metrics = poll_live_lineages_once(
            rpc, activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(30))
        assert sum(wallet == B for wallet, _ in rpc.signature_calls) == 1
        assert rpc.transaction_calls == [evidence.signature]
        assert metrics.get_transaction_calls == 1
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


def test_same_signature_across_two_wallets_uses_one_transaction_cache_entry(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(); trades.append(buy)
        watch = lineages.register_root_buy(
            buy, now_utc=ts(2), root_slot=100, root_balance=balance(A, 0))
        lineages.add_child(
            watch.lineage_id, wallet_address=B, parent_wallet=A,
            transfer_id="a" * 64, hop_depth=1, start_slot=100,
            start_timestamp_utc=ts(2))
        evidence = transfer_evidence(30)
        row = info(evidence)
        rpc = FakeRpc({A: (row,), B: (row,)}, {evidence.signature: evidence})
        metrics = poll_live_lineages_once(
            rpc, activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(30))
        assert metrics.unique_signatures == metrics.get_transaction_calls == 1
        assert metrics.transaction_cache_hits == 1
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


def test_bootstrap_hard_limit_marks_partial_and_does_not_advance_cursor(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(); trades.append(buy)
        lineages.register_root_buy(
            buy, now_utc=ts(2), root_slot=1, root_balance=balance(A, 0))
        evidence = trade_evidence(40, wallet=A, slot=200)
        rows = tuple(replace(info(evidence), signature=b58(40 + i), slot=200 - i)
                     for i in range(2))
        mapping = {row.signature: replace(evidence, signature=row.signature, slot=row.slot)
                   for row in rows}
        rpc = FakeRpc({A: rows}, mapping)
        metrics = poll_live_lineages_once(
            rpc, activity, trades, transfers, lineages,
            quote_policy=quote_policy(),
            polling_policy=LiveLineagePollingPolicyV1(2, 1, 2),
            now=lambda: ts(30))
        assert metrics.bootstrap_partial_coverage_count == 1
        assert activity.get_cursor(
            chain="solana:mainnet", wallet_address=A, commitment="confirmed") is None
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


def test_expiry_and_defaults_are_bounded(tmp_path):
    assert LineageWatchPolicyV1() == LineageWatchPolicyV1(3, 20, 86400)
    assert LiveLineagePollingPolicyV1() == LiveLineagePollingPolicyV1(100, 5, 100)
    with LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite") as store:
        store.register_root_buy(
            root_buy(), now_utc=ts(2), root_slot=100,
            policy=LineageWatchPolicyV1(max_age_seconds=5))
        assert store.expire(ts(6)) == 1
        assert store.list_lineages()[0].state == "EXPIRED"
        assert store.list_wallets()[0].state == "EXPIRED"


def test_contracts_have_no_floats_or_secret_configuration(tmp_path):
    def assert_exact(value):
        if isinstance(value, dict):
            for item in value.values(): assert_exact(item)
        elif isinstance(value, (list, tuple)):
            for item in value: assert_exact(item)
        else:
            assert not isinstance(value, float)
    with LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite") as store:
        watch = store.register_root_buy(root_buy(), now_utc=ts(2), root_slot=100)
        assert_exact(watch.to_dict())
        assert_exact(store.list_wallets()[0].to_dict())
    source = (ROOT / "src/m3m3/wallet_intelligence/live_lineage_v1.py").read_text().lower()
    assert "api_key" not in source and "private_key" not in source


def test_full_offline_a_b_c_transfers_and_sells_conserve_raw_amounts(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(raw=1000); trades.append(buy)
        watch = lineages.register_root_buy(
            buy, now_utc=ts(2), root_slot=100, root_balance=balance(A, 0))
        ab = transfer_evidence(50, amount=600, slot=110, second=10)
        poll_live_lineages_once(
            FakeRpc({A: (info(ab),)}, {ab.signature: ab}),
            activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(11))
        bc = transfer_evidence(
            51, source=B, destination=C, amount=300, slot=120, second=20)
        bsell = trade_evidence(52, wallet=B, target=-200, quote=50,
                               slot=130, second=30)
        poll_live_lineages_once(
            FakeRpc({A: (), B: (info(bsell), info(bc))},
                    {bc.signature: bc, bsell.signature: bsell}),
            activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(31))
        csell = trade_evidence(53, wallet=C, target=-100, quote=25,
                               slot=140, second=40)
        poll_live_lineages_once(
            FakeRpc({A: (), B: (), C: (info(csell),)},
                    {csell.signature: csell}),
            activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(41))
        evaluation = evaluate_live_lineage(
            lineages.get_lineage(watch.lineage_id), trades, transfers, lineages)
        nodes = {node.wallet_address: node for node in evaluation.nodes}
        assert [(edge.parent_wallet, edge.child_wallet, edge.raw_amount, edge.hop_depth)
                for edge in evaluation.edges] == [(A, B, 600, 1), (B, C, 300, 2)]
        assert nodes[A].remaining_observed_raw == 400
        assert nodes[B].remaining_observed_raw == 100
        assert nodes[C].remaining_observed_raw == 200
        assert evaluation.status.downstream_sold_raw_amount == 300
        assert transfers.count() == 2
        assert len(trades.query(trade_type="SELL")) == 2
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


class FailingTransferStore:
    def query(self, **kwargs):
        return []
    def append(self, transfer):
        raise RuntimeError("synthetic persistence failure")


def test_required_persistence_failure_does_not_advance_cursor_and_retry_is_safe(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(); trades.append(buy)
        lineages.register_root_buy(
            buy, now_utc=ts(2), root_slot=100, root_balance=balance(A, 0))
        evidence = transfer_evidence(60)
        rpc = FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence})
        with pytest.raises(RuntimeError, match="synthetic persistence"):
            poll_live_lineages_once(
                rpc, activity, trades, FailingTransferStore(), lineages,
                quote_policy=quote_policy(), now=lambda: ts(30))
        assert activity.get_cursor(
            chain="solana:mainnet", wallet_address=A,
            commitment="confirmed") is None
        retry = FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence})
        poll_live_lineages_once(
            retry, activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(31))
        assert transfers.count() == 1
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


class FailingMarketWatchStore:
    def get_by_asset(self, **kwargs):
        raise RuntimeError("synthetic market watch failure")


def test_optional_market_watch_failure_preserves_child_canonical_trade(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(); trades.append(buy)
        watch = lineages.register_root_buy(
            buy, now_utc=ts(2), root_slot=100, root_balance=balance(A, 0))
        lineages.add_child(
            watch.lineage_id, wallet_address=B, parent_wallet=A,
            transfer_id="a" * 64, hop_depth=1, start_slot=110,
            start_timestamp_utc=ts(10))
        lineages.append_balance(watch.lineage_id, balance(B, 0, 9, "8"))
        evidence = trade_evidence(70)
        metrics = poll_live_lineages_once(
            FakeRpc({A: (), B: (info(evidence),)}, {evidence.signature: evidence}),
            activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(30),
            market_watch_store=FailingMarketWatchStore())
        assert metrics.market_watch_errors == 1
        assert len(trades.query(wallet=B, trade_type="SELL")) == 1
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


def test_confirmed_and_finalized_cursors_remain_isolated(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(); trades.append(buy)
        lineages.register_root_buy(
            buy, now_utc=ts(2), root_slot=100, root_balance=balance(A, 0))
        evidence = transfer_evidence(80)
        for commitment in ("confirmed", "finalized"):
            poll_live_lineages_once(
                FakeRpc({A: (info(evidence),)}, {evidence.signature: evidence}),
                activity, trades, transfers, lineages,
                quote_policy=quote_policy(), commitment=commitment,
                now=lambda: ts(30))
        assert activity.get_cursor(
            chain="solana:mainnet", wallet_address=A,
            commitment="confirmed") is not None
        assert activity.get_cursor(
            chain="solana:mainnet", wallet_address=A,
            commitment="finalized") is not None
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


def test_ambiguous_restart_continues_transfers_and_canonical_native_sell(tmp_path):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(raw=1_000_000); trades.append(buy)
        watch = lineages.register_root_buy(buy, now_utc=ts(2), root_slot=100)
        first = transfer_evidence(90, amount=20_000_000, slot=110, second=10)
        poll_live_lineages_once(
            FakeRpc({A: (info(first),)}, {first.signature: first}),
            activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(11))
        assert lineages.get_lineage(watch.lineage_id).state == "AMBIGUOUS"
        assert {row.state for row in lineages.list_wallets()} == {"AMBIGUOUS"}
    finally:
        for store in (activity, trades, transfers, lineages): store.close()

    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        later = transfer_evidence(
            91, amount=40_000_000_000, slot=120, second=20)
        sell = native_sell_evidence(92)
        metrics = poll_live_lineages_once(
            FakeRpc({A: (info(later),), B: (info(sell),)},
                    {later.signature: later, sell.signature: sell}),
            activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(31))
        assert metrics.canonical_transfers == 1
        assert metrics.canonical_trades == 1
        assert transfers.count() == 2
        child_sells = trades.query(wallet=B, trade_type="SELL")
        assert len(child_sells) == 1
        assert child_sells[0].quote.asset == CanonicalAssetReferenceV1.native()
        evaluation = evaluate_live_lineage(
            lineages.get_lineage(watch.lineage_id), trades, transfers, lineages)
        child = next(node for node in evaluation.nodes if node.wallet_address == B)
        assert child.observed_canonical_sell_raw == 40_020_000_000
        assert child.strong_attributed_sell_raw == 0
        assert child.downstream_sell_attribution == "AMBIGUOUS"
        assert "AMBIGUOUS_TRANSFER_ATTRIBUTION" in evaluation.status.reason_codes
        assert lineages.get_lineage(watch.lineage_id).state == "AMBIGUOUS"
    finally:
        for store in (activity, trades, transfers, lineages): store.close()


def test_ambiguous_lineage_accepts_later_child_and_expires_members(tmp_path):
    with LiveTokenLineageWatchStoreV1(tmp_path / "lineages.sqlite") as store:
        watch = store.register_root_buy(
            root_buy(), now_utc=ts(2), root_slot=100,
            policy=LineageWatchPolicyV1(max_age_seconds=60))
        store.set_lineage_state(
            watch.lineage_id, "AMBIGUOUS", ("AMBIGUOUS_TRANSFER_ATTRIBUTION",))
        child = store.add_child(
            watch.lineage_id, wallet_address=B, parent_wallet=A,
            transfer_id="a" * 64, hop_depth=1, start_slot=110,
            start_timestamp_utc=ts(10))
        assert child is not None and child.state == "AMBIGUOUS"
        assert store.get_lineage(watch.lineage_id).state == "AMBIGUOUS"
        assert store.expire("2026-09-18T00:01:01Z") == 1
        assert store.get_lineage(watch.lineage_id).state == "EXPIRED"
        assert {row.state for row in store.list_wallets()} == {"EXPIRED"}


@pytest.mark.parametrize("terminal_state", ["EXPIRED", "COMPLETED", "LIMIT_REACHED"])
def test_terminal_lineage_states_are_not_polled(tmp_path, terminal_state):
    activity, trades, transfers, lineages = stores(tmp_path)
    try:
        buy = root_buy(); trades.append(buy)
        watch = lineages.register_root_buy(buy, now_utc=ts(2), root_slot=100)
        lineages.set_lineage_state(watch.lineage_id, terminal_state)
        rpc = FakeRpc({A: ()}, {})
        metrics = poll_live_lineages_once(
            rpc, activity, trades, transfers, lineages,
            quote_policy=quote_policy(), now=lambda: ts(30))
        assert rpc.signature_calls == []
        assert metrics.active_lineages == metrics.watched_wallets == 0
    finally:
        for store in (activity, trades, transfers, lineages): store.close()
