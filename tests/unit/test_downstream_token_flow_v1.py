"""Chain-agnostic downstream token lineage, storage, and graph bridge tests."""
from dataclasses import replace
from decimal import Decimal
import ast
from pathlib import Path
import sqlite3

import pytest

from m3m3.events.canonical_trade_v1 import CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1
from m3m3.events.downstream_token_flow_v1 import CanonicalWalletAssetTransferV1, WalletAssetBalanceEvidenceV1
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.wallet_graph.activity import graph_transfer_evidence
from m3m3.wallet_intelligence.downstream_token_flow_v1 import LineageWatchPolicyV1, create_wallet_token_lineage, evaluate_downstream_token_flows, evaluate_wallet_token_lineage

TOKEN = CanonicalAssetReferenceV1.token("token")
USDC = CanonicalAssetReferenceV1.token("usdc")
CHAIN = "chain:one"


def ts(seconds):
    return f"2026-09-18T00:{seconds // 60:02d}:{seconds % 60:02d}Z"


def trade(number, *, wallet="A", side="BUY", raw=1000, timestamp=1, asset=TOKEN):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        CHAIN, f"tx-{number}", wallet, ts(timestamp), side,
        CanonicalAssetAmountV1.from_raw(asset, raw, 6),
        CanonicalAssetAmountV1.from_raw(USDC, 10, 6),
        marker, marker, "fixture", marker, classification_reason_codes=())


def transfer(number, source, destination, raw, timestamp, *, asset=TOKEN, coverage="COMPLETE"):
    marker = f"{number:064x}"
    return CanonicalWalletAssetTransferV1.from_raw(
        chain=CHAIN, tx_hash=f"transfer-tx-{number}", block_timestamp_utc=ts(timestamp),
        asset=asset, raw_amount=raw, decimals=6, source_wallet=source,
        destination_wallet=destination, source_asset_account=f"{source}-token-account",
        destination_asset_account=f"{destination}-token-account",
        source_event_reference=f"outer:{number}", source_evidence_id=marker,
        raw_evidence_hash=marker, source_identifier="fixture",
        evidence_coverage=coverage,
        reason_codes=(("EXACT_BILATERAL_EVIDENCE",) if coverage == "COMPLETE"
                      else ("BILATERAL_DELTA_PARTIAL",)))


def balance(number, wallet, raw, timestamp):
    return WalletAssetBalanceEvidenceV1(
        CHAIN, wallet, TOKEN, ts(timestamp), raw, 6,
        f"{number:064x}", "fixture:balance")


def clean_balances(*wallet_times):
    return tuple(balance(index + 100, wallet, 0, timestamp)
                 for index, (wallet, timestamp) in enumerate(wallet_times))


def node(result, wallet):
    return next(item for item in result.nodes if item.wallet_address == wallet)


def test_balance_evidence_has_canonical_mapping_for_semantic_replay():
    value = balance(1, "A", 25, 1)
    assert value.to_dict() == {
        **value.__dict__, "asset": TOKEN.to_dict()}


def test_only_buy_creates_deterministic_lineage_root():
    buy = trade(1)
    first = create_wallet_token_lineage(buy)
    assert first.lineage_id == create_wallet_token_lineage(buy).lineage_id
    assert first.root_raw_amount == 1000 and first.asset == TOKEN
    with pytest.raises(ValueError):
        create_wallet_token_lineage(trade(2, side="SELL"))


def test_simple_a_to_b_transfer_conserves_exact_raw_amount():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 400, 10)], [],
        clean_balances(("A", 0), ("B", 5)))
    assert [(edge.parent_wallet, edge.child_wallet, edge.raw_amount, edge.hop_depth)
            for edge in result.edges] == [("A", "B", 400, 1)]
    assert node(result, "A").remaining_observed_raw == 600
    assert node(result, "B").remaining_observed_raw == 400
    assert result.status.propagated_raw_amount == 400


def test_a_to_b_to_c_and_split_are_supported():
    transfers = [transfer(2, "A", "B", 400, 10),
                 transfer(3, "A", "C", 300, 11),
                 transfer(4, "B", "D", 250, 20)]
    balances = clean_balances(("A", 0), ("B", 5), ("C", 5), ("D", 15))
    result = evaluate_wallet_token_lineage(trade(1), transfers, [], balances)
    assert [(e.parent_wallet, e.child_wallet, e.hop_depth) for e in result.edges] == [
        ("A", "B", 1), ("A", "C", 1), ("B", "D", 2)]
    assert node(result, "A").remaining_observed_raw == 300
    assert node(result, "B").remaining_observed_raw == 150
    assert result.status.unique_recipient_count == 3


def test_hop_limit_stops_expansion_without_unbounded_recursion():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 500, 10), transfer(3, "B", "C", 500, 20)],
        [], clean_balances(("A", 0), ("B", 5), ("C", 15)),
        policy=LineageWatchPolicyV1(max_hops=1))
    assert len(result.edges) == 1
    assert "HOP_LIMIT_REACHED" in result.status.reason_codes


def test_duplicate_transfer_is_one_edge_and_conflicting_duplicate_is_rejected():
    item = transfer(2, "A", "B", 400, 10)
    result = evaluate_wallet_token_lineage(
        trade(1), [item, item], [], clean_balances(("A", 0), ("B", 5)))
    assert len(result.edges) == 1
    conflicting = replace(item, evidence_coverage="PARTIAL",
                          reason_codes=("BILATERAL_DELTA_PARTIAL",))
    with pytest.raises(ValueError, match="conflicting duplicate"):
        evaluate_wallet_token_lineage(trade(1), [item, conflicting], [], ())


def test_overspend_is_not_propagated_and_marks_amount_conflict():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 800, 10), transfer(3, "A", "C", 300, 20)],
        [], clean_balances(("A", 0), ("B", 5), ("C", 15)))
    assert len(result.edges) == 1 and result.edges[0].raw_amount == 800
    assert "LINEAGE_AMOUNT_CONFLICT" in result.status.reason_codes
    assert node(result, "A").remaining_observed_raw == 200


def test_clean_inventory_downstream_canonical_sell_has_strong_attribution():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 400, 10)],
        [trade(3, wallet="B", side="SELL", raw=250, timestamp=20)],
        clean_balances(("A", 0), ("B", 5)))
    b = node(result, "B")
    assert b.downstream_sell_attribution == "STRONG"
    assert b.strong_attributed_sell_raw == 250
    assert b.remaining_observed_raw == 150
    assert result.status.downstream_sold_raw_amount == 250
    assert result.status.strong_downstream_sell_count == 1


def test_preexisting_inventory_keeps_sell_and_retransfer_factual_but_ambiguous():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 400, 10), transfer(4, "B", "C", 100, 30)],
        [trade(3, wallet="B", side="SELL", raw=250, timestamp=20)],
        (balance(100, "A", 0, 0), balance(101, "B", 50, 5), balance(102, "C", 0, 25)))
    b = node(result, "B")
    assert b.inventory_status == "MIXED"
    assert b.downstream_sell_attribution == "AMBIGUOUS"
    assert b.strong_attributed_sell_raw == 0 and b.remaining_observed_raw is None
    assert len(result.edges) == 2
    assert node(result, "C").inventory_status == "UNKNOWN"
    assert "AMBIGUOUS_TRANSFER_ATTRIBUTION" in result.status.reason_codes
    assert result.status.ambiguous_downstream_sell_count == 1


def test_mixed_acceptance_100_received_50_preexisting_sell_80_is_ambiguous():
    result = evaluate_wallet_token_lineage(
        trade(1, raw=100), [transfer(2, "A", "B", 100, 10)],
        [trade(3, wallet="B", side="SELL", raw=80, timestamp=20)],
        (balance(100, "A", 0, 0), balance(101, "B", 50, 5)))
    b = node(result, "B")
    assert b.inventory_status == "MIXED"
    assert b.observed_canonical_sell_raw == 80
    assert b.downstream_sell_attribution == "AMBIGUOUS"
    assert b.remaining_observed_raw is None


def test_independent_child_buy_makes_later_sell_ambiguous_without_fifo():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 100, 10)],
        [trade(3, wallet="B", side="BUY", raw=500, timestamp=20),
         trade(4, wallet="B", side="SELL", raw=300, timestamp=30)],
        clean_balances(("A", 0), ("B", 10)))
    b = node(result, "B")
    assert b.inventory_status == "MIXED"
    assert b.observed_canonical_sell_raw == 300
    assert b.downstream_sell_attribution == "AMBIGUOUS"
    assert b.remaining_observed_raw is None
    assert "INDEPENDENT_TARGET_BUY" in b.reason_codes


def test_same_receipt_prebalance_is_accepted_only_from_matching_evidence():
    item = transfer(2, "A", "B", 100, 10)
    demonstrated = WalletAssetBalanceEvidenceV1(
        CHAIN, "B", TOKEN, ts(10), 0, 6,
        item.source_evidence_id, "fixture:receipt-pre")
    result = evaluate_wallet_token_lineage(
        trade(1), [item], [], (balance(100, "A", 0, 0), demonstrated))
    assert node(result, "B").inventory_status == "CLEAN"
    assert node(result, "B").remaining_observed_raw == 100


def test_multiple_inbound_lineages_mark_recipient_mixed():
    transfers = [transfer(2, "X", "B", 50, 6), transfer(3, "A", "B", 400, 10)]
    result = evaluate_wallet_token_lineage(
        trade(1), transfers, [trade(4, wallet="B", side="SELL", raw=100, timestamp=20)],
        clean_balances(("A", 0), ("B", 5)))
    assert node(result, "B").inventory_status == "MIXED"
    assert "MULTIPLE_INBOUND_LINEAGES" in node(result, "B").reason_codes


def test_raw_decrease_or_transfer_is_never_a_downstream_sell():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 400, 10), transfer(3, "B", "C", 200, 20)],
        [], clean_balances(("A", 0), ("B", 5), ("C", 15)))
    assert node(result, "B").observed_canonical_sell_raw == 0
    assert result.status.downstream_sold_raw_amount == 0
    assert result.status.downstream_transferred_raw_amount == 200


def test_unknown_preexisting_inventory_never_gets_strong_attribution():
    result = evaluate_wallet_token_lineage(trade(1), [transfer(2, "A", "B", 400, 10)], [], ())
    assert len(result.edges) == 1
    assert node(result, "B").inventory_status == "UNKNOWN"
    assert result.status.coverage_status == "PARTIAL"
    assert "PREEXISTING_INVENTORY_UNKNOWN" in result.status.reason_codes
    assert "AMBIGUOUS_TRANSFER_ATTRIBUTION" in result.status.reason_codes


def test_balance_at_receipt_timestamp_is_not_treated_as_preexisting_evidence():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 400, 10)], [],
        (balance(100, "A", 0, 0), balance(101, "B", 0, 10)))
    assert len(result.edges) == 1
    assert node(result, "B").inventory_status == "UNKNOWN"


def test_expiry_and_wallet_limit_are_explicit_configurable_boundaries():
    expired = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 100, 62)], [],
        clean_balances(("A", 0), ("B", 5)),
        policy=LineageWatchPolicyV1(max_age_seconds=60))
    assert expired.edges == ()
    limited = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 100, 10)], [],
        clean_balances(("A", 0), ("B", 5)),
        policy=LineageWatchPolicyV1(max_wallets_per_lineage=1))
    assert limited.edges == () and "WALLET_LIMIT_REACHED" in limited.status.reason_codes


def test_history_builds_only_buy_roots_in_deterministic_order():
    rows = [trade(3, wallet="B", side="SELL", timestamp=30),
            trade(2, wallet="X", timestamp=20), trade(1)]
    results = evaluate_downstream_token_flows(rows, [], ())
    assert len(results) == 2
    assert [item.lineage.root_timestamp_utc for item in results] == sorted(
        item.lineage.root_timestamp_utc for item in results)


def test_graph_bridge_is_descriptive_and_never_claims_common_ownership():
    item = transfer(2, "A", "B", 400, 10)
    evidence = graph_transfer_evidence([item, item])
    assert len(evidence) == 1
    assert evidence[0].relation_type == "transfer_between_wallets"
    assert not hasattr(evidence[0], "same_owner")


def test_append_only_store_is_idempotent_queryable_and_restart_safe(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    item = transfer(2, "A", "B", 400, 10)
    with CanonicalWalletAssetTransferStoreV1(path) as store:
        assert store.append(item) == item.transfer_id
        assert store.append(item) == item.transfer_id
        assert store.count() == 1
    with CanonicalWalletAssetTransferStoreV1(path) as store:
        assert store.query(source_wallet="A") == [item]
        assert store.query(destination_wallet="B") == [item]
        assert store.query(asset_kind="TOKEN", asset_identifier="token") == [item]
        assert store.query(tx_hash=item.tx_hash) == [item]
        assert store.query(start=ts(10), end=ts(11)) == [item]
    with sqlite3.connect(path) as connection:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute("DELETE FROM canonical_wallet_asset_transfer")


def test_store_refuses_application_database_without_mutating_it(tmp_path):
    path = tmp_path / "application.sqlite3"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE canonical_wallet_trade(id TEXT)")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="dedicated"):
        CanonicalWalletAssetTransferStoreV1(path)
    assert path.read_bytes() == before


def test_lineage_serialization_contains_no_float_or_score():
    result = evaluate_wallet_token_lineage(
        trade(1), [transfer(2, "A", "B", 400, 10)], [],
        clean_balances(("A", 0), ("B", 5))).to_dict()
    text = str(result).lower()
    assert "score" not in text and "same_owner" not in text
    assert result["lineage"]["root_raw_amount"] == 1000


def test_extraction_and_lineage_core_have_no_network_database_or_live_dependencies():
    root = Path(__file__).resolve().parents[2]
    forbidden = {"urllib", "requests", "httpx", "socket", "sqlite3", "gmgn", "shadow", "fusion"}
    for relative in (
            "src/m3m3/ingestion/solana/asset_transfer_v1.py",
            "src/m3m3/wallet_intelligence/downstream_token_flow_v1.py"):
        tree = ast.parse((root / relative).read_text(encoding="utf-8"))
        imports = set()
        for item in ast.walk(tree):
            if isinstance(item, ast.Import):
                imports.update(alias.name.split(".")[0] for alias in item.names)
            elif isinstance(item, ast.ImportFrom) and item.module:
                imports.add(item.module.split(".")[0])
        assert imports.isdisjoint(forbidden)
