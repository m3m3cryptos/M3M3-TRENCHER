"""Chain-agnostic Wallet Capital Flow Ledger V1 tests."""
from decimal import Decimal, localcontext
import json
from pathlib import Path

import pytest

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.wallet_intelligence.capital_flow_v1 import (
    project_sequence_net_flow, project_trade_asset_flows,
    project_wallet_capital_flow_history, project_wallet_observed_capital_flow,
)
from m3m3.wallet_intelligence.trade_sequence_v1 import project_wallet_trade_sequences
from scripts.audit.replay_wallet_capital_flow_v1 import replay_capital_flow

TOKEN_A = CanonicalAssetReferenceV1.token("token-a")
TOKEN_B = CanonicalAssetReferenceV1.token("token-b")
USDC = CanonicalAssetReferenceV1.token("usdc")
SOL = CanonicalAssetReferenceV1.native()
WALLET = "wallet-one"


def amount(asset, raw, decimals=6):
    return CanonicalAssetAmountV1.from_raw(asset, raw, decimals)


def trade(number, *, target=TOKEN_A, quote=USDC,
          target_raw=100, quote_raw=40,
          target_decimals=6, quote_decimals=6,
          trade_type="BUY", wallet=WALLET, chain="chain:one",
          timestamp=None):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        chain=chain, tx_hash=f"tx-{chain}-{wallet}-{number}",
        wallet_address=wallet,
        block_timestamp_utc=(timestamp or f"2026-09-18T00:00:{number:02d}Z"),
        trade_type=trade_type,
        target=amount(target, target_raw, target_decimals),
        quote=amount(quote, quote_raw, quote_decimals),
        source_evidence_id=marker, source_classification_id=marker,
        source_identifier=f"fixture:{number}", raw_evidence_hash=marker,
        evidence_coverage="COMPLETE", classification_reason_codes=("FIXTURE",),
    )


def flow_map(flows):
    return {item.asset: item for item in flows}


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values():
            assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_buy_produces_positive_target_and_negative_quote():
    source = trade(1, target_raw=50, quote_raw=40)
    flows = flow_map(project_trade_asset_flows(source))
    assert flows[TOKEN_A].raw_delta == 50
    assert flows[USDC].raw_delta == -40
    assert all(item.contributing_event_ids == (source.event_id,) for item in flows.values())


def test_sell_produces_negative_target_and_positive_quote():
    flows = flow_map(project_trade_asset_flows(trade(
        1, target_raw=50, quote_raw=40, trade_type="SELL")))
    assert flows[TOKEN_A].raw_delta == -50
    assert flows[USDC].raw_delta == 40


def test_two_trades_cancel_exactly_and_zero_assets_are_omitted():
    rows = (
        trade(1, target_raw=100, quote_raw=40),
        trade(2, target_raw=100, quote_raw=40, trade_type="SELL"),
    )
    sequence = project_wallet_trade_sequences(rows)[0]
    net = project_sequence_net_flow(sequence, rows)
    assert net.asset_net_flows == () and net.nonzero_asset_count == 0


def test_nonzero_residual_is_preserved_with_all_contributors():
    rows = (
        trade(1, target_raw=100, quote_raw=40),
        trade(2, target_raw=60, quote_raw=30, trade_type="SELL"),
    )
    observed = project_wallet_observed_capital_flow(rows)
    flows = flow_map(observed.asset_net_flows)
    assert (flows[TOKEN_A].raw_delta, flows[USDC].raw_delta) == (40, -10)
    assert len(flows[TOKEN_A].contributing_event_ids) == 2


def test_three_assets_are_aggregated_without_start_end_shortcut():
    rows = (
        trade(1, target=TOKEN_A, quote=USDC, target_raw=100, quote_raw=40),
        trade(2, target=USDC, quote=TOKEN_B, target_raw=10, quote_raw=7),
    )
    flows = flow_map(project_wallet_observed_capital_flow(rows).asset_net_flows)
    assert flows[TOKEN_A].raw_delta == 100
    assert flows[USDC].raw_delta == -30
    assert flows[TOKEN_B].raw_delta == -7


def test_same_asset_repeated_many_times_sums_raw_in_event_order():
    rows = (
        trade(1, target_raw=100, quote_raw=20),
        trade(2, target_raw=30, quote_raw=10, trade_type="SELL"),
        trade(3, target_raw=5, quote_raw=2),
    )
    delta = flow_map(project_wallet_observed_capital_flow(rows).asset_net_flows)[TOKEN_A]
    assert delta.raw_delta == 75
    assert delta.contributing_event_ids == tuple(item.event_id for item in rows)


def test_contradictory_decimals_for_same_asset_are_rejected():
    rows = (
        trade(1, target_raw=100, target_decimals=6),
        trade(2, target_raw=100, target_decimals=9),
    )
    with pytest.raises(ValueError, match="contradictory decimals"):
        project_wallet_observed_capital_flow(rows)


@pytest.mark.parametrize("scope_change", ["wallet", "chain"])
def test_multiple_wallets_or_chains_are_never_mixed(scope_change):
    changes = ({"wallet": "wallet-two"} if scope_change == "wallet"
               else {"chain": "chain:two"})
    with pytest.raises(ValueError, match="one chain and one wallet"):
        project_wallet_observed_capital_flow((trade(1), trade(2, **changes)))


def test_time_filtered_history_uses_canonical_store_bounds(tmp_path):
    rows = (
        trade(1, timestamp="2026-09-18T00:00:00Z"),
        trade(2, timestamp="2026-09-18T00:01:00Z"),
        trade(3, timestamp="2026-09-18T00:02:00Z"),
    )
    with CanonicalWalletTradeStoreV1(tmp_path / "trades.sqlite3") as store:
        for row in rows:
            store.append(row)
        history = project_wallet_capital_flow_history(
            store, wallet=WALLET, chain="chain:one",
            start="2026-09-18T00:01:00Z", end="2026-09-18T00:02:00Z")
    assert history["observed_capital_flow"].event_ids == (rows[1].event_id,)
    assert history["observed_capital_flow"].trade_count == 1


def test_exact_signed_decimal_and_serialization_ignore_low_precision_context():
    raw = 79803346560
    with localcontext() as context:
        context.prec = 5
        positive = flow_map(project_trade_asset_flows(trade(
            1, target_raw=raw, quote_raw=4162261)))[TOKEN_A]
        observed = project_wallet_observed_capital_flow((
            trade(1, target_raw=raw, quote_raw=4162261),))
        payload = observed.to_dict()
    flows = flow_map(observed.asset_net_flows)
    assert flows[TOKEN_A].exact_delta == Decimal("79803.346560")
    assert flows[USDC].exact_delta == Decimal("-4.162261")
    assert any(item.to_dict()["exact_delta"] == "79803.346560"
               for item in observed.asset_net_flows)
    assert_no_float(payload)
    assert positive.exact_delta == Decimal("79803.346560")


def test_input_and_output_order_are_deterministic():
    rows = (trade(2), trade(1))
    first = project_wallet_observed_capital_flow(rows)
    second = project_wallet_observed_capital_flow(tuple(reversed(rows)))
    assert first.to_dict() == second.to_dict()
    assert [item.asset.identity for item in first.asset_net_flows] == sorted(
        item.asset.identity for item in first.asset_net_flows)


def test_empty_input_requires_scope_and_produces_empty_observed_window():
    empty = project_wallet_observed_capital_flow(
        (), chain="chain:one", wallet=WALLET, sequence_count=0)
    assert empty.trade_count == 0 and empty.asset_net_flows == ()
    assert empty.start_timestamp_utc is empty.end_timestamp_utc is None
    with pytest.raises(ValueError, match="explicit chain and wallet"):
        project_wallet_observed_capital_flow(())


def test_standalone_and_multi_trade_sequence_net_flows():
    standalone_trade = trade(1)
    standalone = project_wallet_trade_sequences((standalone_trade,))[0]
    assert project_sequence_net_flow(
        standalone, (standalone_trade,)).nonzero_asset_count == 2
    rows = (
        trade(1, target_raw=100, quote_raw=40),
        trade(2, target_raw=60, quote_raw=30, trade_type="SELL"),
    )
    sequence = project_wallet_trade_sequences(rows)[0]
    assert project_sequence_net_flow(sequence, rows).event_ids == sequence.event_ids


def test_real_four_trade_acceptance_net_flow_uses_every_trade():
    meme = CanonicalAssetReferenceV1.token(
        "9efYkCp6XK1wMTBpbeQZeMvTAoZ3fYzfaqRxyN5ipump")
    usdc = CanonicalAssetReferenceV1.token(
        "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
    rows = (
        trade(1, target=meme, quote=usdc, target_raw=38707932647,
              quote_raw=1822765, trade_type="SELL"),
        trade(2, target=SOL, quote=usdc, target_raw=29420107,
              target_decimals=9, quote_raw=3001058),
        trade(3, target=SOL, quote=usdc, target_raw=42113090,
              target_decimals=9, quote_raw=4162261, trade_type="SELL"),
        trade(4, target=meme, quote=usdc, target_raw=79803346560,
              quote_raw=4162261),
    )
    sequence = project_wallet_trade_sequences(rows)[0]
    net = project_sequence_net_flow(sequence, rows)
    flows = flow_map(net.asset_net_flows)
    assert flows[meme].to_dict()["exact_delta"] == "41095.413913"
    assert flows[usdc].to_dict()["exact_delta"] == "-1.178293"
    assert flows[SOL].to_dict()["exact_delta"] == "-0.012692983"
    assert {len(item.contributing_event_ids) for item in flows.values()} == {2, 4}


def test_audit_report_is_deterministic_and_keeps_path_and_net_views(tmp_path):
    rows = (
        trade(1, target_raw=100, quote_raw=40),
        trade(2, target_raw=60, quote_raw=30, trade_type="SELL"),
    )
    path = tmp_path / "trades.sqlite3"
    with CanonicalWalletTradeStoreV1(path) as store:
        for row in rows:
            store.append(row)
    first = replay_capital_flow(path, wallet=WALLET, chain="chain:one")
    second = replay_capital_flow(path, wallet=WALLET, chain="chain:one")
    assert first == second
    assert first["sequences"][0]["asset_path"]
    assert first["observed_capital_flow"]["asset_net_flows"]
    assert json.dumps(first, sort_keys=True)
