"""Chain-agnostic wallet trade sequence intelligence V1 tests."""
from decimal import Decimal, localcontext
import json
from pathlib import Path

import pytest

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
)
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.wallet_intelligence.trade_sequence_v1 import (
    project_canonical_trade_flow, project_wallet_trade_sequences,
    project_wallet_trade_sequences_from_store,
)
from scripts.audit.replay_wallet_trade_sequences_v1 import replay_sequences

TOKEN_A = CanonicalAssetReferenceV1.token("token-a")
TOKEN_B = CanonicalAssetReferenceV1.token("token-b")
USDC = CanonicalAssetReferenceV1.token("usdc")
SOL = CanonicalAssetReferenceV1.native()
WALLET = "wallet-one"


def amount(asset, raw, decimals=6):
    return CanonicalAssetAmountV1.from_raw(asset, raw, decimals)


def trade(number, *, flow_from, flow_to, from_raw=100, to_raw=100,
          from_decimals=6, to_decimals=6, timestamp=None,
          wallet=WALLET, chain="chain:one", trade_type="BUY"):
    timestamp = timestamp or f"2026-09-18T00:00:{number:02d}.000000Z"
    if trade_type == "BUY":
        target = amount(flow_to, to_raw, to_decimals)
        quote = amount(flow_from, from_raw, from_decimals)
    else:
        target = amount(flow_from, from_raw, from_decimals)
        quote = amount(flow_to, to_raw, to_decimals)
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        chain=chain, tx_hash=f"tx-{chain}-{wallet}-{number}",
        wallet_address=wallet, block_timestamp_utc=timestamp,
        trade_type=trade_type, target=target, quote=quote,
        source_evidence_id=marker, source_classification_id=marker,
        source_identifier=f"fixture:{number}", raw_evidence_hash=marker,
        evidence_coverage="COMPLETE",
        classification_reason_codes=("FIXTURE",),
    )


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values():
            assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_buy_and_sell_flow_projection_uses_economic_direction():
    buy = project_canonical_trade_flow(trade(
        1, flow_from=USDC, flow_to=TOKEN_A, from_raw=40, to_raw=50))
    sell = project_canonical_trade_flow(trade(
        2, flow_from=TOKEN_A, flow_to=USDC, from_raw=50, to_raw=40,
        trade_type="SELL"))
    assert (buy.from_asset, buy.to_asset, buy.trade_type) == (USDC, TOKEN_A, "BUY")
    assert (sell.from_asset, sell.to_asset, sell.trade_type) == (TOKEN_A, USDC, "SELL")
    assert (buy.from_raw_amount, buy.to_raw_amount) == (40, 50)


def test_single_trade_is_a_standalone_sequence():
    result = project_wallet_trade_sequences((
        trade(1, flow_from=TOKEN_A, flow_to=USDC, trade_type="SELL"),))
    assert len(result) == 1
    sequence = result[0]
    assert sequence.trade_count == 1 and sequence.links == ()
    assert sequence.structural_roles == ("STANDALONE",)
    assert sequence.asset_path == (TOKEN_A, USDC)


@pytest.mark.parametrize("previous,next_input,relation", [
    (100, 100, "EXACT"),
    (100, 99, "NEXT_INPUT_LESS_THAN_PREVIOUS_OUTPUT"),
    (100, 101, "NEXT_INPUT_GREATER_THAN_PREVIOUS_OUTPUT"),
])
def test_two_linked_trades_have_exact_raw_amount_relation(previous, next_input, relation):
    rows = (
        trade(1, flow_from=TOKEN_A, flow_to=USDC, to_raw=previous, trade_type="SELL"),
        trade(2, flow_from=USDC, flow_to=TOKEN_B, from_raw=next_input),
    )
    sequence = project_wallet_trade_sequences(rows)[0]
    assert sequence.trade_count == 2
    assert sequence.asset_path == (TOKEN_A, USDC, TOKEN_B)
    assert sequence.links[0].amount_relation == relation
    assert sequence.structural_roles == ("START", "END")


def test_asset_mismatch_breaks_sequence_without_temporal_guessing():
    rows = (
        trade(1, flow_from=TOKEN_A, flow_to=USDC, trade_type="SELL"),
        trade(2, flow_from=SOL, flow_to=TOKEN_B),
    )
    result = project_wallet_trade_sequences(rows)
    assert [item.trade_count for item in result] == [1, 1]


def test_time_gap_at_boundary_links_and_above_boundary_breaks():
    first = trade(1, flow_from=TOKEN_A, flow_to=USDC,
                  timestamp="2026-09-18T00:00:00Z", trade_type="SELL")
    at_boundary = trade(2, flow_from=USDC, flow_to=TOKEN_B,
                        timestamp="2026-09-18T00:05:00Z")
    above = trade(3, flow_from=TOKEN_B, flow_to=SOL,
                  timestamp="2026-09-18T00:10:00.000001Z")
    result = project_wallet_trade_sequences((first, at_boundary, above))
    assert [item.trade_count for item in result] == [2, 1]
    assert result[0].links[0].time_gap_seconds == Decimal("300.000000")


def test_closed_loop_and_open_sequence_flags_derive_from_endpoints():
    closed = project_wallet_trade_sequences((
        trade(1, flow_from=TOKEN_A, flow_to=USDC, trade_type="SELL"),
        trade(2, flow_from=USDC, flow_to=TOKEN_A),
    ))[0]
    opened = project_wallet_trade_sequences((
        trade(1, flow_from=TOKEN_A, flow_to=USDC, trade_type="SELL"),
        trade(2, flow_from=USDC, flow_to=TOKEN_B),
    ))[0]
    assert closed.is_closed_asset_loop is True
    assert opened.is_closed_asset_loop is False


def test_different_wallets_and_chains_never_mix():
    rows = (
        trade(1, flow_from=TOKEN_A, flow_to=USDC),
        trade(2, flow_from=USDC, flow_to=TOKEN_B, wallet="wallet-two"),
        trade(3, flow_from=USDC, flow_to=TOKEN_B, chain="chain:two"),
    )
    result = project_wallet_trade_sequences(rows)
    assert len(result) == 3
    assert {(item.chain, item.wallet_address) for item in result} == {
        ("chain:one", WALLET), ("chain:one", "wallet-two"),
        ("chain:two", WALLET)}


def test_same_timestamp_uses_event_id_tie_breaker_independent_of_input_order():
    first = trade(1, flow_from=TOKEN_A, flow_to=USDC,
                  timestamp="2026-09-18T00:00:00Z")
    second = trade(2, flow_from=USDC, flow_to=TOKEN_B,
                   timestamp="2026-09-18T00:00:00Z")
    forward = project_wallet_trade_sequences((first, second))
    reverse = project_wallet_trade_sequences((second, first))
    assert [item.to_dict() for item in forward] == [item.to_dict() for item in reverse]
    flattened = tuple(event for sequence in forward for event in sequence.event_ids)
    assert flattened == tuple(sorted((first.event_id, second.event_id)))


def test_same_asset_with_contradictory_decimals_is_rejected():
    rows = (
        trade(1, flow_from=TOKEN_A, flow_to=USDC,
              to_raw=100, to_decimals=6, trade_type="SELL"),
        trade(2, flow_from=USDC, flow_to=TOKEN_B,
              from_raw=100, from_decimals=9),
    )
    with pytest.raises(ValueError, match="contradictory decimals"):
        project_wallet_trade_sequences(rows)


def test_decimal_projection_and_serialization_ignore_low_precision_context():
    raw = 79803346560
    with localcontext() as context:
        context.prec = 5
        sequence = project_wallet_trade_sequences((
            trade(1, flow_from=USDC, flow_to=TOKEN_A,
                  from_raw=4162261, to_raw=raw),))[0]
        payload = sequence.to_dict()
    assert project_canonical_trade_flow(trade(
        1, flow_from=USDC, flow_to=TOKEN_A,
        from_raw=4162261, to_raw=raw)).to_dict()["to_exact_amount"] == "79803.346560"
    assert payload["duration_seconds"] == "0.000000"
    assert_no_float(payload)


def test_real_four_trade_acceptance_path_links_without_intent_inference():
    meme = CanonicalAssetReferenceV1.token(
        "9efYkCp6XK1wMTBpbeQZeMvTAoZ3fYzfaqRxyN5ipump")
    usdc = CanonicalAssetReferenceV1.token(
        "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
    rows = (
        trade(1, flow_from=meme, flow_to=usdc,
              from_raw=38707932647, to_raw=1822765, trade_type="SELL"),
        trade(2, flow_from=usdc, flow_to=SOL,
              from_raw=3001058, to_raw=29420107, to_decimals=9),
        trade(3, flow_from=SOL, flow_to=usdc,
              from_raw=42113090, from_decimals=9, to_raw=4162261,
              trade_type="SELL"),
        trade(4, flow_from=usdc, flow_to=meme,
              from_raw=4162261, to_raw=79803346560),
    )
    sequence = project_wallet_trade_sequences(rows)[0]
    assert sequence.trade_count == 4
    assert sequence.asset_path == (meme, usdc, SOL, usdc, meme)
    assert sequence.is_closed_asset_loop is True
    assert [item.amount_relation for item in sequence.links] == [
        "NEXT_INPUT_GREATER_THAN_PREVIOUS_OUTPUT",
        "NEXT_INPUT_GREATER_THAN_PREVIOUS_OUTPUT", "EXACT"]
    assert sequence.structural_roles == (
        "START", "INTERMEDIATE", "INTERMEDIATE", "END")


def test_store_history_helper_and_audit_replay_are_reproducible(tmp_path):
    rows = (
        trade(1, flow_from=TOKEN_A, flow_to=USDC, trade_type="SELL"),
        trade(2, flow_from=USDC, flow_to=TOKEN_B),
    )
    path = tmp_path / "trades.sqlite3"
    with CanonicalWalletTradeStoreV1(path) as store:
        for row in reversed(rows):
            store.append(row)
        projected = project_wallet_trade_sequences_from_store(store, wallet=WALLET)
    report = replay_sequences(path, wallet=WALLET)
    assert report["sequence_count"] == 1
    assert report["sequences"] == [projected[0].to_dict()]
    assert json.dumps(report, sort_keys=True)


def test_invalid_gap_and_duplicate_canonical_identity_are_rejected():
    row = trade(1, flow_from=TOKEN_A, flow_to=USDC)
    with pytest.raises(ValueError, match="maximum gap"):
        project_wallet_trade_sequences((row,), max_gap_seconds=1.5)
    with pytest.raises(ValueError, match="duplicate"):
        project_wallet_trade_sequences((row, row))
