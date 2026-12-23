"""Explicit-wallet, direct-evidence perspective tests; entirely offline."""
import ast
from dataclasses import FrozenInstanceError, replace
import json
from pathlib import Path
import socket
import sqlite3
import urllib.request

import pytest

from m3m3.ingestion.evm.wallet_perspective_v1 import attribute_wallet_perspective
from scripts.audit.replay_evm_transaction_legs_v1 import replay_paths as replay_leg_paths
from scripts.audit.replay_evm_wallet_perspective_v1 import (
    _context, _leg, _swap, replay_paths,
)

ROOT = Path(__file__).resolve().parents[2]
MIXED = ROOT / "tests/fixtures/evm_swap_v1/mixed.json"
POOLS = ROOT / "tests/fixtures/evm_pool_currency_v1"
CONTEXT = ROOT / "tests/fixtures/evm_transaction_context_v1/capture.json"
TX_HASH = "0x" + "1" * 64
WALLET_B = "0x" + "b" * 40
WALLET_C = "0x" + "c" * 40
TOKEN4 = "0x" + "4" * 40
TOKEN5 = "0x" + "5" * 40


@pytest.fixture(autouse=True)
def offline_only(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("network/database access is prohibited")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(urllib.request, "urlopen", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def bundle():
    report = replay_leg_paths([
        MIXED, POOLS / "v3_metadata.json", POOLS / "v4_initialize.json", CONTEXT])
    transaction = report["transactions"][0]
    context = _context(transaction["context_resolution"]["context"])
    rows = report["attributions"]
    swaps = tuple(_swap(row["swap"]) for row in rows)
    legs = tuple(_leg(leg) for row in rows for leg in row["attribution"]["legs"])
    return context, swaps, legs, transaction


def transfer(token, amount, index, from_address, to_address):
    return {"log_index": index, "token_emitter": token, "from": from_address,
            "to": to_address, "raw_amount": str(amount)}


def perspective(wallet=WALLET_B, transfers=(), context=None, swaps=None, legs=None):
    original_context, original_swaps, original_legs, transaction = bundle()
    context = context or original_context
    swaps = swaps or original_swaps
    legs = legs or original_legs
    return attribute_wallet_perspective(
        wallet_address=wallet, context=context, swaps=swaps, legs=legs,
        transfers=tuple(transfers),
        receipt_raw_evidence_hash=transaction["receipt_raw_evidence_hash"])


def context_with_value(value, *, to_address=WALLET_C):
    context, swaps, legs, _ = bundle()
    updated = replace(context, value_wei=value, to_address=to_address,
                      raw_evidence_hash=("a" if value != context.value_wei else "b") * 64)
    updated_legs = tuple(replace(leg, transaction_context_id=updated.context_id) for leg in legs)
    return updated, swaps, updated_legs


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values():
            assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_explicit_wallet_normalization_identity_and_matches_are_deterministic():
    first = perspective(wallet=WALLET_B.upper())
    second = perspective(wallet=WALLET_B)
    assert first.perspective_id == second.perspective_id
    assert first.wallet_address == WALLET_B
    assert first.wallet_is_tx_from is True and first.wallet_is_tx_to is False
    assert len(first.swap_evidence_ids) == 2 and len(first.leg_ids) == 4
    with pytest.raises(FrozenInstanceError):
        first.wallet_address = WALLET_C


def test_target_wallet_is_mandatory_and_never_selected_automatically():
    context, swaps, legs, transaction = bundle()
    with pytest.raises(TypeError):
        attribute_wallet_perspective(
            context=context, swaps=swaps, legs=legs, transfers=(),
            receipt_raw_evidence_hash=transaction["receipt_raw_evidence_hash"])
    with pytest.raises(ValueError, match="explicit"):
        replay_paths([MIXED], {})


@pytest.mark.parametrize("direction,from_address,to_address", [
    ("OUT", WALLET_B, WALLET_C), ("IN", WALLET_C, WALLET_B),
])
def test_direct_erc20_in_out_semantics(direction, from_address, to_address):
    result = perspective(transfers=(transfer(TOKEN4, 100, 8, from_address, to_address),))
    flow = result.direct_erc20_flows[0]
    assert flow.direction == direction and flow.amount_raw == 100
    projection = next(item for item in result.currency_flows if item.currency_address == TOKEN4)
    expected_status = "DIRECT_OUT_ONLY" if direction == "OUT" else "DIRECT_IN_ONLY"
    assert projection.flow_status == expected_status
    assert projection.direct_net_raw == (-100 if direction == "OUT" else 100)


def test_self_transfer_is_one_observation_and_never_false_in_plus_out():
    result = perspective(transfers=(transfer(TOKEN4, 100, 8, WALLET_B, WALLET_B),))
    assert len(result.direct_erc20_flows) == 1
    assert result.direct_erc20_flows[0].direction == "SELF_TRANSFER"
    projection = next(item for item in result.currency_flows if item.currency_address == TOKEN4)
    assert projection.flow_status == "SELF_ONLY"
    assert projection.direct_in_total_raw == projection.direct_out_total_raw == projection.direct_net_raw == 0


def test_multiple_in_out_same_token_preserves_every_transfer_and_exact_totals():
    transfers = (
        transfer(TOKEN4, 10, 5, WALLET_C, WALLET_B),
        transfer(TOKEN4, 20, 6, WALLET_C, WALLET_B),
        transfer(TOKEN4, 7, 7, WALLET_B, WALLET_C),
        transfer(TOKEN4, 3, 8, WALLET_B, WALLET_C),
    )
    result = perspective(transfers=transfers)
    projection = next(item for item in result.currency_flows if item.currency_address == TOKEN4)
    assert len(result.direct_erc20_flows) == 4
    assert projection.flow_status == "DIRECT_IN_AND_OUT"
    assert (projection.direct_in_total_raw, projection.direct_out_total_raw,
            projection.direct_net_raw) == (30, 10, 20)


def test_unrelated_transfer_is_not_a_wallet_flow_but_leg_currency_remains_visible():
    result = perspective(transfers=(
        transfer(TOKEN4, 100, 8, "0x" + "d" * 40, "0x" + "e" * 40),))
    assert result.direct_erc20_flows == ()
    assert {item.flow_status for item in result.currency_flows} == {"NO_DIRECT_FLOW"}
    assert "NO_DIRECT_WALLET_FLOW" in result.coverage_flags


def test_same_currency_multiple_swaps_preserves_all_candidate_and_exact_leg_matches():
    result = perspective(transfers=(transfer(TOKEN5, 90, 8, WALLET_B, WALLET_C),))
    flow = result.direct_erc20_flows[0]
    assert len(flow.candidate_related_leg_ids) == 2
    assert len(flow.exact_amount_related_leg_ids) == 2
    assert len(flow.before_after_swap_positions) == 2
    assert {item.relative_position for item in flow.before_after_swap_positions} == {"AFTER_SWAP"}


def test_nonexact_amount_keeps_ambiguous_candidates_without_exact_match():
    flow = perspective(transfers=(
        transfer(TOKEN5, 91, 8, WALLET_B, WALLET_C),)).direct_erc20_flows[0]
    assert len(flow.candidate_related_leg_ids) == 2
    assert flow.exact_amount_related_leg_ids == ()


def test_unrelated_token_flow_has_no_candidate_leg():
    flow = perspective(transfers=(
        transfer("0x" + "d" * 40, 100, 8, WALLET_B, WALLET_C),)).direct_erc20_flows[0]
    assert flow.candidate_related_leg_ids == flow.exact_amount_related_leg_ids == ()


def test_nonzero_tx_value_from_wallet_is_top_level_native_out_only():
    context, swaps, legs = context_with_value(123)
    result = perspective(context=context, swaps=swaps, legs=legs)
    assert result.top_level_native_flows[0].direction == "TOP_LEVEL_NATIVE_OUT"
    assert result.top_level_native_flows[0].amount_wei == 123
    native_leg = next(leg for leg in legs if leg.currency_kind == "NATIVE")
    assert native_leg.amount_raw == -100
    assert native_leg.absolute_amount_raw != 123


def test_nonzero_tx_value_to_wallet_is_top_level_native_in_call_entry():
    context, swaps, legs = context_with_value(123)
    result = perspective(wallet=WALLET_C, context=context, swaps=swaps, legs=legs)
    assert result.wallet_is_tx_to is True
    assert result.top_level_native_flows[0].direction == "TOP_LEVEL_NATIVE_IN"


def test_zero_value_creates_no_native_flow_and_native_leg_only_adds_limitation():
    result = perspective()
    assert result.top_level_native_flows == ()
    assert "NATIVE_INTERNAL_FLOW_UNOBSERVED" in result.limitations
    assert "INCOMPLETE_NATIVE_VISIBILITY" in result.coverage_flags


def test_wallet_neither_transaction_endpoint_has_no_native_flow():
    context, swaps, legs = context_with_value(123)
    result = perspective(
        wallet="0x" + "d" * 40, context=context, swaps=swaps, legs=legs)
    assert result.wallet_is_tx_from is result.wallet_is_tx_to is False
    assert result.top_level_native_flows == ()


def test_swap_sender_and_v3_recipient_are_only_independent_matches():
    sender = perspective(wallet=WALLET_B)
    recipient = perspective(wallet=WALLET_C)
    assert sum(item.wallet_matches_swap_sender for item in sender.swap_address_matches) == 2
    assert sum(item.wallet_matches_v3_recipient for item in sender.swap_address_matches) == 0
    assert sum(item.wallet_matches_swap_sender for item in recipient.swap_address_matches) == 0
    assert sum(item.wallet_matches_v3_recipient for item in recipient.swap_address_matches) == 1


def test_sender_and_recipient_can_both_match_without_role_inference():
    context, swaps, legs, _ = bundle()
    v3 = next(item for item in swaps if item.evidence_kind == "V3_STYLE")
    v3_both = replace(v3, recipient=v3.sender)
    v3_legs = tuple(leg for leg in legs if leg.swap_evidence_id == v3.evidence_id)
    result = perspective(swaps=(v3_both,), legs=v3_legs)
    match = result.swap_address_matches[0]
    assert match.wallet_matches_swap_sender is match.wallet_matches_v3_recipient is True


def test_multi_swap_structure_and_no_float_projection_are_preserved():
    result = perspective(transfers=(transfer(TOKEN5, 90, 8, WALLET_B, WALLET_C),))
    assert len(result.swap_evidence_ids) == 2 and len(result.leg_ids) == 4
    assert_no_float(result.to_dict())


@pytest.mark.parametrize("forbidden", [
    "trader", "router", "buy", "sell", "token_bought", "token_sold",
])
def test_projection_has_no_role_protocol_or_trade_classification(forbidden):
    result = perspective(transfers=(transfer(TOKEN5, 90, 8, WALLET_B, WALLET_C),))
    assert forbidden not in json.dumps(result.to_dict()).lower()


def test_runner_requires_explicit_target_and_reports_synthetic_perspective():
    report = replay_paths([
        MIXED, POOLS / "v3_metadata.json", POOLS / "v4_initialize.json", CONTEXT],
        {TX_HASH: WALLET_B})
    assert report["perspectives_created"] == 1
    assert report["missing_targets"] == report["unused_targets"] == []
    assert report["perspectives"][0]["wallet_address"] == WALLET_B
    assert report["leg_replay_summary"] == {
        "swaps": 2, "legs": 4,
        "context_counts": {"FOUND": 1, "MISSING": 0, "CONFLICT": 0},
        "files_rejected": [], "evidence_rejections": [],
    }


def test_implementation_imports_no_network_database_trace_or_integration_modules():
    paths = (
        ROOT / "src/m3m3/events/evm_wallet_perspective_v1.py",
        ROOT / "src/m3m3/ingestion/evm/wallet_perspective_v1.py",
        ROOT / "scripts/audit/replay_evm_wallet_perspective_v1.py",
    )
    forbidden = {"urllib", "requests", "httpx", "web3", "socket", "sqlite3",
                 "psycopg", "shadow", "fusion", "campaign_supervisor"}
    source = ""
    for path in paths:
        source += path.read_text(encoding="utf-8")
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        assert imported.isdisjoint(forbidden)
    assert "debug_traceTransaction" not in source and "trace_transaction" not in source


def test_research_files_remain_ignored():
    import subprocess
    result = subprocess.run(
        ["git", "check-ignore", "data/research/evm_recon"], cwd=ROOT,
        capture_output=True, text=True, check=False)
    assert result.returncode == 0
