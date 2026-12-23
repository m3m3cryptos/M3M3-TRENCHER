"""Offline transaction-leg attribution; no node, database, roles, or trading."""
import ast
from dataclasses import FrozenInstanceError, replace
import json
from pathlib import Path
import socket
import sqlite3
import urllib.request

import pytest

from m3m3.events.evm_pool_currency_v1 import CurrencyV1, ResolvedSwapCurrenciesV1
from m3m3.events.evm_transaction_leg_v1 import EvmSwapLegAttributionV1
from m3m3.ingestion.evm.pool_currency_v1 import (
    PoolCurrencyIndexV1, parse_pool_currency_capture, parse_v3_metadata,
)
from m3m3.ingestion.evm.swap_v1 import parse_swap_capture
from m3m3.ingestion.evm.transaction_legs_v1 import attribute_swap_legs
from scripts.audit.replay_evm_transaction_legs_v1 import main, replay_paths

ROOT = Path(__file__).resolve().parents[2]
MIXED = ROOT / "tests/fixtures/evm_swap_v1/mixed.json"
POOL_FIXTURES = ROOT / "tests/fixtures/evm_pool_currency_v1"
MODULES = (
    ROOT / "src/m3m3/events/evm_transaction_leg_v1.py",
    ROOT / "src/m3m3/ingestion/evm/transaction_legs_v1.py",
    ROOT / "scripts/audit/replay_evm_transaction_legs_v1.py",
)


@pytest.fixture(autouse=True)
def offline_only(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("network/database access is prohibited")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(urllib.request, "urlopen", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def setup():
    replay = parse_swap_capture(MIXED.read_bytes())
    v3 = parse_v3_metadata((POOL_FIXTURES / "v3_metadata.json").read_bytes())
    v4_replay = parse_pool_currency_capture((POOL_FIXTURES / "v4_initialize.json").read_bytes())
    index = PoolCurrencyIndexV1((v3,) + v4_replay.pool_evidences)
    return replay, index


def resolved(swap, index):
    result = index.resolve(swap)
    assert result.resolution_status == "RESOLVED"
    return result


def transfer(token, amount, index=8, from_address=None, to_address=None):
    return {
        "log_index": index, "token_emitter": token,
        "from": from_address or "0x" + "b" * 40,
        "to": to_address or "0x" + "c" * 40,
        "raw_amount": str(amount),
    }


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values():
            assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_v3_ordered_pool_delta_legs_preserve_sign_context_and_provenance():
    replay, index = setup()
    swap = replay.evidences[0]
    attribution = attribute_swap_legs(
        swap, resolved(swap, index), pool_evidences=index.evidences)
    first, second = attribution.legs
    assert [(leg.leg_index, leg.currency_address, leg.amount_raw, leg.pool_delta) for leg in attribution.legs] == [
        (0, "0x" + "4" * 40, 100, "INCREASE"),
        (1, "0x" + "5" * 40, -90, "DECREASE"),
    ]
    assert first.absolute_amount_raw == 100 and second.absolute_amount_raw == 90
    assert first.pool_reference == swap.emitter_address
    assert first.sender == swap.sender and first.recipient == swap.recipient
    assert first.swap_raw_evidence_hash == swap.raw_evidence_hash
    assert first.resolution_evidence_ids == attribution.legs[1].resolution_evidence_ids
    assert first.pool_id is None and first.swap_fee is None


def test_v4_ordered_pool_delta_legs_preserve_manager_poolid_fee_hooks():
    replay, index = setup()
    swap = replay.evidences[1]
    attribution = attribute_swap_legs(
        swap, resolved(swap, index), pool_evidences=index.evidences)
    first, second = attribution.legs
    assert (first.currency_kind, first.currency_address, first.amount_raw, first.pool_delta) == (
        "NATIVE", None, -100, "DECREASE")
    assert (second.currency_kind, second.currency_address, second.amount_raw, second.pool_delta) == (
        "ERC20", "0x" + "5" * 40, 90, "INCREASE")
    assert first.pool_reference == swap.emitter_address and first.pool_id == swap.pool_id
    assert first.sender == swap.sender and first.recipient is None
    assert first.swap_fee == 3000 and first.initialization_fee == 3000
    assert first.hooks_address == "0x" + "9" * 40


def test_native_leg_skips_erc20_lookup_and_has_no_symbol():
    replay, index = setup()
    swap = replay.evidences[1]
    candidate = transfer("0x" + "5" * 40, 100)
    result = attribute_swap_legs(
        swap, resolved(swap, index), transfers=(candidate,), pool_evidences=index.evidences)
    native = result.legs[0]
    assert native.correlation_status == "NATIVE_NO_ERC20_TRANSFER"
    assert native.transfer_candidates == ()
    assert "symbol" not in json.dumps(native.to_dict()).lower()


@pytest.mark.parametrize("status", ["PARTIAL", "UNRESOLVED", "CONFLICT"])
def test_nonresolved_status_never_creates_definitive_legs(status):
    swap = setup()[0].evidences[0]
    currency0 = CurrencyV1("ERC20", "0x" + "4" * 40) if status == "PARTIAL" else None
    ids = ("1" * 64,) if status != "UNRESOLVED" else ()
    resolution = ResolvedSwapCurrenciesV1(swap.evidence_id, status, currency0, None, ids, "TEST")
    result = attribute_swap_legs(swap, resolution)
    assert result.legs == ()
    assert result.diagnostic == f"NO_DEFINITIVE_LEGS_{status}"


def test_zero_amount_is_explicit_zero_pool_delta():
    replay, index = setup()
    swap = replace(replay.evidences[0], amount0_raw=0)
    result = attribute_swap_legs(swap, resolved(swap, index), pool_evidences=index.evidences)
    assert result.legs[0].amount_raw == result.legs[0].absolute_amount_raw == 0
    assert result.legs[0].pool_delta == "ZERO"


@pytest.mark.parametrize("amounts,expected", [
    ((100,), "ONE_EXACT_AMOUNT_CANDIDATE"),
    ((100, 100), "MULTIPLE_EXACT_AMOUNT_CANDIDATES"),
    ((99,), "NON_EXACT_CANDIDATES_ONLY"),
    ((), "NO_TRANSFER_EVIDENCE"),
])
def test_erc20_transfer_correlation_statuses_are_descriptive(amounts, expected):
    replay, index = setup()
    swap = replay.evidences[0]
    token = "0x" + "4" * 40
    transfers = tuple(transfer(token, amount, 8 + offset) for offset, amount in enumerate(amounts))
    result = attribute_swap_legs(
        swap, resolved(swap, index), transfers=transfers, pool_evidences=index.evidences)
    leg = result.legs[0]
    assert leg.correlation_status == expected
    assert len(leg.transfer_candidates) == len(amounts)


def test_transfer_rejection_is_explicit_and_does_not_claim_absence():
    replay, index = setup()
    swap = replay.evidences[0]
    result = attribute_swap_legs(
        swap, resolved(swap, index), transfer_evidence_rejected=True,
        pool_evidences=index.evidences)
    assert {leg.correlation_status for leg in result.legs} == {"TRANSFER_EVIDENCE_REJECTED"}
    assert result.transfer_evidence_rejected is True


def test_candidates_preserve_position_endpoints_and_address_touches():
    replay, index = setup()
    swap = replay.evidences[0]
    token = "0x" + "4" * 40
    before = transfer(token, 100, 0, swap.emitter_address, swap.sender)
    after = transfer(token, 99, 7, swap.recipient, "0x" + "d" * 40)
    leg = attribute_swap_legs(
        swap, resolved(swap, index), transfers=(before, after),
        pool_evidences=index.evidences).legs[0]
    assert [candidate.relative_position for candidate in leg.transfer_candidates] == [
        "BEFORE_SWAP", "AFTER_SWAP"]
    assert leg.transfer_candidates[0].address_touch == ("EMITTER", "POOL", "SENDER")
    assert leg.transfer_candidates[1].address_touch == ("RECIPIENT",)


def test_transaction_value_stays_at_attribution_level_and_is_never_a_leg():
    replay, index = setup()
    swap = replay.evidences[1]
    result = attribute_swap_legs(
        swap, resolved(swap, index), transaction_native_value_wei=123,
        pool_evidences=index.evidences)
    assert result.transaction_native_value_wei == 123
    assert result.to_dict()["transaction_native_value_wei"] == "123"
    assert all("transaction_native_value_wei" not in leg.to_dict() for leg in result.legs)


def test_multiple_swaps_in_one_transaction_are_not_netted_or_merged():
    replay, index = setup()
    results = [attribute_swap_legs(
        swap, resolved(swap, index), pool_evidences=index.evidences)
        for swap in replay.evidences]
    assert len(results) == 2 and sum(len(result.legs) for result in results) == 4
    assert results[0].swap_evidence_id != results[1].swap_evidence_id
    assert [leg.amount_raw for result in results for leg in result.legs] == [100, -90, -100, 90]


def test_same_currency_across_multiple_swaps_remains_two_distinct_legs():
    replay, index = setup()
    results = [attribute_swap_legs(
        swap, resolved(swap, index), pool_evidences=index.evidences)
        for swap in replay.evidences]
    v3_currency1, v4_currency1 = results[0].legs[1], results[1].legs[1]
    assert v3_currency1.currency_address == v4_currency1.currency_address == "0x" + "5" * 40
    assert v3_currency1.leg_id != v4_currency1.leg_id
    assert (v3_currency1.amount_raw, v4_currency1.amount_raw) == (-90, 90)


def test_ids_are_deterministic_contracts_are_frozen_and_json_has_no_floats():
    replay, index = setup()
    swap = replay.evidences[0]
    a = attribute_swap_legs(swap, resolved(swap, index), pool_evidences=index.evidences)
    b = attribute_swap_legs(swap, resolved(swap, index), pool_evidences=index.evidences)
    assert [leg.leg_id for leg in a.legs] == [leg.leg_id for leg in b.legs]
    with pytest.raises(FrozenInstanceError):
        a.legs[0].amount_raw = 1
    assert_no_float(a.to_dict())


@pytest.mark.parametrize("forbidden", [
    "buy", "sell", "token_bought", "token_sold", "wallet_direction", "wallet_role",
])
def test_projection_has_no_wallet_or_trading_semantics(forbidden):
    replay, index = setup()
    projection = attribute_swap_legs(
        replay.evidences[0], resolved(replay.evidences[0], index),
        pool_evidences=index.evidences).to_dict()
    assert forbidden not in json.dumps(projection).lower()


def test_input_resolution_must_belong_to_swap():
    replay, index = setup()
    with pytest.raises(ValueError, match="does not belong"):
        attribute_swap_legs(replay.evidences[0], resolved(replay.evidences[1], index))


@pytest.mark.parametrize("bad", [-1, 1.0, True, "1"])
def test_transaction_value_is_strict_uint256(bad):
    replay, index = setup()
    swap = replay.evidences[0]
    with pytest.raises(ValueError):
        attribute_swap_legs(swap, resolved(swap, index), transaction_native_value_wei=bad)


def test_runner_resolves_two_swaps_and_retains_each_transaction_entry():
    report = replay_paths([
        MIXED, POOL_FIXTURES / "v3_metadata.json", POOL_FIXTURES / "v4_initialize.json"])
    assert report["swap_evidences_processed"] == 2
    assert report["resolution_counts"] == {
        "RESOLVED": 2, "PARTIAL": 0, "UNRESOLVED": 0, "CONFLICT": 0}
    assert report["legs_generated"] == 4
    assert report["currency_kind_counts"] == {"ERC20": 3, "NATIVE": 1}
    assert report["pool_delta_counts"] == {"INCREASE": 2, "DECREASE": 2, "ZERO": 0}
    assert len(report["transactions"]) == 1
    assert [row["swap_log_index"] for row in report["transactions"][0]["swaps"]] == [1, 2]
    assert "net" not in json.dumps(report["transactions"]).lower()


def test_cli_prints_canonical_json(capsys):
    code = main([str(MIXED), str(POOL_FIXTURES / "v3_metadata.json"),
                 str(POOL_FIXTURES / "v4_initialize.json")])
    output = capsys.readouterr().out.strip()
    assert code == 0
    assert json.loads(output)["schema_version"] == "evm-transaction-leg-replay/v1"
    assert output == json.dumps(json.loads(output), sort_keys=True, separators=(",", ":"))


@pytest.mark.parametrize("transfer_position", [0, 3])
def test_runner_marks_erc20_legs_when_transfer_shaped_log_is_rejected(tmp_path, transfer_position):
    value = json.loads(MIXED.read_text(encoding="utf-8"))
    value["rpc"]["receipt"]["result"]["logs"][transfer_position]["topics"].pop()
    capture = tmp_path / "malformed-transfer.json"
    capture.write_text(json.dumps(value), encoding="utf-8")
    report = replay_paths([
        capture, POOL_FIXTURES / "v3_metadata.json", POOL_FIXTURES / "v4_initialize.json"])
    erc20 = [leg for row in report["attributions"]
             for leg in row["attribution"]["legs"] if leg["currency_kind"] == "ERC20"]
    assert report["transfer_rejections"]
    assert {leg["correlation_status"] for leg in erc20} == {"TRANSFER_EVIDENCE_REJECTED"}


def test_runner_treats_upstream_omissions_as_incomplete_transfer_evidence(tmp_path):
    value = json.loads(MIXED.read_text(encoding="utf-8"))
    value["malformed_logs_omitted"] = 1
    capture = tmp_path / "omitted-log.json"
    capture.write_text(json.dumps(value), encoding="utf-8")
    report = replay_paths([
        capture, POOL_FIXTURES / "v3_metadata.json", POOL_FIXTURES / "v4_initialize.json"])
    erc20 = [leg for row in report["attributions"]
             for leg in row["attribution"]["legs"] if leg["currency_kind"] == "ERC20"]
    assert report["upstream_logs_omitted"] == 1
    assert {leg["correlation_status"] for leg in erc20} == {"TRANSFER_EVIDENCE_REJECTED"}


def test_implementation_imports_no_network_database_or_integration_modules():
    forbidden = {"requests", "httpx", "web3", "socket", "sqlite3", "psycopg",
                 "shadow", "fusion", "campaign_supervisor"}
    for path in MODULES:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        assert imported.isdisjoint(forbidden)


def test_research_captures_remain_gitignored():
    import subprocess
    result = subprocess.run(
        ["git", "check-ignore", "data/research/evm_recon"], cwd=ROOT,
        text=True, capture_output=True, check=False)
    assert result.returncode == 0


def test_contract_rejects_status_candidate_contradiction():
    replay, index = setup()
    swap = replay.evidences[0]
    leg = attribute_swap_legs(
        swap, resolved(swap, index), pool_evidences=index.evidences).legs[0]
    with pytest.raises(ValueError, match="contradicts"):
        replace(leg, correlation_status="ONE_EXACT_AMOUNT_CANDIDATE")


def test_attribution_contract_rejects_nonresolved_legs():
    replay, index = setup()
    swap = replay.evidences[0]
    leg = attribute_swap_legs(
        swap, resolved(swap, index), pool_evidences=index.evidences).legs[0]
    with pytest.raises(ValueError):
        EvmSwapLegAttributionV1(swap.evidence_id, "UNRESOLVED", (leg,), "BAD")
