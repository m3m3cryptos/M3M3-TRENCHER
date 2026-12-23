"""Strict offline transaction-envelope evidence and bounded acquisition tests."""
import ast
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
import hashlib
import json
from pathlib import Path
import socket
import sqlite3
import urllib.request

import pytest

from m3m3.ingestion.evm.transaction_context_v1 import (
    TransactionContextIndexV1, parse_transaction_context_capture,
)
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from scripts.audit.acquire_evm_transaction_context_v1 import (
    MAX_BLOCKS, MAX_RESPONSE_BYTES, METHODS, TransactionContextRpc, acquire, main as acquire_main,
)
from scripts.audit.replay_evm_transaction_legs_v1 import replay_paths

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/evm_transaction_context_v1/capture.json"
MIXED = ROOT / "tests/fixtures/evm_swap_v1/mixed.json"
POOL_FIXTURES = ROOT / "tests/fixtures/evm_pool_currency_v1"
TX_HASH = "0x" + "1" * 64
BLOCK_HASH = "0x" + "2" * 64


@pytest.fixture(autouse=True)
def offline_only(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("network/database access is prohibited")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(urllib.request, "urlopen", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def fixture():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def encoded(value):
    payload = {key: value[key] for key in ("schema_version", "chain_id", "query", "blocks")}
    value["payload_hash"] = hashlib.sha256(canonical_json(payload)).hexdigest()
    return canonical_json(value)


def context(value=None):
    return parse_transaction_context_capture(
        FIXTURE.read_bytes() if value is None else encoded(value),
        source_reference="synthetic:transaction-context")[0]


def block_result(*, extra=False):
    tx = deepcopy(fixture()["blocks"][0]["transactions"][0])
    transactions = [tx]
    if extra:
        other = deepcopy(tx)
        other["hash"] = "0x" + "9" * 64
        other["transactionIndex"] = "0x1"
        transactions.append(other)
    return {"number": "0x1", "hash": BLOCK_HASH, "transactions": transactions}


class FakeRpc:
    def __init__(self, block=None):
        self.block = block or block_result()
        self.calls = []

    def call(self, method, params):
        self.calls.append((method, params))
        return "0x3039" if method == "eth_chainId" else self.block


class Response:
    def __init__(self, payload):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, size):
        return self.payload


def test_context_contract_exact_fields_selector_and_deterministic_id():
    first, second = context(), context()
    assert first.context_id == second.context_id
    assert first.chain == "eip155:12345" and first.tx_hash == TX_HASH
    assert (first.block_number, first.transaction_index) == (1, 0)
    assert first.from_address == "0x" + "b" * 40
    assert first.to_address == "0x" + "c" * 40
    assert first.value_wei == 0 and first.input_data == "0x3593564c00"
    assert first.input_selector == "0x3593564c" and first.transaction_type == 2
    assert first.to_dict()["value_wei"] == "0"
    with pytest.raises(FrozenInstanceError):
        first.value_wei = 1


def test_parser_normalizes_transaction_addresses_hash_and_input():
    value = fixture()
    tx = value["blocks"][0]["transactions"][0]
    for key in ("hash", "blockHash", "from", "to", "input"):
        tx[key] = "0X" + tx[key][2:].upper()
    parsed = context(value)
    assert parsed.tx_hash == TX_HASH
    assert parsed.from_address == "0x" + "b" * 40
    assert parsed.input_data == "0x3593564c00"


@pytest.mark.parametrize("input_data,selector", [
    ("0x", None), ("0x12", None), ("0x123456", None),
    ("0x12345678", "0x12345678"), ("0x1234567800", "0x12345678"),
])
def test_empty_short_and_selector_input(input_data, selector):
    value = fixture()
    value["blocks"][0]["transactions"][0]["input"] = input_data
    assert context(value).input_selector == selector


@pytest.mark.parametrize("value_hex,expected", [
    ("0x0", 0), ("0x7b", 123), ("0x" + "f" * 64, (1 << 256) - 1),
])
def test_exact_uint256_native_value(value_hex, expected):
    value = fixture()
    value["blocks"][0]["transactions"][0]["value"] = value_hex
    parsed = context(value)
    assert type(parsed.value_wei) is int and parsed.value_wei == expected
    assert not isinstance(parsed.to_dict()["value_wei"], float)


def test_contract_creation_has_explicit_null_to_address():
    value = fixture()
    value["blocks"][0]["transactions"][0]["to"] = None
    assert context(value).to_address is None


@pytest.mark.parametrize("field,bad", [
    ("from", "0x1"), ("to", "0x" + "g" * 40), ("hash", "0x1"),
    ("value", "0x00"), ("transactionIndex", True), ("input", "0x1"),
])
def test_malformed_transaction_fields_are_rejected(field, bad):
    value = fixture()
    value["blocks"][0]["transactions"][0][field] = bad
    with pytest.raises(ValueError):
        context(value)


def test_wrong_block_is_rejected():
    value = fixture()
    value["blocks"][0]["transactions"][0]["blockNumber"] = "0x2"
    with pytest.raises(ValueError, match="placement"):
        context(value)


def test_duplicate_transaction_index_is_rejected():
    value = fixture()
    duplicate = deepcopy(value["blocks"][0]["transactions"][0])
    duplicate["hash"] = "0x" + "9" * 64
    value["query"]["target_tx_hashes"].append(duplicate["hash"])
    value["query"]["target_tx_hashes"].sort()
    value["blocks"][0]["transactions"].append(duplicate)
    with pytest.raises(ValueError, match="duplicate"):
        context(value)


def test_payload_hash_and_exact_target_filter_are_enforced():
    value = fixture()
    value["payload_hash"] = "0" * 64
    with pytest.raises(ValueError, match="payload hash"):
        parse_transaction_context_capture(canonical_json(value))
    value = fixture()
    value["query"]["target_tx_hashes"] = ["0x" + "9" * 64]
    with pytest.raises(ValueError, match="non-target"):
        context(value)


def test_index_exact_join_duplicate_deduplication_missing_and_conflict():
    first = context()
    index = TransactionContextIndexV1((first, first))
    found = index.resolve(first.chain, first.tx_hash)
    assert found.resolution_status == "FOUND" and found.context == first
    assert len(index.contexts) == 1
    assert index.resolve(first.chain, "0x" + "9" * 64).resolution_status == "MISSING"
    conflicting = replace(first, value_wei=1, raw_evidence_hash="b" * 64)
    index.add(conflicting)
    result = index.resolve(first.chain, first.tx_hash)
    assert result.resolution_status == "CONFLICT" and result.context is None
    assert len(result.context_ids) == 2


def test_acquisition_allowlist_headers_full_block_and_exact_filtering():
    seen = []
    responses = [
        canonical_json({"jsonrpc": "2.0", "id": 1, "result": "0x3039"}),
        canonical_json({"jsonrpc": "2.0", "id": 2, "result": block_result(extra=True)}),
    ]

    def opener(request, timeout):
        seen.append(request)
        return Response(responses.pop(0))

    rpc = TransactionContextRpc("https://rpc.invalid", delay=0.01, timeout=1,
                                retries=0, opener=opener, sleep=lambda _: None)
    result = acquire(rpc, expected_chain_id=12345, blocks=[1], target_tx_hashes=[TX_HASH])
    assert METHODS == {"eth_chainId", "eth_getBlockByNumber"}
    assert len(result["blocks"][0]["transactions"]) == 1
    assert result["blocks"][0]["transactions"][0]["hash"] == TX_HASH
    assert all(request.get_header("Content-type") == "application/json" for request in seen)
    assert all(request.get_header("Accept") == "application/json" for request in seen)
    assert all(request.get_header("User-agent") == "M3M3-Trencher/1.0" for request in seen)
    request_bodies = [json.loads(request.data) for request in seen]
    assert request_bodies[1]["params"] == ["0x1", True]
    assert "https://rpc.invalid" not in json.dumps(result)


def test_acquisition_limits_blocks_retries_and_response_size():
    assert MAX_BLOCKS == 16 and MAX_RESPONSE_BYTES == 16 * 1024 * 1024
    with pytest.raises(ValueError):
        acquire(FakeRpc(), expected_chain_id=12345, blocks=list(range(17)), target_tx_hashes=[TX_HASH])
    with pytest.raises(ValueError):
        TransactionContextRpc("https://rpc.invalid", retries=4)
    rpc = TransactionContextRpc(
        "https://rpc.invalid", retries=0,
        opener=lambda *args, **kwargs: Response(b"x" * (MAX_RESPONSE_BYTES + 1)))
    with pytest.raises(ValueError, match="size"):
        rpc.call("eth_chainId", [])


@pytest.mark.parametrize("method", [
    "eth_getTransactionByHash", "eth_getTransactionReceipt", "eth_call",
    "eth_sendRawTransaction", "debug_traceTransaction",
])
def test_acquisition_rejects_every_non_allowlisted_method(method):
    rpc = TransactionContextRpc("https://rpc.invalid", retries=0)
    with pytest.raises(ValueError, match="allowlist"):
        rpc.call(method, [])


def test_acquisition_rejects_wrong_chain_missing_target_and_too_many_fields():
    rpc = FakeRpc()
    with pytest.raises(ValueError, match="chain"):
        acquire(rpc, expected_chain_id=1, blocks=[1], target_tx_hashes=[TX_HASH])
    with pytest.raises(ValueError, match="not found"):
        acquire(FakeRpc(), expected_chain_id=12345, blocks=[1],
                target_tx_hashes=["0x" + "9" * 64])
    block = block_result()
    block["transactions"][0]["secretProviderField"] = "must not persist"
    capture = acquire(FakeRpc(block), expected_chain_id=12345, blocks=[1], target_tx_hashes=[TX_HASH])
    assert "secretProviderField" not in json.dumps(capture)


def test_acquisition_cli_does_not_run_without_configured_endpoint(monkeypatch, tmp_path, capsys):
    monkeypatch.delenv("MISSING_RPC_FOR_TEST", raising=False)
    output = ROOT / "data/research/evm_recon/never-created-context-test.json"
    code = acquire_main([
        "--rpc-url-env", "MISSING_RPC_FOR_TEST", "--chain-id", "12345",
        "--block", "1", "--target-tx", TX_HASH, "--output", str(output)])
    result = json.loads(capsys.readouterr().out)
    assert code == 2 and result["rpc_requests"] == 0 and not output.exists()


def test_multi_swap_runner_shares_one_context_and_does_not_assign_value_to_native_leg(tmp_path):
    value = fixture()
    value["blocks"][0]["transactions"][0]["value"] = "0x7b"
    capture = tmp_path / "context.json"
    capture.write_bytes(encoded(value))
    report = replay_paths([
        MIXED, POOL_FIXTURES / "v3_metadata.json",
        POOL_FIXTURES / "v4_initialize.json", capture])
    assert report["transaction_context_counts"] == {"FOUND": 1, "MISSING": 0, "CONFLICT": 0}
    assert report["transaction_contexts_processed"] == 1
    assert len(report["transactions"]) == 1 and len(report["transactions"][0]["swaps"]) == 2
    attributions = [row["attribution"] for row in report["attributions"]]
    assert {row["transaction_native_value_wei"] for row in attributions} == {"123"}
    assert len({row["transaction_context_id"] for row in attributions}) == 1
    native_leg = next(leg for row in attributions for leg in row["legs"]
                      if leg["currency_kind"] == "NATIVE")
    assert native_leg["amount_raw"] == "-100"
    assert "value_wei" not in native_leg


def test_runner_reports_receipt_context_block_mismatch_as_conflict(tmp_path):
    value = fixture()
    value["query"]["blocks"] = [2]
    value["blocks"][0]["block_number"] = 2
    value["blocks"][0]["transactions"][0]["blockNumber"] = "0x2"
    capture = tmp_path / "context.json"
    capture.write_bytes(encoded(value))
    report = replay_paths([
        MIXED, POOL_FIXTURES / "v3_metadata.json",
        POOL_FIXTURES / "v4_initialize.json", capture])
    assert report["transaction_context_counts"]["CONFLICT"] == 1
    assert report["transaction_context_mismatches"][0]["reason"] == "RECEIPT_OR_SWAP_CONTEXT_MISMATCH"
    assert report["transaction_context_mismatches"][0]["fields"] == ["block_number"]
    assert all(row["attribution"]["transaction_native_value_wei"] is None
               for row in report["attributions"])


@pytest.mark.parametrize("field,bad", [
    ("transactionIndex", "0x1"),
    ("from", "0x" + "d" * 40),
    ("to", "0x" + "d" * 40),
])
def test_runner_cross_checks_optional_receipt_envelope_fields(tmp_path, field, bad):
    receipt_value = json.loads(MIXED.read_text(encoding="utf-8"))
    receipt = receipt_value["rpc"]["receipt"]["result"]
    receipt.update({"transactionIndex": "0x0", "from": "0x" + "b" * 40,
                    "to": "0x" + "c" * 40})
    receipt[field] = bad
    receipt_capture = tmp_path / "receipt.json"
    receipt_capture.write_text(json.dumps(receipt_value), encoding="utf-8")
    report = replay_paths([
        receipt_capture, POOL_FIXTURES / "v3_metadata.json",
        POOL_FIXTURES / "v4_initialize.json", FIXTURE])
    assert report["transaction_context_counts"]["CONFLICT"] == 1
    expected = {"transactionIndex": "transaction_index", "from": "from_address", "to": "to_address"}[field]
    assert report["transaction_context_mismatches"][0]["fields"] == [expected]


@pytest.mark.parametrize("forbidden", [
    "protocol", "router", "trader", "wallet_owner", "buy", "sell",
])
def test_context_projection_has_no_role_or_trade_attribution(forbidden):
    assert forbidden not in json.dumps(context().to_dict()).lower()


def test_implementation_has_no_database_trace_or_live_collector_imports():
    paths = [
        ROOT / "src/m3m3/events/evm_transaction_context_v1.py",
        ROOT / "src/m3m3/ingestion/evm/transaction_context_v1.py",
        ROOT / "scripts/audit/acquire_evm_transaction_context_v1.py",
    ]
    forbidden = {"sqlite3", "psycopg", "web3", "shadow", "fusion", "campaign_supervisor"}
    for path in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        assert imported.isdisjoint(forbidden)
    source = "\n".join(path.read_text(encoding="utf-8") for path in paths)
    assert "debug_traceTransaction" not in source
    assert "eth_getTransactionByHash" not in source


def test_research_outputs_remain_ignored():
    import subprocess
    result = subprocess.run(
        ["git", "check-ignore", "data/research/evm_recon"], cwd=ROOT,
        capture_output=True, text=True, check=False)
    assert result.returncode == 0
