"""V4 Initialize acquisition tests use synthetic logs and injected transports."""
import ast
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import socket
import sqlite3
from urllib.error import URLError

import pytest

from m3m3.events.evm_pool_currency_v1 import CurrencyV1
from m3m3.events.wallet_v1 import evidence_hash
from m3m3.ingestion.evm.pool_currency_v1 import (
    INITIALIZE_TOPIC, PoolCurrencyIndexV1, parse_v4_initialize_capture,
)
from m3m3.ingestion.evm.swap_v1 import parse_swap_capture
from scripts.audit import acquire_evm_v4_initialize_evidence_v1 as acquisition
from scripts.audit.replay_evm_pool_currency_v1 import replay_paths

ROOT = Path(__file__).resolve().parents[2]
INITIALIZE_FIXTURE = ROOT / "tests/fixtures/evm_pool_currency_v1/v4_initialize.json"
SWAP_FIXTURE = ROOT / "tests/fixtures/evm_swap_v1/mixed.json"
MANAGER = "0x" + "e" * 40
POOL_A = "0x" + "33" * 32
POOL_B = "0x" + "44" * 32


@pytest.fixture(autouse=True)
def no_network_or_database(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("unexpected network or database access")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def fixture_log(pool_id=POOL_A):
    log = json.loads(INITIALIZE_FIXTURE.read_bytes())["rpc"]["receipt"]["result"]["logs"][0]
    log["topics"][1] = pool_id
    return log


class MockRpc:
    def __init__(self, logs=None, chain="0x3039"):
        self.logs = {POOL_A: [fixture_log()]} if logs is None else logs
        self.chain = chain
        self.requests = []
        self.calls = self.attempts = 0

    def call(self, method, params):
        self.requests.append((method, deepcopy(params)))
        self.calls += 1
        self.attempts += 1
        if method == "eth_chainId":
            return self.chain
        return deepcopy(self.logs.get(params[0]["topics"][1], []))


class Response:
    def __init__(self, payload):
        self.raw = json.dumps(payload).encode()

    def __enter__(self): return self
    def __exit__(self, *args): pass
    def read(self, size): return self.raw[:size]


def capture(rpc=None, pool_ids=None, to_blocks=None):
    return acquisition.acquire(
        rpc or MockRpc(), chain_id=12345, pool_manager=MANAGER,
        pool_ids=pool_ids or [POOL_A], to_blocks=to_blocks or [1],
    )


def encoded(value):
    return acquisition.canonical_json(value)


def resign(value):
    unsigned = deepcopy(value)
    unsigned.pop("payload_hash", None)
    value["payload_hash"] = evidence_hash(encoded(unsigned))
    return value


def v4_swap():
    return parse_swap_capture(SWAP_FIXTURE.read_bytes()).evidences[1]


def test_exact_manager_pool_topic_bounds_and_duplicate_deduplication():
    second = fixture_log(POOL_B)
    second["transactionHash"] = "0x" + "9" * 64
    rpc = MockRpc({POOL_A: [fixture_log()], POOL_B: [second]})
    value = capture(rpc, [POOL_B, POOL_A, POOL_A], [4, 5, 3])
    assert rpc.requests[0] == ("eth_chainId", [])
    assert [query["pool_id"] for query in value["queries"]] == [POOL_A, POOL_B]
    assert [query["to_block"] for query in value["queries"]] == [3, 4]
    for query in value["queries"]:
        assert query["method"] == "eth_getLogs"
        assert query["params"] == [{
            "address": MANAGER, "fromBlock": "0x0", "toBlock": hex(query["to_block"]),
            "topics": [INITIALIZE_TOPIC, query["pool_id"]],
        }]
    evidences = parse_v4_initialize_capture(encoded(value))
    assert len(evidences) == 2
    assert {item.pool_reference for item in evidences} == {POOL_A, POOL_B}
    assert value["payload_hash"] == evidence_hash(encoded({k: v for k, v in value.items() if k != "payload_hash"}))


def test_multiple_initialize_logs_preserved_native_and_conflict():
    first = fixture_log()
    second = deepcopy(first)
    second["transactionHash"] = "0x" + "9" * 64
    second["logIndex"] = "0x1"
    second["topics"][3] = "0x" + "0" * 24 + "f" * 40
    value = capture(MockRpc({POOL_A: [first, second]}))
    evidences = parse_v4_initialize_capture(encoded(value))
    assert len(evidences) == 2
    assert all(item.currency0 == CurrencyV1("NATIVE", None) for item in evidences)
    assert {item.currency1.address for item in evidences} == {"0x" + "5" * 40, "0x" + "f" * 40}
    result = PoolCurrencyIndexV1(evidences).resolve(v4_swap())
    assert result.resolution_status == "CONFLICT"
    assert len(result.resolution_evidence_ids) == 2


def test_initialize_temporality_and_exact_manager_pool_scope():
    evidence = parse_v4_initialize_capture(encoded(capture()))[0]
    swap = v4_swap()
    assert PoolCurrencyIndexV1([evidence]).resolve(swap).resolution_status == "RESOLVED"
    assert PoolCurrencyIndexV1([replace(evidence, block_number=2)]).resolve(swap).resolution_status == "UNRESOLVED"
    assert PoolCurrencyIndexV1([replace(evidence, block_number=1, log_index=2)]).resolve(swap).resolution_status == "UNRESOLVED"
    assert PoolCurrencyIndexV1([replace(evidence, pool_manager_address="0x" + "1" * 40)]).resolve(swap).resolution_status == "UNRESOLVED"
    assert PoolCurrencyIndexV1([replace(evidence, pool_reference=POOL_B)]).resolve(swap).resolution_status == "UNRESOLVED"


@pytest.mark.parametrize("mutation", ["manager", "pool_topic", "initialize_topic", "to_block", "from_block",
                                      "response_id", "result_type", "topic_count", "data_length", "payload_hash",
                                      "duplicate_query", "query_count"])
def test_capture_parser_rejects_malformed_artifacts(mutation):
    value = capture()
    query = value["queries"][0]
    log = value["rpc"]["logs"][0]["result"][0]
    if mutation == "manager": query["params"][0]["address"] = "0x" + "1" * 40
    elif mutation == "pool_topic": query["params"][0]["topics"][1] = POOL_B
    elif mutation == "initialize_topic": query["params"][0]["topics"][0] = "0x" + "1" * 64
    elif mutation == "to_block": query["params"][0]["toBlock"] = "0x2"
    elif mutation == "from_block": query["params"][0]["fromBlock"] = "0x1"
    elif mutation == "response_id": value["rpc"]["logs"][0]["id"] = 9
    elif mutation == "result_type": value["rpc"]["logs"][0]["result"] = {}
    elif mutation == "topic_count": log["topics"].pop()
    elif mutation == "data_length": log["data"] = "0x1"
    elif mutation == "payload_hash":
        value["payload_hash"] = "f" * 64
        with pytest.raises(ValueError, match="hash mismatch"):
            parse_v4_initialize_capture(encoded(value))
        return
    elif mutation == "duplicate_query":
        value["queries"].append(deepcopy(query))
        response = deepcopy(value["rpc"]["logs"][0])
        response["id"] = 3
        value["rpc"]["logs"].append(response)
    else:
        value["queries"] = value["queries"] * 33
        value["rpc"]["logs"] = value["rpc"]["logs"] * 33
    resign(value)
    with pytest.raises(ValueError):
        parse_v4_initialize_capture(encoded(value))


def test_chain_verification_stops_before_log_queries():
    rpc = MockRpc(chain="0x1")
    with pytest.raises(ValueError, match="chain id mismatch"):
        capture(rpc)
    assert rpc.requests == [("eth_chainId", [])]


def test_pool_id_input_limit_and_invalid_inputs_precede_rpc():
    rpc = MockRpc()
    with pytest.raises(ValueError, match="32"):
        capture(rpc, [POOL_A] * 33, [1] * 33)
    assert not rpc.requests
    with pytest.raises(ValueError, match="each PoolId"):
        capture(rpc, [POOL_A, POOL_B], [1])
    assert not rpc.requests
    with pytest.raises(ValueError, match="pool manager"):
        acquisition.acquire(rpc, chain_id=12345, pool_manager="0x" + "0" * 40,
                            pool_ids=[POOL_A], to_blocks=[1])
    assert not rpc.requests


def test_per_pool_log_limit():
    rpc = MockRpc({POOL_A: [fixture_log()] * (acquisition.MAX_V4_INITIALIZE_LOGS_PER_QUERY + 1)})
    with pytest.raises(ValueError, match="result limit"):
        capture(rpc)

    value = capture()
    value["rpc"]["logs"][0]["result"] *= acquisition.MAX_V4_INITIALIZE_LOGS_PER_QUERY + 1
    resign(value)
    with pytest.raises(ValueError, match="per-query limit"):
        parse_v4_initialize_capture(encoded(value))


def test_transport_allowlist_headers_call_budget_and_retries():
    requests, sleeps = [], []

    def opener(request, timeout):
        requests.append((request, timeout))
        if len(requests) == 1:
            raise URLError("temporary secret provider failure")
        body = json.loads(request.data)
        result = "0x3039" if body["method"] == "eth_chainId" else []
        return Response({"jsonrpc": "2.0", "id": body["id"], "result": result})

    rpc = acquisition.ReadOnlyInitializeRpc("https://example.invalid/secret", max_calls=2,
                                            retries=1, opener=opener, sleep=sleeps.append)
    assert rpc.call("eth_chainId", []) == "0x3039"
    assert rpc.call("eth_getLogs", [{}]) == []
    with pytest.raises(acquisition.RpcError, match="budget"):
        rpc.call("eth_getLogs", [{}])
    assert rpc.calls == 2 and rpc.attempts == 3
    assert len(requests) == 3
    for request, timeout in requests:
        headers = {name.lower(): value for name, value in request.header_items()}
        assert headers == {"content-type": "application/json", "accept": "application/json",
                           "user-agent": "M3M3-Trencher/1.0"}
        assert request.get_method() == "POST" and timeout == 30.0


@pytest.mark.parametrize("method", ["eth_call", "eth_sendTransaction", "eth_getBlockByNumber", "personal_unlockAccount"])
def test_unapproved_methods_never_reach_transport(method):
    rpc = acquisition.ReadOnlyInitializeRpc(
        "https://example.invalid", max_calls=2,
        opener=lambda *a, **k: pytest.fail("transport called"), sleep=lambda _: None)
    with pytest.raises(acquisition.RpcError, match="allowlist"):
        rpc.call(method, [])
    assert rpc.calls == rpc.attempts == 0


@pytest.mark.parametrize("kwargs", [{"max_calls": 1}, {"max_calls": 34}, {"max_calls": 2, "delay": 0},
                                    {"max_calls": 2, "timeout": 61}, {"max_calls": 2, "retries": 3}])
def test_transport_limits(kwargs):
    with pytest.raises(ValueError):
        acquisition.ReadOnlyInitializeRpc("https://example.invalid", **kwargs)


def test_oversized_response_and_endpoint_redaction():
    class Oversize:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, size): return b"x" * size

    rpc = acquisition.ReadOnlyInitializeRpc("https://secret.invalid/provider-token", max_calls=2, retries=0,
                                            opener=lambda *a, **k: Oversize(), sleep=lambda _: None)
    with pytest.raises(acquisition.RpcError) as caught:
        rpc.call("eth_chainId", [])
    assert "secret" not in str(caught.value).lower() and "http" not in str(caught.value).lower()


def test_main_env_output_redaction_and_exclusive_write(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(acquisition, "RESEARCH_ROOT", tmp_path)
    output = tmp_path / "v4.json"
    args = ["--rpc-url-env", "ROBINHOOD_RPC_URL", "--chain-id", "12345", "--pool-manager", MANAGER,
            "--pool-id", POOL_A, "--to-block", "1", "--output", str(output)]
    monkeypatch.delenv("ROBINHOOD_RPC_URL", raising=False)
    assert acquisition.main(args) == 2
    assert "not_run" in capsys.readouterr().out and not output.exists()

    endpoint = "https://example.invalid/provider-secret"
    monkeypatch.setenv("ROBINHOOD_RPC_URL", endpoint)
    rpc = MockRpc()
    monkeypatch.setattr(acquisition, "ReadOnlyInitializeRpc", lambda *a, **k: rpc)
    assert acquisition.main(args) == 0
    report = capsys.readouterr().out
    assert endpoint not in report and "provider-secret" not in report
    assert output.exists() and len(parse_v4_initialize_capture(output.read_bytes())) == 1
    assert acquisition.main(args) == 2
    assert "rejected" in capsys.readouterr().out


def test_offline_runner_consumes_initialize_capture(tmp_path):
    target = tmp_path / "v4.json"
    target.write_bytes(encoded(capture()))
    report = replay_paths([SWAP_FIXTURE, target])
    assert report["v4_initialize_captures_processed"] == 1
    assert report["initialize_evidences"] == 1
    assert report["by_kind"]["V4_STYLE"]["RESOLVED"] == 1
    assert report["by_kind"]["V3_STYLE"]["UNRESOLVED"] == 1
    assert not report["files_rejected"] and not report["conflicting_pool_keys"]


def test_no_database_trade_or_protocol_integration():
    path = ROOT / "scripts/audit/acquire_evm_v4_initialize_evidence_v1.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    forbidden = {"sqlite3", "sqlalchemy", "storage", "shadow", "fusion", "campaign",
                 "capital_migration", "wallet_intelligence", "training"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import): names = [item.name for item in node.names]
        elif isinstance(node, ast.ImportFrom): names = [node.module or ""]
        else: continue
        assert not any(set(name.split(".")) & forbidden for name in names)
    serialized = json.dumps(capture())
    assert all(text not in serialized for text in ("BUY", "SELL", "protocol", "endpoint"))


def test_research_output_is_git_ignored():
    import subprocess
    result = subprocess.run(["git", "check-ignore", "data/research/evm_recon/v4-initialize.json"],
                            cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0
