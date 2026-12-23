"""Bounded acquisition tests use injected transports; never contact a node."""
import ast
from copy import deepcopy
import json
from pathlib import Path
import socket
import sqlite3
from urllib.error import URLError

import pytest

from m3m3.ingestion.evm.pool_currency_v1 import FACTORY_POOL_TOPIC, parse_factory_capture
from scripts.audit import acquire_evm_pool_factory_evidence_v1 as acquisition

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/evm_pool_currency_v1/v3_factory_event.json"
FACTORY = "0x" + "6" * 40
TOKEN0 = "0x" + "4" * 40
TOKEN1 = "0x" + "5" * 40


@pytest.fixture(autouse=True)
def no_network_or_database(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("unexpected network or database access")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def fixture_log():
    return json.loads(FIXTURE.read_bytes())["rpc"]["logs"]["result"][0]


class MockRpc:
    def __init__(self, logs=None):
        self.logs = [fixture_log()] if logs is None else logs
        self.requests = []
        self.calls = self.attempts = 0

    def call(self, method, params):
        self.requests.append((method, params))
        self.calls += 1
        self.attempts += 1
        return "0x3039" if method == "eth_chainId" else deepcopy(self.logs)


class Response:
    def __init__(self, payload):
        self.raw = json.dumps(payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def read(self, size):
        return self.raw[:size]


def acquire(rpc=None):
    return acquisition.acquire(rpc or MockRpc(), chain_id=12345, factory=FACTORY,
                               token0=TOKEN0, token1=TOKEN1, to_block=1)


def test_exact_bounded_filter_and_sanitized_capture():
    rpc = MockRpc()
    capture = acquire(rpc)
    assert rpc.requests == [
        ("eth_chainId", []),
        ("eth_getLogs", [{
            "address": FACTORY,
            "fromBlock": "0x0",
            "toBlock": "0x1",
            "topics": [FACTORY_POOL_TOPIC,
                       "0x" + "0" * 24 + TOKEN0[2:],
                       "0x" + "0" * 24 + TOKEN1[2:]],
        }]),
    ]
    assert capture["schema_version"] == "evm-v3-factory-pool-event-capture/v1"
    assert set(capture) == {"schema_version", "chain_id", "query", "rpc"}
    assert len(parse_factory_capture(acquisition.canonical_json(capture))) == 1
    assert "endpoint" not in json.dumps(capture).lower()


def test_transport_allowlist_headers_and_call_budget():
    requests = []

    def opener(request, timeout):
        requests.append((request, timeout))
        body = json.loads(request.data)
        result = "0x3039" if body["method"] == "eth_chainId" else []
        return Response({"jsonrpc": "2.0", "id": body["id"], "result": result})

    rpc = acquisition.ReadOnlyFactoryRpc("https://example.invalid/secret", opener=opener, sleep=lambda _: None)
    assert rpc.call("eth_chainId", []) == "0x3039"
    assert rpc.call("eth_getLogs", [{}]) == []
    with pytest.raises(acquisition.RpcError, match="budget"):
        rpc.call("eth_getLogs", [{}])
    assert rpc.calls == rpc.attempts == 2
    for request, timeout in requests:
        headers = {name.lower(): value for name, value in request.header_items()}
        assert headers == {"content-type": "application/json", "accept": "application/json",
                           "user-agent": "M3M3-Trencher/1.0"}
        assert request.get_method() == "POST" and timeout == 30.0


@pytest.mark.parametrize("method", ["eth_call", "eth_sendTransaction", "eth_getBlockByNumber", "personal_unlockAccount"])
def test_unapproved_rpc_methods_never_reach_transport(method):
    rpc = acquisition.ReadOnlyFactoryRpc(
        "https://example.invalid", opener=lambda *a, **k: pytest.fail("transport called"), sleep=lambda _: None)
    with pytest.raises(acquisition.RpcError, match="allowlist"):
        rpc.call(method, [])
    assert rpc.calls == rpc.attempts == 0


@pytest.mark.parametrize("kwargs", [{"delay": 0}, {"delay": float("nan")}, {"timeout": 61}, {"retries": 3}])
def test_transport_limits(kwargs):
    with pytest.raises(ValueError):
        acquisition.ReadOnlyFactoryRpc("https://example.invalid", **kwargs)


def test_response_and_result_limits_are_enforced():
    with pytest.raises(ValueError, match="result limit"):
        acquire(MockRpc(logs=[fixture_log()] * (acquisition.MAX_LOG_RESULTS + 1)))

    class Oversize:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, size): return b"x" * size

    rpc = acquisition.ReadOnlyFactoryRpc("https://example.invalid", retries=0,
                                         opener=lambda *a, **k: Oversize(), sleep=lambda _: None)
    with pytest.raises(acquisition.RpcError):
        rpc.call("eth_chainId", [])


def test_endpoint_and_provider_errors_are_redacted():
    def failed(*args, **kwargs):
        raise URLError("https://secret.invalid/token/provider-secret")

    rpc = acquisition.ReadOnlyFactoryRpc("https://secret.invalid/token", retries=0,
                                         opener=failed, sleep=lambda _: None)
    with pytest.raises(acquisition.RpcError) as caught:
        rpc.call("eth_chainId", [])
    message = str(caught.value)
    assert "secret" not in message.lower() and "http" not in message.lower()


def test_chain_mismatch_stops_before_logs_query():
    rpc = MockRpc()
    rpc.call = lambda method, params: "0x1"
    with pytest.raises(ValueError, match="chain id mismatch"):
        acquire(rpc)


def test_result_log_must_match_exact_filter():
    for field, value in [("address", "0x" + "f" * 40), ("blockNumber", "0x2")]:
        log = fixture_log()
        log[field] = value
        with pytest.raises(ValueError):
            acquire(MockRpc([log]))
    log = fixture_log()
    log["topics"][2] = "0x" + "0" * 24 + "f" * 40
    with pytest.raises(ValueError):
        acquire(MockRpc([log]))


def test_main_requires_env_writes_once_and_omits_endpoint(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(acquisition, "RESEARCH_ROOT", tmp_path)
    output = tmp_path / "factory.json"
    args = ["--rpc-url-env", "ROBINHOOD_RPC_URL", "--chain-id", "12345", "--factory", FACTORY,
            "--token0", TOKEN0, "--token1", TOKEN1, "--to-block", "1", "--output", str(output)]
    monkeypatch.delenv("ROBINHOOD_RPC_URL", raising=False)
    assert acquisition.main(args) == 2
    missing = capsys.readouterr().out
    assert "not_run" in missing and not output.exists()

    endpoint = "https://example.invalid/provider-secret"
    monkeypatch.setenv("ROBINHOOD_RPC_URL", endpoint)
    rpc = MockRpc()
    monkeypatch.setattr(acquisition, "ReadOnlyFactoryRpc", lambda *a, **k: rpc)
    assert acquisition.main(args) == 0
    report = capsys.readouterr().out
    assert endpoint not in report and "provider-secret" not in report
    assert output.exists() and len(parse_factory_capture(output.read_bytes())) == 1
    assert acquisition.main(args) == 2
    assert "rejected" in capsys.readouterr().out


def test_invalid_env_name_and_output_boundary(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(acquisition, "RESEARCH_ROOT", tmp_path / "research")
    args = ["--rpc-url-env", "BAD-NAME", "--chain-id", "12345", "--factory", FACTORY,
            "--token0", TOKEN0, "--token1", TOKEN1, "--to-block", "1",
            "--output", str(tmp_path / "outside.json")]
    assert acquisition.main(args) == 2
    assert "rejected" in capsys.readouterr().out


def test_acquisition_has_no_database_or_live_engine_imports():
    path = ROOT / "scripts/audit/acquire_evm_pool_factory_evidence_v1.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    forbidden = {"sqlite3", "sqlalchemy", "storage", "shadow", "fusion", "campaign",
                 "capital_migration", "wallet_intelligence", "training"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import): names = [item.name for item in node.names]
        elif isinstance(node, ast.ImportFrom): names = [node.module or ""]
        else: continue
        assert not any(set(name.split(".")) & forbidden for name in names)


def test_research_output_is_git_ignored():
    import subprocess
    result = subprocess.run(["git", "check-ignore", "data/research/evm_recon/factory-evidence.json"],
                            cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0
