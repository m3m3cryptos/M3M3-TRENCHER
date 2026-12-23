from copy import deepcopy
import json
from pathlib import Path
import socket
import sqlite3
from urllib.error import HTTPError, URLError

import pytest

from scripts.audit import robinhood_evm_recon_v1 as recon

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/evm_wallet_v1/multiple_logs.json"


@pytest.fixture(autouse=True)
def no_network_or_database(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("unexpected network or database access")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


class MockRpc:
    def __init__(self, count=2):
        data = json.loads(FIXTURE.read_bytes())["rpc"]
        self.receipt = data["receipt"]["result"]
        self.receipt["transactionHash"] = self.receipt["transactionHash"].lower()
        self.block = data["block"]["result"]
        self.block["transactions"] = [{"hash": self.receipt["transactionHash"], "input": "0x123456780000", "value": "0x10"}] * count
        self.calls = []

    def call(self, method, params):
        assert method in recon.METHODS
        self.calls.append((method, params))
        if method == "eth_chainId":
            return "0x123"
        if method == "eth_blockNumber":
            return "0x100"
        if method == "eth_getBlockByNumber":
            value = deepcopy(self.block)
            value["number"] = params[0]
            return value
        return deepcopy(self.receipt)


def test_chain_block_receipt_topics_selectors_and_patterns():
    rpc = MockRpc(1)
    unknown = deepcopy(rpc.receipt["logs"][0])
    unknown.update(logIndex="0x4", topics=["0x" + "f" * 64])
    swap = deepcopy(unknown)
    swap.update(logIndex="0x5", topics=[recon.V2_SWAP_TOPIC])
    rpc.receipt["logs"].extend([unknown, swap])
    report = recon.recon(rpc, blocks=1)
    assert report["chain_id"] == 291 and report["latest_block"] == 256
    assert report["blocks_inspected"] == [256]
    assert report["receipts_valid"] == 1 and report["receipts_failed"] == 0
    assert report["patterns"] == {"A": 0, "B": 1, "C": 1, "D": 1, "E": 1}
    tx = report["transactions"][0]
    assert tx["input_selector"] == "0x12345678"
    assert tx["native_value_wei"] == "16" and tx["native_value_observed_successfully"] is True
    assert tx["logs_count"] == 6 and tx["distinct_emitters"] == 3
    topics = {row["topic0"]: row for row in report["topic0_distribution"]}
    assert topics[recon.TRANSFER_TOPIC]["count"] == 4
    assert topics[recon.TRANSFER_TOPIC]["unique_emitters"] == 3
    assert topics[unknown["topics"][0]]["signature"] == "UNKNOWN"
    assert topics[recon.V2_SWAP_TOPIC]["protocol"] == "UNKNOWN"
    assert all(item["protocol"] == "UNKNOWN" for item in report["emitters"])


def test_deterministic_report():
    assert recon.recon(MockRpc(1), blocks=1) == recon.recon(MockRpc(1), blocks=1)


def test_block_traversal_and_transaction_cap():
    rpc = MockRpc(0)
    result = recon.recon(rpc, blocks=3)
    assert result["blocks_inspected"] == [254, 255, 256]
    assert [params for method, params in rpc.calls if method == "eth_getBlockByNumber"] == [["0xfe", True], ["0xff", True], ["0x100", True]]
    rpc = MockRpc(3)
    result = recon.recon(rpc, blocks=1, max_transactions=1)
    assert result["transactions_inspected"] == 1
    assert sum(method == "eth_getTransactionReceipt" for method, _ in rpc.calls) == 1
    rpc = MockRpc(0)
    assert recon.recon(rpc, start_block=250, blocks=2)["blocks_inspected"] == [250, 251]


def test_failed_transaction_is_not_native_movement():
    rpc = MockRpc(1)
    rpc.receipt.update(status="0x0", logs=[])
    result = recon.recon(rpc, blocks=1)
    assert result["receipts_valid"] == result["receipts_failed"] == 1
    assert result["transactions"][0]["native_value_observed_successfully"] is False
    assert result["transfer_logs"] == 0


def test_transfer_layout_not_just_topic_and_single_pattern():
    rpc = MockRpc(1)
    rpc.receipt["logs"] = rpc.receipt["logs"][:2]
    rpc.receipt["logs"][1]["topics"].append("0x" + "0" * 64)
    result = recon.recon(rpc, blocks=1)
    assert result["transfer_logs"] == 1
    assert result["topic0_distribution"][0]["count"] == 2
    assert result["patterns"]["A"] == 1 and result["patterns"]["B"] == 0


def test_sanitized_capture_omits_extra_keys():
    rpc = MockRpc(1)
    rpc.receipt["secret"] = "secret-url"
    rpc.receipt["logs"][0]["secret"] = "secret-url"
    saved = []
    def capture(value):
        saved.append(value)
        return "experimental/receipt.json"
    result = recon.recon(rpc, blocks=1, capture=capture)
    assert "secret" not in json.dumps(saved)
    assert result["captures"] == ["experimental/receipt.json"]
    assert saved[0]["rpc"]["block"]["result"]["timestamp"]
    assert saved[0]["chain_id"] == 291


@pytest.mark.parametrize("change", [{"blockHash": "0x" + "0" * 64}, {"status": None}, {"logs": None}])
def test_invalid_receipts_preserve_unknown(change):
    rpc = MockRpc(1)
    rpc.receipt.update(change)
    report = recon.recon(rpc, blocks=1)
    assert report["receipts_unavailable_or_invalid"] == 1
    assert report["transactions"][0]["transfer_logs"] is None
    assert report["status"] == "partial"


def test_malformed_logs_and_duplicate_indexes_are_not_counted():
    rpc = MockRpc(1)
    rpc.receipt["logs"][0]["data"] = "not-hex"
    rpc.receipt["logs"][1]["logIndex"] = "0x2"
    report = recon.recon(rpc, blocks=1)
    assert report["malformed_logs"] == 3
    assert report["transfer_logs"] == 1


def test_interrupt_returns_partial_report():
    class Interrupted(MockRpc):
        def call(self, method, params):
            if method == "eth_getBlockByNumber":
                raise KeyboardInterrupt
            return super().call(method, params)
    report = recon.recon(Interrupted())
    assert report["status"] == "interrupted" and report["chain_id"] == 291


@pytest.mark.parametrize("kwargs", [{"blocks": 11}, {"blocks": 0}, {"max_transactions": 101}, {"start_block": -1}])
def test_hard_limits_before_any_rpc(kwargs):
    rpc = MockRpc()
    with pytest.raises(ValueError):
        recon.recon(rpc, **kwargs)
    assert rpc.calls == []


class Response:
    def __init__(self, payload):
        self.raw = json.dumps(payload).encode()
    def __enter__(self):
        return self
    def __exit__(self, *args):
        pass
    def read(self, size):
        return self.raw[:size]


@pytest.mark.parametrize("method", sorted(recon.METHODS))
def test_explicit_http_headers_override_urllib_default(method):
    def opener(request, timeout):
        headers = {name.lower(): value for name, value in request.header_items()}
        assert headers["user-agent"] == "M3M3-Trencher/1.0"
        assert "python-urllib" not in headers["user-agent"].lower()
        assert headers["accept"] == "application/json"
        assert headers["content-type"] == "application/json"
        assert request.get_method() == "POST"
        body = json.loads(request.data)
        assert body["method"] == method
        return Response({"jsonrpc": "2.0", "id": body["id"], "result": "0x1237"})

    rpc = recon.ReadOnlyRpc("https://example.invalid", opener=opener)
    assert rpc.call(method, []) == "0x1237"
    assert rpc.attempts == 1


def test_rate_limit_backoff_timeout_and_delay():
    calls, sleeps = [], []
    def opener(request, timeout):
        body = json.loads(request.data)
        calls.append((body, timeout))
        if len(calls) <= 2:
            raise HTTPError("https://secret", 429, "secret", {}, None)
        return Response({"jsonrpc": "2.0", "id": body["id"], "result": "0x1"})
    rpc = recon.ReadOnlyRpc("https://secret", delay=1, timeout=2, retries=2, opener=opener, sleep=sleeps.append)
    assert rpc.call("eth_chainId", []) == "0x1"
    assert sleeps == [2, 1, 4, 1]
    assert rpc.attempts == 3 and all(timeout == 2 for _, timeout in calls)


def test_rpc_errors_are_bounded_and_redacted():
    def opener(*args, **kwargs):
        raise URLError("SECRET ENDPOINT")
    rpc = recon.ReadOnlyRpc("https://secret", retries=1, opener=opener, sleep=lambda _: None)
    with pytest.raises(recon.RpcError) as caught:
        rpc.call("eth_chainId", [])
    assert "SECRET" not in str(caught.value) and rpc.attempts == 2


@pytest.mark.parametrize("method", ["eth_sendRawTransaction", "eth_sendTransaction", "personal_unlockAccount", "eth_call"])
def test_write_and_unapproved_methods_never_reach_transport(method):
    rpc = recon.ReadOnlyRpc("https://example.invalid", opener=lambda *a, **k: pytest.fail("transport called"))
    with pytest.raises(recon.RpcError):
        rpc.call(method, [])
    assert rpc.attempts == 0


def test_output_restrictions_and_missing_configuration(monkeypatch, capsys, tmp_path):
    import m3m3.core.config as config
    monkeypatch.setattr(config, "ROBINHOOD_RPC_URL", "")
    assert recon.main([]) == 2
    assert json.loads(capsys.readouterr().out)["rpc_requests"] == 0
    with pytest.raises(ValueError):
        recon._output_path(tmp_path / "campaign.db")


@pytest.mark.parametrize("kwargs", [{"delay": 0}, {"delay": float("nan")}, {"timeout": 0}, {"retries": 4}])
def test_transport_limits(kwargs):
    with pytest.raises(ValueError):
        recon.ReadOnlyRpc("https://example.invalid", **kwargs)
