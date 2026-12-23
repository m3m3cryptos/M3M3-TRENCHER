"""Synthetic ABI tests; never require real captures, a node or a database."""
import ast
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
import hashlib
import json
from pathlib import Path
import socket
import sqlite3
import subprocess

import pytest

from m3m3.ingestion.evm import abi
from m3m3.ingestion.evm.swap_v1 import decode_swap_log, parse_swap_capture
from m3m3.events.evm_swap_v1 import V3_SWAP_TOPIC, V4_SWAP_TOPIC
from scripts.audit.replay_evm_swap_evidence_v1 import main, replay_paths
from scripts.audit import robinhood_evm_recon_v1 as recon

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/evm_swap_v1"


@pytest.fixture(autouse=True)
def no_external_io(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("network/database access is prohibited")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def fixture(name="mixed"):
    return json.loads((FIXTURES / f"{name}.json").read_bytes())


def parse(value):
    return parse_swap_capture(json.dumps(value).encode())


def word(value):
    return "0x" + format(value % (1 << 256), "064x")


@pytest.mark.parametrize("bits", [24, 128, 256])
@pytest.mark.parametrize("boundary", ["min", "max", "negative", "zero", "positive"])
def test_signed_boundaries(bits, boundary):
    value = {"min": -(1 << (bits - 1)), "max": (1 << (bits - 1)) - 1,
             "negative": -1, "zero": 0, "positive": 1}[boundary]
    assert abi.sint(word(value), bits) == value
    assert type(abi.sint(word(value), bits)) is int


@pytest.mark.parametrize("bits", [24, 128, 160])
def test_unsigned_boundaries(bits):
    assert abi.uint(word((1 << bits) - 1), bits) == (1 << bits) - 1
    assert abi.uint(word(0), bits) == 0
    with pytest.raises(ValueError, match="padding"):
        abi.uint(word(1 << bits), bits)


@pytest.mark.parametrize("bits", [24, 128])
def test_bad_sign_extension_rejected(bits):
    for value in [(1 << bits) - 1, 1 << (bits - 1), (1 << 256) - (1 << (bits - 1)) - 1]:
        with pytest.raises(ValueError, match="extension"):
            abi.sint(word(value), bits)


@pytest.mark.parametrize("bad", ["0x1", "0x" + "a" * 63, "0x" + "a" * 65, "0x" + "g" * 64, 1, None])
def test_malformed_words(bad):
    with pytest.raises(ValueError):
        abi.bytes32(bad)


def test_indexed_address_padding_and_bytes32():
    assert abi.indexed_address(word(1)) == "0x" + "0" * 39 + "1"
    with pytest.raises(ValueError):
        abi.indexed_address(word(1 << 160))
    assert abi.bytes32("0X" + "AB" * 32) == "0x" + "ab" * 32


def test_v3_v4_contracts_and_descriptive_transfer_correlation():
    result = parse(fixture())
    a, b = result.evidences
    assert (a.evidence_kind, a.amount0_raw, a.amount1_raw, a.tick) == ("V3_STYLE", 100, -90, -17)
    assert (b.evidence_kind, b.amount0_raw, b.amount1_raw, b.tick) == ("V4_STYLE", -100, 90, 17)
    assert a.recipient == "0x" + "c" * 40 and a.pool_id is None and a.fee is None
    assert b.recipient is None and b.pool_id == "0x" + "33" * 32 and b.fee == 3000
    assert a.liquidity == 12345 and b.liquidity == 54321
    assert a.sqrt_price_x96 == b.sqrt_price_x96 == 2**96
    assert a.token0_address is None and b.token1_address is None
    assert a.protocol == b.protocol == "UNKNOWN"
    assert a.chain == b.chain == "eip155:12345"
    assert result.correlated_transfers(a) == result.correlated_transfers(b)
    assert [t["relative_position"] for t in result.correlated_transfers(a)] == ["before", "after"]
    assert set(result.correlated_transfers(a)[0]) == {"log_index", "token_emitter", "from", "to", "raw_amount", "relative_position"}
    assert result.ignored_topics == {"0x" + "44" * 32: 1}
    with pytest.raises(ValueError):
        result.correlated_transfers(replace(a, tx_hash="0x" + "ff" * 32))
    with pytest.raises(FrozenInstanceError):
        a.amount0_raw = 1


def test_large_values_survive_json_without_floats():
    a, b = parse(fixture("boundaries")).evidences
    assert a.amount0_raw == -(2**255) and a.amount1_raw == 2**255 - 1
    assert b.amount0_raw == -(2**127) and b.amount1_raw == 2**127 - 1
    assert a.tick == -(2**23) and b.tick == 2**23 - 1
    assert a.sqrt_price_x96 == 2**160 - 1 and a.liquidity == 2**128 - 1
    assert b.fee == 2**24 - 1
    payload = json.loads(json.dumps(a.to_dict()))
    assert payload["amount0_raw"] == str(-(2**255))
    assert not any(isinstance(v, float) for v in a.to_dict().values())
    with pytest.raises(ValueError):
        replace(a, amount0_raw=1.0)
    # Python 3.12 dataclasses.replace rejects init=False fields before
    # constructing the replacement and reports that contract as ValueError.
    with pytest.raises(ValueError):
        replace(a, token0_address="0x" + "a" * 40)


def test_identity_normalization_provenance_and_multiple_logs():
    value = fixture()
    first = parse(value)
    a, b = first.evidences
    assert a.evidence_id != b.evidence_id
    duplicate_kind = deepcopy(value["rpc"]["receipt"]["result"]["logs"][1])
    duplicate_kind["logIndex"] = "0x5"
    value["rpc"]["receipt"]["result"]["logs"].append(duplicate_kind)
    assert len({e.evidence_id for e in parse(value).evidences}) == 3
    for log in value["rpc"]["receipt"]["result"]["logs"]:
        log["address"] = log["address"].upper()
        log["transactionHash"] = log["transactionHash"].upper()
    assert parse(value).evidences[0].evidence_id == a.evidence_id
    assert replace(a, source_reference="elsewhere", raw_evidence_hash="0" * 64).evidence_id == a.evidence_id
    assert replace(a, chain="eip155:23456").evidence_id != a.evidence_id
    raw = json.dumps(value).encode()
    result = parse_swap_capture(raw, source_reference="synthetic.json")
    assert result.raw_evidence_hash == hashlib.sha256(raw).hexdigest()
    assert all(e.raw_evidence_hash == result.raw_evidence_hash for e in result.evidences)


@pytest.mark.parametrize("change", [
    {"data": "0x"}, {"data": "0x" + "0" * (64 * 6)},
    {"topics": [V3_SWAP_TOPIC]}, {"topics": [V3_SWAP_TOPIC, word(1 << 160), word(2)]},
    {"removed": True}, {"blockNumber": "0x2"}, {"transactionHash": "0x" + "ee" * 32},
])
def test_malformed_swap_isolated_from_siblings(change):
    value = fixture()
    value["rpc"]["receipt"]["result"]["logs"][1].update(change)
    result = parse(value)
    assert len(result.rejections) == 1
    assert [e.evidence_kind for e in result.evidences] == ["V4_STYLE"]


@pytest.mark.parametrize("index,replacement", [(0, (1 << 128) - 1), (4, (1 << 24) - 1), (5, 1 << 24), (2, 1 << 160), (3, 1 << 128)])
def test_v4_rejects_noncanonical_typed_words(index, replacement):
    value = fixture()
    log = value["rpc"]["receipt"]["result"]["logs"][2]
    values = list(abi.words(log["data"], 6))
    values[index] = word(replacement)
    log["data"] = "0x" + "".join(v[2:] for v in values)
    result = parse(value)
    assert len(result.rejections) == 1 and result.evidences[0].evidence_kind == "V3_STYLE"


def test_duplicate_indices_reject_all_and_wrong_topic_is_ignored():
    value = fixture()
    logs = value["rpc"]["receipt"]["result"]["logs"]
    logs[2]["logIndex"] = logs[1]["logIndex"]
    assert len(parse(value).rejections) == 2
    assert not parse(value).evidences
    value = fixture()
    log = value["rpc"]["receipt"]["result"]["logs"][1]
    log["topics"][0] = "0x" + "ff" * 32
    assert "0x" + "ff" * 32 in parse(value).ignored_topics
    with pytest.raises(ValueError):
        decode_swap_log(log, chain="eip155:12345", raw_evidence_hash="0" * 64)


def test_optional_time_and_failed_receipts():
    value = fixture()
    del value["rpc"]["block"]
    assert parse(value).evidences[0].block_timestamp_utc is None
    value["rpc"]["receipt"]["result"]["status"] = "0x0"
    with pytest.raises(ValueError):
        parse(value)
    value["rpc"]["receipt"]["result"]["logs"] = []
    assert parse(value).receipt_failed
    with pytest.raises(ValueError):
        parse_swap_capture(json.dumps(value).encode(), chain="eip155:4663")


def test_offline_runner_files_directories_and_no_classification(capsys, tmp_path):
    report = replay_paths([FIXTURES])
    assert report["receipts_processed"] == 2
    assert report["V3_STYLE"] == report["V4_STYLE"] == 2
    assert report["unique_evidence_count"] == 4
    assert report == replay_paths([FIXTURES])
    output = json.dumps(report)
    assert "BUY" not in output and "SELL" not in output
    assert all(e["token0_address"] is None and e["token1_address"] is None for e in report["evidences"])
    assert main([str(FIXTURES / "mixed.json")]) == 0
    assert json.loads(capsys.readouterr().out)["V3_STYLE"] == 1
    bad = tmp_path / "bad.json"
    bad.write_text("{}")
    assert replay_paths([bad])["receipts_rejected"] == 1
    assert main([str(tmp_path / "missing")]) == 2


@pytest.mark.parametrize("topic", [V3_SWAP_TOPIC, V4_SWAP_TOPIC])
def test_recon_registry_pattern_d_keeps_protocol_unknown(topic):
    from tests.unit.test_evm_recon_v1 import MockRpc
    rpc = MockRpc(1)
    log = deepcopy(rpc.receipt["logs"][0])
    log.update(logIndex="0x4", topics=[topic])
    rpc.receipt["logs"].append(log)
    report = recon.recon(rpc, blocks=1)
    assert report["patterns"]["D"] == 1
    assert all(row["protocol"] == "UNKNOWN" for row in report["topic0_distribution"])
    assert recon.APPROVAL_TOPIC in recon.SIGNATURES
    assert "0x" + "ff" * 32 not in recon.SIGNATURES


def test_real_captures_remain_ignored_and_untracked():
    target = "data/research/evm_recon/capture-example/receipt-000.json"
    assert subprocess.run(["git", "check-ignore", "-q", target], cwd=ROOT).returncode == 0
    result = subprocess.run(["git", "ls-files", "--", "data/research/evm_recon"], cwd=ROOT, capture_output=True, text=True, check=True)
    assert result.stdout == ""


def test_new_modules_have_no_network_storage_or_recon_imports():
    paths = ["src/m3m3/events/evm_swap_v1.py", "src/m3m3/ingestion/evm/abi.py",
             "src/m3m3/ingestion/evm/swap_v1.py", "scripts/audit/replay_evm_swap_evidence_v1.py"]
    for path in paths:
        for node in ast.walk(ast.parse((ROOT / path).read_text())):
            imports = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert all(not set(name.split(".")) & {"socket", "urllib", "requests", "sqlite3", "storage", "robinhood_evm_recon_v1"} for name in imports)
