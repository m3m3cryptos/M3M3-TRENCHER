"""Offline receipt fixtures exercise parsing, identity and replay boundaries."""
import ast
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys

import pytest

from m3m3.events import WalletEventAdapterV1
from m3m3.ingestion.evm.wallet_v1 import (
    EvmWalletEventAdapterV1, TRANSFER_TOPIC, ZERO_ADDRESS, canonical_json, decode_json,
)
from m3m3.storage.wallet_events_v1 import WalletEventStoreV1
from scripts.audit.replay_evm_wallet_events_v1 import main, replay_fixture

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "evm_wallet_v1"


def fixture(name="transfer_both"):
    return json.loads((FIXTURES / f"{name}.json").read_bytes())


def adapter_for(value):
    return EvmWalletEventAdapterV1(chain=value["chain"], observed_wallets=value["observed_wallets"],
                                  token_decimals=value.get("token_decimals"),
                                  source_identifier=value["source_identifier"])


def parse(value):
    return adapter_for(value).parse(canonical_json(value["rpc"]), observed_at_utc=value["observed_at_utc"])


@pytest.fixture(autouse=True)
def forbid_network(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("offline adapter attempted network IO")
    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)


@pytest.mark.parametrize("name,in_count,out_count", [
    ("transfer_both", 1, 1), ("transfer_sender", 0, 1), ("transfer_receiver", 1, 0),
])
def test_observed_wallet_perspectives(name, in_count, out_count):
    value = fixture(name)
    result = parse(value)
    report = result.report()
    assert report["TRANSFER_IN"] == in_count and report["TRANSFER_OUT"] == out_count
    assert report["logs_processed"] == 1 and report["rejected_logs"] == 0
    assert all(e.wallet_address in {w.lower() for w in value["observed_wallets"]} for e in result.events)
    assert {e.event_type for e in result.events} <= {"TRANSFER_IN", "TRANSFER_OUT"}
    for e in result.events:
        assert e.block_number == 256 and e.event_index == 0
        assert e.block_timestamp_utc == "2026-09-01T00:00:00.000000Z"
        assert e.observed_at_utc == "2026-09-01T00:00:01.000000Z"
        assert e.token_amount == Decimal("1.234567") and e.token_decimals == 6
        assert e.native_amount is None and e.usd_value is None
        assert e.token_price_usd is None and e.liquidity_usd is None
    if len(result.events) == 2:
        a, b = result.events
        assert a.counterparty_address == b.wallet_address
        assert b.counterparty_address == a.wallet_address
        assert a.event_id != b.event_id and a.source_event_id != b.source_event_id
        assert a.raw_evidence_hash == b.raw_evidence_hash


def test_deterministic_case_normalization_and_chain_scoping():
    result = parse(fixture())
    lower = parse(fixture("transfer_lowercase"))
    assert [e.event_id for e in result.events] == [e.event_id for e in lower.events]
    assert [e.source_event_id for e in result.events] == [e.source_event_id for e in lower.events]
    for e in result.events:
        assert e.chain == "robinhood"
        for field in ("wallet_address", "token_address", "tx_hash", "counterparty_address"):
            value = getattr(e, field)
            assert value.startswith("0x") and value == value.lower()
    eth = fixture()
    eth["chain"] = "ETH"
    other = parse(eth)
    assert other.events[0].chain == "ethereum"
    assert {e.event_id for e in result.events}.isdisjoint(e.event_id for e in other.events)
    # Generic core still preserves Solana case; only EVM adapter folds hex.
    sol = replace(result.events[0], chain="sol", wallet_address="AbCd")
    assert sol.wallet_address == "AbCd"
    assert sol.event_id != replace(sol, wallet_address="abcd").event_id


def test_multiple_logs_same_token_have_distinct_stable_indexes():
    value = fixture("multiple_logs")
    result = parse(value)
    assert len(result.events) == len({e.event_id for e in result.events}) == 8
    assert {e.event_index for e in result.events} == {0, 1, 2, 3}
    original_ids = [e.event_id for e in result.events]
    value["rpc"]["receipt"]["result"]["logs"].reverse()
    assert [e.event_id for e in parse(value).events] == original_ids


def test_exact_uint256_decimals_6_9_18_with_low_precision():
    with localcontext() as context:
        context.prec = 2
        result = parse(fixture("multiple_logs"))
    amounts = {e.event_index: e.token_amount for e in result.events}
    assert amounts[0] == Decimal("1.234567")
    assert amounts[1] == Decimal("7.654321")
    assert amounts[2] == Decimal("1.234567891")
    digits = str(2**256 - 1)
    assert amounts[3] == Decimal(digits[:-18] + "." + digits[-18:])


@pytest.mark.parametrize("metadata", [None, {}, {"0x" + "a" * 40: None}])
def test_unknown_decimals_preserve_raw_uint256(metadata):
    value = fixture()
    value["token_decimals"] = metadata
    result = parse(value)
    assert all(e.token_amount is None and e.token_decimals is None for e in result.events)
    evidence = decode_json(result.raw_evidence)
    log = evidence["rpc"]["receipt"]["result"]["logs"][0]
    assert int(log["data"], 16) == 1234567
    assert result.report()["unknown_amount_events"] == 2


def test_zero_decimals_and_zero_amount_are_known():
    value = fixture()
    value["token_decimals"] = {"0x" + "a" * 40: 0}
    assert parse(value).events[0].token_amount == Decimal(1234567)
    value["rpc"]["receipt"]["result"]["logs"][0]["data"] = "0x" + "0" * 64
    e = parse(value).events[0]
    assert e.token_amount == 0 and e.token_decimals == 0


def test_mint_burn_malformed_unrelated_and_unobserved_are_isolated():
    result = parse(fixture("edge_cases"))
    report = result.report()
    assert report["logs_processed"] == 7
    assert report["filtered_mint_burn"] == 2
    assert report["ignored_unobserved"] == report["ignored_unrelated"] == report["rejected_logs"] == 1
    assert report["events_produced"] == 4
    assert report["TRANSFER_IN"] == report["TRANSFER_OUT"] == 2
    assert {e.event_index for e in result.events} == {2, 6}
    assert result.rejections[0].log_position == 3
    assert all(ZERO_ADDRESS not in (e.wallet_address, e.counterparty_address) for e in result.events)
    assert {e.event_type for e in result.events} == {"TRANSFER_IN", "TRANSFER_OUT"}


def test_self_transfer_emits_two_distinct_perspectives():
    value = fixture("transfer_sender")
    log = value["rpc"]["receipt"]["result"]["logs"][0]
    log["topics"][2] = log["topics"][1]
    events = parse(value).events
    assert len(events) == 2 and events[0].event_id != events[1].event_id
    assert events[0].wallet_address == events[1].wallet_address


@pytest.mark.parametrize("changes", [
    {"data": "0x1"}, {"data": "0x" + "f" * 66}, {"address": ZERO_ADDRESS},
    {"address": "invalid"}, {"removed": True}, {"removed": "false"},
    {"logIndex": None}, {"logIndex": "0x00"}, {"logIndex": 0},
    {"transactionHash": "0x" + "1" * 64}, {"blockHash": "0x" + "1" * 64},
    {"blockNumber": "0x101"}, {"topics": []},
    {"topics": [TRANSFER_TOPIC, "0x" + "1" * 64, "0x" + "0" * 64]},
    {"topics": [TRANSFER_TOPIC] * 4},
])
def test_malformed_log_never_discards_valid_sibling(changes):
    value = fixture("multiple_logs")
    value["rpc"]["receipt"]["result"]["logs"][0].update(changes)
    result = parse(value)
    assert len(result.rejections) == 1 and len(result.events) == 6
    assert {e.event_index for e in result.events} == {1, 2, 3}


def test_duplicate_indexes_reject_all_conflicting_logs():
    value = fixture("multiple_logs")
    value["rpc"]["receipt"]["result"]["logs"][1]["logIndex"] = "0x0"
    result = parse(value)
    assert len(result.rejections) == 2
    assert {e.event_index for e in result.events} == {2, 3}


@pytest.mark.parametrize("section,field,replacement", [
    ("receipt", "status", "0x0"), ("receipt", "status", None),
    ("receipt", "transactionHash", None), ("receipt", "blockHash", "0x" + "0" * 64),
    ("receipt", "logs", None), ("block", "timestamp", None),
    ("block", "timestamp", "0x" + "f" * 64), ("block", "number", "0x101"),
])
def test_invalid_receipt_or_block_rejects_entire_bundle(section, field, replacement):
    value = fixture()
    value["rpc"][section]["result"][field] = replacement
    with pytest.raises(ValueError):
        parse(value)


@pytest.mark.parametrize("response", [None, {"jsonrpc": "2.0", "result": None},
                                      {"jsonrpc": "2.0", "error": {"code": -32000}}])
def test_pending_or_error_responses_are_rejected(response):
    value = fixture()
    value["rpc"]["receipt"] = response
    with pytest.raises(ValueError):
        parse(value)


@pytest.mark.parametrize("decimals", [-1, 256, 6.0, True, "6"])
def test_invalid_metadata_rejected(decimals):
    value = fixture()
    value["token_decimals"] = {"0x" + "a" * 40: decimals}
    with pytest.raises(ValueError):
        parse(value)


def test_config_rejects_zero_wallet_solana_and_conflicting_case_metadata():
    value = fixture()
    for key, replacement in (("observed_wallets", [ZERO_ADDRESS]), ("observed_wallets", []),
                             ("chain", "Solana"), ("chain", "mainnet"),
                             ("token_decimals", {"0x" + "a" * 40: 6, "0x" + "A" * 40: 9})):
        changed = deepcopy(value)
        changed[key] = replacement
        with pytest.raises(ValueError):
            parse(changed)


@pytest.mark.parametrize("raw", [b'{"a":1,"a":2}', b'{"x":NaN}', b'{"x":Infinity}', b'not json'])
def test_ambiguous_json_is_rejected(raw):
    with pytest.raises(ValueError):
        decode_json(raw)


def test_evidence_reproducible_and_self_contained(tmp_path):
    value = fixture("multiple_logs")
    adapter: WalletEventAdapterV1 = adapter_for(value)
    raw = canonical_json(value["rpc"])
    result = parse(value)
    assert result.events == adapter.normalize(raw, observed_at_utc=value["observed_at_utc"])
    alternate = adapter_for(value).parse(json.dumps(value["rpc"], indent=4).encode(), observed_at_utc=value["observed_at_utc"])
    assert alternate == result
    expected_hash = hashlib.sha256(result.raw_evidence).hexdigest()
    assert all(e.raw_evidence_hash == expected_hash for e in result.events)
    evidence = decode_json(result.raw_evidence)
    # The stored envelope is itself a replay fixture, with metadata and wallets.
    rebuilt = parse(evidence)
    assert rebuilt == result
    path = tmp_path / "wallets.sqlite"
    with WalletEventStoreV1(path) as store:
        for e in result.events:
            store.append(e, result.raw_evidence)
    with WalletEventStoreV1(path) as store:
        assert set(store.query()) == set(result.events)
        assert store.raw_evidence(expected_hash) == result.raw_evidence


def test_replay_deterministic_and_database_opt_in(tmp_path):
    raw = (FIXTURES / "multiple_logs.json").read_bytes()
    first = replay_fixture(raw, include_events=True)
    assert first == replay_fixture(raw, include_events=True)
    assert first["events_stored"] == 0
    stored = replay_fixture(raw, store_path=tmp_path / "events.sqlite", include_events=True)
    assert stored == first | {"events_stored": 8}
    with pytest.raises(FileExistsError):
        replay_fixture(raw, store_path=tmp_path / "events.sqlite")


def test_runner_refuses_shadow_fused_database_without_opening_it(tmp_path):
    path = tmp_path / "campaign.sqlite"
    with sqlite3.connect(path) as connection:
        connection.executescript("CREATE TABLE shadow_v1_observations(id TEXT);"
                                 "CREATE TABLE fused_v1_snapshots(id TEXT);")
    before = path.read_bytes()
    with pytest.raises(FileExistsError):
        replay_fixture((FIXTURES / "transfer_both.json").read_bytes(), store_path=path)
    assert path.read_bytes() == before


def test_cli_reports_partial_rejections_and_fatal_errors(tmp_path, capsys):
    assert main([str(FIXTURES / "edge_cases.json"), "--temporary-store"]) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["rejected_logs"] == 1 and report["events_stored"] == 4
    invalid = tmp_path / "bad.json"
    invalid.write_text("{}")
    assert main([str(invalid)]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "rejected"


def test_direct_script_entrypoint_from_other_directory(tmp_path):
    command = [sys.executable, str(ROOT / "scripts/audit/replay_evm_wallet_events_v1.py"),
               str(FIXTURES / "transfer_both.json"), "--temporary-store"]
    result = subprocess.run(command, cwd=tmp_path, text=True, capture_output=True, check=True)
    assert json.loads(result.stdout)["events_stored"] == 2


def test_offline_import_boundaries():
    files = [ROOT / "src/m3m3/ingestion/evm/wallet_v1.py", ROOT / "scripts/audit/replay_evm_wallet_events_v1.py"]
    forbidden = {"socket", "requests", "urllib", "httpx", "web3", "gmgn", "campaign", "fusion", "config"}
    for path in files:
        for node in ast.walk(ast.parse(path.read_text())):
            imports = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert all(not set(name.split(".")) & forbidden for name in imports)
    core = (ROOT / "src/m3m3/events/wallet_v1.py").read_text().lower()
    assert all(provider not in core for provider in ("robinhood", "helius", "gmgn", "web3"))
