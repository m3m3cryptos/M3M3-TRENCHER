"""Synthetic offline pool/currency fixtures; no node or database required."""
import ast
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
import hashlib
import json
from pathlib import Path
import socket
import sqlite3
import subprocess
import urllib.request

import pytest

from m3m3.events.evm_pool_currency_v1 import CurrencyV1, ResolvedSwapCurrenciesV1, ZERO_ADDRESS
from m3m3.ingestion.evm.pool_currency_v1 import (
    FACTORY_POOL_TOPIC, INITIALIZE_SIGNATURE, INITIALIZE_TOPIC, PoolCurrencyIndexV1,
    decode_initialize_log, parse_factory_capture, parse_pool_currency_capture, parse_v3_metadata,
)
from m3m3.ingestion.evm.swap_v1 import parse_swap_capture
from scripts.audit.replay_evm_pool_currency_v1 import main, replay_paths

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/evm_pool_currency_v1"
SWAPS = ROOT / "tests/fixtures/evm_swap_v1/mixed.json"


@pytest.fixture(autouse=True)
def offline_only(monkeypatch):
    def denied(*args, **kwargs):
        pytest.fail("network/database access is prohibited")
    monkeypatch.setattr(socket, "socket", denied)
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(urllib.request, "urlopen", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def raw(value):
    return json.dumps(value).encode()


def fixture(name="v3_metadata"):
    return json.loads((FIXTURES / f"{name}.json").read_bytes())


def v3(value=None):
    return parse_v3_metadata(raw(fixture() if value is None else value))


def factory(value=None):
    evidences = parse_factory_capture(raw(fixture("v3_factory_event") if value is None else value))
    assert len(evidences) == 1
    return evidences[0]


def init_log():
    return fixture("v4_initialize")["rpc"]["receipt"]["result"]["logs"][0]


def v4(log=None):
    log = init_log() if log is None else log
    return decode_initialize_log(log, chain="eip155:12345", raw_evidence_hash=hashlib.sha256(raw(log)).hexdigest(),
                                 source_identifier="synthetic:initialize")


def word(value):
    return "0x" + format(value % (1 << 256), "064x")


def set_word(log, position, value):
    start = 2 + position * 64
    log["data"] = log["data"][:start] + word(value)[2:] + log["data"][start + 64:]


def swaps():
    return parse_swap_capture(SWAPS.read_bytes()).evidences


def test_v3_addresses_and_raw_provenance():
    value = fixture()
    evidence = v3(value)
    assert evidence.currency0 == CurrencyV1("ERC20", "0x" + "4" * 40)
    assert evidence.currency1_address == "0x" + "5" * 40
    assert evidence.factory_address == "0x" + "6" * 40
    assert evidence.block_number == 1 and evidence.tx_hash is None and evidence.observed_at_utc is None
    assert evidence.raw_evidence_hash == hashlib.sha256(raw(value)).hexdigest()
    assert evidence.pool_key == ("eip155:12345", "0x" + "a" * 40)


def test_v3_reversed_addresses_remain_reversed():
    value = fixture()
    a, b = value["calls"]["token0"]["response"], value["calls"]["token1"]["response"]
    a["result"], b["result"] = b["result"], a["result"]
    evidence = v3(value)
    assert evidence.currency0_address == "0x" + "5" * 40
    assert evidence.currency1_address == "0x" + "4" * 40


@pytest.mark.parametrize("bad", ["0x1", "0x" + "a" * 40, word(1 << 160), word(0), "0x" + "g" * 64,
                                  word(1) + "00", None, 1, 1.5, True])
@pytest.mark.parametrize("token", ["token0", "token1"])
def test_v3_strict_address_return(bad, token):
    value = fixture()
    value["calls"][token]["response"]["result"] = bad
    with pytest.raises(ValueError):
        v3(value)


@pytest.mark.parametrize("mutation", ["missing_token", "wrong_selector", "wrong_target", "wrong_block", "latest",
                                      "wrong_id", "bool_id", "error", "wrong_method", "override", "extra_call",
                                      "missing_block", "float_block", "solana", "missing_source"])
def test_v3_archived_call_binding(mutation):
    value = fixture()
    call = value["calls"]["token0"]
    if mutation == "missing_token": del value["calls"]["token1"]
    elif mutation == "wrong_selector": call["request"]["params"][0]["data"] = "0xd21220a7"
    elif mutation == "wrong_target": call["request"]["params"][0]["to"] = "0x" + "f" * 40
    elif mutation == "wrong_block": call["request"]["params"][1] = "0x2"
    elif mutation == "latest": call["request"]["params"][1] = "latest"
    elif mutation == "wrong_id": call["response"]["id"] = 2
    elif mutation == "bool_id": call["response"]["id"] = True
    elif mutation == "error": call["response"]["error"] = {"message": "revert"}
    elif mutation == "wrong_method": call["request"]["method"] = "eth_sendTransaction"
    elif mutation == "override": call["request"]["params"].append({})
    elif mutation == "extra_call": value["calls"]["unknown"] = deepcopy(call)
    elif mutation == "missing_block": del value["block_number"]
    elif mutation == "float_block": value["block_number"] = 1.0
    elif mutation == "solana": value["chain"] = "solana"
    elif mutation == "missing_source": del value["source_identifier"]
    with pytest.raises(ValueError):
        v3(value)


def test_v3_optional_factory_and_case_normalization():
    value = fixture()
    del value["calls"]["factory"]
    value["pool_address"] = value["pool_address"].upper()
    evidence = v3(value)
    assert evidence.factory_address is None
    assert evidence.pool_reference == "0x" + "a" * 40


def test_factory_pool_event_exact_fields_and_no_protocol_identity():
    evidence = factory()
    assert evidence.evidence_kind == "V3_STYLE_FACTORY_POOL_EVENT"
    assert evidence.pool_reference == "0x" + "a" * 40
    assert evidence.factory_address == "0x" + "6" * 40
    assert evidence.currency0_address == "0x" + "4" * 40
    assert evidence.currency1_address == "0x" + "5" * 40
    assert (evidence.block_number, evidence.log_index) == (0, 0)
    assert evidence.tx_hash == "0x" + "7" * 64
    assert evidence.pool_key == ("eip155:12345", "0x" + "a" * 40)
    assert "protocol" not in evidence.to_dict()


def test_factory_pool_event_reversed_order_is_preserved():
    value = fixture("v3_factory_event")
    query = value["query"]["params"][0]["topics"]
    topics = value["rpc"]["logs"]["result"][0]["topics"]
    query[1], query[2] = query[2], query[1]
    topics[1], topics[2] = topics[2], topics[1]
    evidence = factory(value)
    assert evidence.currency0_address == "0x" + "5" * 40
    assert evidence.currency1_address == "0x" + "4" * 40


@pytest.mark.parametrize("mutation", ["topic_count", "topic_padding", "data_short", "data_long",
                                      "zero_token0", "zero_token1", "zero_pool", "zero_factory",
                                      "wrong_topic", "removed", "wrong_query_method", "extra_filter",
                                      "chain_mismatch", "after_to_block", "log_token_mismatch"])
def test_factory_pool_event_strict_capture(mutation):
    value = fixture("v3_factory_event")
    log = value["rpc"]["logs"]["result"][0]
    query = value["query"]["params"][0]
    if mutation == "topic_count": log["topics"].pop()
    elif mutation == "topic_padding":
        query["topics"][1] = log["topics"][1] = word(1 << 160)
    elif mutation == "data_short": log["data"] = "0x" + "a" * 40
    elif mutation == "data_long": log["data"] += "00"
    elif mutation == "zero_token0": query["topics"][1] = log["topics"][1] = word(0)
    elif mutation == "zero_token1": query["topics"][2] = log["topics"][2] = word(0)
    elif mutation == "zero_pool": log["data"] = word(0)
    elif mutation == "zero_factory": query["address"] = log["address"] = ZERO_ADDRESS
    elif mutation == "wrong_topic": query["topics"][0] = log["topics"][0] = word(1)
    elif mutation == "removed": log["removed"] = True
    elif mutation == "wrong_query_method": value["query"]["method"] = "eth_call"
    elif mutation == "extra_filter": query["blockHash"] = "0x" + "8" * 64
    elif mutation == "chain_mismatch": value["rpc"]["chain_id"]["result"] = "0x1"
    elif mutation == "after_to_block": log["blockNumber"] = "0x2"
    else: log["topics"][2] = word(int("f" * 40, 16))
    with pytest.raises(ValueError): factory(value)


@pytest.mark.parametrize("block,index,expected", [(0, 0, "RESOLVED"), (1, 0, "RESOLVED"),
                                               (1, 1, "UNRESOLVED"), (1, 2, "UNRESOLVED"),
                                               (2, 0, "UNRESOLVED")])
def test_factory_event_must_precede_v3_swap(block, index, expected):
    evidence = replace(factory(), block_number=block, log_index=index)
    assert PoolCurrencyIndexV1([evidence]).resolve(swaps()[0]).resolution_status == expected


def test_factory_event_conflict_and_duplicate_deduplication():
    first = factory()
    conflicting = replace(first, currency1=CurrencyV1("ERC20", "0x" + "f" * 40),
                          tx_hash="0x" + "9" * 64, log_index=1)
    index = PoolCurrencyIndexV1([first, first, conflicting])
    result = index.resolve(swaps()[0])
    assert len(index.evidences) == 2
    assert result.resolution_status == "CONFLICT"
    assert result.resolution_evidence_ids == tuple(sorted([first.evidence_id, conflicting.evidence_id]))

    capture = fixture("v3_factory_event")
    capture["rpc"]["logs"]["result"].append(deepcopy(capture["rpc"]["logs"]["result"][0]))
    duplicates = parse_factory_capture(raw(capture))
    assert len(duplicates) == 2 and duplicates[0].evidence_id == duplicates[1].evidence_id
    assert len(PoolCurrencyIndexV1(duplicates).evidences) == 1


def test_factory_event_and_metadata_agree_without_latest_wins():
    result = PoolCurrencyIndexV1([factory(), v3()]).resolve(swaps()[0])
    assert result.resolution_status == "RESOLVED"
    assert result.currency0.address == "0x" + "4" * 40
    assert len(result.resolution_evidence_ids) == 2


def test_initialize_signature_and_all_decoded_fields():
    assert INITIALIZE_SIGNATURE == "Initialize(bytes32,address,address,uint24,int24,address,uint160,int24)"
    assert INITIALIZE_TOPIC == "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"
    # Signature hashing is independently verified using Ethereum Keccak in the
    # documented autopsy; production and tests need no crypto/network dependency.
    evidence = v4()
    assert evidence.currency0 == CurrencyV1("NATIVE", None)
    assert evidence.currency1 == CurrencyV1("ERC20", "0x" + "5" * 40)
    assert evidence.currency0_address is None and evidence.factory_address is None
    assert (evidence.fee, evidence.tick_spacing, evidence.tick) == (3000, -60, -17)
    assert evidence.hooks_address == "0x" + "9" * 40
    assert evidence.sqrt_price_x96 == 2**96
    assert evidence.pool_key == ("eip155:12345", "0x" + "e" * 40, "0x" + "33" * 32)
    assert "symbol" not in json.dumps(evidence.to_dict())


def test_v4_two_erc20_and_explicit_zero_hooks():
    log = init_log()
    log["topics"][2] = word(int("4" * 40, 16))
    set_word(log, 2, 0)
    evidence = v4(log)
    assert evidence.currency0.currency_kind == evidence.currency1.currency_kind == "ERC20"
    assert evidence.hooks_address == ZERO_ADDRESS


@pytest.mark.parametrize("topic_index,bad", [(0, word(1)), (1, "0x1234"), (1, "0x" + "g" * 64),
                                            (2, word(1 << 160)), (3, word(1 << 160)), (3, "0x1")])
def test_initialize_topics_strict(topic_index, bad):
    log = init_log()
    log["topics"][topic_index] = bad
    with pytest.raises(ValueError):
        v4(log)


@pytest.mark.parametrize("position,bad", [(0, 1 << 24), (0, -1), (1, (1 << 24) - 1),
                                         (1, 1 << 23), (1, -(1 << 23) - 1), (2, 1 << 160),
                                         (3, 1 << 160), (4, (1 << 24) - 1), (4, 1 << 23)])
def test_initialize_data_padding_and_widths(position, bad):
    log = init_log()
    set_word(log, position, bad)
    with pytest.raises(ValueError):
        v4(log)


@pytest.mark.parametrize("position,field,good", [(0, "fee", 0), (0, "fee", (1 << 24) - 1),
                                               (1, "tick_spacing", -(1 << 23)), (1, "tick_spacing", (1 << 23) - 1),
                                               (3, "sqrt_price_x96", (1 << 160) - 1), (4, "tick", -(1 << 23))])
def test_initialize_structural_abi_boundaries(position, field, good):
    log = init_log()
    set_word(log, position, good)
    assert getattr(v4(log), field) == good


@pytest.mark.parametrize("mutation", ["short_data", "long_data", "short_topics", "extra_topics", "removed"])
def test_initialize_exact_shape(mutation):
    log = init_log()
    if mutation == "short_data": log["data"] = log["data"][:-2]
    elif mutation == "long_data": log["data"] += "00"
    elif mutation == "short_topics": log["topics"].pop()
    elif mutation == "extra_topics": log["topics"].append(word(0))
    else: log["removed"] = True
    with pytest.raises(ValueError):
        v4(log)


def test_evidence_identity_immutable_and_keeps_conflicting_observations():
    first = v3()
    assert first == v3() and first.evidence_id == v3().evidence_id
    changed = replace(first, currency0=first.currency1, currency1=first.currency0)
    assert first.evidence_id != changed.evidence_id
    assert replace(first, raw_evidence_hash="f" * 64).evidence_id != first.evidence_id
    with pytest.raises(FrozenInstanceError): first.currency0 = first.currency1
    with pytest.raises(FrozenInstanceError): first.currency0.address = "0x" + "f" * 40


def test_valid_v3_v4_joins_do_not_mutate_swaps():
    index = PoolCurrencyIndexV1([v3(), v4()])
    for swap in swaps():
        before = swap.to_dict()
        result = index.resolve(swap)
        assert result.resolution_status == "RESOLVED"
        assert result.swap_evidence_id == swap.evidence_id
        assert len(result.resolution_evidence_ids) == 1
        assert swap.to_dict() == before and swap.token0_address is None and swap.token1_address is None
        assert swap.protocol == "UNKNOWN"
        with pytest.raises(FrozenInstanceError): result.reason = "changed"


@pytest.mark.parametrize("kind", ["V3", "V4"])
def test_conflicts_never_latest_wins(kind):
    evidence, swap = (v3(), swaps()[0]) if kind == "V3" else (v4(), swaps()[1])
    other = replace(evidence, currency1=CurrencyV1("ERC20", "0x" + "f" * 40), block_number=2)
    forward = PoolCurrencyIndexV1([evidence, other, evidence])
    backward = PoolCurrencyIndexV1([other, evidence])
    result = forward.resolve(swap)
    assert result == backward.resolve(swap)
    assert result.resolution_status == "CONFLICT" and result.currency0 is result.currency1 is None
    assert result.resolution_evidence_ids == tuple(sorted([evidence.evidence_id, other.evidence_id]))
    assert len(forward.evidences) == 2 and forward.mappings() == backward.mappings()
    assert forward.mappings()[kind][0]["conflict"]


def test_same_currency_multiple_provenance_retained():
    evidence = v3()
    other = replace(evidence, source_identifier="synthetic:second-source")
    result = PoolCurrencyIndexV1([other, evidence]).resolve(swaps()[0])
    assert result.resolution_status == "RESOLVED"
    assert result.resolution_evidence_ids == tuple(sorted([evidence.evidence_id, other.evidence_id]))


def test_pool_manager_pool_id_and_chain_scoping():
    a = v4()
    b = replace(a, pool_manager_address="0x" + "1" * 40, currency1=CurrencyV1("ERC20", "0x" + "2" * 40))
    c = replace(a, pool_reference="0x" + "44" * 32, currency1=b.currency1)
    d = replace(a, chain="eip155:23456", currency1=b.currency1)
    index = PoolCurrencyIndexV1([a, b, c, d])
    swap = swaps()[1]
    for evidence in [a, b, c, d]:
        target = replace(swap, chain=evidence.chain, emitter_address=evidence.pool_manager_address, pool_id=evidence.pool_reference)
        result = index.resolve(target)
        assert result.resolution_status == "RESOLVED" and result.currency1 == evidence.currency1
    assert len(index.mappings()["V4"]) == 4
    assert index.resolve(replace(swap, pool_id="0x" + "55" * 32)).resolution_status == "UNRESOLVED"
    assert index.resolve(replace(swap, emitter_address="0x" + "2" * 40)).resolution_status == "UNRESOLVED"


def test_no_transfer_sign_price_or_adjacency_fallback():
    replay = parse_swap_capture(SWAPS.read_bytes())
    assert replay.transfers
    index = PoolCurrencyIndexV1()
    for swap in replay.evidences:
        for candidate in [swap, replace(swap, amount0_raw=-swap.amount0_raw, amount1_raw=-swap.amount1_raw, sqrt_price_x96=1)]:
            result = index.resolve(candidate)
            assert result.resolution_status == "UNRESOLVED"
            assert result.currency0 is result.currency1 is None and result.resolution_evidence_ids == ()


@pytest.mark.parametrize("block,index,expected", [(0, 100, "RESOLVED"), (1, 1, "RESOLVED"),
                                               (1, 2, "UNRESOLVED"), (1, 3, "UNRESOLVED"),
                                               (2, 0, "UNRESOLVED"), (None, None, "UNRESOLVED")])
def test_initialize_must_precede_swap(block, index, expected):
    evidence = replace(v4(), block_number=block, log_index=index)
    assert PoolCurrencyIndexV1([evidence]).resolve(swaps()[1]).resolution_status == expected


@pytest.mark.parametrize("block", [None, 0, 2])
def test_v3_snapshot_does_not_prove_other_blocks(block):
    result = PoolCurrencyIndexV1([replace(v3(), block_number=block)]).resolve(swaps()[0])
    assert result.resolution_status == "UNRESOLVED"


def test_capture_reuses_consistency_checks_and_is_path_independent():
    data = raw(fixture("v4_initialize"))
    a = parse_pool_currency_capture(data, source_reference="one.json")
    b = parse_pool_currency_capture(data, source_reference="two.json")
    assert a.pool_evidences == b.pool_evidences and len(a.pool_evidences) == 1
    assert a.pool_evidences[0].raw_evidence_hash == hashlib.sha256(data).hexdigest()
    assert not a.swaps.rejections and not a.initialize_rejections


@pytest.mark.parametrize("mutation", ["removed", "duplicate", "tx", "block_hash", "number", "bad_init"])
def test_capture_rejects_bad_initialize_logs(mutation):
    value = fixture("v4_initialize")
    receipt = value["rpc"]["receipt"]["result"]
    log = receipt["logs"][0]
    if mutation == "removed": log["removed"] = True
    elif mutation == "duplicate": receipt["logs"].append(deepcopy(log))
    elif mutation == "tx": log["transactionHash"] = "0x" + "f" * 64
    elif mutation == "block_hash": log["blockHash"] = "0x" + "f" * 64
    elif mutation == "number": log["blockNumber"] = "0x1"
    else: log["topics"][2] = word(1 << 160)
    result = parse_pool_currency_capture(raw(value))
    assert not result.pool_evidences
    assert result.swaps.rejections or result.initialize_rejections


def test_capture_failed_receipt_and_contradictory_chain():
    value = fixture("v4_initialize")
    value["rpc"]["receipt"]["result"]["status"] = "0x0"
    with pytest.raises(ValueError): parse_pool_currency_capture(raw(value))
    with pytest.raises(ValueError): parse_pool_currency_capture(raw(fixture("v4_initialize")), chain="eip155:99")


def test_runner_offline_deterministic_with_all_input_types(monkeypatch, capsys):
    def no_write(*args, **kwargs): pytest.fail("runner must not write files")
    monkeypatch.setattr(Path, "write_text", no_write)
    monkeypatch.setattr(Path, "write_bytes", no_write)
    inputs = [SWAPS, FIXTURES]
    report = replay_paths(inputs)
    assert report == replay_paths(list(reversed(inputs)) + inputs)
    assert report["swap_evidences_processed"] == 2
    assert report["counts"] == {"RESOLVED": 2, "PARTIAL": 0, "UNRESOLVED": 0, "CONFLICT": 0}
    assert report["receipts_processed"] == 2 and report["metadata_processed"] == 1
    assert report["factory_captures_processed"] == report["factory_evidences"] == 1
    assert report["initialize_evidences"] == 1 and not report["files_rejected"]
    assert len(report["pool_mappings"]["V3"]) == len(report["pool_mappings"]["V4"]) == 1
    assert main([str(SWAPS), "--metadata", str(FIXTURES / "v3_metadata.json"),
                 "--initialize", str(FIXTURES / "v4_initialize.json")]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["counts"] == report["counts"]
    serialized = json.dumps(output)
    assert all(text not in serialized for text in ['BUY', 'SELL', 'ETH', 'UNISWAP'])
    def check_types(value):
        assert not isinstance(value, float)
        if isinstance(value, dict):
            for child in value.values(): check_types(child)
        elif isinstance(value, (list, tuple)):
            for child in value: check_types(child)
    check_types(output)


def test_runner_unresolved_not_error_and_reports_bad_inputs(tmp_path, capsys):
    assert main([str(SWAPS)]) == 0
    assert json.loads(capsys.readouterr().out)["counts"]["UNRESOLVED"] == 2
    (tmp_path / "bad.json").write_text('{"calls": NaN}', encoding="utf-8")
    (tmp_path / "report.json").write_text('{"schema_version":"evm-recon/v1"}', encoding="utf-8")
    assert main([str(tmp_path)]) == 2
    output = json.loads(capsys.readouterr().out)
    assert len(output["files_rejected"]) == len(output["files_ignored"]) == 1


@pytest.mark.parametrize("bad", [[], {}, 1.5, True])
def test_runner_invalid_schema_is_reported_not_crashed(tmp_path, bad):
    (tmp_path / "bad.json").write_bytes(raw({"schema_version": bad}))
    assert len(replay_paths([tmp_path])["files_rejected"]) == 1


@pytest.mark.parametrize("bad", [None, 12345, 1.5, True])
def test_v3_does_not_coerce_chain_namespace(bad):
    value = fixture()
    value["chain"] = bad
    with pytest.raises(ValueError): v3(value)


def test_runner_reports_conflict_and_retains_both_observations(tmp_path):
    value = fixture()
    (tmp_path / "a.json").write_bytes(raw(value))
    value["calls"]["token1"]["response"]["result"] = word(int("f" * 40, 16))
    (tmp_path / "b.json").write_bytes(raw(value))
    report = replay_paths([SWAPS, tmp_path])
    assert report["counts"]["CONFLICT"] == 1 and report["counts"]["UNRESOLVED"] == 1
    assert len(report["pool_mappings"]["V3"][0]["evidences"]) == 2
    assert len(report["conflicting_pool_keys"]) == 1


def test_runner_distinguishes_transfer_diagnostic_from_pool_failure(tmp_path, capsys):
    value = json.loads(SWAPS.read_bytes())
    value["rpc"]["receipt"]["result"]["logs"][0]["topics"].append(word(1))
    target = tmp_path / "receipt.json"
    target.write_bytes(raw(value))
    assert main([str(target)]) == 0
    output = json.loads(capsys.readouterr().out)
    assert len(output["transfer_rejections"]) == 1 and not output["evidence_rejections"]
    value = fixture("v4_initialize")
    value["rpc"]["receipt"]["result"]["logs"][0]["topics"][1] = "0x1"
    target.write_bytes(raw(value))
    assert main([str(target)]) == 2
    assert len(json.loads(capsys.readouterr().out)["evidence_rejections"]) == 1


@pytest.mark.parametrize("kind,address", [("NATIVE", ZERO_ADDRESS), ("ERC20", ZERO_ADDRESS),
                                         ("ETH", None), ("ERC20", None)])
def test_invalid_native_and_token_contracts(kind, address):
    with pytest.raises(ValueError): CurrencyV1(kind, address)


def test_partial_contract_reserved_not_inferred():
    currency = v3().currency0
    result = ResolvedSwapCurrenciesV1("a" * 64, "PARTIAL", currency, None, ("b" * 64,), "future explicit partial evidence")
    assert result.currency1 is None
    with pytest.raises(ValueError): replace(result, resolution_status="RESOLVED")


def test_new_modules_have_no_io_or_live_integration_imports():
    modules = [ROOT / "src/m3m3/events/evm_pool_currency_v1.py",
               ROOT / "src/m3m3/ingestion/evm/pool_currency_v1.py",
               ROOT / "scripts/audit/replay_evm_pool_currency_v1.py"]
    forbidden = {"socket", "urllib", "requests", "httpx", "sqlite3", "sqlalchemy", "subprocess",
                 "shadow", "fusion", "campaign", "capital_migration", "wallet_intelligence", "storage"}
    for path in modules:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import): names = [item.name for item in node.names]
            elif isinstance(node, ast.ImportFrom): names = [node.module or ""]
            else: continue
            assert not any(set(name.split(".")) & forbidden for name in names)


def test_research_captures_remain_ignored():
    result = subprocess.run(["git", "check-ignore", "data/research/evm_recon/synthetic-check.json"],
                            cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0
    tracked = subprocess.run(["git", "ls-files", "data/research/evm_recon"],
                             cwd=ROOT, capture_output=True, text=True, check=True)
    assert not tracked.stdout.strip()
