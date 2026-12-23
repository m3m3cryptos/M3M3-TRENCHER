"""Standard Solana transaction evidence, projection, replay and acquisition tests."""
import ast
from copy import deepcopy
from dataclasses import FrozenInstanceError
import hashlib
import json
from pathlib import Path
import socket
import sqlite3
import urllib.request

import pytest

from m3m3.events.solana_transaction_v1 import CHAIN, solana_address, solana_signature
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.transaction_v1 import (
    parse_get_transaction_response, project_solana_wallet_deltas,
)
from scripts.audit.acquire_solana_transaction_v1 import (
    CAPTURE_SCHEMA, DEFAULT_PUBLIC_RPC, GET_TRANSACTION_CONFIG, MAX_RESPONSE_BYTES,
    MAX_SIGNATURES, METHODS, SolanaReadOnlyRpc, _output_path, acquire,
)
from scripts.audit.replay_solana_transaction_v1 import main as replay_main, replay_paths

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
SIGNATURE = "1" * 64
WALLET = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
OTHER_OWNER = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
MINT1 = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
MINT2 = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"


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


def parse(value=None):
    raw = FIXTURE.read_bytes() if value is None else canonical_json(value)
    return parse_get_transaction_response(
        raw, source_identifier="synthetic:getTransaction", expected_signature=SIGNATURE)


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values():
            assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            assert_no_float(item)
    else:
        assert not isinstance(value, float)


class Response:
    def __init__(self, raw):
        self.raw = raw
    def __enter__(self): return self
    def __exit__(self, *args): return False
    def read(self, size): return self.raw


def test_contract_identity_placement_execution_and_provenance_are_deterministic():
    first, second = parse(), parse()
    assert first.evidence_id == second.evidence_id
    assert first.chain == CHAIN and first.signature == SIGNATURE
    assert first.slot == 300000000 and first.block_time_utc == "2023-11-14T22:13:20.000000Z"
    assert first.success is True and first.error is None and first.fee_lamports == 5000
    assert first.transaction_version == 0
    assert first.raw_evidence_hash == hashlib.sha256(FIXTURE.read_bytes()).hexdigest()
    with pytest.raises(FrozenInstanceError):
        first.slot = 1


@pytest.mark.parametrize("bad", [-1, True, 1.5, "394", None])
def test_optional_transaction_index_is_an_exact_nonnegative_integer(bad):
    value = fixture()
    value["result"]["transactionIndex"] = bad
    with pytest.raises(ValueError, match="transaction index"):
        parse(value)


@pytest.mark.parametrize("bad", ["", "0", "O" * 64, "1" * 63, "1" * 65, None, 1])
def test_signature_validation_is_exact_64_byte_base58(bad):
    with pytest.raises(ValueError):
        solana_signature(bad)


def test_account_order_signer_writable_fee_payer_and_loaded_addresses():
    evidence = parse()
    assert [item.account_index for item in evidence.ordered_account_keys] == list(range(7))
    assert evidence.ordered_account_keys[0].address == evidence.fee_payer == WALLET
    assert evidence.signer_addresses == (WALLET,)
    assert evidence.ordered_account_keys[5].source == "lookupTable"
    assert evidence.ordered_account_keys[5].writable is True
    assert evidence.ordered_account_keys[6].source == "lookupTable"
    assert evidence.ordered_account_keys[6].writable is False


def test_lamport_deltas_and_fee_adjustment_are_exact_and_fee_payer_only():
    evidence = parse()
    payer = evidence.lamport_deltas[0]
    assert (payer.pre_lamports, payer.post_lamports, payer.delta_lamports,
            payer.fee_adjusted_lamport_delta) == (1000000000, 999995000, -5000, 0)
    assert all(item.fee_adjusted_lamport_delta is None for item in evidence.lamport_deltas[1:])
    assert evidence.lamport_deltas[2].delta_lamports == -2039280
    assert evidence.lamport_deltas[5].delta_lamports == 2039280


def test_token_raw_amounts_deltas_lifecycle_and_same_mint_accounts():
    evidence = parse()
    assert [item.raw_amount for item in evidence.pre_token_balances] == [100, 50]
    deltas = {(item.account_index, item.mint): item for item in evidence.token_deltas}
    assert (deltas[(1, MINT1)].raw_delta, deltas[(1, MINT1)].delta_status,
            deltas[(1, MINT1)].lifecycle_status) == (50, "INCREASE", "PERSISTING")
    assert (deltas[(2, MINT2)].raw_delta, deltas[(2, MINT2)].delta_status,
            deltas[(2, MINT2)].lifecycle_status) == (-50, "DECREASE", "ACCOUNT_DISAPPEARED")
    assert (deltas[(5, MINT2)].raw_delta, deltas[(5, MINT2)].delta_status,
            deltas[(5, MINT2)].lifecycle_status) == (25, "INCREASE", "ACCOUNT_APPEARED")
    assert len([item for item in evidence.token_deltas if item.mint == MINT2]) == 2


def test_inner_and_outer_instruction_order_and_shapes_are_preserved():
    evidence = parse()
    assert [item.outer_instruction_index for item in evidence.outer_instructions] == [0, 1]
    assert [(item.inner_parent_index, item.inner_order) for item in evidence.inner_instructions] == [(1, 0), (1, 1)]
    assert evidence.outer_instructions[0].parsed_data["type"] == "transfer"
    token_amount = evidence.outer_instructions[0].parsed_data["info"]["tokenAmount"]
    assert token_amount == {
        "amount": "337923", "decimals": 6, "uiAmountString": "0.337923"}
    assert evidence.outer_instructions[1].data == "3Bxs4NN8M2Yn4TLb"
    assert evidence.inner_instructions[1].accounts == (0, 5)


def test_logs_are_indexed_and_preserved_without_semantic_parsing():
    evidence = parse()
    assert [(item.log_index, item.text) for item in evidence.log_messages] == [
        (0, "Program 11111111111111111111111111111111 invoke [1]"),
        (1, "Program 11111111111111111111111111111111 success")]


def test_explicit_wallet_projection_fee_payer_and_owned_token_accounts():
    projection = project_solana_wallet_deltas(parse(), WALLET)
    assert projection.wallet_account_indexes == (0,)
    assert projection.wallet_is_signer is projection.wallet_is_fee_payer is True
    assert (projection.raw_lamport_delta, projection.fee_adjusted_lamport_delta) == (-5000, 0)
    assert [(item.account_index, item.mint) for item in projection.token_deltas] == [(1, MINT1), (5, MINT2)]
    assert projection.mints == tuple(sorted((MINT1, MINT2)))


def test_non_fee_payer_wallet_has_no_fee_adjustment():
    projection = project_solana_wallet_deltas(parse(), OTHER_OWNER)
    assert projection.wallet_is_fee_payer is False
    assert projection.fee_adjusted_lamport_delta is None
    assert [(item.account_index, item.mint) for item in projection.token_deltas] == [(2, MINT2)]


def test_explicit_wallet_is_required_and_unknown_wallet_remains_unknown():
    with pytest.raises(TypeError):
        project_solana_wallet_deltas(parse())
    unknown = "cGfHiC6Kgg3FpFZvgwGcswsCRtp4aBP2fzuXRQPizuN"
    projection = project_solana_wallet_deltas(parse(), unknown)
    assert projection.wallet_account_indexes == () and projection.token_deltas == ()
    assert projection.coverage_flags == ("NO_EXPLICIT_WALLET_EVIDENCE",)


def test_owner_missing_is_not_attributed_to_wallet():
    value = fixture()
    value["result"]["meta"]["postTokenBalances"][0].pop("owner")
    evidence = parse(value)
    delta = next(item for item in evidence.token_deltas if item.account_index == 1)
    assert delta.owner_status == "UNKNOWN"
    # Explicit pre-owner evidence still associates the delta, without inventing post ownership.
    assert delta in project_solana_wallet_deltas(evidence, WALLET).token_deltas


def test_owner_contradiction_is_explicit_and_not_silently_repaired():
    value = fixture()
    value["result"]["meta"]["postTokenBalances"][0]["owner"] = OTHER_OWNER
    evidence = parse(value)
    delta = next(item for item in evidence.token_deltas if item.account_index == 1)
    assert delta.owner_status == "OWNER_CONFLICT"
    projection = project_solana_wallet_deltas(evidence, WALLET)
    assert "TOKEN_OWNER_CONFLICT" in projection.coverage_flags


def test_wallet_can_own_multiple_token_accounts_for_same_mint():
    value = fixture()
    pre = deepcopy(value["result"]["meta"]["preTokenBalances"][0])
    post = deepcopy(value["result"]["meta"]["postTokenBalances"][0])
    pre["accountIndex"], post["accountIndex"] = 2, 2
    value["result"]["meta"]["preTokenBalances"][1] = pre
    value["result"]["meta"]["postTokenBalances"].append(post)
    evidence = parse(value)
    owned = [item for item in project_solana_wallet_deltas(evidence, WALLET).token_deltas if item.mint == MINT1]
    assert [item.account_index for item in owned] == [1, 2]


def test_failed_transaction_is_preserved_with_balances_logs_and_error():
    value = fixture()
    value["result"]["meta"]["err"] = {"InstructionError": [1, "Custom"]}
    evidence = parse(value)
    assert evidence.success is False
    assert evidence.error == {"InstructionError": [1, "Custom"]}
    assert evidence.lamport_deltas and evidence.outer_instructions and evidence.log_messages


def test_legacy_raw_account_keys_and_header_are_supported_with_loaded_addresses():
    value = fixture()
    message = value["result"]["transaction"]["message"]
    message["accountKeys"] = [item["pubkey"] for item in message["accountKeys"]]
    message["header"] = {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0,
                         "numReadonlyUnsignedAccounts": 2}
    value["result"]["version"] = "legacy"
    evidence = parse(value)
    assert evidence.transaction_version == "legacy"
    assert evidence.ordered_account_keys[0].signer is True
    assert evidence.ordered_account_keys[3].writable is False
    assert len(evidence.ordered_account_keys) == 7


def test_version_1_transaction_uses_the_same_strict_standard_projection():
    value = fixture()
    value["result"]["version"] = 1
    evidence = parse(value)
    assert evidence.transaction_version == 1
    assert evidence.ordered_account_keys
    assert evidence.lamport_deltas
    assert evidence.token_deltas


@pytest.mark.parametrize("mutation", [
    "bad_address", "balance_length", "duplicate_token", "decimal_conflict",
    "inner_parent", "duplicate_inner_parent", "float_parsed", "float_error",
])
def test_strict_malformed_and_contradictory_evidence_rejection(mutation):
    value = fixture()
    result, meta = value["result"], value["result"]["meta"]
    if mutation == "bad_address": result["transaction"]["message"]["accountKeys"][0]["pubkey"] = "bad"
    elif mutation == "balance_length": meta["postBalances"].pop()
    elif mutation == "duplicate_token": meta["preTokenBalances"].append(deepcopy(meta["preTokenBalances"][0]))
    elif mutation == "decimal_conflict": meta["postTokenBalances"][0]["uiTokenAmount"]["decimals"] = 5
    elif mutation == "inner_parent": meta["innerInstructions"][0]["index"] = 9
    elif mutation == "duplicate_inner_parent": meta["innerInstructions"].append(deepcopy(meta["innerInstructions"][0]))
    elif mutation == "float_parsed": result["transaction"]["message"]["instructions"][0]["parsed"]["info"]["lamports"] = 1.5
    else: meta["err"] = {"code": 1.5}
    with pytest.raises(ValueError):
        parse(value)


def test_no_float_is_used_in_canonical_evidence_or_projection():
    assert_no_float(parse().to_dict())
    assert_no_float(project_solana_wallet_deltas(parse(), WALLET).to_dict())


def test_replay_is_offline_deterministic_and_supports_explicit_wallet(capsys):
    report = replay_paths([FIXTURE], {SIGNATURE: WALLET})
    assert report["transactions_processed"] == report["successful"] == 1
    assert report["failed"] == 0 and report["files_rejected"] == []
    assert report["outer_instructions"] == report["inner_instructions"] == 2
    assert report["loaded_account_keys"] == 2
    assert report["token_account_lifecycle"] == {
        "PERSISTING": 1, "ACCOUNT_APPEARED": 1, "ACCOUNT_DISAPPEARED": 1}
    assert len(report["wallet_projections"]) == 1
    assert replay_main([str(FIXTURE), "--wallet", f"{SIGNATURE}={WALLET}"]) == 0
    assert json.loads(capsys.readouterr().out)["schema_version"] == "solana-transaction-replay/v1"


def test_capture_replay_validates_payload_and_deduplicates(tmp_path):
    response = fixture()
    raw_hash = hashlib.sha256(canonical_json(response)).hexdigest()
    payload = {"schema_version": CAPTURE_SCHEMA, "chain": CHAIN,
               "query": {"signatures": [SIGNATURE], "config": GET_TRANSACTION_CONFIG},
               "entries": [{"signature": SIGNATURE, "response": response,
                            "raw_response_hash": raw_hash,
                            "canonical_response_hash": raw_hash}]}
    capture = payload | {"payload_hash": hashlib.sha256(canonical_json(payload)).hexdigest()}
    path = tmp_path / "capture.json"
    path.write_bytes(canonical_json(capture))
    report = replay_paths([FIXTURE, path])
    assert report["transactions_processed"] == 1 and report["files_rejected"] == []


def test_capture_replay_accepts_historical_version_0_query_config(tmp_path):
    response = fixture()
    raw_hash = hashlib.sha256(canonical_json(response)).hexdigest()
    legacy_config = {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}
    payload = {"schema_version": CAPTURE_SCHEMA, "chain": CHAIN,
               "query": {"signatures": [SIGNATURE], "config": legacy_config},
               "entries": [{"signature": SIGNATURE, "response": response,
                            "raw_response_hash": raw_hash,
                            "canonical_response_hash": raw_hash}]}
    capture = payload | {"payload_hash": hashlib.sha256(canonical_json(payload)).hexdigest()}
    path = tmp_path / "capture_v0.json"
    path.write_bytes(canonical_json(capture))
    report = replay_paths([path])
    assert report["transactions_processed"] == 1
    assert report["files_rejected"] == []


def test_acquisition_exact_method_config_headers_filtering_and_redaction():
    seen = []
    response = fixture()
    def opener(request, timeout):
        seen.append(request)
        return Response(canonical_json(response))
    rpc = SolanaReadOnlyRpc("https://rpc.invalid/private", retries=0, delay=0,
                            opener=opener, sleep=lambda _: None)
    capture = acquire(rpc, [SIGNATURE, SIGNATURE])
    assert METHODS == {"getTransaction", "getVersion"}
    assert len(capture["entries"]) == 1 and rpc.attempts == 1
    request = seen[0]
    body = json.loads(request.data)
    assert body["method"] == "getTransaction"
    assert body["params"] == [SIGNATURE, GET_TRANSACTION_CONFIG]
    assert request.get_header("Content-type") == request.get_header("Accept") == "application/json"
    assert request.get_header("User-agent") == "M3M3-Trencher/1.0"
    assert "rpc.invalid" not in json.dumps(capture)


def test_acquisition_bounds_allowlist_default_and_output_restriction():
    assert MAX_SIGNATURES == 16 and MAX_RESPONSE_BYTES == 16 * 1024 * 1024
    assert DEFAULT_PUBLIC_RPC == "https://api.mainnet-beta.solana.com"
    assert "{" not in DEFAULT_PUBLIC_RPC and "key" not in DEFAULT_PUBLIC_RPC.lower()
    with pytest.raises(ValueError): acquire(object(), [SIGNATURE] * 17)
    with pytest.raises(ValueError): SolanaReadOnlyRpc("https://rpc.invalid", retries=3)
    rpc = SolanaReadOnlyRpc("https://rpc.invalid", retries=0, delay=0)
    with pytest.raises(ValueError, match="allowlist"):
        rpc.call("sendTransaction", [])
    with pytest.raises(ValueError): _output_path(ROOT / "outside.json")
    assert _output_path(ROOT / "data/research/solana/example.json").suffix == ".json"


def test_acquisition_response_size_is_bounded():
    rpc = SolanaReadOnlyRpc(
        "https://rpc.invalid", retries=0, delay=0,
        opener=lambda *args, **kwargs: Response(b"x" * (MAX_RESPONSE_BYTES + 1)))
    with pytest.raises(ValueError, match="size"):
        rpc.call("getTransaction", [SIGNATURE, GET_TRANSACTION_CONFIG])


@pytest.mark.parametrize("forbidden", [
    "buy", "sell", "jupiter", "raydium", "pump", "meteora", "usd_value",
])
def test_canonical_evidence_has_no_trade_protocol_or_price_attribution(forbidden):
    assert forbidden not in json.dumps(parse().to_dict()).lower()


def test_implementation_has_no_database_or_network_in_replay():
    replay = ROOT / "scripts/audit/replay_solana_transaction_v1.py"
    source = replay.read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import): imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module: imported.add(node.module.split(".")[0])
    assert imported.isdisjoint({"urllib", "requests", "httpx", "socket", "sqlite3", "psycopg"})


def test_research_outputs_remain_ignored():
    import subprocess
    result = subprocess.run(["git", "check-ignore", "data/research"], cwd=ROOT,
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0
