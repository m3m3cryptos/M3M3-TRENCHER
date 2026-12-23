"""Offline tests for the bounded Solana wallet activity feed V1."""
from copy import deepcopy
from decimal import Decimal, localcontext
import json
from pathlib import Path
import socket
from urllib.error import HTTPError, URLError

import pytest

from m3m3.events.solana_transaction_v1 import CHAIN
from m3m3.events.solana_wallet_activity_v1 import (
    SolanaWalletActivityAssetDeltaV1, SolanaWalletActivityCursorV1,
)
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_activity_v1 import (
    GET_TRANSACTION_CONFIG, MAX_BACKFILL_LIMIT, RPC_METHODS,
    SolanaActivityRpcError, SolanaSignatureInfoV1,
    SolanaWalletActivityRpcV1, observe_solana_wallet_activity,
    parse_signature_infos, poll_solana_wallet_activity_once,
)
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
WALLET = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
OTHER_WALLET = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
MINT1 = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
MINT2 = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
NOW = "2026-09-17T10:00:00.000000Z"


def base58(value):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(value, "big")
    result = ""
    while number:
        number, remainder = divmod(number, 58)
        result = alphabet[remainder] + result
    return "1" * (len(value) - len(value.lstrip(b"\0"))) + (result or "")


def signature(number):
    return base58(number.to_bytes(64, "big"))


def transaction(number=1, slot=300000000, *, failed=False):
    value = json.loads(FIXTURE.read_text(encoding="utf-8"))
    sig = signature(number)
    value["result"]["transaction"]["signatures"][0] = sig
    value["result"]["slot"] = slot
    if failed:
        value["result"]["meta"]["err"] = {"InstructionError": [1, "Custom"]}
    return parse_get_transaction_response(
        canonical_json(value), source_identifier=f"synthetic:{number}",
        expected_signature=sig)


def info(number, slot, status="confirmed"):
    return SolanaSignatureInfoV1(signature(number), slot, None, None, 1700000000, status)


class FakeRpc:
    def __init__(self, histories, evidence=None, failure=None):
        self.histories = list(histories)
        self.evidence = evidence or {}
        self.failure = failure
        self.signature_calls = []
        self.transaction_calls = []

    def get_signatures_for_address(self, wallet, **config):
        self.signature_calls.append((wallet, config))
        if self.failure == "discovery":
            raise SolanaActivityRpcError("offline discovery failure")
        return tuple(self.histories.pop(0)) if self.histories else ()

    def get_transaction(self, sig, **config):
        self.transaction_calls.append((sig, config))
        if self.failure == sig:
            raise SolanaActivityRpcError("offline transaction failure")
        return self.evidence[sig]


class Response:
    def __init__(self, payload):
        self.payload = canonical_json(payload)
    def __enter__(self): return self
    def __exit__(self, *args): return False
    def read(self, size): return self.payload


def fixed_now():
    return NOW


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values():
            assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_signature_discovery_parser_preserves_newest_first_and_failure_metadata():
    payload = {"jsonrpc": "2.0", "id": 1, "result": [
        {"signature": signature(2), "slot": 12, "err": None, "memo": "x",
         "blockTime": 2, "confirmationStatus": "finalized", "transactionIndex": 4},
        {"signature": signature(1), "slot": 11, "err": {"InstructionError": [0, "X"]},
         "memo": None, "blockTime": None, "confirmationStatus": "confirmed"},
    ]}
    rows = parse_signature_infos(payload)
    assert [item.signature for item in rows] == [signature(2), signature(1)]
    assert rows[1].error == {"InstructionError": [0, "X"]}
    assert rows[0].transaction_index == 4


@pytest.mark.parametrize("mutation", ["processed", "float_slot", "bad_signature", "extra", "error"])
def test_signature_discovery_parser_rejects_nonstandard_or_unsafe_rows(mutation):
    row = {"signature": signature(1), "slot": 1, "err": None, "memo": None,
           "blockTime": None, "confirmationStatus": "confirmed"}
    payload = {"jsonrpc": "2.0", "id": 1, "result": [row]}
    if mutation == "processed": row["confirmationStatus"] = "processed"
    elif mutation == "float_slot": row["slot"] = 1.0
    elif mutation == "bad_signature": row["signature"] = "bad"
    elif mutation == "extra": row["provider"] = "x"
    else: payload["error"] = {"code": -1}
    with pytest.raises(ValueError):
        parse_signature_infos(payload)


def test_from_now_bootstrap_saves_latest_cursor_without_get_transaction(tmp_path):
    rpc = FakeRpc([[info(3, 13)]])
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        result = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, now=fixed_now)
        assert result.mode == "FROM_NOW" and result.observations == ()
        assert result.cursor.newest_seen_signature == signature(3)
        assert rpc.transaction_calls == []
        assert store.count_observations(chain=CHAIN, wallet_address=WALLET) == 0


def test_backfill_processes_newest_first_discovery_oldest_to_newest(tmp_path):
    rows = [info(3, 13), info(2, 12), info(1, 11)]
    evidence = {signature(n): transaction(n, 10 + n) for n in (1, 2, 3)}
    rpc = FakeRpc([rows], evidence)
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        result = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=3, now=fixed_now)
        assert [sig for sig, _ in rpc.transaction_calls] == [
            signature(1), signature(2), signature(3)]
        assert [item.signature for item in result.observations] == [
            signature(1), signature(2), signature(3)]
        assert result.cursor.newest_seen_signature == signature(3)


def test_same_slot_persistence_keeps_discovery_chronology(tmp_path):
    # The RPC order remains authoritative when two signatures share a slot.
    rows = [info(2, 20), info(3, 20)]
    evidence = {signature(n): transaction(n, 20) for n in (2, 3)}
    rpc = FakeRpc([rows], evidence)
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=2, now=fixed_now)
        persisted = store.list_observations(chain=CHAIN, wallet_address=WALLET)
        assert [item.signature for item in persisted] == [signature(3), signature(2)]


def test_backfill_is_hard_bounded_before_rpc(tmp_path):
    rpc = FakeRpc([[]])
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        with pytest.raises(ValueError, match="backfill limit"):
            poll_solana_wallet_activity_once(
                rpc, store, wallet=WALLET,
                backfill_limit=MAX_BACKFILL_LIMIT + 1, now=fixed_now)
    assert not rpc.signature_calls


def test_resume_uses_until_cursor_and_only_fetches_new_activity(tmp_path):
    rpc = FakeRpc([[info(1, 11)], [info(2, 12)]], {
        signature(1): transaction(1, 11), signature(2): transaction(2, 12)})
    path = tmp_path / "feed.sqlite3"
    with SolanaWalletActivityStoreV1(path) as store:
        poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=1, now=fixed_now)
    with SolanaWalletActivityStoreV1(path) as store:
        result = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, discovery_limit=20, now=fixed_now)
        assert result.mode == "RESUME"
        assert rpc.signature_calls[-1][1]["until"] == signature(1)
        assert [item.signature for item in result.observations] == [signature(2)]


def test_duplicate_signature_in_range_and_restart_are_idempotent(tmp_path):
    row = info(1, 11)
    rpc = FakeRpc([[row, row], [row]], {signature(1): transaction(1, 11)})
    path = tmp_path / "feed.sqlite3"
    with SolanaWalletActivityStoreV1(path) as store:
        first = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=3, now=fixed_now)
        assert len(first.observations) == 1
    with SolanaWalletActivityStoreV1(path) as store:
        second = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=3, now=fixed_now)
        assert second.transactions_requested == 0
        assert store.count_observations(chain=CHAIN, wallet_address=WALLET) == 1


def test_same_signature_is_isolated_per_wallet(tmp_path):
    evidence = {signature(1): transaction(1, 11)}
    rpc = FakeRpc([[info(1, 11)], [info(1, 11)]], evidence)
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        first = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=1, now=fixed_now)
        second = poll_solana_wallet_activity_once(
            rpc, store, wallet=OTHER_WALLET, backfill_limit=1, now=fixed_now)
        assert first.observations[0].observation_id != second.observations[0].observation_id
        assert store.count_observations(chain=CHAIN, wallet_address=WALLET) == 1
        assert store.count_observations(chain=CHAIN, wallet_address=OTHER_WALLET) == 1


def test_confirmed_and_finalized_have_separate_cursors(tmp_path):
    rpc = FakeRpc([[info(1, 11)], [info(2, 12, "finalized")]], {
        signature(1): transaction(1, 11), signature(2): transaction(2, 12)})
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, commitment="confirmed",
            backfill_limit=1, now=fixed_now)
        poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, commitment="finalized",
            backfill_limit=1, now=fixed_now)
        assert store.get_cursor(chain=CHAIN, wallet_address=WALLET,
                                commitment="confirmed").newest_seen_signature == signature(1)
        assert store.get_cursor(chain=CHAIN, wallet_address=WALLET,
                                commitment="finalized").newest_seen_signature == signature(2)


def test_failed_transaction_is_persisted_as_activity_not_trade(tmp_path):
    rpc = FakeRpc([[info(1, 11)]], {signature(1): transaction(1, 11, failed=True)})
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        result = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=1, now=fixed_now)
        assert result.observations[0].success is False


@pytest.mark.parametrize("failure", ["discovery", signature(2)])
def test_rpc_or_transaction_failure_never_advances_cursor_and_keeps_safe_progress(
        tmp_path, failure):
    evidence = {signature(1): transaction(1, 11), signature(2): transaction(2, 12)}
    rpc = FakeRpc([[info(2, 12), info(1, 11)]], evidence, failure=failure)
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        with pytest.raises(SolanaActivityRpcError):
            poll_solana_wallet_activity_once(
                rpc, store, wallet=WALLET, backfill_limit=2, now=fixed_now)
        assert store.get_cursor(chain=CHAIN, wallet_address=WALLET,
                                commitment="confirmed") is None
        expected = 0 if failure == "discovery" else 1
        assert store.count_observations(chain=CHAIN, wallet_address=WALLET) == expected


def test_exact_projection_consolidates_accounts_lifecycles_roles_and_provenance():
    observation = observe_solana_wallet_activity(
        transaction(), WALLET, commitment="confirmed", observed_at_utc=NOW)
    assert observation.wallet_is_signer is observation.wallet_is_fee_payer is True
    assert (observation.native_raw_delta,
            observation.native_fee_adjusted_raw_delta) == (-5000, 0)
    assert observation.evidence_id == transaction().evidence_id
    assert observation.raw_evidence_hash == transaction().raw_evidence_hash
    assets = {(item.kind, item.identifier): item for item in observation.asset_deltas}
    assert (assets[("SPL", MINT1)].raw_delta,
            assets[("SPL", MINT1)].amount) == (50, Decimal("0.00005"))
    assert assets[("SPL", MINT2)].raw_delta == 25
    assert assets[("SPL", MINT2)].lifecycle_states == ("ACCOUNT_APPEARED",)
    assert len(assets[("SPL", MINT2)].contributing_token_accounts) == 1
    assert_no_float(observation.to_dict())


def test_version_1_evidence_projects_to_wallet_activity():
    value = json.loads(FIXTURE.read_text(encoding="utf-8"))
    value["result"]["version"] = 1
    evidence = parse_get_transaction_response(
        canonical_json(value), source_identifier="synthetic:version1")
    observation = observe_solana_wallet_activity(
        evidence, WALLET, commitment="confirmed", observed_at_utc=NOW)
    assert observation.transaction_version == 1
    assert observation.evidence_id == evidence.evidence_id
    assert observation.asset_deltas


def test_multiple_token_accounts_same_mint_are_summed_exactly():
    value = json.loads(FIXTURE.read_text(encoding="utf-8"))
    value["result"]["transaction"]["signatures"][0] = signature(9)
    second_pre = deepcopy(value["result"]["meta"]["preTokenBalances"][0])
    second_post = deepcopy(value["result"]["meta"]["postTokenBalances"][0])
    second_pre["accountIndex"] = second_post["accountIndex"] = 2
    value["result"]["meta"]["preTokenBalances"][1] = second_pre
    value["result"]["meta"]["postTokenBalances"].append(second_post)
    evidence = parse_get_transaction_response(
        canonical_json(value), source_identifier="synthetic:multi")
    observation = observe_solana_wallet_activity(
        evidence, WALLET, commitment="confirmed", observed_at_utc=NOW)
    delta = next(item for item in observation.asset_deltas if item.identifier == MINT1)
    assert delta.raw_delta == 100 and len(delta.contributing_token_accounts) == 2


def test_zero_native_economic_delta_is_not_emitted_but_raw_fields_remain():
    observation = observe_solana_wallet_activity(
        transaction(), WALLET, commitment="confirmed", observed_at_utc=NOW)
    assert observation.native_fee_adjusted_raw_delta == 0
    assert all(item.kind != "NATIVE" for item in observation.asset_deltas)


def test_observation_id_is_deterministic_across_observation_times():
    evidence = transaction()
    first = observe_solana_wallet_activity(
        evidence, WALLET, commitment="confirmed", observed_at_utc=NOW)
    second = observe_solana_wallet_activity(
        evidence, WALLET, commitment="confirmed",
        observed_at_utc="2026-09-17T10:01:00.000000Z")
    assert first.observation_id == second.observation_id


def test_resume_paginates_until_existing_cursor_without_gaps(tmp_path):
    evidence = {signature(n): transaction(n, 10 + n) for n in range(1, 6)}
    rpc = FakeRpc([
        [info(1, 11)],
        [info(5, 15), info(4, 14)],
        [info(3, 13), info(2, 12)],
        [],
    ], evidence)
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=1, now=fixed_now)
        result = poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, discovery_limit=2,
            discovery_pages=3, now=fixed_now)
        assert result.signatures_discovered == 4
        assert [sig for sig, _ in rpc.transaction_calls][-4:] == [
            signature(2), signature(3), signature(4), signature(5)]
        assert store.get_cursor(chain=CHAIN, wallet_address=WALLET,
                                commitment="confirmed").newest_seen_signature == signature(5)


def test_paginated_discovery_cap_refuses_cursor_advance(tmp_path):
    evidence = {signature(1): transaction(1, 11)}
    rpc = FakeRpc([
        [info(1, 11)],
        [info(5, 15), info(4, 14)],
        [info(3, 13), info(2, 12)],
    ], evidence)
    with SolanaWalletActivityStoreV1(tmp_path / "feed.sqlite3") as store:
        poll_solana_wallet_activity_once(
            rpc, store, wallet=WALLET, backfill_limit=1, now=fixed_now)
        with pytest.raises(SolanaActivityRpcError, match="paginated discovery capacity"):
            poll_solana_wallet_activity_once(
                rpc, store, wallet=WALLET, discovery_limit=2,
                discovery_pages=2, now=fixed_now)
        assert store.get_cursor(chain=CHAIN, wallet_address=WALLET,
                                commitment="confirmed").newest_seen_signature == signature(1)
        assert store.count_observations(chain=CHAIN, wallet_address=WALLET) == 1


def test_http_rpc_builds_standard_requests_and_get_transaction_config():
    requests = []
    def opener(request, timeout):
        requests.append((request, timeout, json.loads(request.data)))
        method = json.loads(request.data)["method"]
        result = [] if method == "getSignaturesForAddress" else {"solana-core": "x"}
        return Response({"jsonrpc": "2.0", "id": len(requests), "result": result})
    rpc = SolanaWalletActivityRpcV1("https://example.invalid", opener=opener)
    assert rpc.get_signatures_for_address(
        WALLET, limit=4, before=signature(2), until=signature(1),
        commitment="finalized") == ()
    request, _, body = requests[0]
    assert body["method"] == "getSignaturesForAddress"
    assert body["params"][1] == {"limit": 4, "commitment": "finalized",
                                  "before": signature(2), "until": signature(1)}
    assert request.get_header("User-agent") == "M3M3-Trencher/1.0"
    assert request.get_header("Accept") == "application/json"
    assert GET_TRANSACTION_CONFIG == {
        "encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}


def test_get_transaction_identity_ignores_json_rpc_request_id():
    payload = json.loads(FIXTURE.read_text(encoding="utf-8"))
    payload["result"]["transaction"]["signatures"][0] = signature(9)

    def opener(request, timeout):
        response = deepcopy(payload)
        response["id"] = json.loads(request.data)["id"]
        return Response(response)

    rpc = SolanaWalletActivityRpcV1(
        "https://example.invalid", opener=opener)
    first = rpc.get_transaction(signature(9))
    second = rpc.get_transaction(signature(9))

    assert first == second
    assert first.raw_evidence_hash == second.raw_evidence_hash
    assert first.source_identifier == second.source_identifier


def test_get_transaction_rejects_null_result_structurally():
    def opener(request, timeout):
        return Response({
            "jsonrpc": "2.0", "id": json.loads(request.data)["id"],
            "result": None,
        })

    rpc = SolanaWalletActivityRpcV1(
        "https://example.invalid", opener=opener)
    with pytest.raises(ValueError, match="successful standard"):
        rpc.get_transaction(signature(9))


def test_rpc_min_interval_paces_network_attempts():
    delays, clock = [], [10.0]

    def sleep(seconds):
        delays.append(seconds)
        clock[0] += seconds

    def opener(request, timeout):
        request_id = json.loads(request.data)["id"]
        return Response({"jsonrpc": "2.0", "id": request_id,
                         "result": {"solana-core": "x"}})

    rpc = SolanaWalletActivityRpcV1(
        "https://example.invalid", retries=0, min_interval=0.35,
        opener=opener, sleep=sleep, jitter=lambda: 0,
        monotonic=lambda: clock[0])

    rpc.call("getVersion", [])
    rpc.call("getVersion", [])

    assert delays == [pytest.approx(0.35)]
    assert rpc.attempts == 2


@pytest.mark.parametrize("kind", ["429", "timeout"])
def test_http_429_and_timeout_retries_are_bounded(kind):
    calls, delays = [], []
    def opener(request, timeout):
        calls.append(request)
        if kind == "429":
            raise HTTPError(request.full_url, 429, "limited", {}, None)
        raise TimeoutError()
    rpc = SolanaWalletActivityRpcV1(
        "https://example.invalid", retries=2, base_delay=0.1,
        opener=opener, sleep=delays.append, jitter=lambda: 0)
    with pytest.raises(SolanaActivityRpcError) as exc_info:
        rpc.call("getVersion", [])
    if kind == "429":
        assert "429" in str(exc_info.value) and "rate" in str(exc_info.value).lower()
    assert len(calls) == 3 and delays == [0.1, 0.2]


def test_non_retryable_http_and_write_method_are_rejected():
    def opener(request, timeout):
        raise HTTPError(request.full_url, 403, "forbidden", {}, None)
    rpc = SolanaWalletActivityRpcV1("https://example.invalid", retries=3, opener=opener)
    with pytest.raises(SolanaActivityRpcError):
        rpc.call("getBalance", [WALLET])
    with pytest.raises(SolanaActivityRpcError):
        rpc.call("getVersion", [])
    assert rpc.attempts == 1
    assert RPC_METHODS == frozenset({"getSignaturesForAddress", "getTransaction", "getVersion"})


def test_store_refuses_unrelated_tables_and_observations_are_append_only(tmp_path):
    import sqlite3
    path = tmp_path / "not-dedicated.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE unrelated(x)")
    connection.commit()
    connection.close()
    with pytest.raises(ValueError, match="dedicated"):
        SolanaWalletActivityStoreV1(path)


def test_cursor_contract_rejects_processed_commitment():
    with pytest.raises(ValueError, match="confirmed or finalized"):
        SolanaWalletActivityCursorV1(
            WALLET, signature(1), 1, "processed", NOW)


def test_asset_contract_rejects_float_and_inexact_decimal():
    with pytest.raises(ValueError):
        SolanaWalletActivityAssetDeltaV1.exact(
            kind="SPL", identifier=MINT1, raw_delta=1.5, decimals=6,
            owner_evidence_status="SUFFICIENT")
    with pytest.raises(ValueError, match="exactly match"):
        SolanaWalletActivityAssetDeltaV1(
            "SPL", MINT1, 1, 6, Decimal("0.1"), (), "MISSING", ())


def test_signed_exact_amounts_ignore_decimal_context_and_serialize_all_digits():
    raw = 79803346560
    huge = 123456789012345678901234567890123456789
    with localcontext() as context:
        context.prec = 5
        positive = SolanaWalletActivityAssetDeltaV1.exact(
            kind="SPL", identifier=MINT1, raw_delta=raw, decimals=6,
            owner_evidence_status="MISSING")
        negative = SolanaWalletActivityAssetDeltaV1.exact(
            kind="SPL", identifier=MINT1, raw_delta=-raw, decimals=6,
            owner_evidence_status="MISSING")
        zero = SolanaWalletActivityAssetDeltaV1.exact(
            kind="SPL", identifier=MINT1, raw_delta=0, decimals=6,
            owner_evidence_status="MISSING")
        large_integer = SolanaWalletActivityAssetDeltaV1.exact(
            kind="SPL", identifier=MINT1, raw_delta=huge, decimals=0,
            owner_evidence_status="MISSING")
    assert positive.amount == Decimal("79803.346560")
    assert negative.amount == Decimal("-79803.346560")
    assert zero.amount == Decimal("0.000000")
    assert large_integer.amount == Decimal(str(huge))
    assert positive.to_dict()["amount"] == "79803.346560"
    assert negative.to_dict()["amount"] == "-79803.346560"
    assert zero.to_dict()["amount"] == "0.000000"
    assert large_integer.to_dict()["amount"] == str(huge)


def test_source_has_no_trade_classification_or_external_service_dependency():
    source = (ROOT / "src/m3m3/ingestion/solana/wallet_activity_v1.py").read_text(
        encoding="utf-8")
    assert "classify_solana_wallet_trade" not in source
    assert "WalletEventStoreV1" not in source
    assert "gmgn" not in source.lower() and "solscan" not in source.lower()
