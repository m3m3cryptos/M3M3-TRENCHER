"""Derived explicit-wallet Solana trade classification tests."""
import ast
from dataclasses import FrozenInstanceError, replace
import json
from pathlib import Path

import pytest

from m3m3.events.solana_transaction_v1 import (
    SolanaInstructionV1, SolanaLamportDeltaV1, SolanaTokenDeltaV1,
)
from m3m3.events.solana_wallet_trade_v1 import (
    SolanaAssetReferenceV1, SolanaWalletTradeClassificationV1,
)
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_trade_v1 import (
    classify_solana_wallet_trade, consolidate_solana_wallet_assets,
)
from scripts.audit.replay_solana_wallet_trade_v1 import replay_trade

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
WALLET = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
OTHER = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
UNKNOWN = "cGfHiC6Kgg3FpFZvgwGcswsCRtp4aBP2fzuXRQPizuN"
ACCOUNT1 = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
ACCOUNT2 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
ACCOUNT3 = "8opHzTAnfzRpPEx21XtnrVTX28YQuCpAjcn1PczScKh"
MINT1 = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
MINT2 = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
MINT3 = "So11111111111111111111111111111111111111112"
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def evidence():
    return parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier="synthetic:getTransaction",
        expected_signature="1" * 64)


def token_delta(index, account, mint, delta, *, owner_pre=WALLET,
                owner_post=WALLET, decimals=6, lifecycle="PERSISTING",
                owner_status="CONSISTENT"):
    if lifecycle == "ACCOUNT_APPEARED":
        pre, post = 0, delta
    elif lifecycle == "ACCOUNT_DISAPPEARED":
        pre, post = -delta, 0
    elif delta >= 0:
        pre, post = 100, 100 + delta
    else:
        pre, post = 100 - delta, 100
    return SolanaTokenDeltaV1(
        index, account, mint, owner_pre, owner_post, pre, post, delta, decimals,
        "INCREASE" if delta > 0 else "DECREASE" if delta < 0 else "ZERO",
        lifecycle, owner_status)


def instruction(index, *, source, destination, amount, mint=None):
    info = {"source": source, "destination": destination}
    if mint is None:
        info["amount"] = str(amount)
        instruction_type = "transfer"
    else:
        info.update({"mint": mint, "tokenAmount": {
            "amount": str(amount), "decimals": 6, "uiAmountString": str(amount)}})
        instruction_type = "transferChecked"
    return SolanaInstructionV1(
        index, None, None, "spl-token", TOKEN_PROGRAM,
        {"type": instruction_type, "info": info}, (), None)


def classify(value=None, *, target=None, quote=None, wallet=WALLET):
    value = value or replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),
        token_delta(2, ACCOUNT2, MINT2, -40),
    ), outer_instructions=(), inner_instructions=())
    return classify_solana_wallet_trade(
        value, explicit_wallet_address=wallet,
        target_asset=target or SolanaAssetReferenceV1.spl(MINT1),
        quote_asset=quote or SolanaAssetReferenceV1.spl(MINT2))


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values(): assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value: assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_asset_reference_requires_explicit_valid_kind_and_mint():
    assert SolanaAssetReferenceV1.native().to_dict() == {"kind": "NATIVE", "mint": None}
    assert SolanaAssetReferenceV1.spl(MINT1).mint == MINT1
    with pytest.raises(ValueError): SolanaAssetReferenceV1("NATIVE", MINT1)
    with pytest.raises(ValueError): SolanaAssetReferenceV1("SPL", None)


def test_spl_opposite_wallet_deltas_classify_buy_and_sell():
    buy = classify()
    assert (buy.classification, buy.target_raw_delta, buy.quote_raw_delta) == ("BUY", 50, -40)
    sell_evidence = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, -50),
        token_delta(2, ACCOUNT2, MINT2, 40),
    ), outer_instructions=(), inner_instructions=())
    sell = classify(sell_evidence)
    assert (sell.classification, sell.target_raw_delta, sell.quote_raw_delta) == ("SELL", -50, 40)


@pytest.mark.parametrize("native_raw,expected", [(-6000, "BUY"), (1000, "SELL")])
def test_native_sol_quote_uses_fee_adjusted_fee_payer_delta(native_raw, expected):
    base = evidence()
    payer = SolanaLamportDeltaV1(
        0, WALLET, 1_000_000_000, 1_000_000_000 + native_raw, native_raw,
        native_raw + base.fee_lamports)
    target_delta = 50 if expected == "BUY" else -50
    value = replace(base, lamport_deltas=(payer,) + base.lamport_deltas[1:],
                    token_deltas=(token_delta(1, ACCOUNT1, MINT1, target_delta),),
                    outer_instructions=(), inner_instructions=())
    result = classify(value, quote=SolanaAssetReferenceV1.native())
    assert result.classification == expected
    assert result.quote_raw_delta == native_raw + base.fee_lamports
    assert "QUOTE_NATIVE_FEE_ADJUSTED" in result.evidence_flags


def test_network_fee_alone_cannot_create_native_trade_direction():
    result = classify(replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),), outer_instructions=(), inner_instructions=()),
        quote=SolanaAssetReferenceV1.native())
    assert result.quote_raw_delta == 0 and result.classification == "UNKNOWN"
    assert "QUOTE_ZERO_DELTA" in result.reason_codes


@pytest.mark.parametrize("target_delta,quote_delta,reason", [
    (50, None, "QUOTE_NOT_OBSERVED"),
    (None, -40, "TARGET_NOT_OBSERVED"),
    (50, 40, "ASSET_DELTAS_HAVE_SAME_SIGN"),
    (0, -40, "TARGET_ZERO_DELTA"),
])
def test_missing_same_sign_and_zero_deltas_are_unknown(target_delta, quote_delta, reason):
    rows = []
    if target_delta is not None: rows.append(token_delta(1, ACCOUNT1, MINT1, target_delta))
    if quote_delta is not None: rows.append(token_delta(2, ACCOUNT2, MINT2, quote_delta))
    result = classify(replace(evidence(), token_deltas=tuple(rows),
                              outer_instructions=(), inner_instructions=()))
    assert result.classification == "UNKNOWN" and reason in result.reason_codes


def test_failed_transaction_is_always_unknown():
    value = replace(evidence(), success=False, error={"InstructionError": [1, "Custom"]},
                    token_deltas=(token_delta(1, ACCOUNT1, MINT1, 50),
                                  token_delta(2, ACCOUNT2, MINT2, -40)),
                    outer_instructions=(), inner_instructions=())
    result = classify(value)
    assert result.classification == "UNKNOWN" and "TRANSACTION_FAILED" in result.reason_codes


@pytest.mark.parametrize("status,owners,reason", [
    ("OWNER_CONFLICT", (WALLET, OTHER), "TARGET_OWNER_CONFLICT"),
    ("UNKNOWN", (WALLET, None), "TARGET_OWNER_EVIDENCE_INSUFFICIENT"),
])
def test_owner_conflict_and_missing_owner_are_unknown(status, owners, reason):
    value = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50, owner_pre=owners[0],
                    owner_post=owners[1], owner_status=status),
        token_delta(2, ACCOUNT2, MINT2, -40),
    ), outer_instructions=(), inner_instructions=())
    result = classify(value)
    assert result.classification == "UNKNOWN" and reason in result.reason_codes
    assert result.wallet_delta_coverage == "INSUFFICIENT"


def test_multiple_accounts_same_mint_sum_exactly_and_decimal_conflict_is_unknown():
    rows = (
        token_delta(1, ACCOUNT1, MINT1, 20),
        token_delta(5, ACCOUNT3, MINT1, 30),
        token_delta(2, ACCOUNT2, MINT2, -40),
    )
    value = replace(evidence(), token_deltas=rows, outer_instructions=(), inner_instructions=())
    result = classify(value)
    assert result.classification == "BUY" and result.target_raw_delta == 50
    assert result.target_asset_delta.contributing_token_accounts == tuple(sorted((ACCOUNT1, ACCOUNT3)))
    conflict = replace(value, token_deltas=(replace(rows[0], decimals=5),) + rows[1:])
    result = classify(conflict)
    assert result.classification == "UNKNOWN"
    assert "TARGET_DECIMALS_CONFLICT" in result.reason_codes


def test_appeared_and_disappeared_accounts_are_supported_with_existing_side_owner():
    value = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50, owner_pre=None, owner_post=WALLET,
                    lifecycle="ACCOUNT_APPEARED", owner_status="UNKNOWN"),
        token_delta(2, ACCOUNT2, MINT2, -40, owner_pre=WALLET, owner_post=None,
                    lifecycle="ACCOUNT_DISAPPEARED", owner_status="UNKNOWN"),
    ), outer_instructions=(), inner_instructions=())
    result = classify(value)
    assert result.classification == "BUY"
    assert result.target_asset_delta.lifecycle_states == ("ACCOUNT_APPEARED",)
    assert result.quote_asset_delta.lifecycle_states == ("ACCOUNT_DISAPPEARED",)


def test_additional_nonzero_wallet_asset_forces_unknown():
    value = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),
        token_delta(2, ACCOUNT2, MINT2, -40),
        token_delta(5, ACCOUNT3, MINT3, 1, decimals=9),
    ), outer_instructions=(), inner_instructions=())
    result = classify(value)
    assert result.classification == "UNKNOWN"
    assert "ADDITIONAL_WALLET_ASSET_DELTA" in result.reason_codes
    assert [item.asset.mint for item in result.additional_wallet_asset_deltas] == [MINT3]


def test_exact_single_and_partition_sum_instruction_correlation():
    value = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),
        token_delta(2, ACCOUNT2, MINT2, -40),
    ), outer_instructions=(
        instruction(0, source=OTHER, destination=ACCOUNT1, amount=50, mint=MINT1),
        instruction(1, source=ACCOUNT2, destination=OTHER, amount=30, mint=MINT2),
        instruction(2, source=ACCOUNT2, destination=UNKNOWN, amount=10),
    ), inner_instructions=())
    result = classify(value)
    assert result.classification == "BUY"
    assert [item.status for item in result.transfer_correlation] == [
        "EXACT_SINGLE", "EXACT_PARTITION_SUM"]


def test_conflicting_instruction_correlation_forces_unknown():
    value = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),
        token_delta(2, ACCOUNT2, MINT2, -40),
    ), outer_instructions=(
        instruction(0, source=OTHER, destination=ACCOUNT1, amount=49, mint=MINT1),
    ), inner_instructions=())
    result = classify(value)
    assert result.classification == "UNKNOWN"
    assert result.transfer_correlation[0].status == "NO_EXACT_MATCH"
    assert "TARGET_TRANSFER_CORRELATION_CONFLICT" in result.reason_codes


def test_ambiguous_instruction_amount_forces_unknown():
    bad = instruction(0, source=OTHER, destination=ACCOUNT1, amount=50, mint=MINT1)
    bad = replace(bad, parsed_data={"type": "transferChecked", "info": {
        "source": OTHER, "destination": ACCOUNT1, "mint": MINT1,
        "tokenAmount": {"amount": "not-an-integer", "decimals": 6}}})
    value = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),
        token_delta(2, ACCOUNT2, MINT2, -40),
    ), outer_instructions=(bad,), inner_instructions=())
    result = classify(value)
    assert result.classification == "UNKNOWN"
    assert result.transfer_correlation[0].status == "AMBIGUOUS"


def test_unavailable_instruction_correlation_allows_canonical_balance_classification():
    result = classify()
    assert result.classification == "BUY"
    assert {item.status for item in result.transfer_correlation} == {"NOT_AVAILABLE"}
    assert "TARGET_TRANSFER_CORRELATION_LIMITED" in result.evidence_flags


def test_ephemeral_routing_evidence_never_creates_an_asset_delta():
    create = SolanaInstructionV1(0, None, None, "associated-token", TOKEN_PROGRAM, {
        "type": "create", "info": {"account": ACCOUNT3, "mint": MINT3, "wallet": WALLET}}, (), None)
    initialize = SolanaInstructionV1(1, None, None, "spl-token", TOKEN_PROGRAM, {
        "type": "initializeAccount3", "info": {
            "account": ACCOUNT3, "mint": MINT3, "owner": WALLET}}, (), None)
    close = SolanaInstructionV1(2, None, None, "spl-token", TOKEN_PROGRAM, {
        "type": "closeAccount", "info": {"account": ACCOUNT3, "owner": WALLET}}, (), None)
    value = replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),
        token_delta(2, ACCOUNT2, MINT2, -40),
    ), outer_instructions=(create, initialize, close), inner_instructions=())
    result = classify(value)
    assert result.classification == "BUY" and result.wallet_delta_coverage == "PARTIAL"
    assert len(result.ephemeral_execution_evidence) == 1
    assert all(item.asset.mint != MINT3 for item in result.additional_wallet_asset_deltas)


def test_target_equals_quote_and_wallet_without_evidence_are_unknown():
    same = classify(target=SolanaAssetReferenceV1.spl(MINT1),
                    quote=SolanaAssetReferenceV1.spl(MINT1))
    assert same.classification == "UNKNOWN" and "TARGET_EQUALS_QUOTE" in same.reason_codes
    absent = classify(wallet=UNKNOWN)
    assert absent.classification == "UNKNOWN"
    assert "WALLET_EVIDENCE_MISSING" in absent.reason_codes


def test_contract_is_frozen_deterministic_and_contains_no_floats():
    first, second = classify(), classify()
    assert first.classification_id == second.classification_id
    assert first.schema_version == "solana-wallet-trade-classification/v1"
    with pytest.raises(FrozenInstanceError): first.classification = "SELL"
    assert_no_float(first.to_dict())
    with pytest.raises(ValueError):
        replace(first, classification="INVALID")


def test_asset_consolidation_is_pure_and_canonically_ordered():
    rows = consolidate_solana_wallet_assets(replace(evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, 50),
        token_delta(2, ACCOUNT2, MINT2, -40),
    )), WALLET)
    assert rows[0].asset.kind == "NATIVE"
    assert rows[0].raw_delta == 0
    assert [item.asset.mint for item in rows[1:]] == sorted((MINT1, MINT2))


def test_offline_replay_requires_explicit_inputs_and_returns_contract():
    report = replay_trade(
        FIXTURE, wallet=WALLET, target_asset=SolanaAssetReferenceV1.spl(MINT1),
        quote_asset=SolanaAssetReferenceV1.spl(MINT2))
    assert report["schema_version"] == "solana-wallet-trade-classification-replay/v1"
    assert len(report["classifications"]) == 1
    assert "classification_id" in report["classifications"][0]
    assert report["classifications"][0]["target_exact_amount"] == "0.000050"
    assert report["classifications"][0]["quote_exact_amount"] == "0.25"


def test_implementation_has_no_network_database_or_forbidden_integration_imports():
    forbidden = {"urllib", "requests", "httpx", "socket", "sqlite3", "psycopg",
                 "shadow", "fusion", "campaign_supervisor", "gmgn"}
    paths = (
        ROOT / "src/m3m3/events/solana_wallet_trade_v1.py",
        ROOT / "src/m3m3/ingestion/solana/wallet_trade_v1.py",
        ROOT / "scripts/audit/replay_solana_wallet_trade_v1.py",
    )
    for path in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        assert imported.isdisjoint(forbidden)


def test_classification_contract_type_is_exposed():
    assert isinstance(classify(), SolanaWalletTradeClassificationV1)
