"""Conservative Solana SPL wallet-transfer extraction tests."""
from dataclasses import replace
from decimal import Decimal, localcontext
from pathlib import Path

import pytest

from m3m3.events.canonical_trade_v1 import CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1
from m3m3.events.solana_transaction_v1 import SolanaInstructionV1, SolanaTokenDeltaV1
from m3m3.ingestion.solana.asset_transfer_v1 import extract_solana_wallet_asset_transfers
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
WALLET = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
RECIPIENT = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
ACCOUNT1 = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
ACCOUNT2 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
MINT1 = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
MINT2 = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
ASSET = CanonicalAssetReferenceV1.token(MINT1)


def base_evidence():
    return parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier="fixture:getTransaction",
        expected_signature="1" * 64)


def delta(account, owner, raw, *, mint=MINT1, decimals=6,
          owner_pre=None, owner_post=None, owner_status="CONSISTENT"):
    before = 1000 if raw >= 0 else max(1000, -raw)
    after = before + raw
    return SolanaTokenDeltaV1(
        1 if account == ACCOUNT1 else 2, account, mint,
        owner if owner_pre is None else owner_pre,
        owner if owner_post is None else owner_post,
        before, after, raw, decimals,
        "INCREASE" if raw > 0 else "DECREASE" if raw < 0 else "ZERO",
        "PERSISTING", owner_status)


def instruction(*, checked=True, amount=100, mint=MINT1, source=ACCOUNT1,
                destination=ACCOUNT2, index=0):
    info = {"source": source, "destination": destination}
    if checked:
        info.update({"mint": mint, "tokenAmount": {
            "amount": str(amount), "decimals": 6, "uiAmountString": "0.0001"}})
        kind = "transferChecked"
    else:
        info["amount"] = str(amount)
        kind = "transfer"
    return SolanaInstructionV1(
        index, None, None, "spl-token", TOKEN_PROGRAM,
        {"type": kind, "info": info}, (), None)


def evidence(*, source_raw=-100, destination_raw=100, instructions=None,
             source_owner=WALLET, destination_owner=RECIPIENT,
             source_status="CONSISTENT", destination_status="CONSISTENT"):
    return replace(base_evidence(), token_deltas=(
        delta(ACCOUNT1, source_owner, source_raw, owner_status=source_status),
        delta(ACCOUNT2, destination_owner, destination_raw, owner_status=destination_status),
    ), outer_instructions=tuple(instructions or (instruction(),)), inner_instructions=())


def canonical_trade(kind):
    marker = "a" * 64
    return CanonicalWalletTradeV1(
        chain="solana:mainnet", tx_hash="1" * 64, wallet_address=WALLET,
        block_timestamp_utc=base_evidence().block_time_utc, trade_type=kind,
        target=CanonicalAssetAmountV1.from_raw(ASSET, 100, 6),
        quote=CanonicalAssetAmountV1.from_raw(CanonicalAssetReferenceV1.token(MINT2), 5, 6),
        source_evidence_id=marker, source_classification_id=marker,
        source_identifier="fixture", raw_evidence_hash=marker,
        classification_reason_codes=())


def extract(value=None, trades=()):
    return extract_solana_wallet_asset_transfers(
        value or evidence(), source_wallet=WALLET,
        target_asset=ASSET, canonical_trades=trades)


def test_transfer_checked_extracts_exact_wallet_owners_and_raw_amount():
    result = extract()[0]
    assert result.source_wallet == WALLET and result.destination_wallet == RECIPIENT
    assert result.source_asset_account == ACCOUNT1 and result.destination_asset_account == ACCOUNT2
    assert result.raw_amount == 100 and result.decimals == 6
    assert result.exact_amount == Decimal("0.000100")
    assert result.evidence_coverage == "COMPLETE"


def test_plain_transfer_derives_mint_only_from_unambiguous_endpoints():
    result = extract(evidence(instructions=(instruction(checked=False),)))
    assert len(result) == 1 and result[0].raw_amount == 100


@pytest.mark.parametrize("value", [0, -1])
def test_canonical_transfer_requires_positive_amount(value):
    original = extract()[0]
    with pytest.raises(ValueError):
        replace(original, raw_amount=value, exact_amount=Decimal(value))


def test_low_decimal_context_never_rounds_exact_amount():
    value = evidence(source_raw=-79_803_346_560, destination_raw=79_803_346_560,
                     instructions=(instruction(amount=79_803_346_560),))
    with localcontext() as context:
        context.prec = 3
        result = extract(value)[0]
    assert result.exact_amount == Decimal("79803.346560")
    assert result.to_dict()["exact_amount"] == "79803.346560"


@pytest.mark.parametrize("changes", [
    {"source_owner": None, "source_status": "UNKNOWN"},
    {"destination_owner": None, "destination_status": "UNKNOWN"},
    {"source_owner": WALLET, "source_status": "OWNER_CONFLICT"},
    {"destination_owner": RECIPIENT, "destination_status": "OWNER_CONFLICT"},
])
def test_missing_or_conflicting_owner_is_not_a_transfer(changes):
    assert extract(evidence(**changes)) == ()


def test_different_mint_is_ignored():
    assert extract(evidence(instructions=(instruction(mint=MINT2),))) == ()


@pytest.mark.parametrize("kind", ["BUY", "SELL"])
def test_canonical_trade_vetoes_swap_routing_transfers(kind):
    assert extract(trades=(canonical_trade(kind),)) == ()


def test_canonical_trade_also_vetoes_quote_asset_routing():
    quote_evidence = replace(base_evidence(), token_deltas=(
        delta(ACCOUNT1, WALLET, -100, mint=MINT2),
        delta(ACCOUNT2, RECIPIENT, 100, mint=MINT2),
    ), outer_instructions=(instruction(mint=MINT2),), inner_instructions=())
    assert extract_solana_wallet_asset_transfers(
        quote_evidence, source_wallet=WALLET,
        target_asset=CanonicalAssetReferenceV1.token(MINT2),
        canonical_trades=(canonical_trade("BUY"),)) == ()


def test_source_decrease_and_destination_increase_are_mandatory():
    assert extract(evidence(source_raw=100)) == ()
    assert extract(evidence(destination_raw=-100)) == ()


def test_non_spl_program_and_token_account_as_owner_are_rejected():
    bad_program = replace(instruction(), program_id=MINT2)
    assert extract(evidence(instructions=(bad_program,))) == ()
    assert extract(evidence(destination_owner=ACCOUNT2)) == ()


def test_partial_bilateral_projection_is_explicit():
    result = extract(evidence(source_raw=-120))[0]
    assert result.evidence_coverage == "PARTIAL"
    assert result.reason_codes == ("BILATERAL_DELTA_PARTIAL",)


def test_amount_exceeding_demonstrated_delta_is_rejected():
    assert extract(evidence(source_raw=-99)) == ()
    assert extract(evidence(destination_raw=99)) == ()


def test_transfer_identity_and_round_trip_are_deterministic_without_floats():
    first, second = extract()[0], extract()[0]
    assert first.transfer_id == second.transfer_id
    restored = type(first).from_dict(first.to_dict())
    assert restored == first
    assert all(not isinstance(value, float) for value in first.to_dict().values())


def test_duplicate_instruction_is_deduplicated_by_transfer_identity():
    same = instruction()
    result = extract(evidence(instructions=(same, same)))
    assert result == ()  # aggregate parsed amount exceeds demonstrated deltas
