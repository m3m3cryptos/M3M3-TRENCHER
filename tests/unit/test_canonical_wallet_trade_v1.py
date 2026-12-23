"""Chain-agnostic canonical wallet trade and Solana adapter tests."""
import ast
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
from decimal import Decimal, localcontext
import json
from pathlib import Path

import pytest

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1,
    exact_decimal,
)
from m3m3.events.solana_transaction_v1 import SolanaLamportDeltaV1, SolanaTokenDeltaV1
from m3m3.events.solana_wallet_trade_v1 import SolanaAssetReferenceV1
from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.ingestion.solana.transaction_v1 import parse_get_transaction_response
from m3m3.ingestion.solana.wallet_trade_v1 import classify_solana_wallet_trade
from m3m3.normalization.solana_trade_v1 import canonicalize_solana_wallet_trade
from scripts.audit.replay_solana_canonical_trade_v1 import replay_canonical_trades

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/solana_transaction_v1/versioned_success.json"
WALLET = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
OTHER = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"
UNKNOWN_WALLET = "cGfHiC6Kgg3FpFZvgwGcswsCRtp4aBP2fzuXRQPizuN"
ACCOUNT1 = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR"
ACCOUNT2 = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
MINT1 = "QWmroo4YnnMqYW3cnxWkFdaTxGD3P7vMSzwMHGbUzwF"
MINT2 = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"


def base_evidence():
    return parse_get_transaction_response(
        FIXTURE.read_bytes(), source_identifier="synthetic:getTransaction",
        expected_signature="1" * 64)


def token_delta(index, account, mint, delta, decimals=6):
    pre, post = ((100, 100 + delta) if delta >= 0 else (100 - delta, 100))
    return SolanaTokenDeltaV1(
        index, account, mint, WALLET, WALLET, pre, post, delta, decimals,
        "INCREASE" if delta > 0 else "DECREASE" if delta < 0 else "ZERO",
        "PERSISTING", "CONSISTENT")


def spl_evidence(target_delta=50, quote_delta=-40):
    return replace(base_evidence(), token_deltas=(
        token_delta(1, ACCOUNT1, MINT1, target_delta),
        token_delta(2, ACCOUNT2, MINT2, quote_delta),
    ), outer_instructions=(), inner_instructions=())


def native_evidence(native_economic_delta, spl_delta):
    base = base_evidence()
    raw = native_economic_delta - base.fee_lamports
    payer = SolanaLamportDeltaV1(
        0, WALLET, 1_000_000_000, 1_000_000_000 + raw, raw,
        native_economic_delta)
    return replace(base, lamport_deltas=(payer,) + base.lamport_deltas[1:],
                   token_deltas=(token_delta(1, ACCOUNT1, MINT1, spl_delta),),
                   outer_instructions=(), inner_instructions=())


def classify(evidence, target, quote):
    return classify_solana_wallet_trade(
        evidence, explicit_wallet_address=WALLET,
        target_asset=target, quote_asset=quote)


def canonical(evidence=None, classification=None):
    evidence = evidence or spl_evidence()
    classification = classification or classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.spl(MINT2))
    return canonicalize_solana_wallet_trade(evidence, classification)


def corrupted(value, **changes):
    result = deepcopy(value)
    for name, replacement in changes.items():
        object.__setattr__(result, name, replacement)
    return result


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values(): assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value: assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_asset_reference_is_chain_agnostic_and_enforces_kind_shape():
    assert CanonicalAssetReferenceV1.native().identifier is None
    assert CanonicalAssetReferenceV1.token("opaque-chain-identifier").identifier == "opaque-chain-identifier"
    with pytest.raises(ValueError): CanonicalAssetReferenceV1("NATIVE", "mint")
    with pytest.raises(ValueError): CanonicalAssetReferenceV1("TOKEN", None)


def test_exact_decimal_conversion_and_divergence_rejection():
    amount = CanonicalAssetAmountV1.from_raw(
        CanonicalAssetReferenceV1.token("mint"), 1122064775452, 6)
    assert amount.amount == Decimal("1122064.775452")
    with pytest.raises(ValueError):
        replace(amount, amount=Decimal("1122064.775453"))
    with pytest.raises(ValueError):
        CanonicalAssetAmountV1(amount.asset, 1, 1, 0.1)


def test_huge_integer_conversion_is_context_independent_and_exact():
    raw = int("9" * 180)
    with localcontext() as context:
        context.prec = 6
        amount = exact_decimal(raw, 77)
    digits = "9" * 103 + "." + "9" * 77
    assert format(amount, "f") == digits
    assert CanonicalAssetAmountV1.from_raw(
        CanonicalAssetReferenceV1.token("huge"), raw, 77).amount == amount


@pytest.mark.parametrize("target_delta,quote_delta,trade_type", [
    (50, -40, "BUY"), (-50, 40, "SELL"),
])
def test_spl_spl_buy_and_sell_are_canonicalized_as_positive_magnitudes(
        target_delta, quote_delta, trade_type):
    evidence = spl_evidence(target_delta, quote_delta)
    classification = classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.spl(MINT2))
    trade = canonical(evidence, classification)
    assert trade.trade_type == trade_type
    assert (trade.target.raw_amount, trade.quote.raw_amount) == (
        abs(target_delta), abs(quote_delta))
    assert trade.target.asset == CanonicalAssetReferenceV1.token(MINT1)
    assert trade.quote.asset == CanonicalAssetReferenceV1.token(MINT2)


@pytest.mark.parametrize("spl_delta,native_delta,trade_type", [
    (50, -1000, "BUY"), (-50, 1000, "SELL"),
])
def test_spl_native_buy_and_sell(spl_delta, native_delta, trade_type):
    evidence = native_evidence(native_delta, spl_delta)
    classification = classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.native())
    trade = canonical(evidence, classification)
    assert trade.trade_type == trade_type
    assert trade.quote.asset == CanonicalAssetReferenceV1.native()
    assert trade.quote.raw_amount == abs(native_delta) and trade.quote.decimals == 9


@pytest.mark.parametrize("native_delta,spl_delta,trade_type", [
    (1000, -40, "BUY"), (-1000, 40, "SELL"),
])
def test_native_target_and_spl_quote(native_delta, spl_delta, trade_type):
    evidence = native_evidence(native_delta, spl_delta)
    classification = classify(
        evidence, SolanaAssetReferenceV1.native(),
        SolanaAssetReferenceV1.spl(MINT1))
    trade = canonical(evidence, classification)
    assert trade.trade_type == trade_type
    assert trade.target.asset.kind == "NATIVE" and trade.quote.asset.identifier == MINT1


def test_deterministic_event_id_excludes_optional_metadata():
    first = canonical()
    second = replace(first, evidence_coverage="COMPLETE",
                     classification_reason_codes=("OTHER_REASON",))
    assert first.event_id == second.event_id
    assert len(first.event_id) == 64


def test_target_and_quote_must_differ_and_trade_type_never_unknown():
    trade = canonical()
    with pytest.raises(ValueError): replace(trade, quote=trade.target)
    with pytest.raises(ValueError): replace(trade, trade_type="UNKNOWN")


def test_unknown_classification_produces_no_canonical_trade():
    evidence = spl_evidence(50, 40)
    classification = classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.spl(MINT2))
    assert classification.classification == "UNKNOWN"
    with pytest.raises(ValueError, match="UNKNOWN"):
        canonicalize_solana_wallet_trade(evidence, classification)


def test_failed_evidence_is_rejected_even_with_prior_definitive_classification():
    evidence = spl_evidence()
    classification = classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.spl(MINT2))
    failed = replace(evidence, success=False, error={"InstructionError": [0, "Custom"]})
    with pytest.raises(ValueError, match="failed"):
        canonicalize_solana_wallet_trade(failed, classification)


def test_evidence_id_transaction_wallet_and_chain_mismatches_are_rejected():
    evidence = spl_evidence()
    classification = classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.spl(MINT2))
    cases = (
        corrupted(classification, source_evidence_id="f" * 64),
        corrupted(classification, signature="2" + "1" * 63),
        corrupted(classification, wallet=UNKNOWN_WALLET),
        corrupted(classification, chain="solana:testnet"),
    )
    for value in cases:
        with pytest.raises(ValueError): canonicalize_solana_wallet_trade(evidence, value)


def test_asset_and_raw_classification_mismatches_are_rejected():
    evidence = spl_evidence()
    classification = classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.spl(MINT2))
    wrong_delta = replace(classification.target_asset_delta, raw_delta=51)
    with pytest.raises(ValueError, match="deltas"):
        canonicalize_solana_wallet_trade(
            evidence, corrupted(classification, target_asset_delta=wrong_delta))
    with pytest.raises(ValueError, match="raw amounts"):
        canonicalize_solana_wallet_trade(
            evidence, corrupted(classification, target_raw_delta=51))
    with pytest.raises(ValueError, match="direction"):
        canonicalize_solana_wallet_trade(
            evidence, corrupted(classification, classification="SELL"))


def test_decimals_and_full_provenance_are_retained():
    evidence = spl_evidence()
    classification = classify(
        evidence, SolanaAssetReferenceV1.spl(MINT1),
        SolanaAssetReferenceV1.spl(MINT2))
    trade = canonical(evidence, classification)
    assert (trade.target.decimals, trade.quote.decimals) == (6, 6)
    assert trade.source_evidence_id == evidence.evidence_id
    assert trade.source_classification_id == classification.classification_id
    assert trade.source_identifier == evidence.source_identifier
    assert trade.raw_evidence_hash == evidence.raw_evidence_hash
    assert trade.evidence_coverage == classification.wallet_delta_coverage
    assert trade.classification_reason_codes == classification.reason_codes


def test_serialization_roundtrip_preserves_decimal_and_event_identity():
    original = canonical()
    restored = CanonicalWalletTradeV1.from_dict(original.to_dict())
    assert restored == original and restored.event_id == original.event_id
    assert isinstance(restored.target.amount, Decimal)
    bad = original.to_dict() | {"event_id": "0" * 64}
    with pytest.raises(ValueError, match="event ID"):
        CanonicalWalletTradeV1.from_dict(bad)


def test_serialization_has_no_float_price_usd_protocol_or_venue_fields():
    payload = canonical().to_dict()
    assert_no_float(payload)
    encoded = json.dumps(payload).lower()
    for forbidden in ("usd_value", "price", "protocol", "venue", "slippage", "pnl"):
        assert forbidden not in encoded


def test_offline_replay_produces_a_canonical_trade(tmp_path):
    value = json.loads(FIXTURE.read_text(encoding="utf-8"))
    value["result"]["meta"]["preTokenBalances"][1]["owner"] = WALLET
    path = tmp_path / "solana-buy.json"
    path.write_bytes(canonical_json(value))
    report = replay_canonical_trades(
        path, wallet=WALLET,
        target_asset=SolanaAssetReferenceV1.spl(MINT1),
        quote_asset=SolanaAssetReferenceV1.spl(MINT2))
    row = report["trades"][0]
    assert row["canonical_trade"]["trade_type"] == "BUY"
    assert row["canonical_trade"]["target"]["amount"] == "0.000050"
    assert row["canonical_trade"]["quote"]["amount"] == "0.25"
    assert row["source_classification_id"] == row["canonical_trade"]["source_classification_id"]


def test_new_layer_imports_no_network_database_or_forbidden_integrations():
    forbidden = {"urllib", "requests", "httpx", "socket", "sqlite3", "psycopg",
                 "shadow", "fusion", "campaign_supervisor", "gmgn"}
    for path in (
        ROOT / "src/m3m3/events/canonical_trade_v1.py",
        ROOT / "src/m3m3/normalization/solana_trade_v1.py",
        ROOT / "scripts/audit/replay_solana_canonical_trade_v1.py",
    ):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        assert imported.isdisjoint(forbidden)


def test_contract_is_frozen():
    with pytest.raises(FrozenInstanceError):
        canonical().trade_type = "SELL"
