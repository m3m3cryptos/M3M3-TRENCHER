"""Wallet Trade Outcome Intelligence V1 regression and boundary tests."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
import json
import sqlite3

import pytest

from m3m3.data_contract.observation import Availability
from m3m3.data_contract.quality import DataQualityEvaluation, FreshnessEvaluation, FreshnessState, QualityState
from m3m3.events.canonical_trade_v1 import CanonicalAssetAmountV1, CanonicalAssetReferenceV1, CanonicalWalletTradeV1
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.fusion.v1 import CanonicalFusedSnapshotV1, FusedFeatureValue, FusedIdentity, FusedProvenance, FusedSnapshotCandidate, FusedTime
from m3m3.normalization.fused_market_price_v1 import adapt_fused_market_price
from m3m3.wallet_intelligence.trade_outcome_v1 import build_wallet_trade_outcome_profiles, evaluate_trade_market_outcome, evaluate_wallet_trade_history

TOKEN = CanonicalAssetReferenceV1.token("token-a")
OTHER = CanonicalAssetReferenceV1.token("token-b")
USDC = CanonicalAssetReferenceV1.token("usdc")
BASE = datetime(2026, 9, 18, tzinfo=timezone.utc)


def ts(seconds):
    return (BASE + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def trade(number=1, *, side="BUY", chain="solana:mainnet", wallet="wallet-a", target=TOKEN):
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        chain=chain, tx_hash=f"tx-{number}", wallet_address=wallet,
        block_timestamp_utc=ts(100), trade_type=side,
        target=CanonicalAssetAmountV1.from_raw(target, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=marker, source_classification_id=marker,
        source_identifier="fixture", raw_evidence_hash=marker,
        classification_reason_codes=())


def price(seconds, value, *, asset=TOKEN, chain="solana:mainnet", quality="ACCEPT", unit="USD_REFERENCE", source=None):
    return CanonicalMarketPriceObservationV1(
        chain, asset, ts(seconds), Decimal(value), unit, "fixture:price",
        source or f"source-{seconds}-{value}-{asset.identity}-{chain}", quality)


def assert_no_float(value):
    if isinstance(value, dict):
        for item in value.values(): assert_no_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value: assert_no_float(item)
    else:
        assert not isinstance(value, float)


def test_exact_buy_outcome_thresholds_and_serialization_are_context_independent():
    observations = [price(90, "1.00000000000000000001"), price(150, "0.79"),
                    price(200, "1.5"), price(400, "2.00000000000000000002")]
    with localcontext() as context:
        context.prec = 4
        outcome = evaluate_trade_market_outcome(trade(), observations, 300)
    assert outcome.coverage_status == "COMPLETE"
    assert outcome.anchor_price == Decimal("1.00000000000000000001")
    assert outcome.horizon_price == Decimal("2.00000000000000000002")
    assert outcome.max_observed_price == Decimal("2.00000000000000000002")
    assert outcome.min_observed_price == Decimal("0.79")
    assert outcome.hit_plus_20pct is True and outcome.hit_plus_50pct is True
    assert outcome.hit_plus_100pct is True and outcome.hit_minus_20pct is True
    assert outcome.max_favorable_excursion_bps == 10000
    assert outcome.max_adverse_excursion_bps == -2100
    assert outcome.to_dict()["anchor_price"] == "1.00000000000000000001"
    assert_no_float(outcome.to_dict())


def test_sell_directional_excursions_and_drop_flags_use_target_price():
    outcome = evaluate_trade_market_outcome(
        trade(side="SELL"), [price(99, "100"), price(150, "120"), price(400, "50")], 300)
    assert outcome.close_return_bps == -5000
    assert outcome.max_favorable_excursion_bps == 5000
    assert outcome.max_adverse_excursion_bps == -2000
    assert outcome.sell_followed_by_20pct_drop is True
    assert outcome.sell_followed_by_50pct_drop is True


def test_anchor_is_latest_past_observation_and_never_future():
    outcome = evaluate_trade_market_outcome(
        trade(), [price(-21, "8"), price(80, "10"), price(101, "999"), price(400, "12")], 300)
    assert outcome.anchor_price == Decimal("10")
    assert outcome.horizon_price == Decimal("12")


def test_same_timestamp_anchor_is_selected_by_deterministic_observation_id():
    first = price(100, "10", source="a")
    second = price(100, "11", source="b")
    expected = max((first, second), key=lambda item: item.observation_id)
    outcome = evaluate_trade_market_outcome(trade(), [second, price(400, "12"), first], 300)
    assert outcome.anchor_observation_id == expected.observation_id


def test_anchor_outside_120_seconds_is_insufficient_and_metrics_are_missing():
    outcome = evaluate_trade_market_outcome(trade(), [price(-21, "10"), price(400, "20")], 300)
    assert outcome.coverage_status == "INSUFFICIENT"
    assert outcome.anchor_price is None and outcome.hit_plus_20pct is None
    assert outcome.reason_codes == ("NO_ANCHOR_PRICE",)


def test_observations_after_horizon_do_not_affect_excursions():
    outcome = evaluate_trade_market_outcome(
        trade(), [price(100, "10"), price(200, "11"), price(400, "12"), price(401, "1000")], 300)
    assert outcome.max_observed_price == Decimal("12")
    assert outcome.hit_plus_50pct is False


def test_nearest_endpoint_within_tolerance_is_deterministic_but_not_an_excursion():
    outcome = evaluate_trade_market_outcome(
        trade(), [price(100, "10"), price(350, "15"), price(410, "11"), price(390, "12")], 300)
    assert outcome.horizon_timestamp_utc == "2026-09-18T00:06:30.000000Z"
    assert outcome.horizon_price == Decimal("12")
    assert outcome.max_observed_price == Decimal("15")


def test_missing_horizon_with_forward_data_is_partial():
    outcome = evaluate_trade_market_outcome(trade(), [price(100, "10"), price(150, "12")], 300)
    assert outcome.coverage_status == "PARTIAL"
    assert outcome.horizon_price is None and outcome.hit_plus_20pct is True
    assert "HORIZON_PRICE_MISSING" in outcome.reason_codes


def test_no_forward_observations_is_insufficient():
    outcome = evaluate_trade_market_outcome(trade(), [price(100, "10")], 300)
    assert outcome.coverage_status == "INSUFFICIENT"
    assert outcome.reason_codes == ("HORIZON_PRICE_MISSING", "NO_FORWARD_OBSERVATIONS")


def test_signed_bps_truncate_toward_zero_exactly():
    positive = evaluate_trade_market_outcome(trade(), [price(100, "3"), price(400, "4")], 300)
    negative = evaluate_trade_market_outcome(trade(), [price(100, "3"), price(400, "2")], 300)
    assert positive.close_return_bps == 3333
    assert negative.close_return_bps == -3333


def test_buy_negative_return_and_sell_followed_by_rise_are_directional():
    observations = [price(100, "10"), price(400, "11")]
    buy = evaluate_trade_market_outcome(trade(), observations, 300)
    sell = evaluate_trade_market_outcome(trade(side="SELL"), observations, 300)
    assert buy.close_return_bps == 1000 and buy.max_favorable_excursion_bps == 1000
    assert sell.close_return_bps == 1000 and sell.max_adverse_excursion_bps == -1000
    assert sell.sell_followed_by_20pct_drop is False


def test_degraded_source_is_used_and_explicitly_marks_partial_coverage():
    outcome = evaluate_trade_market_outcome(
        trade(), [price(100, "10", quality="DEGRADED"), price(400, "12")], 300)
    assert outcome.coverage_status == "PARTIAL"
    assert outcome.price_quality_statuses == ("ACCEPT", "DEGRADED")
    assert "DEGRADED_PRICE_SOURCE" in outcome.reason_codes


def test_rejected_prices_are_never_used():
    outcome = evaluate_trade_market_outcome(
        trade(), [price(100, "10", quality="REJECT"), price(400, "20")], 300)
    assert outcome.coverage_status == "INSUFFICIENT"
    assert "PRICE_SOURCE_QUALITY_REJECTED" in outcome.reason_codes


def test_unit_mismatch_is_excluded_and_reported():
    outcome = evaluate_trade_market_outcome(
        trade(), [price(100, "10"), price(200, "12", unit="EUR_REFERENCE"), price(400, "11")], 300)
    assert outcome.max_observed_price == Decimal("11")
    assert "VALUATION_UNIT_MISMATCH" in outcome.reason_codes


def test_chain_asset_and_wallet_histories_remain_isolated():
    rows = [trade(1), trade(2, wallet="wallet-b", chain="chain:two")]
    observations = [price(100, "10"), price(400, "12"),
                    price(100, "30", chain="chain:two"), price(400, "15", chain="chain:two"),
                    price(200, "999", asset=OTHER)]
    outcomes = evaluate_wallet_trade_history(rows, observations, (300,))
    assert {(item.chain, item.close_return_bps) for item in outcomes} == {
        ("solana:mainnet", 2000), ("chain:two", -5000)}
    profiles = build_wallet_trade_outcome_profiles(outcomes)
    assert {(item.chain, item.wallet_address, item.evaluated_trade_count) for item in profiles} == {
        ("solana:mainnet", "wallet-a", 1), ("chain:two", "wallet-b", 1)}


def test_multiple_horizons_cannot_leak_later_prices_into_earlier_excursions():
    outcomes = evaluate_wallet_trade_history(
        [trade()], [price(100, "10"), price(400, "11"), price(700, "12"), price(1900, "20")])
    assert [item.horizon_seconds for item in outcomes] == [300, 600, 1800]
    assert [item.max_observed_price for item in outcomes] == [Decimal("11"), Decimal("12"), Decimal("20")]


def test_outcome_identity_is_deterministic_per_event_and_horizon():
    first = evaluate_trade_market_outcome(trade(), [price(100, "10"), price(400, "12")], 300)
    second = evaluate_trade_market_outcome(trade(), reversed([price(100, "10"), price(400, "12")]), 300)
    assert first.outcome_id == second.outcome_id
    assert first.to_dict() == second.to_dict()


def fused_candidate(*, value=1.25, availability=Availability.VALUE, unit="USD",
                    observed_at=None, quality=QualityState.ACCEPT):
    feature = FusedFeatureValue(
        value if availability is Availability.VALUE else None, availability, unit,
        "GMGN:token/info", "source-observation", "$.price", observed_at, 0, "VALUE")
    snapshot = CanonicalFusedSnapshotV1(
        FusedIdentity("snapshot-1", "SOL", "token-a"), FusedTime(ts(100)),
        {"price_usd": feature}, FusedProvenance(
            "m3m3-fusion/v1", "policy/v1", "hash", 120, "contract-hash", ()))
    evaluation = DataQualityEvaluation(
        1, 1, 1, (), (), True,
        FreshnessEvaluation(FreshnessState.FRESH, 0, 120), quality, ())
    return FusedSnapshotCandidate(snapshot, evaluation, False)


def test_fused_adapter_maps_usd_to_reference_and_preserves_provenance():
    result = adapt_fused_market_price(fused_candidate(observed_at=ts(90)))
    assert result.chain == "solana:mainnet"
    assert result.price_value == Decimal("1.25") and result.valuation_unit == "USD_REFERENCE"
    assert result.source_identifier == "M3M3:fusion/v1"
    assert result.source_observation_id == "snapshot-1"


@pytest.mark.parametrize("changes", [
    {"value": 0}, {"value": -1}, {"availability": Availability.UNKNOWN},
    {"unit": "USDC"}, {"observed_at": None}, {"quality": QualityState.REJECT},
    {"observed_at": ts(101)},
])
def test_fused_adapter_rejects_unreliable_price_evidence(changes):
    defaults = {"observed_at": ts(90)}
    defaults.update(changes)
    assert adapt_fused_market_price(fused_candidate(**defaults)) is None


def test_market_observation_requires_decimal_and_never_conflates_usd_with_usdc():
    with pytest.raises(ValueError):
        CanonicalMarketPriceObservationV1(
            "solana:mainnet", TOKEN, ts(1), 1.2, "USD_REFERENCE", "x", "y", "ACCEPT")
    with pytest.raises(ValueError):
        price(1, "1", unit="USDC_REFERENCE")


def test_outcome_contract_rejects_float_prices():
    outcome = evaluate_trade_market_outcome(trade(), [price(100, "10"), price(400, "12")], 300)
    values = dict(outcome.__dict__)
    values["anchor_price"] = 10.0
    with pytest.raises(ValueError):
        type(outcome)(**values)


def test_profile_reports_coverage_and_descriptive_hits_by_horizon():
    outcomes = evaluate_wallet_trade_history(
        [trade()], [price(100, "10"), price(400, "12")], (300, 600))
    profile = build_wallet_trade_outcome_profiles(outcomes)[0].to_dict()
    assert profile["evaluated_trade_count"] == 1 and profile["outcome_count"] == 2
    assert profile["by_horizon"][0]["buy_plus_20_hit_count"] == 1
    assert profile["by_horizon"][1]["partial_count"] == 1
