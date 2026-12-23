from dataclasses import replace
import math

import pytest

from m3m3.decision.decision_contract_v1 import DecisionStateV1
from m3m3.decision.fast_decision_gate_v1 import decide_fast_v1
from m3m3.decision.risk_contract_v1 import (
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskContextStatusV1, RiskDecisionStateV1, RiskDecisionV1,
    RiskGateInputV1, RiskIdentityV1, RiskInputErrorV1, SystemRiskContextV1,
    RiskMissingFieldV1,
)
from m3m3.decision.risk_policy_v1 import RiskPolicyErrorV1, RiskPolicyV1
from m3m3.decision.signal_contract_v1 import (
    SignalFusionInputV1, SignalNamespaceV1, SignalValueV1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES


NOW = "2026-10-14T12:00:00Z"
OBSERVED = "2026-10-14T11:59:50Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _decision():
    signal = SignalValueV1.available(
        normalized_score=0.9, confidence=1.0, quality=1.0,
        observed_at_utc=NOW, source="risk-contract-fixture/v1",
    )
    namespace = SignalNamespaceV1(scores={"primary": signal})
    fusion = fuse_signals(SignalFusionInputV1(
        "solana", "mainnet", TOKEN, NOW, "risk-contract-1", "TOKEN",
        **{name: namespace for name in COMPONENT_NAMES},
    ), evaluated_at_utc=NOW)
    return decide_fast_v1(fusion, evaluated_at_utc=NOW)


def _input():
    decision = _decision()
    identity = RiskIdentityV1(decision.chain, decision.network, decision.token_address)
    return RiskGateInputV1(
        decision, NOW, SystemRiskContextV1(False, False),
        PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("10000", "USD"), MoneyValueV1("-10", "USD"),
            MoneyValueV1("-10", "USD"),
        ),
        MarketRiskContextV1(
            identity, MoneyValueV1("100000", "USD"), OBSERVED, OBSERVED,
            OBSERVED, 50, 50, FeeKindV1.SOLANA_FEE,
            MoneyValueV1("5", "USD"), 0.005,
        ),
        PositionRiskContextV1(
            identity, MoneyValueV1("1000", "USD"), MoneyValueV1("2000", "USD"),
            False,
        ),
        RiskPolicyV1().policy_version,
    )


def test_money_requires_explicit_canonical_unit_and_finite_decimal():
    assert MoneyValueV1("1.250", "USD").to_dict() == {
        "amount": "1.250", "unit": "USD",
    }
    for amount in (math.nan, math.inf, "NaN"):
        with pytest.raises(RiskInputErrorV1):
            MoneyValueV1(amount, "USD")
    with pytest.raises(RiskInputErrorV1):
        MoneyValueV1("1", "usd")


def test_risk_gate_input_roundtrip_and_digest_exclude_source_latency():
    value = _input()
    restored = RiskGateInputV1.from_json(value.to_json())
    slower_decision = replace(
        value.decision, decision_latency_ms=value.decision.decision_latency_ms + 10,
    )
    slower = replace(value, decision=slower_decision)
    assert restored == value
    assert restored.input_digest == value.input_digest == slower.input_digest


def test_context_contracts_reject_wrong_types_and_inconsistent_not_applicable_fee():
    value = _input()
    with pytest.raises(RiskInputErrorV1):
        replace(value.system, execution_enabled=1)
    with pytest.raises(RiskInputErrorV1):
        replace(value.market, fee_kind=FeeKindV1.NOT_APPLICABLE)
    with pytest.raises(RiskInputErrorV1):
        replace(value.position, position_exists="no")


def test_risk_policy_is_versioned_digestable_and_roundtrips():
    policy = RiskPolicyV1()
    restored = RiskPolicyV1.from_dict(policy.to_dict())
    assert restored == policy
    assert restored.policy_digest == policy.policy_digest
    assert policy.calibration_status == "CALIBRATION_REQUIRED"


@pytest.mark.parametrize(
    "kwargs",
    (
        {"max_daily_loss_ratio": math.nan},
        {"max_total_exposure_ratio": 1.1},
        {"max_token_exposure_ratio": -0.1},
        {"max_slippage_bps": math.inf},
        {"min_liquidity_to_position_ratio": 0},
        {"allow_position_increase": 1},
        {"missing_quote_behavior": RiskDecisionStateV1.ALLOW},
        {"calibration_status": "CALIBRATED"},
    ),
)
def test_invalid_policy_fails_closed_with_typed_error(kwargs):
    with pytest.raises(RiskPolicyErrorV1):
        RiskPolicyV1(**kwargs)


def test_risk_decision_enum_contains_only_allow_defer_block():
    assert {value.value for value in RiskDecisionStateV1} == {
        "ALLOW", "DEFER", "BLOCK",
    }
    with pytest.raises(ValueError):
        RiskDecisionStateV1("EXECUTE")


def test_risk_decision_json_roundtrip_is_exact():
    from m3m3.decision.reflex_risk_gate_v1 import decide_risk_v1

    decision = decide_risk_v1(_input())
    restored = RiskDecisionV1.from_json(decision.to_json())
    assert restored == decision
    assert restored.risk_decision_digest == decision.calculated_risk_decision_digest


def test_negative_impossible_amount_remains_explicit_for_gate_fail_closed():
    value = MoneyValueV1("-1", "USD")
    assert value.amount < 0


def test_input_requires_typed_contexts():
    value = _input()
    with pytest.raises(RiskInputErrorV1):
        replace(value, market=object())


def test_decision_contract_still_has_only_analytical_states():
    assert _input().decision.decision is DecisionStateV1.ENTER
    assert not hasattr(_input(), "order")


def test_incomplete_risk_input_roundtrip_preserves_nulls_missing_and_provenance():
    value = RiskGateInputV1(
        _decision(), NOW, None, None, None, None, RiskPolicyV1().policy_version,
        context_status=RiskContextStatusV1.INCOMPLETE,
        missing_fields=(
            RiskMissingFieldV1.PORTFOLIO_VALUE,
            RiskMissingFieldV1.POSITION_EXISTS,
            RiskMissingFieldV1.QUOTE_OBSERVED_AT,
        ),
        context_id="a" * 64, context_available_at_utc=NOW,
        context_source_version="m3m3-shadow-decision-risk-contexts/v1",
        known_fields={"system": {"execution_enabled": False}},
    )
    restored = RiskGateInputV1.from_json(value.to_json())
    assert restored == value
    assert restored.input_digest == value.input_digest
    assert restored.portfolio is None and restored.position is None
    assert restored.to_dict()["context"]["missing_fields"] == [
        "portfolio_value", "position_exists", "quote_observed_at",
    ]
