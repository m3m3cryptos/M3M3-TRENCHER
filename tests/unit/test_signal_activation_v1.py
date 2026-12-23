from dataclasses import replace

import pytest

from m3m3.decision.decision_contract_v1 import DecisionStateV1
from m3m3.decision.fast_decision_gate_v1 import decide_fast_v1
from m3m3.decision.signal_contract_v1 import (
    SignalFusionInputV1, SignalNamespaceV1, SignalStatus, SignalValueV1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES, SignalFusionPolicyV1


NOW = "2026-10-21T12:00:00Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _fact(value, *, confidence=0.95, quality=1.0, observed=NOW, stale=False):
    factory = SignalValueV1.stale if stale else SignalValueV1.available
    return factory(value=value, confidence=confidence, quality=quality,
                   observed_at_utc=observed, source="canonical-fixture/v1")


def _score(value, *, confidence=0.95, quality=1.0):
    return SignalValueV1.available(normalized_score=value, confidence=confidence,
                                   quality=quality, observed_at_utc=NOW,
                                   source="typed-score-fixture/v1")


def _market(*, volume=100_000.0, swaps=1_000, buy_share=0.65):
    return SignalNamespaceV1(
        facts={
            "volume_24h_usd": _fact(volume),
            "swap_count_24h": _fact(swaps),
            "buy_tx_share_24h": _fact(buy_share),
        },
        scores={"market_score": SignalValueV1.missing()},
    )


def _liquidity(*, liquidity=100_000.0, ratio=0.1):
    facts = {"liquidity_usd": _fact(liquidity)}
    facts["liquidity_to_market_cap_ratio"] = (
        SignalValueV1.missing() if ratio is None else _fact(ratio)
    )
    return SignalNamespaceV1(
        facts=facts, scores={"liquidity_score": SignalValueV1.missing()},
    )


def _input(**overrides):
    return SignalFusionInputV1(
        "solana", "mainnet", TOKEN, NOW, "activation-fixture",
        **overrides,
    )


def _all_scored(value):
    values = {name: SignalNamespaceV1(scores={f"{name}_score": _score(value)})
              for name in COMPONENT_NAMES}
    return _input(**values)


def test_a_e_m_component_and_aggregate_determinism_same_input_same_output():
    value = _input(market=_market(), liquidity=_liquidity())
    left = fuse_signals(value, evaluated_at_utc=NOW)
    right = fuse_signals(value, evaluated_at_utc=NOW)
    assert left.market_score == right.market_score
    assert left.liquidity_score == right.liquidity_score
    assert left.aggregate_score == right.aggregate_score
    assert left.aggregate_confidence == right.aggregate_confidence
    assert left.provenance.result_digest == right.provenance.result_digest


def test_b_missing_component_is_not_neutral_zero():
    result = fuse_signals(_input(market=_market(), liquidity=SignalNamespaceV1()),
                          evaluated_at_utc=NOW)
    assert result.liquidity_score is None
    assert result.components["liquidity"].coverage_status == "MISSING"


def test_c_d_partial_and_degraded_evidence_lower_confidence():
    full = fuse_signals(_input(market=_market(), liquidity=_liquidity()), evaluated_at_utc=NOW)
    partial = fuse_signals(_input(market=_market(), liquidity=_liquidity(ratio=None)),
                           evaluated_at_utc=NOW)
    degraded_market = _market()
    degraded_market = SignalNamespaceV1(
        facts={name: replace(signal, confidence=0.5) for name, signal in degraded_market.facts.items()},
        scores=degraded_market.scores,
    )
    degraded = fuse_signals(_input(market=degraded_market, liquidity=_liquidity()),
                            evaluated_at_utc=NOW)
    assert partial.aggregate_confidence < full.aggregate_confidence
    assert degraded.aggregate_confidence < full.aggregate_confidence
    assert partial.components["liquidity"].coverage_status == "PARTIAL"


def test_f_contributions_sum_to_aggregate_score():
    result = fuse_signals(_input(market=_market(), liquidity=_liquidity()), evaluated_at_utc=NOW)
    assert sum(result.component_contributions.values()) == pytest.approx(result.aggregate_score)
    assert result.effective_weight_sum > 0


def test_g_policy_digest_is_stable_and_covers_activation_rules():
    left = SignalFusionPolicyV1()
    right = SignalFusionPolicyV1.from_dict(left.to_dict())
    assert left.policy_digest == right.policy_digest
    assert left.activation.policy_version == "m3m3-signal-activation-policy/v1"


def test_h_confidence_is_non_degenerate_across_real_evidence_quality():
    high = fuse_signals(_input(market=_market(), liquidity=_liquidity()), evaluated_at_utc=NOW)
    low = fuse_signals(_input(market=_market(volume=200), liquidity=_liquidity(ratio=None)),
                       evaluated_at_utc=NOW)
    assert 0 < low.aggregate_confidence < high.aggregate_confidence < 1


def test_i_probability_proxy_is_typed_and_monotonic():
    low = decide_fast_v1(fuse_signals(_all_scored(0.2), evaluated_at_utc=NOW),
                         evaluated_at_utc=NOW)
    high = decide_fast_v1(fuse_signals(_all_scored(0.8), evaluated_at_utc=NOW),
                          evaluated_at_utc=NOW)
    assert low.probability_kind == high.probability_kind == "UNCALIBRATED_PROXY"
    assert low.probability < high.probability


def test_j_decision_classes_are_policy_reachable_without_outcomes():
    reject = decide_fast_v1(fuse_signals(_all_scored(0.1), evaluated_at_utc=NOW),
                            evaluated_at_utc=NOW)
    watch = decide_fast_v1(fuse_signals(_all_scored(0.5), evaluated_at_utc=NOW),
                           evaluated_at_utc=NOW)
    enter = decide_fast_v1(fuse_signals(_all_scored(0.9), evaluated_at_utc=NOW),
                           evaluated_at_utc=NOW)
    assert (reject.decision, watch.decision, enter.decision) == (
        DecisionStateV1.REJECT, DecisionStateV1.WATCH, DecisionStateV1.ENTER,
    )


def test_k_analytical_decision_contains_no_execution_or_risk_verdict():
    decision = decide_fast_v1(fuse_signals(_all_scored(0.9), evaluated_at_utc=NOW),
                              evaluated_at_utc=NOW)
    payload = decision.to_dict()
    assert decision.decision is DecisionStateV1.ENTER
    assert "risk_decision" not in payload and "execution" not in payload


def test_l_future_signal_is_rejected_not_leaked():
    future = replace(_fact(1000), observed_at_utc="2026-10-21T12:00:01Z")
    market = SignalNamespaceV1(facts={"volume_24h_usd": future},
                               scores={"market_score": SignalValueV1.missing()})
    result = fuse_signals(_input(market=market, liquidity=_liquidity()), evaluated_at_utc=NOW)
    assert result.market_score is None
    assert result.components["market"].availability is SignalStatus.INVALID


def test_q_malformed_signal_fails_closed():
    with pytest.raises(ValueError):
        SignalValueV1.available(normalized_score=1.2, observed_at_utc=NOW, source="bad")


def test_r_missing_market_cap_keeps_absolute_liquidity_score_and_why():
    result = fuse_signals(_input(market=_market(), liquidity=_liquidity(ratio=None)),
                          evaluated_at_utc=NOW)
    component = result.components["liquidity"]
    assert result.liquidity_score is not None
    assert component.coverage_status == "PARTIAL"
    assert "MARKET_CAP_MISSING_ABSOLUTE_LIQUIDITY_ONLY" in component.reason_codes


def test_s_low_liquidity_is_a_real_low_score_not_missing():
    result = fuse_signals(_input(market=_market(), liquidity=_liquidity(liquidity=1, ratio=None)),
                          evaluated_at_utc=NOW)
    assert result.liquidity_score == 0.0
    assert result.components["liquidity"].availability is SignalStatus.AVAILABLE


def test_t_conflicting_components_reduce_agreement_and_confidence():
    aligned = fuse_signals(_all_scored(0.8), evaluated_at_utc=NOW)
    values = {name: SignalNamespaceV1(scores={f"{name}_score": _score(0.8)})
              for name in COMPONENT_NAMES}
    values["liquidity"] = SignalNamespaceV1(scores={"liquidity_score": _score(0.0)})
    conflicted = fuse_signals(_input(**values), evaluated_at_utc=NOW)
    assert conflicted.agreement_score < aligned.agreement_score
    assert conflicted.aggregate_confidence < aligned.aggregate_confidence
    assert "COMPONENT_DISAGREEMENT" in conflicted.warnings
