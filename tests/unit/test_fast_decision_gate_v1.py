from __future__ import annotations

from dataclasses import replace

import pytest

from m3m3.decision.decision_contract_v1 import (
    DecisionInputErrorV1, DecisionReasonCodeV1, DecisionRiskFlagV1,
    DecisionStateV1, DecisionV1,
)
from m3m3.decision.decision_policy_v1 import DecisionPolicyErrorV1, DecisionPolicyV1
from m3m3.decision.fast_decision_gate_v1 import decide_fast_v1, replay_decision_v1
from m3m3.decision.signal_contract_v1 import (
    SignalFusionInputV1, SignalFusionProvenanceV1, SignalNamespaceV1,
    SignalStatus, SignalValueV1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES


NOW = "2026-10-14T12:00:00Z"
OLD = "2026-10-14T11:00:00Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _signal(score, *, confidence=1.0, observed=NOW):
    return SignalValueV1.available(
        normalized_score=score, confidence=confidence, quality=1.0,
        observed_at_utc=observed, source="fixture/v1",
    )


def _namespace(score=0.85, *, confidence=1.0, observed=NOW, negative=(), positive=()):
    return SignalNamespaceV1(
        scores={"primary": _signal(score, confidence=confidence, observed=observed)},
        hard_negative_flags=negative, hard_positive_flags=positive,
    )


def _fusion(*, score=0.85, confidence=1.0, namespaces=None, chain="solana"):
    values = {name: _namespace(score, confidence=confidence) for name in COMPONENT_NAMES}
    values.update(namespaces or {})
    fusion_input = SignalFusionInputV1(
        chain, "mainnet", TOKEN if chain == "solana" else "RH:TOKEN", NOW,
        "gate-evaluation-1", "TOKEN", **values,
    )
    return fuse_signals(fusion_input, evaluated_at_utc=NOW)


def _missing():
    return SignalNamespaceV1(scores={"primary": SignalValueV1.missing()})


def _not_applicable():
    return SignalNamespaceV1(scores={"primary": SignalValueV1.not_applicable()})


def _low_coverage(score=0.9, *, positive=()):
    namespace = SignalNamespaceV1(
        scores={
            "known": _signal(score), "missing-a": SignalValueV1.missing(),
            "missing-b": SignalValueV1.missing(),
        },
        hard_positive_flags=positive,
    )
    return _fusion(score=score, namespaces={name: namespace for name in COMPONENT_NAMES})


def test_high_score_confidence_and_coverage_enters_without_execution_artifacts():
    decision = decide_fast_v1(_fusion(score=0.85), evaluated_at_utc=NOW)
    assert decision.decision is DecisionStateV1.ENTER
    assert DecisionReasonCodeV1.ENTER_POLICY_SATISFIED in decision.reason_codes
    assert not hasattr(decision, "order") and not hasattr(decision, "position_size")


def test_high_score_with_low_coverage_watches():
    decision = decide_fast_v1(_low_coverage(), evaluated_at_utc=NOW)
    assert decision.decision is DecisionStateV1.WATCH
    assert DecisionReasonCodeV1.LOW_COVERAGE in decision.reason_codes


def test_high_score_with_low_confidence_watches():
    decision = decide_fast_v1(_fusion(score=0.9, confidence=0.3), evaluated_at_utc=NOW)
    assert decision.decision is DecisionStateV1.WATCH
    assert DecisionReasonCodeV1.LOW_CONFIDENCE in decision.reason_codes


def test_medium_score_watches_and_low_score_rejects():
    assert decide_fast_v1(_fusion(score=0.5), evaluated_at_utc=NOW).decision is DecisionStateV1.WATCH
    assert decide_fast_v1(_fusion(score=0.2), evaluated_at_utc=NOW).decision is DecisionStateV1.REJECT


def test_critical_hard_negative_overrides_high_score_and_positive():
    security = _namespace(
        0.95, negative=("legacy_risk:authority_hazard",),
        positive=("strong_security_signal",),
    )
    decision = decide_fast_v1(
        _fusion(score=0.95, namespaces={"security": security}), evaluated_at_utc=NOW,
    )
    assert decision.decision is DecisionStateV1.REJECT
    assert DecisionRiskFlagV1.AUTHORITY_SECURITY_HAZARD in decision.risk_flags
    assert DecisionReasonCodeV1.HARD_POSITIVE_PRESENT in decision.reason_codes


def test_hard_positive_never_bypasses_low_coverage():
    decision = decide_fast_v1(
        _low_coverage(0.95, positive=("strong_wallet_accumulation",)),
        evaluated_at_utc=NOW,
    )
    assert decision.decision is DecisionStateV1.WATCH
    assert DecisionReasonCodeV1.HARD_POSITIVE_PRESENT in decision.reason_codes


def test_required_missing_invalid_and_stale_never_enter():
    invalid = SignalNamespaceV1(scores={"primary": SignalValueV1.invalid(source="fixture/v1")})
    cases = (
        ("market", _missing(), DecisionReasonCodeV1.REQUIRED_COMPONENT_MISSING),
        ("liquidity", invalid, DecisionReasonCodeV1.REQUIRED_COMPONENT_INVALID),
        ("market", _namespace(observed=OLD), DecisionReasonCodeV1.REQUIRED_COMPONENT_STALE),
    )
    for component, namespace, reason in cases:
        decision = decide_fast_v1(
            _fusion(score=0.95, namespaces={component: namespace}), evaluated_at_utc=NOW,
        )
        assert decision.decision is DecisionStateV1.WATCH
        assert component in decision.missing_required
        assert reason in decision.reason_codes


def test_optional_cme_missing_does_not_block_enter():
    decision = decide_fast_v1(
        _fusion(score=0.9, namespaces={"migration": _missing()}), evaluated_at_utc=NOW,
    )
    assert decision.decision is DecisionStateV1.ENTER
    assert "migration" not in decision.missing_required
    assert decision.missing_optional == ("migration",)
    assert DecisionReasonCodeV1.OPTIONAL_COMPONENT_MISSING in decision.reason_codes


def test_robinhood_lineage_not_applicable_does_not_block_or_penalize_coverage():
    fusion = _fusion(
        score=0.9, chain="robinhood", namespaces={"lineage": _not_applicable()},
    )
    decision = decide_fast_v1(fusion, evaluated_at_utc=NOW)
    assert fusion.components["lineage"].availability is SignalStatus.NOT_APPLICABLE
    assert decision.decision is DecisionStateV1.ENTER
    assert "lineage" not in decision.missing_required


def test_partial_sources_reduce_effective_confidence_deterministically():
    partial = SignalNamespaceV1(scores={
        "known": _signal(0.9), "missing": SignalValueV1.missing(),
    })
    fusion = _fusion(score=0.9, namespaces={"wallet": partial})
    default = decide_fast_v1(fusion, evaluated_at_utc=NOW)
    no_penalty = decide_fast_v1(
        fusion, evaluated_at_utc=NOW,
        policy=replace(DecisionPolicyV1(), partial_source_penalties={}),
    )
    assert default.confidence < no_penalty.confidence
    assert DecisionReasonCodeV1.PARTIAL_SOURCE_COVERAGE in default.reason_codes


def test_unknown_hard_negative_blocks_enter_but_does_not_invent_critical_mapping():
    decision = decide_fast_v1(
        _fusion(score=0.95, namespaces={
            "wallet": _namespace(0.95, negative=("future_unknown_hazard",)),
        }), evaluated_at_utc=NOW,
    )
    assert decision.decision is DecisionStateV1.WATCH
    assert decision.risk_flags == (DecisionRiskFlagV1.UNMAPPED_HARD_NEGATIVE,)


def test_unknown_hard_negative_behavior_can_fail_closed_to_reject():
    fusion = _fusion(score=0.95, namespaces={
        "wallet": _namespace(0.95, negative=("future_unknown_hazard",)),
    })
    decision = decide_fast_v1(
        fusion, evaluated_at_utc=NOW,
        policy=replace(
            DecisionPolicyV1(),
            unknown_hard_negative_behavior=DecisionStateV1.REJECT,
        ),
    )
    assert decision.decision is DecisionStateV1.REJECT
    assert decision.risk_flags == (DecisionRiskFlagV1.UNMAPPED_HARD_NEGATIVE,)


def test_invalid_fusion_digest_and_time_mismatch_fail_closed_to_reject():
    fusion = _fusion()
    bad_provenance = replace(fusion.provenance, result_digest="0" * 64)
    bad = replace(fusion, provenance=bad_provenance)
    invalid_digest = decide_fast_v1(bad, evaluated_at_utc=NOW)
    mismatched_time = decide_fast_v1(fusion, evaluated_at_utc="2026-10-14T12:00:01Z")
    for decision in (invalid_digest, mismatched_time):
        assert decision.decision is DecisionStateV1.REJECT
        assert decision.reason_codes == (DecisionReasonCodeV1.INPUT_INVALID,)
        assert decision.risk_flags == (DecisionRiskFlagV1.INPUT_INTEGRITY_FAILURE,)


def test_untyped_input_and_policy_raise_explicit_typed_errors():
    with pytest.raises(DecisionInputErrorV1):
        decide_fast_v1(object(), evaluated_at_utc=NOW)
    with pytest.raises(DecisionPolicyErrorV1):
        decide_fast_v1(_fusion(), evaluated_at_utc=NOW, policy=object())


def test_same_input_policy_and_different_mapping_order_have_same_digest():
    fusion = _fusion()
    policy = DecisionPolicyV1()
    reordered = replace(
        policy,
        critical_hard_negative_rules=dict(reversed(tuple(policy.critical_hard_negative_rules.items()))),
        partial_source_penalties=dict(reversed(tuple(policy.partial_source_penalties.items()))),
    )
    one = decide_fast_v1(fusion, evaluated_at_utc=NOW, policy=policy)
    two = decide_fast_v1(fusion, evaluated_at_utc=NOW, policy=reordered)
    assert policy.policy_digest == reordered.policy_digest
    assert one.decision_digest == two.decision_digest


def test_offline_replay_and_restart_roundtrip_are_exact():
    fusion = _fusion()
    policy = DecisionPolicyV1()
    live = decide_fast_v1(fusion, evaluated_at_utc=NOW, policy=policy)
    replayed = replay_decision_v1(
        fusion.to_dict(), evaluated_at_utc=NOW, policy_payload=policy.to_dict(),
    )
    restored = DecisionV1.from_json(live.to_json())
    assert live.decision_digest == replayed.decision_digest == restored.decision_digest


def test_edge_cases_zero_missing_and_optional_only_are_watch():
    empty = fuse_signals(
        SignalFusionInputV1("solana", "mainnet", TOKEN, NOW, "empty-gate"),
        evaluated_at_utc=NOW,
    )
    decision = decide_fast_v1(empty, evaluated_at_utc=NOW)
    assert decision.decision is DecisionStateV1.WATCH
    assert decision.coverage_ratio == 0
    assert decision.confidence == 0
    assert decision.aggregate_score is None
    assert DecisionReasonCodeV1.AGGREGATE_SCORE_MISSING in decision.reason_codes


def test_all_required_present_but_optional_missing_remains_watch_when_evidence_is_thin():
    namespaces = {name: _missing() for name in COMPONENT_NAMES}
    for name in DecisionPolicyV1().required_components:
        namespaces[name] = _namespace(0.95)
    decision = decide_fast_v1(
        _fusion(score=0.95, namespaces=namespaces), evaluated_at_utc=NOW,
    )
    assert decision.decision is DecisionStateV1.WATCH
    assert not decision.missing_required
    assert decision.missing_optional == (
        "activity", "developer", "holder", "lineage", "migration", "security", "wallet",
    )


def test_exact_threshold_equality_is_inclusive_and_documented():
    policy = DecisionPolicyV1()
    enter = decide_fast_v1(
        _fusion(score=policy.enter_score_threshold), evaluated_at_utc=NOW, policy=policy,
    )
    reject = decide_fast_v1(
        _fusion(score=policy.reject_score_threshold), evaluated_at_utc=NOW, policy=policy,
    )
    assert enter.decision is DecisionStateV1.ENTER
    assert reject.decision is DecisionStateV1.REJECT


def test_probability_is_bounded_monotonic_gate_score_not_success_claim():
    low = decide_fast_v1(_fusion(score=0.4), evaluated_at_utc=NOW)
    high = decide_fast_v1(_fusion(score=0.8), evaluated_at_utc=NOW)
    assert 0 <= low.probability < high.probability <= 1


def test_decision_latency_is_not_part_of_digest():
    decision = decide_fast_v1(_fusion(), evaluated_at_utc=NOW)
    slower = replace(decision, decision_latency_ms=decision.decision_latency_ms + 100)
    assert slower.decision_digest == decision.decision_digest
