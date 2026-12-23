from dataclasses import replace
import math

import pytest

from m3m3.decision.decision_contract_v1 import (
    DecisionInputErrorV1, DecisionInputV1, DecisionReasonCodeV1,
    DecisionRiskFlagV1, DecisionStateV1, DecisionV1,
)
from m3m3.decision.decision_policy_v1 import (
    DecisionPolicyErrorV1, DecisionPolicyV1,
)
from m3m3.decision.signal_contract_v1 import SignalFusionInputV1
from m3m3.decision.signal_fusion_v1 import fuse_signals


NOW = "2026-10-14T12:00:00Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _fusion():
    return fuse_signals(
        SignalFusionInputV1("solana", "mainnet", TOKEN, NOW, "contract-1"),
        evaluated_at_utc=NOW,
    )


def _decision():
    fusion = _fusion()
    policy = DecisionPolicyV1()
    provisional = DecisionV1(
        "solana", "mainnet", TOKEN, "contract-1", NOW,
        DecisionStateV1.WATCH, 0.2, 0.3, 0.4, None,
        (DecisionReasonCodeV1.LOW_COVERAGE, DecisionReasonCodeV1.LOW_CONFIDENCE),
        (DecisionRiskFlagV1.UNMAPPED_HARD_NEGATIVE,), ("market",), ("migration",),
        fusion.provenance.result_digest, policy.policy_version,
        policy.policy_digest, "", 1.25,
    )
    return replace(provisional, decision_digest=provisional.calculated_decision_digest)


def test_decision_contract_roundtrip_and_digest_are_exact():
    value = _decision()
    restored = DecisionV1.from_json(value.to_json())
    assert restored == value
    assert restored.decision_digest == value.calculated_decision_digest


def test_reason_risk_and_missing_order_are_canonical():
    value = _decision()
    reordered = replace(
        value, reason_codes=tuple(reversed(value.reason_codes)),
        missing_required=tuple(reversed(value.missing_required)),
        missing_optional=tuple(reversed(value.missing_optional)),
    )
    assert reordered.decision_digest == value.decision_digest
    assert reordered.to_dict(semantic=True) == value.to_dict(semantic=True)


def test_decision_latency_is_outside_semantic_digest():
    value = _decision()
    slower = replace(value, decision_latency_ms=value.decision_latency_ms + 100)
    assert slower.calculated_decision_digest == value.decision_digest


def test_decision_contract_rejects_nan_inf_and_out_of_range():
    value = _decision()
    for field, bad in (("probability", math.nan), ("confidence", math.inf), ("coverage_ratio", -0.1)):
        with pytest.raises(ValueError):
            replace(value, **{field: bad})


def test_decision_enum_has_only_three_terminal_states():
    assert {value.value for value in DecisionStateV1} == {"ENTER", "WATCH", "REJECT"}
    with pytest.raises(ValueError):
        DecisionStateV1("EXECUTE")


def test_decision_input_requires_typed_fusion_and_explicit_time():
    fusion = _fusion()
    one = DecisionInputV1(fusion, NOW)
    two = DecisionInputV1(fusion, "2026-10-14T12:00:00.000000Z")
    assert one.input_digest == two.input_digest
    with pytest.raises(DecisionInputErrorV1):
        DecisionInputV1(object(), NOW)


def test_default_policy_is_versioned_canonical_and_roundtrips():
    policy = DecisionPolicyV1()
    restored = DecisionPolicyV1.from_dict(policy.to_dict())
    assert restored == policy
    assert restored.policy_digest == policy.policy_digest
    assert "migration" not in policy.required_components
    assert "lineage" not in policy.required_components


@pytest.mark.parametrize(
    "kwargs",
    (
        {"enter_score_threshold": 0.2, "reject_score_threshold": 0.2},
        {"enter_score_threshold": math.nan},
        {"minimum_enter_confidence": math.inf},
        {"minimum_enter_coverage": -0.1},
        {"required_components": ("unknown",)},
        {"partial_source_penalties": {"wallet": 1.0}},
        {"missing_required_behavior": DecisionStateV1.ENTER},
    ),
)
def test_policy_validation_fails_closed(kwargs):
    with pytest.raises(DecisionPolicyErrorV1):
        DecisionPolicyV1(**kwargs)
