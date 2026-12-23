"""Side-effect-free deterministic fast decision gate."""
from __future__ import annotations

from dataclasses import replace
import re
import time
from typing import Any, Mapping

from .decision_contract_v1 import (
    DecisionInputErrorV1, DecisionInputV1, DecisionReasonCodeV1,
    DecisionRiskFlagV1, DecisionStateV1, DecisionV1,
)
from .decision_policy_v1 import DecisionPolicyErrorV1, DecisionPolicyV1
from .signal_contract_v1 import SignalFusionResultV1, SignalStatus, canonical_utc


def _round(value: float) -> float:
    return round(max(0.0, min(1.0, float(value))), 12)


def _source_digest(fusion: SignalFusionResultV1) -> str:
    value = fusion.provenance.result_digest
    return value if re.fullmatch(r"[0-9a-f]{64}", value or "") else fusion.calculated_result_digest


def _decision(
    fusion: SignalFusionResultV1, *, evaluated_at_utc: str,
    policy: DecisionPolicyV1, state: DecisionStateV1, probability: float,
    confidence: float, coverage: float, aggregate_score: float | None,
    reasons: set[DecisionReasonCodeV1], risks: set[DecisionRiskFlagV1],
    missing_required: set[str], missing_optional: set[str], started_ns: int,
) -> DecisionV1:
    latency = (time.perf_counter_ns() - started_ns) / 1_000_000.0
    provisional = DecisionV1(
        fusion.identity.chain, fusion.identity.network, fusion.identity.token_address,
        fusion.identity.evaluation_id, evaluated_at_utc, state, _round(probability),
        _round(confidence), _round(coverage), aggregate_score,
        tuple(reasons), tuple(risks), tuple(missing_required), tuple(missing_optional),
        _source_digest(fusion), policy.policy_version, policy.policy_digest, "",
        latency,
    )
    return replace(provisional, decision_digest=provisional.calculated_decision_digest)


def _invalid_input_decision(
    fusion: SignalFusionResultV1, *, evaluated_at_utc: str,
    policy: DecisionPolicyV1, started_ns: int,
) -> DecisionV1:
    return _decision(
        fusion, evaluated_at_utc=evaluated_at_utc, policy=policy,
        state=DecisionStateV1.REJECT, probability=0.0, confidence=0.0,
        coverage=0.0, aggregate_score=None,
        reasons={DecisionReasonCodeV1.INPUT_INVALID},
        risks={DecisionRiskFlagV1.INPUT_INTEGRITY_FAILURE},
        missing_required=set(policy.required_components), missing_optional=set(),
        started_ns=started_ns,
    )


def decide_fast_v1(
    decision_input: DecisionInputV1 | SignalFusionResultV1, *,
    evaluated_at_utc: str | None = None,
    policy: DecisionPolicyV1 = DecisionPolicyV1(),
) -> DecisionV1:
    """Classify fused evidence as ENTER, WATCH or REJECT without execution."""
    started = time.perf_counter_ns()
    if not isinstance(policy, DecisionPolicyV1):
        raise DecisionPolicyErrorV1("validated DecisionPolicyV1 required")
    if isinstance(decision_input, SignalFusionResultV1):
        if evaluated_at_utc is None:
            raise DecisionInputErrorV1("evaluated_at_utc is required")
        decision_input = DecisionInputV1(decision_input, evaluated_at_utc)
    elif not isinstance(decision_input, DecisionInputV1):
        raise DecisionInputErrorV1("validated decision input required")
    elif evaluated_at_utc is not None and canonical_utc(evaluated_at_utc) != decision_input.evaluated_at_utc:
        return _invalid_input_decision(
            decision_input.fusion_result, evaluated_at_utc=canonical_utc(evaluated_at_utc),
            policy=policy, started_ns=started,
        )
    fusion = decision_input.fusion_result
    evaluated = decision_input.evaluated_at_utc
    try:
        fusion.validate_digest()
        if fusion.identity.evaluated_at_utc != evaluated:
            raise ValueError("evaluation time mismatch")
    except (TypeError, ValueError):
        return _invalid_input_decision(
            fusion, evaluated_at_utc=evaluated, policy=policy, started_ns=started,
        )

    reasons: set[DecisionReasonCodeV1] = set()
    reasons.add(DecisionReasonCodeV1.PROBABILITY_UNCALIBRATED_PROXY)
    risks: set[DecisionRiskFlagV1] = set()
    critical_flags = set(fusion.hard_negative_flags) & set(policy.critical_hard_negative_rules)
    unknown_negative_flags = set(fusion.hard_negative_flags) - set(policy.critical_hard_negative_rules)
    risks.update(policy.critical_hard_negative_rules[flag] for flag in critical_flags)
    if critical_flags:
        reasons.add(DecisionReasonCodeV1.CRITICAL_HARD_NEGATIVE)
    if unknown_negative_flags:
        reasons.add(DecisionReasonCodeV1.UNMAPPED_HARD_NEGATIVE)
        risks.add(DecisionRiskFlagV1.UNMAPPED_HARD_NEGATIVE)
    if fusion.hard_positive_flags:
        reasons.add(DecisionReasonCodeV1.HARD_POSITIVE_PRESENT)

    missing: set[str] = set()
    invalid: set[str] = set()
    stale: set[str] = set()
    for component in policy.required_components:
        status = fusion.components[component].availability
        if status is SignalStatus.NOT_APPLICABLE:
            continue
        if status is SignalStatus.MISSING:
            missing.add(component)
        elif status is SignalStatus.INVALID:
            invalid.add(component)
        elif status is SignalStatus.STALE:
            stale.add(component)
    required_failures = missing | invalid | stale
    missing_optional = {
        component for component, result in fusion.components.items()
        if component not in policy.required_components
        and result.availability is SignalStatus.MISSING
    }
    if missing:
        reasons.add(DecisionReasonCodeV1.REQUIRED_COMPONENT_MISSING)
    if invalid:
        reasons.add(DecisionReasonCodeV1.REQUIRED_COMPONENT_INVALID)
    if stale:
        reasons.add(DecisionReasonCodeV1.REQUIRED_COMPONENT_STALE)
    if missing_optional:
        reasons.add(DecisionReasonCodeV1.OPTIONAL_COMPONENT_MISSING)

    partial_penalty = sum(
        penalty for component, penalty in policy.partial_source_penalties.items()
        if fusion.components[component].coverage_status in {"PARTIAL", "DEGRADED", "STALE"}
    )
    if partial_penalty:
        reasons.add(DecisionReasonCodeV1.PARTIAL_SOURCE_COVERAGE)
    partial_factor = max(0.0, 1.0 - partial_penalty)
    effective_confidence = _round(
        fusion.aggregate_confidence * fusion.coverage_ratio
        * (1.0 - fusion.stale_ratio) * partial_factor
    )
    score = fusion.aggregate_score
    probability = 0.0 if score is None else score * effective_confidence
    if critical_flags:
        probability *= policy.critical_hard_negative_probability_factor
    elif unknown_negative_flags:
        probability *= policy.unknown_hard_negative_probability_factor
    if fusion.hard_positive_flags and not critical_flags:
        probability += policy.hard_positive_probability_bonus * effective_confidence
    probability = _round(probability)

    if score is None:
        reasons.add(DecisionReasonCodeV1.AGGREGATE_SCORE_MISSING)
    elif score <= policy.reject_score_threshold:
        reasons.add(DecisionReasonCodeV1.LOW_AGGREGATE_SCORE)
    elif score >= policy.enter_score_threshold:
        reasons.add(DecisionReasonCodeV1.HIGH_AGGREGATE_SCORE)
    else:
        reasons.add(DecisionReasonCodeV1.INTERMEDIATE_AGGREGATE_SCORE)
    if fusion.coverage_ratio < policy.minimum_enter_coverage:
        reasons.add(DecisionReasonCodeV1.LOW_COVERAGE)
    if effective_confidence < policy.minimum_enter_confidence:
        reasons.add(DecisionReasonCodeV1.LOW_CONFIDENCE)
    if effective_confidence < policy.minimum_watch_confidence:
        reasons.add(DecisionReasonCodeV1.AMBIGUOUS_SIGNAL_SET)

    if critical_flags:
        state = DecisionStateV1.REJECT
    elif (
        unknown_negative_flags
        and policy.unknown_hard_negative_behavior is DecisionStateV1.REJECT
    ):
        state = DecisionStateV1.REJECT
    elif required_failures:
        behaviors = set()
        if missing:
            behaviors.add(policy.missing_required_behavior)
        if invalid:
            behaviors.add(policy.invalid_required_behavior)
        if stale:
            behaviors.add(policy.stale_required_behavior)
        state = DecisionStateV1.REJECT if DecisionStateV1.REJECT in behaviors else DecisionStateV1.WATCH
    elif score is not None and score <= policy.reject_score_threshold:
        state = DecisionStateV1.REJECT
    elif (
        score is not None
        and score >= policy.enter_score_threshold
        and fusion.coverage_ratio >= policy.minimum_enter_coverage
        and effective_confidence >= policy.minimum_enter_confidence
        and not unknown_negative_flags
    ):
        state = DecisionStateV1.ENTER
        reasons.add(DecisionReasonCodeV1.ENTER_POLICY_SATISFIED)
    else:
        state = DecisionStateV1.WATCH

    return _decision(
        fusion, evaluated_at_utc=evaluated, policy=policy, state=state,
        probability=probability, confidence=effective_confidence,
        coverage=fusion.coverage_ratio, aggregate_score=score,
        reasons=reasons, risks=risks, missing_required=required_failures,
        missing_optional=missing_optional, started_ns=started,
    )


def replay_decision_v1(
    fusion_payload: Mapping[str, Any], *, evaluated_at_utc: str,
    policy_payload: Mapping[str, Any] | None = None,
) -> DecisionV1:
    """Recalculate a decision entirely offline from serialized contracts."""
    fusion = SignalFusionResultV1.from_dict(fusion_payload)
    policy = DecisionPolicyV1() if policy_payload is None else DecisionPolicyV1.from_dict(
        policy_payload
    )
    return decide_fast_v1(fusion, evaluated_at_utc=evaluated_at_utc, policy=policy)


__all__ = ["decide_fast_v1", "replay_decision_v1"]
