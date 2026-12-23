"""Pure deterministic V1 signal fusion engine."""
from __future__ import annotations

from dataclasses import replace
import math
from statistics import pstdev
import time
from typing import Any, Mapping

from .signal_contract_v1 import (
    SignalComponentResultV1,
    SignalFusionInputV1,
    SignalFusionProvenanceV1,
    SignalFusionResultIdentityV1,
    SignalFusionResultV1,
    SignalNamespaceV1,
    SignalStatus,
    SignalValueV1,
    parse_utc,
)
from .signal_policy_v1 import (
    COMPONENT_NAMES, ComponentFusionPolicyV1, SignalActivationPolicyV1,
    SignalFusionPolicyV1,
)


def _round(value: float) -> float:
    return round(float(value), 12)


def _log_score(value: float, floor: float, ceiling: float) -> float:
    if not math.isfinite(value) or value <= floor:
        return 0.0
    if value >= ceiling:
        return 1.0
    return (math.log10(value) - math.log10(floor)) / (
        math.log10(ceiling) - math.log10(floor)
    )


def _numeric_fact(namespace: SignalNamespaceV1, name: str) -> SignalValueV1 | None:
    signal = namespace.facts.get(name)
    if signal is None or signal.status not in {SignalStatus.AVAILABLE, SignalStatus.STALE}:
        return None
    if isinstance(signal.value, bool) or not isinstance(signal.value, (int, float)):
        return None
    value = float(signal.value)
    return signal if math.isfinite(value) else None


def _derived_score(
    parts: list[tuple[SignalValueV1, float, float]], *, total_weight: float,
    source: str,
) -> SignalValueV1 | None:
    if not parts:
        return None
    used_weight = sum(weight for _signal, _score, weight in parts)
    score = sum(score * weight for _signal, score, weight in parts) / used_weight
    evidence = min(signal.confidence * signal.quality for signal, _score, _weight in parts)
    confidence = evidence * used_weight / total_weight
    observed = min(signal.observed_at_utc for signal, _score, _weight in parts)
    status = SignalStatus.STALE if any(
        signal.status is SignalStatus.STALE for signal, _score, _weight in parts
    ) else SignalStatus.AVAILABLE
    return SignalValueV1(
        None, _round(score), _round(confidence), observed, source,
        _round(used_weight / total_weight), None, status,
    )


def _activate_namespace(
    name: str, namespace: SignalNamespaceV1, *, activation: SignalActivationPolicyV1 | None,
    policy_digest: str,
) -> tuple[SignalNamespaceV1, tuple[str, ...]]:
    if activation is None:
        return namespace, ()
    score_name = f"{name}_score"
    existing = namespace.scores.get(score_name)
    if existing is not None and existing.status in {SignalStatus.AVAILABLE, SignalStatus.STALE}:
        return namespace, ("EXPLICIT_COMPONENT_SCORE",)
    parts: list[tuple[SignalValueV1, float, float]] = []
    reasons: set[str] = set()
    if name == "market":
        volume = _numeric_fact(namespace, "volume_24h_usd")
        swaps = _numeric_fact(namespace, "swap_count_24h")
        buy_share = _numeric_fact(namespace, "buy_tx_share_24h")
        if volume is not None:
            parts.append((volume, _log_score(float(volume.value), activation.market_volume_floor_usd,
                                             activation.market_volume_ceiling_usd), 0.45))
            reasons.add("MARKET_VOLUME_24H_USED")
        if swaps is not None:
            parts.append((swaps, _log_score(float(swaps.value), activation.market_swaps_floor,
                                            activation.market_swaps_ceiling), 0.35))
            reasons.add("MARKET_SWAP_INTENSITY_USED")
        if buy_share is not None and 0 <= float(buy_share.value) <= 1:
            parts.append((buy_share, float(buy_share.value), 0.20))
            reasons.add("MARKET_BUY_SHARE_USED")
    elif name == "liquidity":
        liquidity = _numeric_fact(namespace, "liquidity_usd")
        ratio = _numeric_fact(namespace, "liquidity_to_market_cap_ratio")
        if liquidity is not None:
            parts.append((liquidity, _log_score(float(liquidity.value), activation.liquidity_floor_usd,
                                                activation.liquidity_ceiling_usd), 0.75))
            reasons.add("LIQUIDITY_ABSOLUTE_USED")
        if ratio is not None and float(ratio.value) >= 0:
            parts.append((ratio, min(1.0, float(ratio.value) / activation.liquidity_ratio_ceiling), 0.25))
            reasons.add("LIQUIDITY_RELATIVE_USED")
        elif liquidity is not None:
            reasons.add("MARKET_CAP_MISSING_ABSOLUTE_LIQUIDITY_ONLY")
    else:
        return namespace, ()
    derived = _derived_score(
        parts, total_weight=1.0,
        source=f"derived:{activation.policy_version}|sha256:{policy_digest}",
    )
    if derived is None:
        return namespace, ()
    scores = dict(namespace.scores)
    scores[score_name] = derived
    reasons.add("SCORE_DERIVED_FROM_CANONICAL_FACTS_AT_T")
    return SignalNamespaceV1(
        facts=namespace.facts, scores=scores, extensions=namespace.extensions,
        hard_negative_flags=namespace.hard_negative_flags,
        hard_positive_flags=namespace.hard_positive_flags,
    ), tuple(sorted(reasons))


def _freshness(
    signal: SignalValueV1, *, evaluated_at_utc: str,
    policy: ComponentFusionPolicyV1,
) -> tuple[str, float, float | None]:
    if signal.status is SignalStatus.NOT_APPLICABLE:
        return "NOT_APPLICABLE", 0.0, None
    if signal.status is SignalStatus.MISSING:
        return "MISSING", 0.0, None
    if signal.status is SignalStatus.INVALID:
        return "INVALID", 0.0, None
    age = (parse_utc(evaluated_at_utc) - parse_utc(signal.observed_at_utc)).total_seconds()
    if age < 0:
        return "INVALID", 0.0, age
    if signal.status is SignalStatus.STALE or age > policy.stale_after_seconds:
        return "STALE", policy.stale_factor, age
    if age > policy.fresh_for_seconds:
        return "DEGRADED", policy.degraded_factor, age
    return "FRESH", 1.0, age


def _feature_values(namespace: SignalNamespaceV1) -> dict[str, Any]:
    return {
        name: {**signal.to_dict(), "kind": kind}
        for kind, values in (("fact", namespace.facts), ("score", namespace.scores))
        for name, signal in sorted(values.items())
    }


def _disabled_component(
    name: str, namespace: SignalNamespaceV1, *, evaluated_at_utc: str,
    policy_version: str, policy_digest: str,
) -> SignalComponentResultV1:
    return SignalComponentResultV1(
        None, 0.0, 0.0, "DISABLED", SignalStatus.NOT_APPLICABLE,
        0, 0, 0, 0, 0, len(namespace.facts) + len(namespace.scores), False,
        "DISABLED", ("COMPONENT_DISABLED",), (), name, None,
        evaluated_at_utc, _feature_values(namespace), policy_version,
        policy_digest, 0.0,
    )


def _fuse_component(
    name: str, namespace: SignalNamespaceV1, *, evaluated_at_utc: str,
    policy: ComponentFusionPolicyV1, policy_version: str, policy_digest: str,
    activation_reasons: tuple[str, ...] = (),
) -> tuple[SignalComponentResultV1, tuple[str, ...], int, int, int]:
    if not policy.enabled:
        return _disabled_component(
            name, namespace, evaluated_at_utc=evaluated_at_utc,
            policy_version=policy_version, policy_digest=policy_digest,
        ), (), 0, 0, 0
    signals = tuple(sorted((*namespace.facts.items(), *namespace.scores.items())))
    if not signals:
        result = SignalComponentResultV1(
            None, 0.0, 0.0, "MISSING", SignalStatus.MISSING,
            0, 0, 0, 1, 0, 0, True,
            "MISSING", (f"COMPONENT_MISSING:{name}",), (), name, None,
            evaluated_at_utc, {}, policy_version, policy_digest, 0.0,
        )
        return result, (f"COMPONENT_MISSING:{name}",), 0, 1, 0

    available = degraded = stale = missing = invalid = not_applicable = 0
    weighted_score = score_reliability_total = confidence_reliability_total = 0.0
    warnings: list[str] = []
    applicable = 0
    for signal_name, signal in signals:
        state, freshness_factor, _age = _freshness(
            signal, evaluated_at_utc=evaluated_at_utc, policy=policy
        )
        if state == "NOT_APPLICABLE":
            not_applicable += 1
            continue
        applicable += 1
        if state == "MISSING":
            missing += 1
            continue
        if state == "INVALID":
            invalid += 1
            warnings.append(f"SIGNAL_INVALID:{name}.{signal_name}")
            continue
        if state == "STALE":
            stale += 1
        elif state == "DEGRADED":
            degraded += 1
        else:
            available += 1
        if signal.confidence < policy.confidence_floor:
            warnings.append(f"SIGNAL_BELOW_CONFIDENCE_FLOOR:{name}.{signal_name}")
            continue
        reliability = signal.confidence * signal.quality * freshness_factor
        if reliability <= 0:
            continue
        confidence_reliability_total += reliability
        if signal_name not in namespace.scores:
            continue
        weighted_score += float(signal.normalized_score) * reliability
        score_reliability_total += reliability

    covered = available + degraded + stale
    coverage = covered / applicable if applicable else 0.0
    score = weighted_score / score_reliability_total if score_reliability_total else None
    confidence = min(1.0, confidence_reliability_total / applicable) if applicable else 0.0
    if invalid and not covered:
        availability = SignalStatus.INVALID
        freshness_state = "INVALID"
    elif stale and not (available or degraded):
        availability = SignalStatus.STALE
        freshness_state = "STALE"
    elif covered:
        availability = SignalStatus.AVAILABLE
        freshness_state = "STALE" if stale else ("DEGRADED" if degraded else "FRESH")
    elif not_applicable and not applicable:
        availability = SignalStatus.NOT_APPLICABLE
        freshness_state = "NOT_APPLICABLE"
    else:
        availability = SignalStatus.MISSING
        freshness_state = "MISSING"
    if stale:
        warnings.append(f"COMPONENT_STALE:{name}")
    if invalid:
        warnings.append(f"COMPONENT_INVALID:{name}")
    if coverage < policy.minimum_coverage:
        warnings.append(f"COMPONENT_LOW_COVERAGE:{name}")
    if availability is SignalStatus.INVALID:
        coverage_status = "INVALID"
    elif availability is SignalStatus.STALE:
        coverage_status = "STALE"
    elif availability is SignalStatus.NOT_APPLICABLE:
        coverage_status = "NOT_APPLICABLE"
    elif availability is SignalStatus.MISSING:
        coverage_status = "MISSING"
    elif score is None and covered:
        coverage_status = "PARTIAL"
    elif degraded or invalid:
        coverage_status = "DEGRADED"
    elif missing or coverage < 1.0:
        coverage_status = "PARTIAL"
    else:
        coverage_status = "AVAILABLE"
    reason_codes = set(activation_reasons)
    reason_codes.add(f"COMPONENT_{coverage_status}:{name}")
    source_references = tuple(sorted({
        signal.source for _signal_name, signal in signals if signal.source is not None
    }))
    observed = max(
        (signal.observed_at_utc for _signal_name, signal in signals
         if signal.observed_at_utc is not None),
        default=None,
    )
    result = SignalComponentResultV1(
        None if score is None else _round(score), _round(confidence), _round(coverage),
        freshness_state, availability, available, degraded, stale, missing, invalid,
        not_applicable, True, coverage_status, tuple(sorted(reason_codes)), source_references,
        name, observed, evaluated_at_utc, _feature_values(namespace), policy_version,
        policy_digest, _round(policy.weight * confidence),
    )
    return result, tuple(sorted(set(warnings))), covered, applicable, stale


def fuse_signals(
    fusion_input: SignalFusionInputV1, *, evaluated_at_utc: str,
    policy: SignalFusionPolicyV1 = SignalFusionPolicyV1(),
) -> SignalFusionResultV1:
    """Fuse typed signals without acquisition, persistence or decisions.

    Signal reliability is ``confidence * quality * freshness_factor``.
    Component scores are reliability-weighted means. Aggregate score is a
    mean weighted by ``component weight * component confidence``. Aggregate
    confidence is reliable enabled weight divided by total enabled weight.
    """
    started = time.perf_counter_ns()
    if not isinstance(fusion_input, SignalFusionInputV1):
        raise ValueError("validated SignalFusionInputV1 required")
    if not isinstance(policy, SignalFusionPolicyV1):
        raise ValueError("validated SignalFusionPolicyV1 required")
    evaluated = parse_utc(evaluated_at_utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    if parse_utc(evaluated) < parse_utc(fusion_input.observed_at_utc):
        raise ValueError("evaluation time cannot precede input observation time")

    components: dict[str, SignalComponentResultV1] = {}
    warnings: set[str] = set()
    required_missing: set[str] = set()
    aggregate_numerator = aggregate_denominator = enabled_weight = 0.0
    covered_total = applicable_total = stale_total = 0
    negative_flags: set[str] = set()
    positive_flags: set[str] = set()

    for name in COMPONENT_NAMES:
        source_namespace = getattr(fusion_input, name)
        namespace, activation_reasons = _activate_namespace(
            name, source_namespace, activation=policy.activation,
            policy_digest=policy.policy_digest,
        )
        component_policy = policy.components[name]
        result, component_warnings, covered, applicable, stale = _fuse_component(
            name, namespace, evaluated_at_utc=evaluated, policy=component_policy,
            policy_version=policy.policy_version, policy_digest=policy.policy_digest,
            activation_reasons=activation_reasons,
        )
        components[name] = result
        warnings.update(component_warnings)
        if component_policy.enabled:
            enabled_weight += component_policy.weight
            covered_total += covered
            applicable_total += applicable
            stale_total += stale
            negative_flags.update(source_namespace.hard_negative_flags)
            positive_flags.update(source_namespace.hard_positive_flags)
            if (component_policy.required and (
                    result.score is None or result.coverage_ratio < component_policy.minimum_coverage
                    or result.availability is SignalStatus.INVALID)
                    and result.availability is not SignalStatus.NOT_APPLICABLE):
                required_missing.add(name)
            if result.score is not None and result.confidence > 0 and component_policy.weight > 0:
                effective_weight = component_policy.weight * result.confidence
                aggregate_numerator += result.score * effective_weight
                aggregate_denominator += effective_weight

    aggregate_score = aggregate_numerator / aggregate_denominator if aggregate_denominator else None
    scored = [result.score for result in components.values() if result.score is not None]
    spread = pstdev(scored) if len(scored) > 1 else 0.0
    agreement_score = max(0.0, 1.0 - spread)
    aggregate_confidence = aggregate_denominator / enabled_weight if enabled_weight else 0.0
    disagreement_penalty = 0.0 if policy.activation is None else policy.activation.disagreement_penalty
    aggregate_confidence *= 1.0 - disagreement_penalty * spread
    coverage = sum(
        policy.components[name].weight * components[name].coverage_ratio
        for name in COMPONENT_NAMES if policy.components[name].enabled
    ) / enabled_weight if enabled_weight else 0.0
    stale_ratio = stale_total / applicable_total if applicable_total else 0.0
    identity = SignalFusionResultIdentityV1(
        fusion_input.chain, fusion_input.network, fusion_input.token_address,
        fusion_input.token_display, fusion_input.token_symbol, fusion_input.evaluation_id, evaluated,
    )
    provenance = SignalFusionProvenanceV1(
        fusion_input.source_versions, fusion_input.input_digest, policy.policy_version,
        policy.policy_digest, "",
    )
    elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000.0
    contributions = {
        name: _round(components[name].score * policy.components[name].weight
                     * components[name].confidence / aggregate_denominator)
        for name in COMPONENT_NAMES
        if components[name].score is not None and aggregate_denominator > 0
    }
    if spread > 0.25:
        warnings.add("COMPONENT_DISAGREEMENT")
    provisional = SignalFusionResultV1(
        identity=identity,
        **{f"{name}_score": components[name].score for name in COMPONENT_NAMES},
        components=components,
        aggregate_score=None if aggregate_score is None else _round(aggregate_score),
        aggregate_confidence=_round(aggregate_confidence), coverage_ratio=_round(coverage),
        stale_ratio=_round(stale_ratio), missing_required_signals=tuple(sorted(required_missing)),
        warnings=tuple(sorted(warnings)), hard_negative_flags=tuple(sorted(negative_flags)),
        hard_positive_flags=tuple(sorted(positive_flags)), provenance=provenance,
        evaluation_latency_ms=round(elapsed_ms, 6),
        component_contributions=contributions,
        effective_weight_sum=_round(aggregate_denominator),
        agreement_score=_round(agreement_score),
    )
    result = replace(
        provisional,
        provenance=replace(provisional.provenance, result_digest=provisional.calculated_result_digest),
    )
    result.validate_digest()
    return result


def replay_signal_fusion(
    input_payload: Mapping[str, Any], *, evaluated_at_utc: str,
    policy_payload: Mapping[str, Any] | None = None,
) -> SignalFusionResultV1:
    """Recalculate a fixture entirely offline using canonical contracts."""
    fusion_input = SignalFusionInputV1.from_dict(input_payload)
    policy = SignalFusionPolicyV1() if policy_payload is None else SignalFusionPolicyV1.from_dict(policy_payload)
    return fuse_signals(fusion_input, evaluated_at_utc=evaluated_at_utc, policy=policy)


__all__ = ["fuse_signals", "replay_signal_fusion"]
