from __future__ import annotations

from dataclasses import replace

import pytest

from m3m3.decision.signal_contract_v1 import (
    SignalFusionInputV1,
    SignalFusionResultV1,
    SignalNamespaceV1,
    SignalStatus,
    SignalValueV1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals, replay_signal_fusion
from m3m3.decision.signal_policy_v1 import (
    COMPONENT_NAMES,
    ComponentFusionPolicyV1,
    SignalFusionPolicyV1,
)


NOW = "2026-10-14T12:00:00Z"
OLD_MARKET = "2026-10-14T11:50:00Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _score(
    score: float, *, observed_at: str = NOW, confidence: float = 1.0,
    quality: float = 1.0, source: str = "fixture/v1",
) -> SignalValueV1:
    return SignalValueV1.available(
        normalized_score=score, confidence=confidence, quality=quality,
        observed_at_utc=observed_at, source=source,
    )


def _namespace(score: float = 0.8, **kwargs) -> SignalNamespaceV1:
    return SignalNamespaceV1(scores={"primary": _score(score, **kwargs)})


def _input(*, namespaces=None, chain="solana", token=TOKEN) -> SignalFusionInputV1:
    values = {name: _namespace() for name in COMPONENT_NAMES}
    values.update(namespaces or {})
    return SignalFusionInputV1(
        chain, "mainnet", token, NOW, "evaluation-1", "TOKEN",
        **values, source_versions={"fixture": "fixture/v1"},
    )


def _policy(*, overrides=None, only=None) -> SignalFusionPolicyV1:
    base = SignalFusionPolicyV1()
    values = dict(base.components)
    if only is not None:
        values = {name: replace(value, enabled=name in only) for name, value in values.items()}
    values.update(overrides or {})
    return SignalFusionPolicyV1(values)


def test_all_signals_available_produces_typed_fully_covered_result():
    result = fuse_signals(_input(), evaluated_at_utc=NOW)
    assert result.aggregate_score == 0.8
    assert result.aggregate_confidence == 1.0
    assert result.coverage_ratio == 1.0
    assert result.stale_ratio == 0.0
    assert result.missing_required_signals == ()
    assert all(getattr(result, f"{name}_score") == 0.8 for name in COMPONENT_NAMES)
    assert result.provenance.result_digest == result.calculated_result_digest


def test_partial_coverage_is_explicit_and_reduces_confidence():
    partial = SignalNamespaceV1(scores={
        "known": _score(0.8), "missing_a": SignalValueV1.missing(),
        "missing_b": SignalValueV1.missing(),
    })
    result = fuse_signals(_input(namespaces={"wallet": partial}), evaluated_at_utc=NOW)
    assert result.components["wallet"].coverage_ratio == pytest.approx(1 / 3)
    assert result.components["wallet"].confidence == pytest.approx(1 / 3)
    assert "wallet" not in result.missing_required_signals
    assert result.components["wallet"].coverage_status == "PARTIAL"
    assert result.aggregate_confidence < 1.0


def test_all_missing_has_no_score_and_zero_confidence():
    empty = SignalFusionInputV1("solana", "mainnet", TOKEN, NOW, "empty")
    result = fuse_signals(empty, evaluated_at_utc=NOW)
    assert result.aggregate_score is None
    assert result.aggregate_confidence == 0.0
    assert result.coverage_ratio == 0.0
    assert result.missing_required_signals == ("liquidity", "market")
    assert all(getattr(result, f"{name}_score") is None for name in COMPONENT_NAMES)


def test_stale_market_with_fresh_slow_components_is_classified_separately():
    result = fuse_signals(
        _input(namespaces={"market": _namespace(observed_at=OLD_MARKET)}),
        evaluated_at_utc=NOW,
    )
    assert result.components["market"].freshness_state == "STALE"
    assert result.components["market"].to_dict()["status"] == "DEGRADED"
    assert result.components["holder"].freshness_state == "FRESH"
    assert result.components["developer"].freshness_state == "FRESH"
    assert result.stale_ratio == pytest.approx(1 / 9)
    assert result.aggregate_confidence < 1.0


def test_low_confidence_source_does_not_cross_policy_floor():
    low = _namespace(confidence=0.05)
    result = fuse_signals(_input(namespaces={"wallet": low}), evaluated_at_utc=NOW)
    assert result.wallet_score is None
    assert result.components["wallet"].confidence == 0.0
    assert "wallet" not in result.missing_required_signals
    assert "SIGNAL_BELOW_CONFIDENCE_FLOOR:wallet.primary" in result.warnings


def test_invalid_signal_fails_closed_without_poisoning_other_components():
    invalid = SignalNamespaceV1(scores={"primary": SignalValueV1.invalid(source="holder/v1")})
    result = fuse_signals(_input(namespaces={"holder": invalid}), evaluated_at_utc=NOW)
    assert result.holder_score is None
    assert result.components["holder"].availability is SignalStatus.INVALID
    assert "holder" not in result.missing_required_signals
    assert "COMPONENT_INVALID:holder" in result.warnings
    assert result.wallet_score == 0.8


def test_hard_flags_are_propagated_without_decision_status():
    result = fuse_signals(_input(namespaces={
        "security": SignalNamespaceV1(
            scores={"primary": _score(0.2)},
            hard_negative_flags=("authority_security_hazard",),
        ),
        "wallet": SignalNamespaceV1(
            scores={"primary": _score(0.9)},
            hard_positive_flags=("strong_wallet_accumulation",),
        ),
    }), evaluated_at_utc=NOW)
    assert result.hard_negative_flags == ("authority_security_hazard",)
    assert result.hard_positive_flags == ("strong_wallet_accumulation",)
    serialized = result.to_json()
    assert '"ENTER"' not in serialized and '"REJECT"' not in serialized and '"WATCH"' not in serialized


def test_weighted_formula_is_exact_and_auditable():
    base = SignalFusionPolicyV1()
    wallet = replace(base.components["wallet"], weight=0.75)
    market = replace(base.components["market"], weight=0.25)
    policy = _policy(only={"wallet", "market"}, overrides={"wallet": wallet, "market": market})
    result = fuse_signals(_input(namespaces={
        "wallet": _namespace(1.0), "market": _namespace(0.0),
    }), evaluated_at_utc=NOW, policy=policy)
    assert result.aggregate_score == 0.75
    assert result.aggregate_confidence == 0.9
    assert result.agreement_score == 0.5


def test_different_input_mapping_order_has_same_digests():
    first_scores = {"a": _score(0.4), "b": _score(0.8)}
    second_scores = {"b": _score(0.8), "a": _score(0.4)}
    first = _input(namespaces={"wallet": SignalNamespaceV1(scores=first_scores)})
    second = _input(namespaces={"wallet": SignalNamespaceV1(scores=second_scores)})
    one = fuse_signals(first, evaluated_at_utc=NOW)
    two = fuse_signals(second, evaluated_at_utc=NOW)
    assert first.input_digest == second.input_digest
    assert one.provenance.result_digest == two.provenance.result_digest


def test_restart_serialization_roundtrip_is_exact():
    original = fuse_signals(_input(), evaluated_at_utc=NOW)
    restored = SignalFusionResultV1.from_json(original.to_json())
    assert restored == original
    assert restored.provenance.result_digest == original.provenance.result_digest


def test_component_contract_exposes_provenance_features_and_policy():
    result = fuse_signals(_input(), evaluated_at_utc=NOW)
    component = result.components["wallet"].to_dict()
    assert component["component_name"] == "wallet"
    assert component["status"] == "AVAILABLE"
    assert component["coverage"] == 1.0
    assert component["freshness"] == "FRESH"
    assert component["observed_at"] == NOW.replace("Z", ".000000Z")
    assert component["source_cutoff"] == NOW.replace("Z", ".000000Z")
    assert component["policy_version"] == "m3m3-signal-fusion-policy/v3"
    assert len(component["policy_digest"]) == 64
    assert component["feature_values"]["primary"]["kind"] == "score"
    assert component["source"] == ["fixture/v1"]
    assert component["effective_weight"] > 0


def test_fact_only_component_is_partial_not_missing_or_zero():
    facts = SignalNamespaceV1(facts={
        "observed_count": SignalValueV1.available(
            value=3, confidence=0.8, quality=1.0,
            observed_at_utc=NOW, source="fixture:fact/v1",
        ),
    })
    result = fuse_signals(
        _input(namespaces={"activity": facts}), evaluated_at_utc=NOW,
    )
    component = result.components["activity"]
    assert component.coverage_status == "PARTIAL"
    assert component.availability is SignalStatus.AVAILABLE
    assert component.score is None
    assert result.activity_score is None


def test_offline_replay_recalculates_exact_digest():
    fusion_input = _input()
    policy = SignalFusionPolicyV1()
    original = fuse_signals(fusion_input, evaluated_at_utc=NOW, policy=policy)
    replayed = replay_signal_fusion(
        fusion_input.to_dict(), evaluated_at_utc=NOW, policy_payload=policy.to_dict(),
    )
    assert replayed.provenance.input_digest == original.provenance.input_digest
    assert replayed.provenance.result_digest == original.provenance.result_digest


def test_missing_is_not_treated_as_neutral_half_score():
    result = fuse_signals(_input(namespaces={
        "wallet": SignalNamespaceV1(scores={"primary": SignalValueV1.missing()}),
    }), evaluated_at_utc=NOW)
    assert result.wallet_score is None
    assert result.wallet_score != 0.5


def test_missing_coverage_reduces_confidence_against_complete_input():
    complete = fuse_signals(_input(), evaluated_at_utc=NOW)
    incomplete = fuse_signals(_input(namespaces={
        "wallet": SignalNamespaceV1(scores={
            "known": _score(0.8), "missing": SignalValueV1.missing(),
        }),
    }), evaluated_at_utc=NOW)
    assert incomplete.aggregate_confidence < complete.aggregate_confidence
    assert incomplete.coverage_ratio < complete.coverage_ratio


def test_stale_signal_contributes_less_than_fresh_signal():
    policy = _policy(only={"wallet", "market"})
    fresh = fuse_signals(_input(namespaces={
        "wallet": _namespace(1.0), "market": _namespace(0.0),
    }), evaluated_at_utc=NOW, policy=policy)
    stale = fuse_signals(_input(namespaces={
        "wallet": _namespace(1.0), "market": _namespace(0.0, observed_at=OLD_MARKET),
    }), evaluated_at_utc=NOW, policy=policy)
    assert stale.aggregate_score > fresh.aggregate_score
    assert stale.aggregate_confidence < fresh.aggregate_confidence


def test_disabled_component_is_ignored_deterministically():
    policy = _policy(only={"wallet"})
    one = fuse_signals(_input(namespaces={"market": _namespace(0.0)}), evaluated_at_utc=NOW, policy=policy)
    two = fuse_signals(_input(namespaces={"market": _namespace(1.0)}), evaluated_at_utc=NOW, policy=policy)
    assert one.aggregate_score == two.aggregate_score == 0.8
    assert one.market_score is two.market_score is None
    assert one.components["market"].freshness_state == "DISABLED"


def test_not_applicable_component_is_excluded_from_coverage_and_required_missing():
    namespace = SignalNamespaceV1(scores={"primary": SignalValueV1.not_applicable()})
    result = fuse_signals(_input(namespaces={"migration": namespace}), evaluated_at_utc=NOW)
    assert result.migration_score is None
    assert result.components["migration"].availability is SignalStatus.NOT_APPLICABLE
    assert "migration" not in result.missing_required_signals


def test_available_facts_contribute_to_component_confidence_but_not_score():
    wallet = SignalNamespaceV1(
        facts={"accumulating": SignalValueV1.available(
            value=True, confidence=0.5, quality=1.0, observed_at_utc=NOW, source="wallet/v1"
        )},
        scores={"primary": _score(0.8)},
    )
    result = fuse_signals(_input(namespaces={"wallet": wallet}), evaluated_at_utc=NOW)
    assert result.wallet_score == 0.8
    assert result.components["wallet"].confidence == 0.75


def test_explicit_evaluation_time_prevents_wall_clock_dependence():
    fusion_input = _input()
    first = fuse_signals(fusion_input, evaluated_at_utc=NOW)
    second = fuse_signals(fusion_input, evaluated_at_utc=NOW)
    assert first.provenance.result_digest == second.provenance.result_digest
    assert first.identity.evaluated_at_utc == second.identity.evaluated_at_utc


def test_policy_uses_component_specific_freshness_thresholds():
    policy = SignalFusionPolicyV1()
    assert policy.components["market"].fresh_for_seconds < policy.components["holder"].fresh_for_seconds
    assert policy.components["activity"].stale_after_seconds < policy.components["developer"].stale_after_seconds


def test_future_signal_timestamp_is_invalid_fail_closed():
    future = "2026-10-14T12:00:01Z"
    result = fuse_signals(_input(namespaces={
        "lineage": _namespace(observed_at=future),
    }), evaluated_at_utc=NOW)
    assert result.lineage_score is None
    assert result.components["lineage"].availability is SignalStatus.INVALID
    assert "SIGNAL_INVALID:lineage.primary" in result.warnings
