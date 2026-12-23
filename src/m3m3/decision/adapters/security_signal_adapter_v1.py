"""Bind deterministic legacy risk outputs as facts and positive security quality."""
from __future__ import annotations

from typing import Mapping

from m3m3.decision.signal_contract_v1 import SignalNamespaceV1, SignalValueV1
from m3m3.risk.contracts import RiskAssessment

from .common_v1 import (
    PreparedSignalSourceV1, SignalAdapterPolicyV1, SignalEvaluationIdentityV1,
    SignalSourceBindingV1, finite_number, invalid_namespace, prepare_source, source_signal,
)


SECURITY_ADAPTER_POLICY_V1 = SignalAdapterPolicyV1(
    "m3m3-security-signal-adapter/v1", stale_after_seconds=3600,
)
CONFIDENCE = {"HIGH": 0.90, "MEDIUM": 0.75, "LOW": 0.60}


def adapt_security_signals_v1(
    source: SignalSourceBindingV1 | None, *, identity: SignalEvaluationIdentityV1,
    evaluated_at_utc: str, policy: SignalAdapterPolicyV1 = SECURITY_ADAPTER_POLICY_V1,
) -> SignalNamespaceV1:
    prepared = prepare_source(
        source, identity=identity, evaluated_at_utc=evaluated_at_utc,
        policy=policy, component="security",
    )
    if not isinstance(prepared, PreparedSignalSourceV1):
        return prepared
    risk = prepared.binding.payload
    if isinstance(risk, Mapping):
        chain = str(risk.get("chain", "")).lower()
        if chain != identity.chain or chain != "solana":
            return invalid_namespace("security", source=prepared.source_reference)
        required = {
            "token_program", "mint_authority_disabled",
            "freeze_authority_disabled", "is_initialized", "decimals",
        }
        if not required <= set(risk):
            return invalid_namespace("security", source=prepared.source_reference)
        try:
            if not isinstance(risk["token_program"], str) or not risk["token_program"].strip():
                raise ValueError("token program required")
            if any(type(risk[name]) is not bool for name in (
                "mint_authority_disabled", "freeze_authority_disabled", "is_initialized",
            )):
                raise ValueError("Solana authority checks must be booleans")
            decimals = risk["decimals"]
            if type(decimals) is not int or not 0 <= decimals <= 255:
                raise ValueError("invalid Solana mint decimals")
        except (TypeError, ValueError):
            return invalid_namespace("security", source=prepared.source_reference)
        facts = {
            "solana_token_program": source_signal(
                prepared, value=risk["token_program"],
                confidence=policy.direct_confidence, quality=policy.canonical_quality,
            ),
            "solana_mint_authority_disabled": source_signal(
                prepared, value=risk["mint_authority_disabled"],
                confidence=policy.direct_confidence, quality=policy.canonical_quality,
            ),
            "solana_freeze_authority_disabled": source_signal(
                prepared, value=risk["freeze_authority_disabled"],
                confidence=policy.direct_confidence, quality=policy.canonical_quality,
            ),
            "solana_mint_initialized": source_signal(
                prepared, value=risk["is_initialized"],
                confidence=policy.direct_confidence, quality=policy.canonical_quality,
            ),
            "solana_mint_decimals": source_signal(
                prepared, value=decimals,
                confidence=policy.direct_confidence, quality=policy.canonical_quality,
            ),
        }
        # Acquisition exposes facts only.  A security score remains absent
        # until a separately reviewed, chain-specific scoring policy exists.
        return SignalNamespaceV1(
            facts=facts, scores={"security_score": SignalValueV1.missing()},
        )
    if not isinstance(risk, RiskAssessment):
        return invalid_namespace("security", source=prepared.source_reference)
    if type(risk.hard_reject) is not bool or any(
            not isinstance(reason, str) or not reason.strip() or reason != reason.strip()
            for reason in risk.reject_reasons):
        return invalid_namespace("security", source=prepared.source_reference)
    try:
        risk_score = None if risk.risk_score is None else finite_number(risk.risk_score, "risk_score")
        quality_score = None if risk.quality_score is None else finite_number(risk.quality_score, "quality_score")
        if risk_score is not None and not 0 <= risk_score <= 100:
            raise ValueError("risk_score outside 0..100")
        if quality_score is not None and not 0 <= quality_score <= 100:
            raise ValueError("quality_score outside 0..100")
    except ValueError:
        return invalid_namespace("security", source=prepared.source_reference)
    confidence = CONFIDENCE.get(str(risk.confidence or "").upper(), policy.heuristic_confidence)
    quality = policy.partial_quality if quality_score is None else quality_score / 100.0
    facts = {
        "legacy_hard_risk": source_signal(prepared, value=risk.hard_reject,
                                          confidence=confidence, quality=quality),
        "legacy_risk_score_0_100": (source_signal(
            prepared, value=risk_score, confidence=confidence, quality=quality,
        ) if risk_score is not None else SignalValueV1.missing()),
        "legacy_quality_score_0_100": (source_signal(
            prepared, value=quality_score, confidence=confidence, quality=quality,
        ) if quality_score is not None else SignalValueV1.missing()),
    }
    scores = {
        "security_score": (source_signal(
            prepared, normalized_score=1.0 - risk_score / 100.0,
            confidence=confidence, quality=quality,
        ) if risk_score is not None else SignalValueV1.missing())
    }
    hard_flags = tuple(sorted({f"legacy_risk:{reason}" for reason in risk.reject_reasons}))
    return SignalNamespaceV1(facts=facts, scores=scores, hard_negative_flags=hard_flags)


__all__ = ["SECURITY_ADAPTER_POLICY_V1", "adapt_security_signals_v1"]
