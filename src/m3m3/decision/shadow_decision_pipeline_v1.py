"""Offline materialize -> decide -> risk -> shadow-ledger orchestration."""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1

from .adapters.common_v1 import SignalEvaluationIdentityV1
from .decision_contract_v1 import DecisionV1
from .decision_policy_v1 import DecisionPolicyV1
from .fast_decision_gate_v1 import decide_fast_v1
from .materializers.signal_materialization_v1 import (
    MaterializeAndFuseResultV1, SignalMaterializationRepositoriesV1,
    materialize_and_fuse_v1,
)
from .reflex_risk_gate_v1 import decide_risk_v1
from .risk_contract_v1 import (
    MarketRiskContextV1, PortfolioRiskContextV1, PositionRiskContextV1,
    RiskDecisionV1, RiskGateInputV1, SystemRiskContextV1,
)
from .risk_policy_v1 import RiskPolicyV1
from .shadow_decision_ledger_contract_v1 import (
    ShadowDecisionLedgerEntryV1, ShadowDecisionReplayReportV1,
    ShadowDecisionReplayStatusV1, build_shadow_decision_ledger_content_v1,
)
from .signal_policy_v1 import SignalFusionPolicyV1


@dataclass(frozen=True)
class ShadowDecisionPipelineResultV1:
    materialize_and_fuse: MaterializeAndFuseResultV1
    decision: DecisionV1
    risk_input: RiskGateInputV1
    risk_decision: RiskDecisionV1
    ledger_entry: ShadowDecisionLedgerEntryV1

    @property
    def materialization(self):
        return self.materialize_and_fuse.materialization

    @property
    def fusion(self):
        return self.materialize_and_fuse.fusion


@dataclass(frozen=True)
class ShadowDecisionEvaluationV1:
    materialize_and_fuse: MaterializeAndFuseResultV1
    decision: DecisionV1
    risk_input: RiskGateInputV1
    risk_decision: RiskDecisionV1


def _evaluate_shadow_v1(
    *, identity: SignalEvaluationIdentityV1, evaluated_at_utc: str,
    evaluation_id: str, repositories: SignalMaterializationRepositoriesV1,
    system: SystemRiskContextV1, portfolio: PortfolioRiskContextV1,
    market: MarketRiskContextV1, position: PositionRiskContextV1,
    token_symbol: str | None, fusion_policy: SignalFusionPolicyV1,
    decision_policy: DecisionPolicyV1, risk_policy: RiskPolicyV1,
) -> ShadowDecisionEvaluationV1:
    if system.execution_enabled:
        raise ValueError("shadow decision evaluation requires execution_enabled=false")
    pipeline = materialize_and_fuse_v1(
        identity=identity, evaluated_at_utc=evaluated_at_utc,
        evaluation_id=evaluation_id, token_symbol=token_symbol,
        repositories=repositories, fusion_policy=fusion_policy,
    )
    decision = decide_fast_v1(
        pipeline.fusion, evaluated_at_utc=evaluated_at_utc, policy=decision_policy,
    )
    risk_input = RiskGateInputV1(
        decision, evaluated_at_utc, system, portfolio, market, position,
        risk_policy.policy_version,
    )
    risk_decision = decide_risk_v1(risk_input, policy=risk_policy)
    return ShadowDecisionEvaluationV1(pipeline, decision, risk_input, risk_decision)


def evaluate_and_record_shadow_v1(
    *, identity: SignalEvaluationIdentityV1, evaluated_at_utc: str,
    evaluation_id: str, repositories: SignalMaterializationRepositoriesV1,
    system: SystemRiskContextV1, portfolio: PortfolioRiskContextV1,
    market: MarketRiskContextV1, position: PositionRiskContextV1,
    ledger: ShadowDecisionLedgerStoreV1, created_at_utc: str,
    token_symbol: str | None = None,
    fusion_policy: SignalFusionPolicyV1 = SignalFusionPolicyV1(),
    decision_policy: DecisionPolicyV1 = DecisionPolicyV1(),
    risk_policy: RiskPolicyV1 = RiskPolicyV1(),
    causal_parent_ids: tuple[str, ...] = (),
    _failpoint: str | None = None,
) -> ShadowDecisionPipelineResultV1:
    """Run the complete deterministic pipeline; the ledger is the only write."""
    evaluated = _evaluate_shadow_v1(
        identity=identity, evaluated_at_utc=evaluated_at_utc,
        evaluation_id=evaluation_id, repositories=repositories,
        system=system, portfolio=portfolio, market=market, position=position,
        token_symbol=token_symbol, fusion_policy=fusion_policy,
        decision_policy=decision_policy, risk_policy=risk_policy,
    )
    content = build_shadow_decision_ledger_content_v1(
        materialization=evaluated.materialize_and_fuse.materialization,
        fusion_input=evaluated.materialize_and_fuse.binding.fusion_input,
        fusion_result=evaluated.materialize_and_fuse.fusion,
        decision=evaluated.decision, risk_input=evaluated.risk_input,
        risk_decision=evaluated.risk_decision,
        risk_policy_digest=risk_policy.policy_digest,
        causal_parent_ids=causal_parent_ids,
    )
    entry = ledger.append(content, created_at_utc=created_at_utc, _failpoint=_failpoint)
    return ShadowDecisionPipelineResultV1(
        evaluated.materialize_and_fuse, evaluated.decision, evaluated.risk_input,
        evaluated.risk_decision, entry,
    )


def replay_shadow_decision_entry_v1(
    entry: ShadowDecisionLedgerEntryV1, *,
    repositories: SignalMaterializationRepositoriesV1 | None,
    system: SystemRiskContextV1, portfolio: PortfolioRiskContextV1,
    market: MarketRiskContextV1, position: PositionRiskContextV1,
    token_symbol: str | None = None,
    fusion_policy: SignalFusionPolicyV1 = SignalFusionPolicyV1(),
    decision_policy: DecisionPolicyV1 = DecisionPolicyV1(),
    risk_policy: RiskPolicyV1 = RiskPolicyV1(),
    ledger: ShadowDecisionLedgerStoreV1 | None = None,
) -> ShadowDecisionReplayReportV1:
    """Recalculate a stored evaluation from durable inputs without appending."""
    expected = {
        "materialization": entry.content.materialization_digest,
        "fusion_input": entry.content.fusion_input_digest,
        "fusion_result": entry.content.fusion_result_digest,
        "decision": entry.content.decision_digest,
        "risk_input": entry.content.risk_input_digest,
        "risk_policy": entry.content.risk_policy_digest,
        "risk_decision": entry.content.risk_decision_digest,
    }
    if repositories is None:
        report = ShadowDecisionReplayReportV1(
            ShadowDecisionReplayStatusV1.MISSING_INPUT, entry.ledger_entry_id,
            expected, {}, (), ("DURABLE_REPOSITORIES_UNAVAILABLE",),
        )
        if ledger is not None:
            ledger.record_replay_status(report.status)
        return report
    try:
        evaluated = _evaluate_shadow_v1(
            identity=SignalEvaluationIdentityV1(
                entry.content.chain, entry.content.network, entry.content.token_address,
            ),
            evaluated_at_utc=entry.content.evaluated_at_utc,
            evaluation_id=entry.content.evaluation_id, repositories=repositories,
            system=system, portfolio=portfolio, market=market, position=position,
            token_symbol=token_symbol, fusion_policy=fusion_policy,
            decision_policy=decision_policy, risk_policy=risk_policy,
        )
    except (KeyError, OSError, TypeError, ValueError):
        report = ShadowDecisionReplayReportV1(
            ShadowDecisionReplayStatusV1.MISSING_INPUT, entry.ledger_entry_id,
            expected, {}, (), ("DURABLE_PIPELINE_INPUT_UNAVAILABLE",),
        )
        if ledger is not None:
            ledger.record_replay_status(report.status)
        return report
    actual = {
        "materialization": evaluated.materialize_and_fuse.materialization.materialization_digest,
        "fusion_input": evaluated.materialize_and_fuse.binding.fusion_input.input_digest,
        "fusion_result": evaluated.materialize_and_fuse.fusion.provenance.result_digest,
        "decision": evaluated.decision.decision_digest,
        "risk_input": evaluated.risk_input.input_digest,
        "risk_policy": risk_policy.policy_digest,
        "risk_decision": evaluated.risk_decision.risk_decision_digest,
    }
    divergent = tuple(sorted(name for name in expected if expected[name] != actual[name]))
    status = (
        ShadowDecisionReplayStatusV1.MATCH
        if not divergent else ShadowDecisionReplayStatusV1.DIVERGED
    )
    report = ShadowDecisionReplayReportV1(
        status, entry.ledger_entry_id, expected, actual, divergent, (),
    )
    if ledger is not None:
        ledger.record_replay_status(report.status)
    return report


__all__ = [
    "ShadowDecisionEvaluationV1", "ShadowDecisionPipelineResultV1",
    "evaluate_and_record_shadow_v1", "replay_shadow_decision_entry_v1",
]
