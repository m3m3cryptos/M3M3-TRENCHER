"""Typed, deterministic decision-boundary contracts.

V6.7.1 stops at signal fusion. Trading decisions intentionally do not live
in this package.
"""

from .signal_contract_v1 import (
    SignalComponentResultV1,
    SignalFusionInputV1,
    SignalFusionProvenanceV1,
    SignalFusionResultIdentityV1,
    SignalFusionResultV1,
    SignalNamespaceV1,
    SignalStatus,
    SignalValueV1,
)
from .signal_fusion_v1 import fuse_signals, replay_signal_fusion
from .decision_contract_v1 import (
    DecisionInputErrorV1, DecisionInputV1, DecisionReasonCodeV1,
    DecisionRiskFlagV1, DecisionStateV1, DecisionV1,
)
from .decision_policy_v1 import DecisionPolicyErrorV1, DecisionPolicyV1
from .fast_decision_gate_v1 import decide_fast_v1, replay_decision_v1
from .reflex_risk_gate_v1 import decide_risk_v1, replay_risk_decision_v1
from .risk_contract_v1 import (
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskContextStatusV1, RiskDecisionStateV1, RiskDecisionV1,
    RiskGateInputV1, RiskIdentityV1, RiskInputErrorV1, RiskMetricsV1,
    RiskMissingFieldV1, RiskReflexCodeV1, RiskWarningCodeV1, SystemRiskContextV1,
)
from .risk_policy_v1 import RiskPolicyErrorV1, RiskPolicyV1
from .materializers.signal_materialization_v1 import (
    MaterializeAndFuseResultV1,
    SignalMaterializationRepositoriesV1,
    SignalMaterializationResultV1,
    materialize_and_fuse_v1,
    materialize_signal_sources_v1,
)
from .signal_policy_v1 import (
    COMPONENT_NAMES,
    ComponentFusionPolicyV1,
    SignalFusionPolicyV1,
)
from .source_binding_v1 import (
    SignalBindingResultV1,
    SignalSourceSetV1,
    bind_signal_sources_v1,
    build_signal_fusion_input_v1,
)
from .shadow_decision_ledger_contract_v1 import (
    ShadowDecisionLedgerContentV1, ShadowDecisionLedgerContradictionCodeV1,
    ShadowDecisionLedgerContradictionV1, ShadowDecisionLedgerEntryV1,
    ShadowDecisionLedgerVerificationCodeV1,
    ShadowDecisionLedgerVerificationStatusV1, ShadowDecisionLedgerVerificationV1,
    ShadowDecisionReplayReportV1, ShadowDecisionReplayStatusV1,
    build_shadow_decision_ledger_content_v1,
)
from .shadow_decision_pipeline_v1 import (
    ShadowDecisionPipelineResultV1, evaluate_and_record_shadow_v1,
    replay_shadow_decision_entry_v1,
)
from .calibration_dataset_contract_v1 import (
    CalibrationDatasetAuditStatusV1, CalibrationDatasetBuildPolicyV1,
    CalibrationDatasetContradictionCodeV1, CalibrationDatasetContradictionV1,
    CalibrationDatasetRowV1, CalibrationSourceStatusV1,
)
from .calibration_dataset_v1 import (
    audit_calibration_dataset_v1, build_calibration_dataset_row_v1,
    calibration_dataset_quality_report_v1, resolve_non_superseded_outcome_v1,
)
from .prospective_evidence_contract_v1 import (
    CalibrationReadinessPolicyV1, ProspectiveCapturePolicyV1,
    ProspectiveCaptureStateV1, ProspectiveCaptureWarningCodeV1,
    prospective_capture_task_id_v1,
)

__all__ = [
    "COMPONENT_NAMES", "ComponentFusionPolicyV1", "SignalComponentResultV1",
    "SignalFusionInputV1", "SignalFusionPolicyV1", "SignalFusionProvenanceV1",
    "SignalFusionResultIdentityV1", "SignalFusionResultV1", "SignalNamespaceV1",
    "SignalStatus", "SignalValueV1", "fuse_signals", "replay_signal_fusion",
    "SignalBindingResultV1", "SignalSourceSetV1", "bind_signal_sources_v1",
    "build_signal_fusion_input_v1", "MaterializeAndFuseResultV1",
    "SignalMaterializationRepositoriesV1", "SignalMaterializationResultV1",
    "materialize_and_fuse_v1", "materialize_signal_sources_v1",
    "DecisionInputErrorV1", "DecisionInputV1", "DecisionPolicyErrorV1",
    "DecisionPolicyV1", "DecisionReasonCodeV1", "DecisionRiskFlagV1",
    "DecisionStateV1", "DecisionV1", "decide_fast_v1", "replay_decision_v1",
    "FeeKindV1", "MarketRiskContextV1", "MoneyValueV1",
    "PortfolioRiskContextV1", "PositionRiskContextV1", "RiskContextStatusV1",
    "RiskDecisionStateV1",
    "RiskDecisionV1", "RiskGateInputV1", "RiskIdentityV1", "RiskInputErrorV1",
    "RiskMetricsV1", "RiskMissingFieldV1", "RiskPolicyErrorV1", "RiskPolicyV1", "RiskReflexCodeV1",
    "RiskWarningCodeV1", "SystemRiskContextV1", "decide_risk_v1",
    "replay_risk_decision_v1",
    "ShadowDecisionLedgerContentV1", "ShadowDecisionLedgerContradictionCodeV1",
    "ShadowDecisionLedgerContradictionV1", "ShadowDecisionLedgerEntryV1",
    "ShadowDecisionLedgerVerificationCodeV1",
    "ShadowDecisionLedgerVerificationStatusV1", "ShadowDecisionLedgerVerificationV1",
    "ShadowDecisionReplayReportV1", "ShadowDecisionReplayStatusV1",
    "ShadowDecisionPipelineResultV1", "build_shadow_decision_ledger_content_v1",
    "evaluate_and_record_shadow_v1", "replay_shadow_decision_entry_v1",
    "CalibrationDatasetAuditStatusV1", "CalibrationDatasetBuildPolicyV1",
    "CalibrationDatasetContradictionCodeV1", "CalibrationDatasetContradictionV1",
    "CalibrationDatasetRowV1", "CalibrationSourceStatusV1",
    "audit_calibration_dataset_v1", "build_calibration_dataset_row_v1",
    "calibration_dataset_quality_report_v1", "resolve_non_superseded_outcome_v1",
    "CalibrationReadinessPolicyV1", "ProspectiveCapturePolicyV1",
    "ProspectiveCaptureStateV1", "ProspectiveCaptureWarningCodeV1",
    "prospective_capture_task_id_v1",
]
