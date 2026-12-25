# Architecture Navigation

Use [`../CURRENT_STATE.md`](../CURRENT_STATE.md) for the short operational truth. Documents in this directory include current contracts, target architecture, experiment records, and historical design snapshots; a versioned filename alone does not prove that a component is the active entry point.

## Current runtime and safety boundaries

- [`DATA_LIFECYCLE_AND_RETENTION.md`](./DATA_LIFECYCLE_AND_RETENTION.md)
- [`RUNTIME_SUPERVISOR_V1.md`](./RUNTIME_SUPERVISOR_V1.md)
- [`RUNTIME_CONTROL_V1.md`](./RUNTIME_CONTROL_V1.md)
- [`PROVIDER_INFRASTRUCTURE_V1.md`](./PROVIDER_INFRASTRUCTURE_V1.md)
- [`DASHBOARD.md`](./DASHBOARD.md)
- [`V6_7_1C_DURABLE_SIGNAL_MATERIALIZATION.md`](./V6_7_1C_DURABLE_SIGNAL_MATERIALIZATION.md)
- [`V6_7_2_FAST_DECISION_GATE.md`](./V6_7_2_FAST_DECISION_GATE.md)
- [`V6_7_3_REFLEX_RISK_GATE.md`](./V6_7_3_REFLEX_RISK_GATE.md)
- [`V6_7_4_SHADOW_DECISION_LEDGER.md`](./V6_7_4_SHADOW_DECISION_LEDGER.md)
- [`V6_8_1_SHADOW_DECISION_RUNTIME.md`](./V6_8_1_SHADOW_DECISION_RUNTIME.md)
- [`V6_8_1A_DURABLE_RUNTIME_INTAKE_BRIDGE.md`](./V6_8_1A_DURABLE_RUNTIME_INTAKE_BRIDGE.md)
- [`V6_8_2_OUTCOME_OBSERVATION.md`](./V6_8_2_OUTCOME_OBSERVATION.md)
- [`V6_8_3_CALIBRATION_DATASET.md`](./V6_8_3_CALIBRATION_DATASET.md)
- [`V6_8_3A_PROSPECTIVE_EVIDENCE_CAPTURE.md`](./V6_8_3A_PROSPECTIVE_EVIDENCE_CAPTURE.md)
- [`V6_8_3B_SOURCE_INDEPENDENCE.md`](./V6_8_3B_SOURCE_INDEPENDENCE.md)
- [`V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md`](./V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md) — campaign orchestrator: CLI, lifecycle, finalization and close evidence
- [`CALIBRATION_READINESS_AUTHORITY.md`](./CALIBRATION_READINESS_AUTHORITY.md)
- [`DEVELOPER_MEMORY_V1.md`](./DEVELOPER_MEMORY_V1.md)

These documents describe shadow/calibration behavior. They do not authorize transaction execution or signing.

## Wallet and chain intelligence

- [`WALLET_EVENT_PIPELINE_V1.md`](./WALLET_EVENT_PIPELINE_V1.md)
- [`WALLET_LINEAGE_PRODUCER_SCOPE_V1.md`](./WALLET_LINEAGE_PRODUCER_SCOPE_V1.md)
- [`CANONICAL_WALLET_TRADE_V1.md`](./CANONICAL_WALLET_TRADE_V1.md)
- [`WALLET_CANDIDATE_REGISTRY_V1.md`](./WALLET_CANDIDATE_REGISTRY_V1.md)
- [`WALLET_PERFORMANCE_PROFILE_V1.md`](./WALLET_PERFORMANCE_PROFILE_V1.md)
- [`WALLET_CAPITAL_FLOW_LEDGER_V1.md`](./WALLET_CAPITAL_FLOW_LEDGER_V1.md)
- [`DOWNSTREAM_TOKEN_FLOW_INTELLIGENCE_V1.md`](./DOWNSTREAM_TOKEN_FLOW_INTELLIGENCE_V1.md)
- [`SOLANA_TRANSACTION_EVIDENCE_V1.md`](./SOLANA_TRANSACTION_EVIDENCE_V1.md)
- [`ROBINHOOD_EVM_RECON_V1.md`](./ROBINHOOD_EVM_RECON_V1.md)
- [`EVM_TRANSACTION_CONTEXT_V1.md`](./EVM_TRANSACTION_CONTEXT_V1.md)
- [`EVM_SWAP_EVIDENCE_V1.md`](./EVM_SWAP_EVIDENCE_V1.md)

## Campaigns, experiments, and validation records

Files with `EXPERIMENT`, `ENDURANCE`, `SHADOW`, `REPLAY`, `PREWATCH`, or campaign-specific names record a bounded experiment or validation contract. They remain useful evidence but are not automatically the current operator runbook.

The Prewatch V2–V4 and Market Heartbeat V5 experiments (September 2026) ran on the pre-V6 shadow pipeline and were never closed; they are marked HISTORICAL.

## Long-form target architecture

[`MASTER_ARCHITECTURE.md`](./MASTER_ARCHITECTURE.md) is a historical target/design record accumulated over multiple phases, not updated since September 2026. Its early status tables and roadmap statements are historical context and may lag implemented capabilities. When it conflicts with the operational snapshot, use [`CURRENT_STATE.md`](../CURRENT_STATE.md) for current status and the relevant versioned contract for behavior.

Deployment concepts are in [`DEPLOYMENT_WEB_MOBILE.md`](./DEPLOYMENT_WEB_MOBILE.md). The optional systemd example is under `deploy/systemd/`; it is not required by the Python runtime.

## Product architecture

The official client/product canon is separate: [`docs/product/`](../product/README.md). Product documents define intended experience and read-only client boundaries; they do not change runtime, risk, readiness, or execution behavior.

- [`WALLET_VIEW_V1.md`](./WALLET_VIEW_V1.md): read-only view of the owner's GMGN-bound wallets (Android Wallet tab)
- [`TOKEN_LAB_V1.md`](./TOKEN_LAB_V1.md): on-demand shadow analysis of one Solana token (design contract, not implemented)
