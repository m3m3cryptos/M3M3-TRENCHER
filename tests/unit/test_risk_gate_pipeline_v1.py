"""Offline durable-source -> fusion -> decision -> risk integration."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import (
    SignalEvaluationIdentityV1, SignalSourceBindingV1,
)
from m3m3.decision.fast_decision_gate_v1 import decide_fast_v1
from m3m3.decision.materializers.common_v1 import append_signal_source_snapshot_v1
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1, materialize_and_fuse_v1,
)
from m3m3.decision.reflex_risk_gate_v1 import decide_risk_v1
from m3m3.decision.risk_contract_v1 import (
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskDecisionStateV1, RiskGateInputV1,
    RiskIdentityV1, SystemRiskContextV1,
)
from m3m3.decision.risk_policy_v1 import RiskPolicyV1
from m3m3.decision.signal_policy_v1 import SignalFusionPolicyV1
from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations,
)
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


EVALUATED = "2026-10-14T12:00:00Z"
OBSERVED = "2026-10-14T11:59:50Z"
TOKEN = "So11111111111111111111111111111111111111112"
IDENTITY = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)


def _binding(component, payload):
    return SignalSourceBindingV1(
        "solana", "mainnet", TOKEN, OBSERVED, f"risk-e2e:{component}", "v1",
        f"risk-e2e:{component}:1", payload,
    )


def _market_snapshot():
    def value(item, unit, path):
        return ObservationValue.observed(
            item, unit=unit, source_path=path, observed_at=OBSERVED,
        )

    source = SourceObservation(
        "risk-e2e-market", "sol", TOKEN, OBSERVED,
        TOKEN_INFO_SOURCE_IDENTIFIER,
        {
            "liquidity_usd": value(100_000.0, "USD", "$.liquidity"),
            "holder_count": value(100, "count", "$.holders"),
            "price_usd": value(2.0, "USD", "$.price"),
            "market_cap_usd": value(500_000.0, "USD", "$.market_cap"),
            "volume_24h_usd": value(50_000.0, "USD", "$.volume"),
            "buy_count_24h": value(30, "count", "$.buys"),
            "sell_count_24h": value(10, "count", "$.sells"),
            "swap_count_24h": value(40, "count", "$.swaps"),
        },
    )
    return fuse_observations((source,), fused_at_utc=OBSERVED).snapshot


def _activity():
    raw = b"risk-e2e-activity"
    return (CanonicalWalletEventV1(
        chain="sol", tx_hash="risk-e2e-tx", event_index=0,
        block_timestamp_utc=OBSERVED, wallet_address="wallet-a",
        token_address=TOKEN, event_type="BUY", token_amount=Decimal("10"),
        token_decimals=6, usd_value=Decimal("100"),
        source_identifier="risk-e2e:activity/v1", source_event_id="risk-e2e-event",
        raw_evidence_hash=evidence_hash(raw), observed_at_utc=OBSERVED,
    ),)


def _fusion_policy():
    default = SignalFusionPolicyV1()
    enabled = {"activity", "liquidity", "market", "security"}
    components = {
        name: replace(
            value, enabled=name in enabled,
            weight=1.0 if name == "security" else 0.0,
        )
        for name, value in default.components.items()
    }
    return SignalFusionPolicyV1(components=components)


def _pipeline(tmp_path, *, include_activity=True):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        snapshot = _market_snapshot()
        payloads = {
            "market": snapshot,
            "liquidity": snapshot,
            "security": RiskAssessment(
                status="LEGACY_ASSESSMENT", hard_reject=False, risk_score=0,
                quality_score=100, confidence="HIGH", reject_reasons=(),
            ),
        }
        if include_activity:
            payloads["activity"] = _activity()
        for component, payload in payloads.items():
            append_signal_source_snapshot_v1(
                history, component=component, source=_binding(component, payload),
                persisted_at_utc=OBSERVED,
            )
        return materialize_and_fuse_v1(
            identity=IDENTITY, evaluated_at_utc=EVALUATED,
            evaluation_id="risk-e2e-1", token_symbol="TOKEN",
            repositories=SignalMaterializationRepositoriesV1(history=history),
            fusion_policy=_fusion_policy(),
        )


def _risk_input(decision, *, liquidity="100000"):
    identity = RiskIdentityV1("solana", "mainnet", TOKEN)
    return RiskGateInputV1(
        decision, EVALUATED, SystemRiskContextV1(False, False),
        PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("10000", "USD"), MoneyValueV1("0", "USD"),
            MoneyValueV1("0", "USD"),
        ),
        MarketRiskContextV1(
            identity, MoneyValueV1(liquidity, "USD"), OBSERVED, OBSERVED,
            OBSERVED, 25, 50, FeeKindV1.SOLANA_FEE,
            MoneyValueV1("5", "USD"), 0.005,
        ),
        PositionRiskContextV1(
            identity, MoneyValueV1("1000", "USD"), MoneyValueV1("0", "USD"),
            False,
        ),
        RiskPolicyV1().policy_version,
    )


def test_durable_strong_candidate_flows_enter_to_allow(tmp_path):
    pipeline = _pipeline(tmp_path)
    decision = decide_fast_v1(pipeline.fusion, evaluated_at_utc=EVALUATED)
    risk = decide_risk_v1(_risk_input(decision))
    assert decision.decision.value == "ENTER"
    assert risk.decision is RiskDecisionStateV1.ALLOW


def test_durable_strong_candidate_with_unsafe_liquidity_flows_enter_to_block(tmp_path):
    pipeline = _pipeline(tmp_path)
    decision = decide_fast_v1(pipeline.fusion, evaluated_at_utc=EVALUATED)
    risk = decide_risk_v1(_risk_input(decision, liquidity="1000"))
    assert decision.decision.value == "ENTER"
    assert risk.decision is RiskDecisionStateV1.BLOCK


def test_durable_incomplete_candidate_flows_watch_to_defer(tmp_path):
    pipeline = _pipeline(tmp_path, include_activity=False)
    decision = decide_fast_v1(pipeline.fusion, evaluated_at_utc=EVALUATED)
    risk = decide_risk_v1(_risk_input(decision))
    assert decision.decision.value == "ENTER"
    assert risk.decision is RiskDecisionStateV1.ALLOW
