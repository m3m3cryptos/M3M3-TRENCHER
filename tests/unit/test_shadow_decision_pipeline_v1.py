from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import SignalEvaluationIdentityV1, SignalSourceBindingV1
from m3m3.decision.decision_policy_v1 import DecisionPolicyV1
from m3m3.decision.materializers.common_v1 import append_signal_source_snapshot_v1
from m3m3.decision.materializers.signal_materialization_v1 import SignalMaterializationRepositoriesV1
from m3m3.decision.risk_contract_v1 import (
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskDecisionStateV1, RiskIdentityV1,
    SystemRiskContextV1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import ShadowDecisionReplayStatusV1
from m3m3.decision.shadow_decision_pipeline_v1 import (
    evaluate_and_record_shadow_v1, replay_shadow_decision_entry_v1,
)
from m3m3.decision.signal_policy_v1 import SignalFusionPolicyV1
from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash
from m3m3.fusion.v1 import TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


EVALUATED = "2026-10-14T12:00:00Z"
OBSERVED = "2026-10-14T11:59:50Z"
FUTURE = "2026-10-14T12:01:00Z"
TOKEN = "So11111111111111111111111111111111111111112"
IDENTITY = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)


def _binding(component, payload, observed=OBSERVED):
    return SignalSourceBindingV1(
        "solana", "mainnet", TOKEN, observed, f"ledger:{component}", "v1",
        f"ledger:{component}:{observed}", payload,
    )


def _market_snapshot(observed=OBSERVED):
    def value(item, unit, path):
        return ObservationValue.observed(item, unit=unit, source_path=path, observed_at=observed)

    source = SourceObservation(
        f"ledger-market-{observed}", "sol", TOKEN, observed,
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
    return fuse_observations((source,), fused_at_utc=observed).snapshot


def _activity(observed=OBSERVED):
    raw = f"ledger-activity-{observed}".encode()
    return (CanonicalWalletEventV1(
        chain="sol", tx_hash=f"ledger-tx-{observed}", event_index=0,
        block_timestamp_utc=observed, wallet_address="wallet-a",
        token_address=TOKEN, event_type="BUY", token_amount=Decimal("10"),
        token_decimals=6, usd_value=Decimal("100"),
        source_identifier="ledger:activity/v1", source_event_id=f"event-{observed}",
        raw_evidence_hash=evidence_hash(raw), observed_at_utc=observed,
    ),)


def _fusion_policy():
    default = SignalFusionPolicyV1()
    enabled = {"activity", "liquidity", "market", "security"}
    return SignalFusionPolicyV1(components={
        name: replace(value, enabled=name in enabled, weight=1.0 if name == "security" else 0.0)
        for name, value in default.components.items()
    })


def _contexts(*, liquidity="100000"):
    identity = RiskIdentityV1("solana", "mainnet", TOKEN)
    return {
        "system": SystemRiskContextV1(False, False),
        "portfolio": PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("10000", "USD"), MoneyValueV1("0", "USD"),
            MoneyValueV1("0", "USD"),
        ),
        "market": MarketRiskContextV1(
            identity, MoneyValueV1(liquidity, "USD"), OBSERVED, OBSERVED, OBSERVED,
            25, 50, FeeKindV1.SOLANA_FEE, MoneyValueV1("5", "USD"), 0.005,
        ),
        "position": PositionRiskContextV1(
            identity, MoneyValueV1("1000", "USD"), MoneyValueV1("0", "USD"), False,
        ),
    }


def _populate(history, *, activity=True, unsafe=False):
    payloads = {
        "market": _market_snapshot(), "liquidity": _market_snapshot(),
        "security": RiskAssessment(
            status="LEGACY_ASSESSMENT", hard_reject=unsafe,
            risk_score=100 if unsafe else 0, quality_score=0 if unsafe else 100,
            confidence="HIGH", reject_reasons=("authority_hazard",) if unsafe else (),
        ),
    }
    if activity:
        payloads["activity"] = _activity()
    for component, payload in payloads.items():
        append_signal_source_snapshot_v1(
            history, component=component, source=_binding(component, payload),
            persisted_at_utc=OBSERVED,
        )


def _record(history, ledger, *, evaluation="ledger-eval-1", liquidity="100000", **kwargs):
    return evaluate_and_record_shadow_v1(
        identity=IDENTITY, evaluated_at_utc=EVALUATED, evaluation_id=evaluation,
        repositories=SignalMaterializationRepositoriesV1(history=history),
        ledger=ledger, created_at_utc=EVALUATED, token_symbol="TOKEN",
        fusion_policy=_fusion_policy(), **_contexts(liquidity=liquidity), **kwargs,
    )


@pytest.mark.parametrize(("activity", "unsafe", "liquidity", "analytical", "risk"), [
    (True, False, "100000", "ENTER", "ALLOW"),
    (True, False, "1000", "ENTER", "BLOCK"),
    (False, False, "100000", "ENTER", "ALLOW"),
    (True, True, "100000", "REJECT", "BLOCK"),
])
def test_four_offline_scenarios_are_recorded_and_chain_valid(
    tmp_path, activity, unsafe, liquidity, analytical, risk,
):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, activity=activity, unsafe=unsafe)
        with ShadowDecisionLedgerStoreV1(tmp_path / "ledger.sqlite3") as ledger:
            result = _record(history, ledger, liquidity=liquidity)
            assert result.decision.decision.value == analytical
            assert result.risk_decision.decision.value == risk
            assert result.ledger_entry.content.shadow_only is True
            assert not any(hasattr(result, name) for name in ("order", "quote", "swap", "position"))
            assert ledger.verify().status.value == "VALID"


def test_full_pipeline_is_idempotent_and_replay_matches(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history)
        repositories = SignalMaterializationRepositoriesV1(history=history)
        with ShadowDecisionLedgerStoreV1(tmp_path / "ledger.sqlite3") as ledger:
            first = _record(history, ledger)
            second = _record(history, ledger)
            assert first.materialization.materialization_digest == second.materialization.materialization_digest
            assert first.fusion.provenance.result_digest == second.fusion.provenance.result_digest
            assert first.decision.decision_digest == second.decision.decision_digest
            assert first.risk_decision.risk_decision_digest == second.risk_decision.risk_decision_digest
            assert first.ledger_entry == second.ledger_entry and ledger.entries_total == 1
            report = replay_shadow_decision_entry_v1(
                first.ledger_entry, repositories=repositories, token_symbol="TOKEN",
                fusion_policy=_fusion_policy(), ledger=ledger, **_contexts(),
            )
            assert report.status is ShadowDecisionReplayStatusV1.MATCH
            assert ledger.metrics()["replay_matches"] == 1


def test_future_insert_cannot_change_historical_entry_and_later_evaluation_is_new(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history)
        with ShadowDecisionLedgerStoreV1(tmp_path / "ledger.sqlite3") as ledger:
            before = _record(history, ledger)
            append_signal_source_snapshot_v1(
                history, component="activity", source=_binding(
                    "activity", _activity(FUTURE), FUTURE,
                ), persisted_at_utc=FUTURE,
            )
            after = _record(history, ledger)
            assert after.ledger_entry == before.ledger_entry
            later = evaluate_and_record_shadow_v1(
                identity=IDENTITY, evaluated_at_utc=FUTURE,
                evaluation_id="ledger-eval-2",
                repositories=SignalMaterializationRepositoriesV1(history=history),
                ledger=ledger, created_at_utc=FUTURE, token_symbol="TOKEN",
                fusion_policy=_fusion_policy(), **_contexts(),
            )
            assert later.ledger_entry.ledger_entry_id != before.ledger_entry.ledger_entry_id
            assert ledger.entries_total == 2


def test_policy_change_produces_distinct_entry_and_wrong_policy_replay_diverges(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history)
        repositories = SignalMaterializationRepositoriesV1(history=history)
        with ShadowDecisionLedgerStoreV1(tmp_path / "ledger.sqlite3") as ledger:
            first = _record(history, ledger)
            changed_policy = replace(
                DecisionPolicyV1(), policy_version="m3m3-fast-decision-policy/test-v2",
                enter_score_threshold=0.95,
            )
            changed = _record(history, ledger, decision_policy=changed_policy)
            assert changed.ledger_entry.ledger_entry_id != first.ledger_entry.ledger_entry_id
            assert ledger.entries_total == 2
            report = replay_shadow_decision_entry_v1(
                first.ledger_entry, repositories=repositories, token_symbol="TOKEN",
                fusion_policy=_fusion_policy(), decision_policy=changed_policy,
                **_contexts(),
            )
            assert report.status is ShadowDecisionReplayStatusV1.DIVERGED
            assert {"decision", "risk_input", "risk_decision"} <= set(report.divergent_stages)


def test_replay_missing_input_is_distinct_from_divergence(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history)
        with ShadowDecisionLedgerStoreV1(tmp_path / "ledger.sqlite3") as ledger:
            entry = _record(history, ledger).ledger_entry
            report = replay_shadow_decision_entry_v1(
                entry, repositories=None, token_symbol="TOKEN",
                fusion_policy=_fusion_policy(), **_contexts(),
            )
            assert report.status is ShadowDecisionReplayStatusV1.MISSING_INPUT
            assert report.missing_inputs == ("DURABLE_REPOSITORIES_UNAVAILABLE",)


def test_restart_preserves_entry_and_exact_replay(tmp_path):
    history_path = tmp_path / "history.sqlite3"
    ledger_path = tmp_path / "ledger.sqlite3"
    with SignalSourceHistoryStoreV1(history_path) as history:
        _populate(history)
        with ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
            original = _record(history, ledger).ledger_entry
    with SignalSourceHistoryStoreV1(history_path) as history, ShadowDecisionLedgerStoreV1(ledger_path) as ledger:
        assert ledger.get_by_entry_id(original.ledger_entry_id) == original
        replay = replay_shadow_decision_entry_v1(
            original, repositories=SignalMaterializationRepositoriesV1(history=history),
            token_symbol="TOKEN", fusion_policy=_fusion_policy(), **_contexts(),
        )
        assert replay.status is ShadowDecisionReplayStatusV1.MATCH
        assert _record(history, ledger).ledger_entry == original


def test_execution_enabled_is_rejected_before_ledger_write(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history)
        contexts = _contexts()
        contexts["system"] = SystemRiskContextV1(False, True)
        with ShadowDecisionLedgerStoreV1(tmp_path / "ledger.sqlite3") as ledger:
            with pytest.raises(ValueError, match="execution_enabled=false"):
                evaluate_and_record_shadow_v1(
                    identity=IDENTITY, evaluated_at_utc=EVALUATED,
                    evaluation_id="ledger-eval-1",
                    repositories=SignalMaterializationRepositoriesV1(history=history),
                    ledger=ledger, created_at_utc=EVALUATED,
                    fusion_policy=_fusion_policy(), **contexts,
                )
            assert ledger.entries_total == 0
