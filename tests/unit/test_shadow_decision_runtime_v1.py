from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import json

import pytest

from m3m3.campaign.shadow_decision_runtime_v1 import (
    DecisionTriggerSourceSnapshotV1, ShadowDecisionHealthMonitorV1,
    ShadowDecisionRiskContextsV1,
    ShadowDecisionRuntimeConfigV1, ShadowDecisionRuntimeV1,
    _JsonRiskContextProviderV1,
    assert_no_forbidden_execution_capability_v1,
    replay_shadow_decision_runtime_v1,
    snapshot_shadow_decision_runtime_for_replay_v1,
)
from m3m3.campaign.prospective_decision_drain_v1 import FinalTriggerFrontierV1
from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import SignalSourceBindingV1
from m3m3.decision.decision_policy_v1 import DecisionPolicyV1
from m3m3.decision.materializers.common_v1 import append_signal_source_snapshot_v1
from m3m3.decision.materializers.signal_materialization_v1 import SignalMaterializationRepositoriesV1
from m3m3.decision.risk_contract_v1 import (
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskContextStatusV1, RiskIdentityV1,
    RiskMissingFieldV1, SystemRiskContextV1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    ShadowDecisionLedgerContradictionCodeV1, ShadowDecisionLedgerContradictionV1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionFailureCodeV1, ShadowDecisionHealthWarningCodeV1,
    ShadowDecisionPipelineStateV1, ShadowDecisionRuntimeCrashV1,
    ShadowDecisionRuntimeErrorV1, ShadowDecisionRuntimePolicyV1,
    ShadowDecisionRuntimeSafetyErrorV1, ShadowDecisionTriggerKindV1,
    ShadowDecisionTriggerV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.decision.signal_policy_v1 import SignalFusionPolicyV1
from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash
from m3m3.fusion.v1 import TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.shadow_decision_runtime_state_v1 import (
    LEDGER_PENDING_ITEMS_SQL, ShadowDecisionRuntimeStateErrorV1, ShadowDecisionRuntimeStateStoreV1,
)
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from m3m3.storage.signal_source_history_v1 import (
    SignalSourceHistoryReaderV1, SignalSourceHistoryStoreV1,
)


T0 = "2026-10-14T12:00:00Z"
T1 = "2026-10-14T12:00:10Z"
T2 = "2026-10-14T12:00:20Z"
T3 = "2026-10-14T12:00:30Z"
TOKEN_A = "So11111111111111111111111111111111111111112"
TOKEN_B = "TokenB1111111111111111111111111111111111111"
TOKEN_C = "TokenC1111111111111111111111111111111111111"
HEAD = "2c2ae531e351143e7b2d22048a06eebbcc252bab"


def _binding(component, payload, token, observed=T0):
    return SignalSourceBindingV1(
        "solana", "mainnet", token, observed, f"runtime:{component}", "v1",
        f"runtime:{component}:{token}:{observed}", payload,
    )


def _market(token, observed=T0):
    def value(item, unit, path):
        return ObservationValue.observed(item, unit=unit, source_path=path, observed_at=observed)

    source = SourceObservation(
        f"runtime-market-{token}-{observed}", "sol", token, observed,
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


def _activity(token, observed=T0):
    raw = f"runtime-{token}-{observed}".encode()
    return (CanonicalWalletEventV1(
        chain="sol", tx_hash=f"tx-{canonical_digest({'raw': raw.hex()})}", event_index=0,
        block_timestamp_utc=observed, wallet_address="wallet-a", token_address=token,
        event_type="BUY", token_amount=Decimal("10"), token_decimals=6,
        usd_value=Decimal("100"), source_identifier="runtime:activity/v1",
        source_event_id=f"event-{token}-{observed}", raw_evidence_hash=evidence_hash(raw),
        observed_at_utc=observed,
    ),)


def _populate(history, token, *, unsafe=False, activity=True, observed=T0):
    payloads = {
        "market": _market(token, observed), "liquidity": _market(token, observed),
        "security": RiskAssessment(
            status="LEGACY_ASSESSMENT", hard_reject=unsafe,
            risk_score=100 if unsafe else 0, quality_score=0 if unsafe else 100,
            confidence="HIGH", reject_reasons=("authority_hazard",) if unsafe else (),
        ),
    }
    if activity:
        payloads["activity"] = _activity(token, observed)
    for component, payload in payloads.items():
        append_signal_source_snapshot_v1(
            history, component=component,
            source=_binding(component, payload, token, observed),
            persisted_at_utc=observed,
        )


def _fusion_policy():
    default = SignalFusionPolicyV1()
    enabled = {"activity", "liquidity", "market", "security"}
    return SignalFusionPolicyV1(components={
        name: replace(value, enabled=name in enabled, weight=1.0 if name == "security" else 0.0)
        for name, value in default.components.items()
    })


def _contexts(trigger, *, liquidity=None):
    identity = RiskIdentityV1(trigger.chain, trigger.network, trigger.token_address)
    value = liquidity or ("1000" if "unsafe-liquidity" in trigger.trigger_identity else "100000")
    return ShadowDecisionRiskContextsV1(
        SystemRiskContextV1(False, False),
        PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("10000", "USD"), MoneyValueV1("0", "USD"),
            MoneyValueV1("0", "USD"),
        ),
        MarketRiskContextV1(
            identity, MoneyValueV1(value, "USD"), T0, T0, T0, 25, 50,
            FeeKindV1.SOLANA_FEE, MoneyValueV1("5", "USD"), 0.005,
        ),
        PositionRiskContextV1(
            identity, MoneyValueV1("1000", "USD"), MoneyValueV1("0", "USD"), False,
        ),
    )


def _incomplete_contexts(trigger):
    return ShadowDecisionRiskContextsV1(
        None, None, None, None, RiskContextStatusV1.INCOMPLETE,
        tuple(RiskMissingFieldV1),
        canonical_digest({"incomplete": trigger.trigger_id}),
        trigger.evaluated_at_utc,
        "m3m3-shadow-decision-risk-contexts/v1",
        {"system": {"execution_enabled": False}},
    )


def _trigger(token=TOKEN_A, *, order=1, at=T0, identity=None, causal=()):
    name = identity or f"trigger-{token}-{order}"
    return ShadowDecisionTriggerV1.create(
        chain="solana", network="mainnet", token_address=token,
        trigger_kind=ShadowDecisionTriggerKindV1.SOURCE_UPDATE,
        trigger_identity=name, evaluated_at_utc=at, durable_order=order,
        source_digest=canonical_digest({"trigger": name}),
        causal_trigger_ids=causal, token_symbol="TOKEN",
    )


def _config(history, *, runtime_policy=None, provider=_contexts, capabilities=(), decision_policy=None):
    return ShadowDecisionRuntimeConfigV1(
        SignalMaterializationRepositoriesV1(history=history), provider,
        fusion_policy=_fusion_policy(),
        decision_policy=decision_policy or DecisionPolicyV1(),
        runtime_policy=runtime_policy or ShadowDecisionRuntimePolicyV1(),
        capability_surfaces=capabilities,
    )


def _runtime(root, history, **kwargs):
    return ShadowDecisionRuntimeV1(
        root=root, config=_config(history, **kwargs), allow_test_root=True,
        now=lambda: T3, code_head=HEAD,
    )


def _strict_runtime(root, history, **kwargs):
    return ShadowDecisionRuntimeV1(
        root=root, config=_config(history, **kwargs), allow_test_root=True,
        now=lambda: T3, code_head=HEAD, canonical_publication=True,
    )


def _close_runtime_frontier(runtime, triggers, *, closed_at=T3):
    identities = tuple(sorted(trigger.trigger_id for trigger in triggers))
    return runtime.state.close_publication_frontier(
        trigger_ids=identities,
        identity_digest=canonical_digest({"identities": identities}),
        producer_closed_at_utc=closed_at,
    )


def _source_frontier(triggers, *, generation=1, final_frozen=False):
    ordered = tuple(sorted(triggers, key=lambda trigger: (
        trigger.evaluated_at_utc, trigger.durable_order,
        trigger.trigger_kind.value, trigger.trigger_id,
    )))
    identities = tuple(sorted(trigger.trigger_id for trigger in ordered))
    maximum = None if not ordered else ordered[-1]
    return {
        "generation": generation,
        "durable_trigger_count": len(identities),
        "max_evaluated_at_utc": (
            None if maximum is None else maximum.evaluated_at_utc
        ),
        "max_durable_order": None if maximum is None else maximum.durable_order,
        "max_trigger_kind": (
            None if maximum is None else maximum.trigger_kind.value
        ),
        "max_trigger_id": None if maximum is None else maximum.trigger_id,
        "identity_digest": canonical_digest({"identities": identities}),
        "producer_closed_at_utc": T3,
        "trigger_ids": identities,
        "frontier_state": "FINAL_FROZEN" if final_frozen else "PUBLISHED",
        "final_frozen": final_frozen,
    }


class _MutableJointTriggerSource:
    def __init__(self, triggers=(), frontier=None):
        self.triggers = tuple(triggers)
        self.frontier = frontier
        self.reads = 0

    def read_consistent_snapshot(self):
        self.reads += 1
        return DecisionTriggerSourceSnapshotV1(self.triggers, self.frontier)

    def __call__(self):
        raise AssertionError("runtime must use the joint source snapshot")

    def publication_frontier(self):
        raise AssertionError("runtime must not perform a second frontier read")


def test_startup_preflight_and_execution_enabled_fail_closed(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        config = _config(history)
        with _runtime(tmp_path / "runtime", history) as runtime:
            assert runtime.ledger.verify().status.value == "VALID"
            assert runtime.paths.start.exists() and runtime.paths.pid.exists()
            lock_path = runtime.paths.writer_lock
        assert not lock_path.exists()
        with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1):
            ShadowDecisionRuntimeConfigV1(
                config.repositories, _contexts, execution_enabled=True,
            )


def test_forbidden_property_is_detected_without_evaluation():
    class Dangerous:
        @property
        def private_key(self):  # pragma: no cover - must never execute
            raise AssertionError("secret property evaluated")

    with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1):
        assert_no_forbidden_execution_capability_v1(Dangerous())


def test_injected_provider_execution_capability_blocks_runtime_start(tmp_path):
    class DangerousProvider:
        @property
        def transaction_signer(self):  # pragma: no cover - must never execute
            raise AssertionError("sensitive capability property evaluated")

        def __call__(self, trigger):  # pragma: no cover - preflight must win
            return _contexts(trigger)

    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1):
            _runtime(tmp_path / "runtime", history, provider=DangerousProvider())


def test_four_offline_runtime_scenarios_and_duplicate_trigger(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_C, unsafe=True)
        triggers = (
            _trigger(TOKEN_A, order=1, at=T0, identity="strong-safe"),
            _trigger(TOKEN_A, order=2, at=T1, identity="strong-unsafe-liquidity"),
            _trigger(TOKEN_B, order=1, at=T2, identity="incomplete"),
            _trigger(TOKEN_C, order=1, at=T3, identity="weak"),
        )
        with _runtime(tmp_path / "runtime", history) as runtime:
            for trigger in triggers:
                runtime.admit(trigger)
            assert runtime.admit(triggers[0]).evaluation_id == runtime.admit(triggers[0]).evaluation_id
            runtime.process_cycle(now_utc=T3)
            decisions = [(entry.content.analytical_decision, entry.content.risk_decision)
                         for entry in runtime.ledger.entries()]
            assert sorted(decisions) == sorted([
                ("ENTER", "ALLOW"), ("ENTER", "BLOCK"),
                ("WATCH", "DEFER"), ("REJECT", "BLOCK"),
            ])
            assert runtime.ledger.entries_total == 4


def test_hot_token_is_bounded_and_quiet_token_is_fair(tmp_path):
    policy = ShadowDecisionRuntimePolicyV1(
        max_pending_global=3, max_pending_per_token=2,
        max_evaluations_per_cycle=2,
    )
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        with _runtime(tmp_path / "runtime", history, runtime_policy=policy) as runtime:
            for index in range(5):
                runtime.admit(_trigger(TOKEN_A, order=index, identity=f"hot-{index}"))
            runtime.admit(_trigger(TOKEN_B, order=1, identity="quiet"))
            snapshot = runtime.process_cycle(now_utc=T3)
            # The per-cycle payload carries bounded summaries only; the full
            # per-token maps remain available from the state store.
            assert "per_token_evaluations" not in snapshot
            assert "per_token_queue" not in snapshot
            assert "per_token" not in snapshot["queue_pressure"]
            full = runtime.state.stats(now_utc=T3)
            assert full["per_token_evaluations"][TOKEN_A] == 1
            assert full["per_token_evaluations"][TOKEN_B] == 1
            assert snapshot["queue_pressure"]["waiting"] == 2
            assert snapshot["queue_pressure"]["state"] == "THROTTLED"
            assert snapshot["queue_pressure"]["per_token_summary"] == {
                "tokens": 2, "tokens_throttled": 1, "tokens_paused": 1,
                "max_admitted_per_token": 2, "max_waiting_per_token": 2,
                "tokens_evaluated": 2, "max_evaluations_per_token": 1,
            }
            queue = full["per_token_queue"]
            assert queue[f'["solana","mainnet","{TOKEN_A}"]'] == {
                "ADMITTED": 2, "COMMITTED": 1, "WAITING": 2,
            }
            assert queue[f'["solana","mainnet","{TOKEN_B}"]'] == {"COMMITTED": 1}
            assert snapshot["pending"] == 4


def test_queue_saturation_preserves_every_trigger_and_drains(tmp_path):
    policy = ShadowDecisionRuntimePolicyV1(
        max_pending_global=2, max_pending_per_token=1,
        max_evaluations_per_cycle=1,
    )
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        with _runtime(tmp_path / "runtime", history, runtime_policy=policy) as runtime:
            triggers = [
                _trigger(TOKEN_A if index % 2 == 0 else TOKEN_B, order=index,
                         identity=f"saturated-{index}")
                for index in range(6)
            ]
            for trigger in triggers:
                runtime.admit(trigger)
            for _ in range(8):
                snapshot = runtime.process_cycle(now_utc=T3)
                if snapshot["pending"] == 0:
                    break
            assert snapshot["triggers_seen"] == 6
            assert snapshot["evaluations_committed"] == 6
            assert runtime.ledger.entries_total == 6


@pytest.mark.parametrize("crash_point", [
    "BEFORE_MATERIALIZATION", "AFTER_MATERIALIZATION", "AFTER_FUSION",
    "AFTER_DECISION", "AFTER_RISK_EVALUATION", "AFTER_LEDGER_APPEND",
    "BEFORE_MARK_COMMITTED",
])
def test_all_crash_points_restart_to_one_logical_entry(tmp_path, crash_point):
    history_path = tmp_path / "history.sqlite3"
    root = tmp_path / crash_point
    with SignalSourceHistoryStoreV1(history_path) as history:
        _populate(history, TOKEN_A)
        trigger = _trigger()
        runtime = _runtime(root, history)
        item = runtime.admit(trigger)
        with pytest.raises(ShadowDecisionRuntimeCrashV1):
            runtime.process_cycle(now_utc=T3, crash_point=crash_point)
        runtime.close()
        with _runtime(root, history) as restarted:
            pending = restarted.state.get_item(item.evaluation_id)
            assert pending is not None
            assert pending.state is not ShadowDecisionPipelineStateV1.FAILED
            assert len(restarted.state.all_triggers()) == 1
            snapshot = restarted.process_cycle(now_utc=T3)
            assert snapshot["evaluations_committed"] == 1
            assert restarted.ledger.entries_total == 1
            assert restarted.ledger.verify().status.value == "VALID"
            cursor = restarted.state.cursors()
            assert len(cursor) == 1
            assert cursor[0]["ledger_entry_id"] == restarted.ledger.entries()[0].ledger_entry_id
        with _runtime(root, history) as confirmed:
            assert confirmed.state.cursors() == cursor
            assert confirmed.ledger.entries_total == 1


def test_ledger_pending_index_migrates_without_changing_order(tmp_path):
    root = tmp_path / "runtime"
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _runtime(root, history) as runtime:
            db = runtime.state._connection
            db.execute("DROP INDEX sdrt_item_ledger_pending")
            later = runtime.admit(_trigger(TOKEN_A, at=T1, identity="later"))
            earlier = runtime.admit(_trigger(TOKEN_B, at=T0, identity="earlier"))
            runtime.admit(_trigger(TOKEN_C, at=T0, identity="other"))
            for item in (later, earlier):
                content = {"evaluation_id": item.evaluation_id}
                runtime.state.prepare_ledger(item.evaluation_id, ledger_entry_id=canonical_digest(content),
                                             content=content, content_digest=canonical_digest(content), now_utc=T3)
            old = runtime.state.ledger_pending_items()
            assert [item.evaluation_id for item in old] == [earlier.evaluation_id, later.evaluation_id]
            assert "SCAN i" in [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + LEDGER_PENDING_ITEMS_SQL)]
            state_path = runtime.state.path
            config = runtime.config
        with ShadowDecisionRuntimeStateStoreV1(state_path, policy_fingerprint=config.policy_fingerprint,
                                               runtime_policy=config.runtime_policy) as state:
            assert state.ledger_pending_items() == old
            assert any("SEARCH i USING INDEX sdrt_item_ledger_pending" in row[3]
                       for row in state._connection.execute("EXPLAIN QUERY PLAN " + LEDGER_PENDING_ITEMS_SQL))


def test_multitoken_crash_preserves_global_ledger_order(tmp_path):
    crash_points = (
        "BEFORE_MATERIALIZATION", "AFTER_MATERIALIZATION", "AFTER_FUSION",
        "AFTER_DECISION", "AFTER_RISK_EVALUATION", "AFTER_LEDGER_APPEND",
        "BEFORE_MARK_COMMITTED",
    )
    policy = ShadowDecisionRuntimePolicyV1(max_evaluations_per_cycle=1)
    history_path = tmp_path / "history.sqlite3"
    triggers = (
        _trigger(TOKEN_A, order=1, at=T0, identity="crash-a"),
        _trigger(TOKEN_B, order=1, at=T0, identity="crash-b"),
    )
    with SignalSourceHistoryStoreV1(history_path) as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        with _runtime(
            tmp_path / "baseline", history, runtime_policy=policy,
        ) as baseline:
            for trigger in triggers:
                baseline.admit(trigger)
            baseline.process_cycle(now_utc=T3)
            baseline.process_cycle(now_utc=T3)
            expected = tuple(entry.to_dict() for entry in baseline.ledger.entries())
        for crash_point in crash_points:
            root = tmp_path / f"restart-{crash_point}"
            runtime = _runtime(root, history, runtime_policy=policy)
            for trigger in triggers:
                runtime.admit(trigger)
            with pytest.raises(ShadowDecisionRuntimeCrashV1):
                runtime.process_cycle(now_utc=T3, crash_point=crash_point)
            runtime.close()
            with _runtime(root, history, runtime_policy=policy) as restarted:
                for _ in range(3):
                    snapshot = restarted.process_cycle(now_utc=T3)
                    if snapshot["pending"] == 0:
                        break
                actual = tuple(entry.to_dict() for entry in restarted.ledger.entries())
                assert actual == expected, crash_point


def test_transient_retry_is_bounded_and_converges(tmp_path):
    calls = {"count": 0}

    def transient(trigger):
        calls["count"] += 1
        if calls["count"] == 1:
            raise ShadowDecisionRuntimeErrorV1(
                ShadowDecisionFailureCodeV1.MISSING_SOURCE, transient=True,
            )
        return _contexts(trigger)

    policy = ShadowDecisionRuntimePolicyV1(retry_backoff_seconds=1, max_retries=2)
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        runtime = _runtime(
            tmp_path / "runtime", history, runtime_policy=policy, provider=transient,
        )
        try:
            item = runtime.admit(_trigger())
            runtime.process_cycle(now_utc=T0)
            deferred = runtime.state.get_item(item.evaluation_id)
            assert deferred.state is ShadowDecisionPipelineStateV1.DEFERRED
            assert deferred.attempt_count == 1
            assert deferred.next_retry_at_utc == "2026-10-14T12:00:01.000000Z"
        finally:
            runtime.close()
        with _runtime(
            tmp_path / "runtime", history, runtime_policy=policy, provider=transient,
        ) as restarted:
            deferred = restarted.state.get_item(item.evaluation_id)
            assert deferred.state is ShadowDecisionPipelineStateV1.DEFERRED
            assert deferred.attempt_count == 1
            restarted.process_cycle(now_utc=T1)
            committed = restarted.state.get_item(item.evaluation_id)
            assert committed.state is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED
            assert committed.attempt_count == 2
            assert restarted.ledger.entries_total == 1


def test_deterministic_failure_does_not_retry_storm(tmp_path):
    def invalid(_trigger):
        raise ShadowDecisionRuntimeErrorV1(ShadowDecisionFailureCodeV1.RISK_ERROR)

    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history, provider=invalid) as runtime:
            item = runtime.admit(_trigger())
            for _ in range(4):
                runtime.process_cycle(now_utc=T3)
            failed = runtime.state.get_item(item.evaluation_id)
            assert failed.state is ShadowDecisionPipelineStateV1.FAILED
            assert failed.attempt_count == 1
            assert failed.last_error_code is ShadowDecisionFailureCodeV1.RISK_ERROR


def test_defer_is_recorded_without_automatic_loop(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _runtime(tmp_path / "runtime", history) as runtime:
            item = runtime.admit(_trigger(TOKEN_B, identity="incomplete"))
            runtime.process_cycle(now_utc=T3)
            runtime.process_cycle(now_utc=T3)
            assert runtime.state.get_item(item.evaluation_id).state is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED
            assert runtime.ledger.entries()[0].content.risk_decision == "DEFER"
            assert runtime.ledger.entries_total == 1


def test_seven_known_incomplete_contexts_commit_defer_without_retry(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        triggers = tuple(
            _trigger(TOKEN_A, order=index, identity=f"real-incomplete-{index}")
            for index in range(1, 8)
        )
        with _runtime(
            tmp_path / "runtime", history, provider=_incomplete_contexts,
        ) as runtime:
            for trigger in triggers:
                runtime.admit(trigger)
            snapshot = runtime.process_cycle(now_utc=T3)
            assert snapshot["evaluations_committed"] == 7
            assert snapshot["failures"] == snapshot["retries"] == 0
            assert runtime.ledger.entries_total == 7
            assert runtime.ledger.verify().status.value == "VALID"
            for trigger in triggers:
                item = runtime.state.get_item(runtime.admit(trigger).evaluation_id)
                assert item.attempt_count == 1
                assert item.decision is not None
                assert item.decision.decision_digest == item.decision_digest
            for entry in runtime.ledger.entries():
                assert entry.content.risk_decision == "DEFER"
                assert entry.content.risk_context_status == "INCOMPLETE_RISK_CONTEXT"
                assert entry.content.risk_missing_fields
            replay = replay_shadow_decision_runtime_v1(
                runtime, replay_root=tmp_path / "replay", allow_test_root=True,
            )
            assert replay["status"] == "MATCH"
            assert replay["expected_count"] == replay["actual_count"] == 7
            assert all(replay[key] for key in (
                "evaluation_id_match", "materialization_digest_match",
                "fusion_input_digest_match", "fusion_digest_match",
                "decision_digest_match", "risk_digest_match",
                "ledger_entry_id_match", "entry_hash_match",
            ))


@pytest.mark.parametrize("crash_point", ("AFTER_DECISION", "AFTER_LEDGER_APPEND"))
def test_incomplete_context_restart_preserves_decision_and_defer_entry(
    tmp_path, crash_point,
):
    history_path = tmp_path / "history.sqlite3"
    root = tmp_path / crash_point
    with SignalSourceHistoryStoreV1(history_path) as history:
        _populate(history, TOKEN_A)
        runtime = _runtime(root, history, provider=_incomplete_contexts)
        item = runtime.admit(_trigger(identity=f"incomplete-{crash_point}"))
        with pytest.raises(ShadowDecisionRuntimeCrashV1):
            runtime.process_cycle(now_utc=T3, crash_point=crash_point)
        durable = runtime.state.get_item(item.evaluation_id)
        assert durable.decision is not None
        decision_digest = durable.decision_digest
        appended = runtime.ledger.entries()
        runtime.close()
        with _runtime(root, history, provider=_incomplete_contexts) as restarted:
            restarted.process_cycle(now_utc=T3)
            committed = restarted.state.get_item(item.evaluation_id)
            assert committed.decision_digest == decision_digest
            assert committed.risk_digest is not None
            assert restarted.ledger.entries_total == 1
            assert restarted.ledger.entries()[0].content.risk_decision == "DEFER"
            if appended:
                assert restarted.ledger.entries() == appended


def test_json_provider_distinguishes_incomplete_missing_invalid_future_and_identity(
    tmp_path,
):
    trigger = _trigger()
    path = tmp_path / "risk-contexts.json"
    base = {
        "context_id": "c" * 64, "trigger_id": trigger.trigger_id,
        "chain": trigger.chain, "network": trigger.network,
        "token_address": trigger.token_address,
        "available_at_utc": trigger.evaluated_at_utc,
        "missing_fields": ["portfolio"],
    }

    def provider(payload):
        path.write_text(json.dumps({
            "schema_version": "m3m3-shadow-decision-risk-contexts/v1",
            "records": [], "incomplete_records": payload,
        }), encoding="utf-8")
        return _JsonRiskContextProviderV1(path)

    resolved = provider([base])(trigger)
    assert resolved.status is RiskContextStatusV1.INCOMPLETE
    assert RiskMissingFieldV1.PORTFOLIO_VALUE in resolved.missing_fields
    with pytest.raises(ShadowDecisionRuntimeErrorV1) as missing:
        provider([])(trigger)
    assert missing.value.code is ShadowDecisionFailureCodeV1.MISSING_SOURCE
    assert missing.value.transient
    future = {**base, "available_at_utc": "2026-10-14T12:00:01Z"}
    with pytest.raises(ShadowDecisionRuntimeErrorV1) as unavailable:
        provider([future])(trigger)
    assert unavailable.value.code is ShadowDecisionFailureCodeV1.MISSING_SOURCE
    wrong = {**base, "token_address": TOKEN_B}
    with pytest.raises(ShadowDecisionRuntimeErrorV1) as mismatch:
        provider([wrong])(trigger)
    assert mismatch.value.code is ShadowDecisionFailureCodeV1.IDENTITY_MISMATCH
    malformed = {**base, "missing_fields": ["not-a-risk-field"]}
    with pytest.raises(ShadowDecisionRuntimeErrorV1) as invalid:
        provider([malformed])(trigger)
    assert invalid.value.code is ShadowDecisionFailureCodeV1.INVALID_SOURCE


def test_policy_change_changes_evaluation_and_is_frozen_per_root(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        trigger = _trigger()
        with _runtime(tmp_path / "one", history) as first:
            first_id = first.admit(trigger).evaluation_id
        changed = replace(DecisionPolicyV1(), policy_version="decision-policy/test-v2")
        with _runtime(tmp_path / "two", history, decision_policy=changed) as second:
            second_id = second.admit(trigger).evaluation_id
        assert first_id != second_id
        with pytest.raises(ShadowDecisionRuntimeStateErrorV1):
            _runtime(tmp_path / "one", history, decision_policy=changed)


def test_future_source_update_does_not_mutate_committed_evaluation(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            trigger = _trigger()
            runtime.admit(trigger)
            runtime.process_cycle(now_utc=T3)
            original = runtime.ledger.entries()[0]
            _populate(history, TOKEN_A, observed="2026-10-14T13:00:00Z")
            runtime.admit(trigger)
            runtime.process_cycle(now_utc="2026-10-14T13:00:00Z")
            assert runtime.ledger.entries() == (original,)


def test_ledger_contradiction_fails_closed(tmp_path, monkeypatch):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            item = runtime.admit(_trigger())

            def contradiction(*args, **kwargs):
                raise ShadowDecisionLedgerContradictionV1(
                    ShadowDecisionLedgerContradictionCodeV1.LOGICAL_IDENTITY_PAYLOAD_MISMATCH,
                    "0" * 64,
                )

            monkeypatch.setattr(runtime.ledger, "append", contradiction)
            runtime.process_cycle(now_utc=T3)
            failed = runtime.state.get_item(item.evaluation_id)
            assert failed.state is ShadowDecisionPipelineStateV1.FAILED
            assert failed.last_error_code is ShadowDecisionFailureCodeV1.LEDGER_CONTRADICTION
            assert runtime.ledger.entries_total == 0


def test_runtime_replay_is_exact(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(_trigger(order=1, at=T0))
            runtime.admit(_trigger(order=2, at=T1))
            runtime.process_cycle(now_utc=T3)
            report = replay_shadow_decision_runtime_v1(
                runtime, replay_root=tmp_path / "replay", allow_test_root=True,
            )
            assert report["status"] == "MATCH"
            assert all(report[key] for key in (
                "evaluation_id_match", "materialization_digest_match",
                "fusion_input_digest_match", "fusion_digest_match",
                "decision_digest_match", "risk_digest_match",
                "ledger_entry_id_match", "entry_hash_match",
            ))


def test_large_replay_persists_monotonic_compact_progress(tmp_path):
    """A replay-sized prefix completes without full telemetry per batch."""
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        policy = ShadowDecisionRuntimePolicyV1(
            max_pending_global=1000, max_pending_per_token=1000,
            max_retries=1, max_evaluations_per_cycle=100,
        )
        with _runtime(tmp_path / "runtime", history, runtime_policy=policy) as runtime:
            # 300 queued decisions exercise a high-backlog prefix and
            # is deliberately far above the ordinary unit-sized examples.
            triggers = tuple(
                _trigger(order=index, identity=f"replay-load-{index}")
                for index in range(1, 301)
            )
            for trigger in triggers:
                runtime.admit(trigger)
            while runtime.state.compact_stats(now_utc=T3)["pending"]:
                runtime.process_cycle(now_utc=T3, record_telemetry=False)
            progress: list[dict] = []
            report = replay_shadow_decision_runtime_v1(
                runtime, replay_root=tmp_path / "replay", allow_test_root=True,
                timeout_seconds=30, no_progress_seconds=5,
                progress_callback=progress.append,
            )
    assert report["status"] == "MATCH"
    processed = [row["replay_processed_entries"] for row in progress]
    assert processed == sorted(processed)
    assert progress[-1]["replay_status"] == "COMPLETE"
    assert processed[-1] == len(triggers)
    assert len(progress) >= 4
    assert report["performance"]["evaluations_per_second"] > 0
    assert report["performance"]["history_query_count"] > 0
    assert report["performance"]["per_evaluation_latency_ms_p95"] >= (
        report["performance"]["per_evaluation_latency_ms_p50"]
    )


def test_replay_timeout_persists_timed_out_progress(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(_trigger())
            runtime.process_cycle(now_utc=T3, record_telemetry=False)
            progress: list[dict] = []
            ticks = iter((0.0, 1.0, 1.0, 1.0))
            with pytest.raises(TimeoutError, match="REPLAY_TIMEOUT"):
                replay_shadow_decision_runtime_v1(
                    runtime, replay_root=tmp_path / "timed-out", allow_test_root=True,
                    timeout_seconds=0.5, no_progress_seconds=0.25,
                    progress_callback=progress.append, monotonic=lambda: next(ticks),
                )
    assert progress[-1]["replay_status"] == "TIMED_OUT"
    assert progress[-1]["error"]["message"] == "REPLAY_TIMEOUT"


def test_replay_refuses_a_moving_source_boundary(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(_trigger())
            with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1, match="REPLAY_SOURCE_NOT_QUIESCENT"):
                snapshot_shadow_decision_runtime_for_replay_v1(runtime)


def test_replay_reopens_frozen_history_after_original_reader_is_closed(tmp_path):
    """Finalization closes mutable readers without losing immutable inputs."""
    history_path = tmp_path / "history.sqlite3"
    with SignalSourceHistoryStoreV1(history_path) as writer:
        _populate(writer, TOKEN_A)
        reader = SignalSourceHistoryReaderV1(history_path)
        try:
            with _runtime(tmp_path / "runtime", reader) as runtime:
                trigger = _trigger()
                runtime.admit(trigger)
                runtime.process_cycle(now_utc=T3, record_telemetry=False)
                snapshot = snapshot_shadow_decision_runtime_for_replay_v1(runtime)
                # This mirrors finalization: the original reader disappears
                # before an offline replay opens its own query-only handle.
                reader.close()
                report = replay_shadow_decision_runtime_v1(
                    replay_root=tmp_path / "replay", snapshot=snapshot,
                    allow_test_root=True,
                )
        finally:
            try:
                reader.close()
            except Exception:
                pass
    assert report["status"] == "MATCH"
    assert report["history_boundary_digest"] == snapshot.history_boundary.digest


def test_replay_ignores_newer_source_history_after_snapshot(tmp_path):
    """A later append cannot change a replay already bound at evaluation T."""
    history_path = tmp_path / "history.sqlite3"
    with SignalSourceHistoryStoreV1(history_path) as writer:
        _populate(writer, TOKEN_A)
        with SignalSourceHistoryReaderV1(history_path) as reader:
            with _runtime(tmp_path / "runtime", reader) as runtime:
                runtime.admit(_trigger())
                runtime.process_cycle(now_utc=T3, record_telemetry=False)
                snapshot = snapshot_shadow_decision_runtime_for_replay_v1(runtime)
        # It is visible in the database now, but was neither persisted nor
        # observed by the original evaluation at T0.
        append_signal_source_snapshot_v1(
            writer, component="activity",
            source=_binding("activity", _activity(TOKEN_A, T3), TOKEN_A, T3),
            persisted_at_utc=T3,
        )
        report = replay_shadow_decision_runtime_v1(
            replay_root=tmp_path / "replay", snapshot=snapshot,
            allow_test_root=True,
        )
    assert report["status"] == "MATCH"


def test_replay_uses_frozen_risk_context_and_ephemeral_store_has_no_sidecars(tmp_path):
    """Mutable risk state is queried only while the replay boundary is frozen."""
    class MutableRiskProvider:
        def __init__(self) -> None:
            self.calls = 0
            self.available = True

        def __call__(self, trigger):
            self.calls += 1
            if not self.available:
                raise AssertionError("replay queried mutable risk state")
            return _contexts(trigger)

    provider = MutableRiskProvider()
    replay_root = tmp_path / "replay"
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history, provider=provider) as runtime:
            runtime.admit(_trigger())
            runtime.process_cycle(now_utc=T3, record_telemetry=False)
            snapshot = snapshot_shadow_decision_runtime_for_replay_v1(runtime)
            calls_after_snapshot = provider.calls
            provider.available = False
            report = replay_shadow_decision_runtime_v1(
                replay_root=replay_root, snapshot=snapshot, allow_test_root=True,
            )

    assert report["status"] == "MATCH"
    assert provider.calls == calls_after_snapshot
    assert report["performance"]["risk_boundary_digest"] == snapshot.risk_boundary.digest
    assert not tuple(replay_root.rglob("*-wal"))
    assert not tuple(replay_root.rglob("*-shm"))


def test_physical_trigger_order_does_not_change_logical_ledger_order(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        triggers = [_trigger(order=index, at=(T0, T1, T2)[index - 1]) for index in (1, 2, 3)]
        results = []
        for name, order in (("forward", triggers), ("reverse", tuple(reversed(triggers)))):
            with _runtime(tmp_path / name, history) as runtime:
                for trigger in order:
                    runtime.admit(trigger)
                runtime.process_cycle(now_utc=T3)
                results.append(tuple(entry.to_dict() for entry in runtime.ledger.entries()))
        assert results[0] == results[1]


def test_telemetry_and_warning_cooldown_are_stable():
    policy = ShadowDecisionRuntimePolicyV1(
        warning_repeat_cycles=2, warning_cooldown_cycles=3,
        token_starvation_seconds=1,
    )
    monitor = ShadowDecisionHealthMonitorV1(policy)

    def row(cycle):
        return {
            "cycle": cycle, "pending": cycle, "evaluations_committed": 0,
            "retries": cycle, "oldest_pending_age_seconds": 2,
            "latency_ms": {"end_to_end_last": 0},
            "source_status": {"stale": 0},
        }

    first = monitor.evaluate(row(1), ledger_valid=True)
    for code in first:
        monitor.emitted(code, 1)
    second = monitor.evaluate(row(2), ledger_valid=True)
    for code in second:
        monitor.emitted(code, 2)
    third = monitor.evaluate(row(3), ledger_valid=True)
    assert ShadowDecisionHealthWarningCodeV1.TOKEN_STARVATION in first
    assert ShadowDecisionHealthWarningCodeV1.DECISION_QUEUE_GROWING in second
    assert third == ()


def test_bounded_run_auto_stops_and_writes_report(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(_trigger())
            start_before = runtime.paths.start.read_bytes()
            runtime.run(max_cycles=2, cycle_interval_seconds=0)
            report = __import__("json").loads(runtime.paths.final_report.read_text())
            start = __import__("json").loads(runtime.paths.start.read_text())
            lifecycle = __import__("json").loads(
                runtime.paths.lifecycle.read_text()
            )
            assert report["clean_shutdown"] is True
            assert report["execution_enabled"] is False
            assert report["cycles_this_session"] == 2
            assert runtime.paths.start.read_bytes() == start_before
            assert "max_cycles" not in start
            assert "deadline_utc" not in start
            assert lifecycle["max_cycles"] == 2
            assert lifecycle["deadline_utc"] is None
            assert lifecycle["lifecycle_state"] == "STOPPED"
            assert start["policy_digests"]["combined_fingerprint"] == (
                runtime.config.policy_fingerprint
            )


def test_orchestrated_deadline_enters_draining_until_frozen_frontier_consumed(
    tmp_path,
):
    ticks = [0.0]
    frontier_path = tmp_path / "coordination" / "frontier.json"
    stop_file = tmp_path / "coordination" / "stop-runtime"
    frontier_path.parent.mkdir()
    frontier = FinalTriggerFrontierV1(
        run_id="runtime", durable_trigger_count=0,
        max_evaluated_at_utc=None, max_durable_order=None, max_trigger_id=None,
        identity_digest=canonical_digest({"identities": ()}),
        producer_closed_at_utc=T3,
    )
    frontier_path.write_text(json.dumps(frontier.to_dict()), encoding="utf-8")
    stop_file.write_text("stop\n", encoding="utf-8")
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with ShadowDecisionRuntimeV1(
            root=tmp_path / "runtime", config=_config(history),
            allow_test_root=True, now=lambda: T3, code_head=HEAD,
            monotonic=lambda: ticks[0],
            sleep=lambda seconds: ticks.__setitem__(0, ticks[0] + max(seconds, 1)),
        ) as runtime:
            start_before = runtime.paths.start.read_bytes()
            report = runtime.run(
                duration_seconds=1, cycle_interval_seconds=1,
                final_frontier_path=frontier_path,
                orchestrated_stop_file=stop_file, drain_timeout_seconds=5,
            )
            telemetry = runtime.state.telemetry()
            frontier_states = {
                row["lifecycle_state"] for row in runtime.state.frontier_lifecycle()
            }
            lifecycle = json.loads(runtime.paths.lifecycle.read_text())
            assert runtime.paths.start.read_bytes() == start_before

    assert report["runtime_status"] == "STOPPED"
    assert report["stop_reason"] == "FRONTIER_DRAINED"
    assert any(row["runtime_status"] == "DRAINING" for row in telemetry)
    assert "FINAL_FROZEN" in frontier_states
    drain = json.loads((
        tmp_path / "runtime" / "reports" / "drain-status.json"
    ).read_text(encoding="utf-8"))
    assert drain["converged"] is True
    assert drain["pending"] == 0
    assert lifecycle["drain_started_at_utc"] == "2026-10-14T12:00:30.000000Z"
    assert lifecycle["lifecycle_state"] == "STOPPED"
    assert lifecycle["stop_reason"] == "FRONTIER_DRAINED"


def test_orchestrated_drain_timeout_fails_closed(tmp_path):
    ticks = [0.0]
    frontier_path = tmp_path / "coordination" / "frontier.json"
    stop_file = tmp_path / "coordination" / "stop-runtime"
    frontier_path.parent.mkdir()
    frontier = FinalTriggerFrontierV1(
        run_id="runtime", durable_trigger_count=1,
        max_evaluated_at_utc=T0, max_durable_order=1, max_trigger_id="missing",
        identity_digest=canonical_digest({"identities": ("missing",)}),
        producer_closed_at_utc=T3,
    )
    frontier_path.write_text(json.dumps(frontier.to_dict()), encoding="utf-8")
    stop_file.write_text("stop\n", encoding="utf-8")
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with ShadowDecisionRuntimeV1(
            root=tmp_path / "runtime", config=_config(history),
            allow_test_root=True, now=lambda: T3, code_head=HEAD,
            monotonic=lambda: ticks[0],
            sleep=lambda seconds: ticks.__setitem__(0, ticks[0] + max(seconds, 1)),
        ) as runtime:
            with pytest.raises(
                ShadowDecisionRuntimeSafetyErrorV1, match="drain timed out",
            ):
                runtime.run(
                    duration_seconds=1, cycle_interval_seconds=1,
                    final_frontier_path=frontier_path,
                    orchestrated_stop_file=stop_file, drain_timeout_seconds=2,
                )
            report = json.loads(runtime.paths.final_report.read_text(encoding="utf-8"))

    assert report["runtime_status"] == "FINALIZATION_FAILED"
    assert report["stop_reason"] == "DRAIN_TIMEOUT"
    assert report["clean_shutdown"] is False


def test_crash_during_drain_restarts_idempotently_on_same_frontier(tmp_path):
    frontier_path = tmp_path / "coordination" / "frontier.json"
    stop_file = tmp_path / "coordination" / "stop-runtime"
    frontier_path.parent.mkdir()
    frontier = FinalTriggerFrontierV1(
        run_id="runtime", durable_trigger_count=0,
        max_evaluated_at_utc=None, max_durable_order=None, max_trigger_id=None,
        identity_digest=canonical_digest({"identities": ()}),
        producer_closed_at_utc=T3,
    )
    frontier_path.write_text(json.dumps(frontier.to_dict()), encoding="utf-8")
    ticks = [0.0]
    sleeps = [0]

    def crash_in_drain(seconds):
        sleeps[0] += 1
        ticks[0] += max(seconds, 1)
        if sleeps[0] == 2:
            raise RuntimeError("crash during drain")

    history_path = tmp_path / "history.sqlite3"
    runtime_root = tmp_path / "runtime"
    with SignalSourceHistoryStoreV1(history_path) as history:
        with ShadowDecisionRuntimeV1(
            root=runtime_root, config=_config(history), allow_test_root=True,
            now=lambda: T3, code_head=HEAD, monotonic=lambda: ticks[0],
            sleep=crash_in_drain,
        ) as runtime:
            with pytest.raises(RuntimeError, match="crash during drain"):
                runtime.run(
                    duration_seconds=1, cycle_interval_seconds=1,
                    final_frontier_path=frontier_path,
                    orchestrated_stop_file=stop_file, drain_timeout_seconds=10,
                )
            assert runtime.runtime_status == "FAILED"

    stop_file.write_text("stop\n", encoding="utf-8")
    resumed_ticks = [0.0]
    with SignalSourceHistoryStoreV1(history_path) as history:
        with ShadowDecisionRuntimeV1(
            root=runtime_root, config=_config(history), allow_test_root=True,
            now=lambda: T3, code_head=HEAD,
            monotonic=lambda: resumed_ticks[0],
            sleep=lambda seconds: resumed_ticks.__setitem__(
                0, resumed_ticks[0] + max(seconds, 1)
            ),
        ) as runtime:
            report = runtime.run(
                duration_seconds=1, cycle_interval_seconds=1,
                final_frontier_path=frontier_path,
                orchestrated_stop_file=stop_file, drain_timeout_seconds=10,
            )
            assert runtime.state.stats(now_utc=T3)["triggers_seen"] == 0
            assert runtime.ledger.metrics()["entries_total"] == 0

    assert report["stop_reason"] == "FRONTIER_DRAINED"
    assert report["clean_shutdown"] is True


def test_late_arrival_commits_without_regressing_high_water_and_duplicate_is_noop(
    tmp_path,
):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        newer = _trigger(TOKEN_A, order=20, at=T3, identity="newer-first")
        older = _trigger(TOKEN_A, order=10, at=T0, identity="thirty-seconds-late")
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(newer)
            runtime.process_cycle(now_utc=T3)
            runtime.admit(older)
            runtime.process_cycle(now_utc=T3)
            late = runtime.state.get_item(runtime.admit(older).evaluation_id)
            assert late.state is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED
            assert late.late_arrival is True
            assert late.advance_high_water is False
            cursor = runtime.state.cursors()[0]
            assert cursor["trigger_id"] == newer.trigger_id
            runtime.process_cycle(now_utc=T3)
            assert runtime.ledger.entries_total == 2
            assert runtime.state.stats(now_utc=T3)["failures"] == 0


def test_cross_token_out_of_order_uses_independent_monotonic_high_waters(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        with _runtime(tmp_path / "runtime", history) as runtime:
            a2 = _trigger(TOKEN_A, order=2, at=T2, identity="a2")
            b1 = _trigger(TOKEN_B, order=1, at=T1, identity="b1")
            a1 = _trigger(TOKEN_A, order=1, at=T1, identity="a1-late")
            for trigger in (a2, b1):
                runtime.admit(trigger)
            runtime.process_cycle(now_utc=T3)
            runtime.admit(a1)
            runtime.process_cycle(now_utc=T3)
            cursors = {row["token_address"]: row for row in runtime.state.cursors()}
            assert cursors[TOKEN_A]["trigger_id"] == a2.trigger_id
            assert cursors[TOKEN_B]["trigger_id"] == b1.trigger_id
            assert runtime.state.get_item(runtime.admit(a1).evaluation_id).late_arrival


def test_open_frontier_publishes_nothing_then_closed_frontier_is_canonical(
    tmp_path,
):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        t1 = _trigger(TOKEN_A, order=1, at=T1, identity="t1")
        t2 = _trigger(TOKEN_A, order=2, at=T2, identity="t2")
        with _strict_runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(t2)
            runtime.admit(t1)
            runtime.process_cycle(now_utc=T3)
            assert runtime.ledger.entries_total == 0
            _close_runtime_frontier(runtime, (t2, t1))
            runtime.process_cycle(now_utc=T3)
            entries = runtime.ledger.entries()
            assert tuple(entry.content.evaluation_id for entry in entries) == (
                runtime.admit(t1).evaluation_id, runtime.admit(t2).evaluation_id,
            )
            assert entries[0].content.causal_parent_ids == ()
            assert entries[1].content.causal_parent_ids == (entries[0].ledger_entry_id,)


def test_permuted_arrival_produces_identical_ledger_and_replay(tmp_path):
    history_path = tmp_path / "history.sqlite3"
    with SignalSourceHistoryStoreV1(history_path) as history:
        _populate(history, TOKEN_A)
        _populate(history, TOKEN_B)
        triggers = (
            _trigger(TOKEN_A, order=1, at=T1, identity="a-t1"),
            _trigger(TOKEN_B, order=1, at=T1, identity="b-t1"),
            _trigger(TOKEN_A, order=2, at=T2, identity="a-t2"),
        )
        ledgers = []
        for name, arrival in (("forward", triggers), ("reverse", tuple(reversed(triggers)))):
            with _strict_runtime(tmp_path / name, history) as runtime:
                for trigger in arrival:
                    runtime.admit(trigger)
                _close_runtime_frontier(runtime, triggers)
                for _ in range(3):
                    snapshot = runtime.process_cycle(now_utc=T3)
                    if snapshot["pending"] == 0:
                        break
                ledgers.append(tuple(entry.to_dict() for entry in runtime.ledger.entries()))
                replay = replay_shadow_decision_runtime_v1(
                    runtime, replay_root=tmp_path / f"{name}-replay",
                    allow_test_root=True,
                )
                assert replay["status"] == "MATCH"
        assert ledgers[0] == ledgers[1]


@pytest.mark.parametrize("crash_point", (
    "AFTER_LEDGER_PREPARE", "AFTER_LEDGER_APPEND", "AFTER_LINK_BEFORE_COMMIT",
))
def test_ledger_prepare_crash_windows_reconcile_exactly(tmp_path, crash_point):
    history_path = tmp_path / "history.sqlite3"
    root = tmp_path / crash_point
    with SignalSourceHistoryStoreV1(history_path) as history:
        _populate(history, TOKEN_A)
        runtime = _runtime(root, history)
        item = runtime.admit(_trigger(identity=f"atomic-{crash_point}"))
        with pytest.raises(ShadowDecisionRuntimeCrashV1):
            runtime.process_cycle(now_utc=T3, crash_point=crash_point)
        pending = runtime.state.get_item(item.evaluation_id)
        assert pending.state is ShadowDecisionPipelineStateV1.LEDGER_PENDING
        runtime.close()
        with _runtime(root, history) as restarted:
            committed = restarted.state.get_item(item.evaluation_id)
            assert committed.state is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED
            assert committed.ledger_entry_id == committed.expected_ledger_entry_id
            assert restarted.ledger.entries_total == 1
            assert restarted.ledger.verify().status.value == "VALID"


def test_runtime_startup_verifies_ledger_exactly_once(tmp_path, monkeypatch):
    calls = 0
    original = ShadowDecisionLedgerStoreV1.verify

    def counted(store):
        nonlocal calls
        calls += 1
        return original(store)

    monkeypatch.setattr(ShadowDecisionLedgerStoreV1, "verify", counted)
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _runtime(tmp_path / "runtime", history):
            pass
    assert calls == 1


def test_steady_state_cycles_do_not_rescan_complete_ledger(tmp_path, monkeypatch):
    calls = 0
    original = ShadowDecisionRuntimeV1._reconcile_ledger_state

    def counted(runtime, *, now_utc):
        nonlocal calls
        calls += 1
        return original(runtime, now_utc=now_utc)

    monkeypatch.setattr(ShadowDecisionRuntimeV1, "_reconcile_ledger_state", counted)
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.process_cycle(
                now_utc=T3, record_telemetry=False, ingest_source=False,
            )
            runtime.process_cycle(
                now_utc=T3, record_telemetry=False, ingest_source=False,
            )
    assert calls == 1


def test_same_runtime_reconciles_after_durable_ledger_crash_window(
    tmp_path, monkeypatch,
):
    calls = 0
    original = ShadowDecisionRuntimeV1._reconcile_ledger_state

    def counted(runtime, *, now_utc):
        nonlocal calls
        calls += 1
        return original(runtime, now_utc=now_utc)

    monkeypatch.setattr(ShadowDecisionRuntimeV1, "_reconcile_ledger_state", counted)
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            item = runtime.admit(_trigger(identity="same-runtime-reconcile"))
            with pytest.raises(ShadowDecisionRuntimeCrashV1):
                runtime.process_cycle(
                    now_utc=T3, crash_point="AFTER_LEDGER_APPEND",
                    record_telemetry=False,
                )
            runtime.process_cycle(
                now_utc=T3, record_telemetry=False, ingest_source=False,
            )
            assert runtime.state.get_item(item.evaluation_id).state \
                is ShadowDecisionPipelineStateV1.LEDGER_COMMITTED
    assert calls == 2


def test_canonical_drain_reassigns_existing_slots_to_oldest_prefix(tmp_path):
    policy = ShadowDecisionRuntimePolicyV1(
        max_pending_global=2, max_pending_per_token=2,
        max_evaluations_per_cycle=1,
    )
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(
            tmp_path / "runtime", history, runtime_policy=policy,
        ) as runtime:
            later = (
                _trigger(order=3, identity="later-3"),
                _trigger(order=4, identity="later-4"),
            )
            earlier = (
                _trigger(order=1, identity="earlier-1"),
                _trigger(order=2, identity="earlier-2"),
            )
            for trigger in (*later, *earlier):
                runtime.admit(trigger)
            _close_runtime_frontier(runtime, (*later, *earlier))
            assert runtime.state.closed_ready_items(now_utc=T3, limit=1) == ()

            rows = [runtime.process_cycle(
                now_utc=T3, record_telemetry=False, ingest_source=False,
                canonical_drain=True,
            )]
            for _ in range(3):
                rows.append(runtime.process_cycle(
                    now_utc=T3, record_telemetry=False, ingest_source=False,
                ))

            assert rows[0]["canonical_drain_admission"] == {
                "before_admitted": 2,
                "after_admitted": 2,
                "waiting": 2,
                "global_limit": 2,
                "per_token_limit": 2,
            }
            assert [row["terminalized"] for row in rows] == [1, 1, 1, 1]
            assert rows[-1]["pending"] == 0
            assert runtime.ledger.entries_total == 4


def test_hot_path_rebalances_when_later_items_hold_every_slot(tmp_path):
    # Seen in a 24h campaign: later triggers held all admission
    # slots, the oldest closed trigger stayed WAITING and normal cycles
    # published nothing for hours.
    policy = ShadowDecisionRuntimePolicyV1(
        max_pending_global=2, max_pending_per_token=2,
        max_evaluations_per_cycle=1,
    )
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(
            tmp_path / "runtime", history, runtime_policy=policy,
        ) as runtime:
            later = (
                _trigger(order=3, identity="later-3"),
                _trigger(order=4, identity="later-4"),
            )
            earlier = (
                _trigger(order=1, identity="earlier-1"),
                _trigger(order=2, identity="earlier-2"),
            )
            for trigger in (*later, *earlier):
                runtime.admit(trigger)
            _close_runtime_frontier(runtime, (*later, *earlier))
            assert runtime.state.canonical_prefix_waits_for_admission()

            rows = [
                runtime.process_cycle(
                    now_utc=T3, record_telemetry=False, ingest_source=False,
                )
                for _ in range(4)
            ]

            assert rows[0]["canonical_drain_admission"]["after_admitted"] == 2
            assert [row["terminalized"] for row in rows] == [1, 1, 1, 1]
            assert rows[-1]["pending"] == 0
            assert not runtime.state.canonical_prefix_waits_for_admission()
            assert tuple(
                entry.content.evaluation_id for entry in runtime.ledger.entries()
            ) == tuple(
                runtime.admit(trigger).evaluation_id
                for trigger in (*earlier, *later)
            )


def test_hot_path_does_not_rebalance_an_admitted_prefix(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(tmp_path / "runtime", history) as runtime:
            trigger = _trigger(order=1, identity="admitted-head")
            runtime.admit(trigger)
            _close_runtime_frontier(runtime, (trigger,))
            assert not runtime.state.canonical_prefix_waits_for_admission()
            row = runtime.process_cycle(
                now_utc=T3, record_telemetry=False, ingest_source=False,
            )
            assert row["canonical_drain_admission"] is None
            assert row["pending"] == 0


def test_runtime_reconciliation_rejects_multiple_effects_for_one_evaluation(
    tmp_path, monkeypatch,
):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(_trigger(identity="single-runtime-effect"))
            runtime.process_cycle(now_utc=T3)
            entry = runtime.ledger.entries()[0]
            monkeypatch.setattr(
                runtime.ledger, "duplicated_evaluation_id",
                lambda: entry.content.evaluation_id,
            )
            with pytest.raises(
                ShadowDecisionRuntimeSafetyErrorV1,
                match="multiple ledger effects",
            ):
                runtime._reconcile_ledger_state(now_utc=T3)


def test_real_684_late_trigger_fixture_commits_all_four_without_regression(tmp_path):
    payloads = (
        {
            "trigger_id": "483a6a2c7ade2d7ac015f9530023aa3daa5d978d96d1733110d62192128f68aa",
            "identity": {"chain": "solana", "network": "mainnet", "token_address": "7xZqSXhNbQhbRYtvVQzMk9hgk78u7p6HSSVRSYScRkWv"},
            "trigger_kind": "LIQUIDITY_SNAPSHOT", "trigger_identity": "FUSED_SNAPSHOTS:148eb25a-0a91-502d-ac12-3602b2687dd9:LIQUIDITY_SNAPSHOT",
            "evaluated_at_utc": "2026-10-18T17:48:13.128415Z", "durable_order": 526307292480139651,
            "source_digest": "89c401c7994826aeb1ba533a727f59ebfd242a83fd8d38a6ad33c8aa9a6e85e6", "causal_trigger_ids": [], "token_symbol": None,
            "schema_version": "m3m3-shadow-decision-trigger/v1",
        },
        {
            "trigger_id": "ffa17f2d203081dd71c1bdac8d044f1b16dc9f4a99fe9fd8798d4aa8325072ea",
            "identity": {"chain": "solana", "network": "mainnet", "token_address": "7xZqSXhNbQhbRYtvVQzMk9hgk78u7p6HSSVRSYScRkWv"},
            "trigger_kind": "MARKET_SNAPSHOT", "trigger_identity": "FUSED_SNAPSHOTS:148eb25a-0a91-502d-ac12-3602b2687dd9:MARKET_SNAPSHOT",
            "evaluated_at_utc": "2026-10-18T17:48:13.128415Z", "durable_order": 807395782815733695,
            "source_digest": "89c401c7994826aeb1ba533a727f59ebfd242a83fd8d38a6ad33c8aa9a6e85e6", "causal_trigger_ids": [], "token_symbol": None,
            "schema_version": "m3m3-shadow-decision-trigger/v1",
        },
        {
            "trigger_id": "295eeb5afa1993bf6ae26b6ca780eae9ad7d9cdda88b5f46e8dc4981ad9ff976",
            "identity": {"chain": "solana", "network": "mainnet", "token_address": "7xZqSXhNbQhbRYtvVQzMk9hgk78u7p6HSSVRSYScRkWv"},
            "trigger_kind": "MARKET_SNAPSHOT", "trigger_identity": "FUSED_SNAPSHOTS:ceacf6bb-438c-56a3-9003-0bd5549fa103:MARKET_SNAPSHOT",
            "evaluated_at_utc": "2026-10-18T17:48:14.090635Z", "durable_order": 1028177857923963599,
            "source_digest": "827aaa03f82c2f9fd2104b10296faf580ba6ce65247b61466db080cb98ad0298", "causal_trigger_ids": [], "token_symbol": None,
            "schema_version": "m3m3-shadow-decision-trigger/v1",
        },
        {
            "trigger_id": "8f820fcb2cf59b7cea09179ca0d4414bbf84846dfee24cc1255a7f2480bdd044",
            "identity": {"chain": "solana", "network": "mainnet", "token_address": "7xZqSXhNbQhbRYtvVQzMk9hgk78u7p6HSSVRSYScRkWv"},
            "trigger_kind": "LIQUIDITY_SNAPSHOT", "trigger_identity": "FUSED_SNAPSHOTS:ceacf6bb-438c-56a3-9003-0bd5549fa103:LIQUIDITY_SNAPSHOT",
            "evaluated_at_utc": "2026-10-18T17:48:14.090635Z", "durable_order": 1126775489924108549,
            "source_digest": "827aaa03f82c2f9fd2104b10296faf580ba6ce65247b61466db080cb98ad0298", "causal_trigger_ids": [], "token_symbol": None,
            "schema_version": "m3m3-shadow-decision-trigger/v1",
        },
    )
    triggers = tuple(ShadowDecisionTriggerV1.from_dict(payload) for payload in payloads)
    token = triggers[0].token_address
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, token)
        with _runtime(tmp_path / "runtime", history) as runtime:
            for trigger in triggers[2:]:
                runtime.admit(trigger)
            runtime.process_cycle(now_utc="2026-10-18T17:49:00Z")
            for trigger in triggers[:2]:
                runtime.admit(trigger)
            runtime.process_cycle(now_utc="2026-10-18T17:49:30Z")
            assert runtime.ledger.entries_total == 4
            assert runtime.state.stats(now_utc="2026-10-18T17:49:30Z")["failures"] == 0
            assert all(
                runtime.state.get_item(runtime.admit(trigger).evaluation_id).late_arrival
                for trigger in triggers[:2]
            )
            assert runtime.state.cursors()[0]["trigger_id"] == triggers[-1].trigger_id


def test_joint_snapshot_waits_for_667_of_691_then_closes_and_publishes(tmp_path):
    triggers = tuple(
        _trigger(order=index + 1, identity=f"fixture-691-{index:03d}")
        for index in range(691)
    )
    source = _MutableJointTriggerSource(
        triggers[:667], _source_frontier(triggers, generation=27),
    )
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with ShadowDecisionRuntimeV1(
            root=tmp_path / "runtime", config=_config(history),
            allow_test_root=True, now=lambda: T3, code_head=HEAD,
            trigger_source=source, canonical_publication=True,
        ) as runtime:
            first = runtime.process_cycle(now_utc=T3)
            runtime.process_cycle(now_utc=T3)
            assert first["publication_frontier"]["lifecycle_state"] == (
                "WAITING_FOR_FRONTIER_MEMBERS"
            )
            assert len(first["publication_frontier"]["missing_trigger_ids"]) == 24
            assert runtime.state.publication_frontier() is None
            assert runtime.ledger.metrics()["entries_total"] == 0
            waiting = tuple(
                event for event in runtime.state.frontier_lifecycle()
                if event["lifecycle_state"] == "WAITING_FOR_FRONTIER_MEMBERS"
            )
            assert len(waiting) == 1

            source.triggers = triggers
            final = runtime.process_cycle(now_utc=T3)
            closed = runtime.state.publication_frontier()

            assert final["publication_frontier"]["lifecycle_state"] == "CLOSED"
            assert closed["generation"] == 27
            assert closed["durable_trigger_count"] == 691
            assert set(closed["trigger_ids"]) == {
                trigger.trigger_id for trigger in triggers
            }
            assert runtime.ledger.metrics()["entries_total"] > 0
            assert source.reads == 3


def test_waiting_frontier_survives_restart_and_then_materializes(tmp_path):
    triggers = tuple(
        _trigger(order=index + 1, identity=f"restart-frontier-{index}")
        for index in range(3)
    )
    frontier = _source_frontier(triggers, generation=8)
    source = _MutableJointTriggerSource(triggers[:2], frontier)
    history_path = tmp_path / "history.sqlite3"
    runtime_root = tmp_path / "runtime"
    with SignalSourceHistoryStoreV1(history_path) as history:
        _populate(history, TOKEN_A)
        with ShadowDecisionRuntimeV1(
            root=runtime_root, config=_config(history), allow_test_root=True,
            now=lambda: T3, code_head=HEAD, trigger_source=source,
            canonical_publication=True,
        ) as runtime:
            runtime.process_cycle(now_utc=T3)
            assert runtime.state.publication_frontier() is None

    source.triggers = triggers
    with SignalSourceHistoryStoreV1(history_path) as history:
        with ShadowDecisionRuntimeV1(
            root=runtime_root, config=_config(history), allow_test_root=True,
            now=lambda: T3, code_head=HEAD, trigger_source=source,
            canonical_publication=True,
        ) as restarted:
            restarted.process_cycle(now_utc=T3)
            assert restarted.state.publication_frontier()["generation"] == 8
            states = {
                event["lifecycle_state"]
                for event in restarted.state.frontier_lifecycle()
            }
            assert {
                "PUBLISHED", "OBSERVED", "WAITING_FOR_FRONTIER_MEMBERS",
                "MATERIALIZED", "READY", "CLOSED",
            }.issubset(states)
            lifecycle = tuple(
                event["lifecycle_state"]
                for event in restarted.state.frontier_lifecycle()
                if event["source_generation"] == 8
            )
            assert lifecycle == (
                "PUBLISHED", "OBSERVED", "WAITING_FOR_FRONTIER_MEMBERS",
                "MATERIALIZED", "READY", "CLOSED",
            )


def test_same_generation_changed_digest_is_a_true_contradiction(tmp_path):
    first_trigger = _trigger(order=1, identity="stable-generation-a")
    second_trigger = _trigger(order=2, identity="stable-generation-b")
    source = _MutableJointTriggerSource(
        (first_trigger,), _source_frontier((first_trigger,), generation=4),
    )
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with ShadowDecisionRuntimeV1(
            root=tmp_path / "runtime", config=_config(history),
            allow_test_root=True, now=lambda: T3, code_head=HEAD,
            trigger_source=source, canonical_publication=True,
        ) as runtime:
            runtime.process_cycle(now_utc=T3)
            source.triggers = (first_trigger, second_trigger)
            source.frontier = _source_frontier(source.triggers, generation=4)
            with pytest.raises(
                ShadowDecisionRuntimeStateErrorV1,
                match="generation identity changed",
            ):
                runtime.process_cycle(now_utc=T3)


def test_final_frozen_frontier_missing_members_names_exact_ids(tmp_path):
    first_trigger = _trigger(order=1, identity="final-present")
    missing_trigger = _trigger(order=2, identity="final-missing")
    frontier = _source_frontier(
        (first_trigger, missing_trigger), generation=11, final_frozen=True,
    )
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(first_trigger)
            with pytest.raises(
                ShadowDecisionRuntimeStateErrorV1,
                match=missing_trigger.trigger_id,
            ):
                runtime.state.validate_frontier_readiness(
                    source_generation=11,
                    trigger_ids=tuple(frontier["trigger_ids"]),
                    durable_trigger_count=2,
                    identity_digest=frontier["identity_digest"],
                    max_evaluated_at_utc=frontier["max_evaluated_at_utc"],
                    max_durable_order=frontier["max_durable_order"],
                    max_trigger_kind=frontier["max_trigger_kind"],
                    max_trigger_id=frontier["max_trigger_id"],
                    producer_closed_at_utc=T3,
                    source_triggers={first_trigger.trigger_id: first_trigger},
                    observed_at_utc=T3, final_frozen=True,
                )


def _telemetry_size_for(tmp_path, tokens):
    policy = ShadowDecisionRuntimePolicyV1(
        max_pending_global=1000, max_pending_per_token=25, max_evaluations_per_cycle=1,
    )
    with SignalSourceHistoryStoreV1(tmp_path / f"history-{tokens}.sqlite3") as history:
        with _runtime(tmp_path / f"runtime-{tokens}", history, runtime_policy=policy) as runtime:
            for index in range(tokens):
                runtime.admit(_trigger(f"Tok{index:040d}", order=index, identity=f"t-{index}"))
            payload = runtime.process_cycle(now_utc=T3)
            persisted = runtime.state.telemetry()[-1]
            line = runtime.paths.telemetry.read_text(encoding="utf-8").splitlines()[-1]
    assert persisted["queue_pressure"]["per_token_summary"]["tokens"] == tokens
    return len(json.dumps(payload, sort_keys=True)), len(line)


def test_per_cycle_telemetry_size_is_independent_of_token_count(tmp_path):
    small = _telemetry_size_for(tmp_path, 3)
    large = _telemetry_size_for(tmp_path, 120)
    # Only digit-count differences in the summary integers are allowed.
    assert abs(large[0] - small[0]) < 40
    assert abs(large[1] - small[1]) < 40


def test_latency_series_matches_the_previous_unbounded_list_computation():
    import random
    from m3m3.campaign.shadow_decision_runtime_v1 import _LATENCY_WINDOW, _LatencySeriesV1

    rng = random.Random(8)
    series, reference = _LatencySeriesV1(), []
    assert len(series) == 0 and series.last == 0.0 and series.average == 0.0
    for index in range(_LATENCY_WINDOW * 3 + 17):
        value = rng.uniform(0.01, 900.0) if index % 5 else rng.choice((0.1, 0.2, 0.3, 1e-7))
        series.append(value)
        reference.append(value)
        if index % 97 == 0 or index > _LATENCY_WINDOW * 3:
            assert round(series.last, 6) == round(reference[-1], 6)
            assert round(series.average, 6) == round(sum(reference) / len(reference), 6)
    assert len(series) == len(reference)
    assert len(series.values()) == _LATENCY_WINDOW  # bounded memory
    assert series.values() == reference[-_LATENCY_WINDOW:]


def test_latency_series_can_retain_everything_for_replay_percentiles():
    from m3m3.campaign.shadow_decision_runtime_v1 import _LatencySeriesV1

    series = _LatencySeriesV1()
    series.retain_all = True
    for value in range(3000):
        series.append(float(value))
    assert series.values() == [float(value) for value in range(3000)]


def test_runtime_latency_summary_keeps_its_keys_and_exact_values(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _runtime(tmp_path / "runtime", history) as runtime:
            names = ("materialize", "bind", "fusion", "decision", "risk", "ledger", "end_to_end")
            assert runtime._latency_summary() == {
                f"{name}_{kind}": 0.0 for name in names for kind in ("last", "average")
            }
            for value in (1.0, 2.0, 4.5):
                runtime._latencies["risk"].append(value)
            summary = runtime._latency_summary()
            assert summary["risk_last"] == 4.5
            assert summary["risk_average"] == round((1.0 + 2.0 + 4.5) / 3, 6)
            assert list(summary) == [f"{n}_{k}" for n in names for k in ("last", "average")]
