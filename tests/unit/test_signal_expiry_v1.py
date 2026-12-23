from contextlib import ExitStack, closing
from dataclasses import replace
from datetime import datetime, timedelta
from functools import partial
import json
import sqlite3
from types import SimpleNamespace

import pytest

from m3m3.campaign import offline_replay_v1, prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import shadow_decision_runtime_v1 as runtime_module
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgePathsV1, DurableDecisionIntakeBridgeV1,
)
from m3m3.campaign.local_settings_v1 import LocalSettingsStoreV1
from m3m3.campaign.shadow_decision_runtime_v1 import (
    replay_shadow_decision_runtime_v1, snapshot_shadow_decision_runtime_for_replay_v1,
    snapshot_shadow_decision_segment_for_replay_v1, verify_sealed_signal_prefix_v1,
)
from m3m3.campaign.signal_expiry_sample_v1 import sample_signal_expirations_v1
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    MAX_SIGNAL_VALIDITY_SECONDS, ShadowDecisionFailureCodeV1, ShadowDecisionRuntimeCrashV1,
    ShadowDecisionRuntimeErrorV1, ShadowDecisionRuntimePolicyV1, ShadowDecisionRuntimeSafetyErrorV1,
    ShadowDecisionTriggerV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.decision_intake_bridge_state_v1 import DecisionIntakeBridgeStateStoreV1
from m3m3.storage.shadow_decision_runtime_state_v1 import ShadowDecisionRuntimeStateErrorV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1
from tests.fakes_capture_worker_v1 import FakeCaptureWorkerV1

from tests.unit.test_shadow_decision_runtime_v1 import (
    HEAD, T0, T1, T2, T3, TOKEN_A, TOKEN_B, _close_runtime_frontier,
    _contexts, _populate, _runtime, _strict_runtime, _trigger,
)


def _at(seconds=0, *, microseconds=0):
    return (datetime.fromisoformat(T0) + timedelta(seconds=seconds, microseconds=microseconds)).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")


def _policy(**kwargs):
    return ShadowDecisionRuntimePolicyV1(signal_validity_seconds=10, **kwargs)


@pytest.mark.parametrize(("boundary", "expected"), [
    (_at(10, microseconds=-1), "LEDGER_COMMITTED"),
    ("2026-10-14T14:00:10+02:00", "LEDGER_COMMITTED"),
    (_at(10, microseconds=1), "EXPIRED"),
])
def test_signal_age_exact_at_microsecond_precision(tmp_path, monkeypatch, boundary, expected):
    calls = []
    materialize = runtime_module.materialize_signal_sources_v1

    def observe(**kwargs):
        calls.append(kwargs["evaluated_at_utc"])
        return materialize(**kwargs)

    monkeypatch.setattr(runtime_module, "materialize_signal_sources_v1", observe)
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy()) as runtime:
            trigger = _trigger(at=T0)
            item = runtime.admit(trigger)
            _close_runtime_frontier(runtime, (trigger,))
            report = runtime.process_cycle(now_utc=boundary, record_telemetry=False)
            final = runtime.state.get_item(item.evaluation_id)
            assert final.state.value == expected
            assert report["pending"] == report["failed"] == 0
            if expected == "EXPIRED":
                assert calls == []
                row, = runtime.state.signal_replay_rows(canonical=True)
                receipt = runtime.state.expiration_receipt(trigger, row)
                assert receipt["age_microseconds"] == 10_000_001
                assert receipt["reason"] == "SIGNAL_VALIDITY_EXCEEDED"
                assert receipt["assessed_at_utc"] == boundary
                assert receipt["source_digest"] == trigger.source_digest
                assert receipt["evaluation_id"] == item.evaluation_id
                assert receipt["policy_fingerprint"] == runtime.config.policy_fingerprint
                assert final.attempt_count == runtime.ledger.entries_total == 0
            else:
                assert calls == [_at()]
                assert final.attempt_count == runtime.ledger.entries_total == 1


@pytest.mark.parametrize("value", [False, True, 0, -1, 1.0, 1.5, "5", MAX_SIGNAL_VALIDITY_SECONDS + 1])
def test_policy_rejects_invalid_configured_value(value):
    for policy in (campaign.CampaignPolicyV1, ShadowDecisionRuntimePolicyV1):
        with pytest.raises(ValueError, match="signal_validity_seconds"):
            policy(signal_validity_seconds=value)


def test_disabled_preserves_base_behavior_and_digest_inputs(tmp_path):
    assert "signal_validity_seconds" not in campaign.CampaignPolicyV1().to_dict()
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(tmp_path / "runtime", history) as runtime:
            trigger = _trigger(at=T0)
            item = runtime.admit(trigger)
            _close_runtime_frontier(runtime, (trigger,))
            assert runtime.process_cycle(now_utc=T3)["evaluations_committed"] == 1
            assert "signal_validity_seconds" not in runtime.config.runtime_policy.to_dict()
            assert runtime.state.get_item(item.evaluation_id).state.value == "LEDGER_COMMITTED"
            snapshot = snapshot_shadow_decision_runtime_for_replay_v1(runtime)
            assert snapshot.signal_boundary is None
            assert snapshot.digest == canonical_digest({
                "trigger_ids": (trigger.trigger_id,), "expected_rows": snapshot.expected_rows,
                "history_boundary_digest": snapshot.history_boundary.digest,
                "risk_boundary_digest": snapshot.risk_boundary.digest,
            })
        with _strict_runtime(tmp_path / "runtime", history) as resumed:
            assert resumed.state.get_item(item.evaluation_id).ledger_entry_id
        with pytest.raises(ShadowDecisionRuntimeStateErrorV1, match="policy/schema"):
            _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy())


def test_legacy_profiler_inventory_requires_no_expiry_schema():
    from scripts.analysis.c1_cost_sql import inventory

    statements = {statement.id: statement.sql for statement in inventory()}
    assert "trigger_time" in statements["drain.runtime.ready_items.1"]
    assert "attempt_boundary_utc" not in statements["drain.runtime.start_attempt"]


@pytest.mark.parametrize("foreground", [False, True])
def test_cli_settings_contract_detached_and_resume(tmp_path, monkeypatch, foreground):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "_git_head", lambda: HEAD)
    settings = LocalSettingsStoreV1(tmp_path)
    settings.update_campaign({"signal_validity_seconds": 55})
    expected = 55 if foreground else 11
    seen = []

    def run(manager):
        manager.bridges["solana"] = SimpleNamespace(paths=SimpleNamespace(
            risk_context_json=tmp_path / "risk-contexts.json",
        ))
        assert manager.policy.signal_validity_seconds == expected
        assert manager.contract["policy_digest"] == manager.policy.policy_digest
        assert manager._runtime_config("solana", None).runtime_policy.signal_validity_seconds == expected
        seen.append(manager.paths)
        return 0

    def spawn(paths):
        settings.update_campaign({"signal_validity_seconds": 66})
        assert campaign.main(["run", "--campaign-id", paths.campaign_id]) == 0
        return 123

    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", run)
    monkeypatch.setattr(campaign, "_spawn_manager", spawn)
    monkeypatch.setattr(campaign, "_wait_for_state", lambda *args: {"state": "RUNNING"})
    monkeypatch.setattr(campaign, "campaign_status_v1", lambda *args: {"state": "RUNNING"})
    monkeypatch.setattr(campaign, "assert_resumable_v1", lambda *args: None)
    flags = ["--foreground"] if foreground else ["--signal-validity-seconds", "11"]
    assert campaign.main(["start", "--campaign-id", "signal-lab", "--duration-seconds", "100",
                          "--checkpoint-interval", "10", *flags]) == 0
    assert campaign.main(["resume", "--campaign-id", "signal-lab"]) == 0
    assert len(seen) == 2 and seen[0] == seen[1]
    with pytest.raises(ValueError, match="CAMPAIGN_EFFECTIVE_POLICY_MISMATCH"):
        campaign.ProspectiveCalibrationCampaignV1(
            seen[0], campaign.CampaignPolicyV1(duration_seconds=100, checkpoint_interval_seconds=10),
        )


def test_yield_retains_boundary_after_restart_and_future_waits(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        root = tmp_path / "runtime"
        with _strict_runtime(root, history, runtime_policy=_policy()) as runtime:
            earlier = runtime.admit(_trigger(at=T0))
            future = runtime.admit(_trigger(at=T2, order=2))
            _close_runtime_frontier(runtime, (earlier.trigger, future.trigger))
            assert runtime.process_cycle(now_utc=T1, should_yield=lambda: True) == {"deadline_reached": True}
        with _strict_runtime(root, history, runtime_policy=_policy()) as runtime:
            result = runtime.process_cycle(now_utc=T3, record_telemetry=False)
            assert result["timestamp_utc"] == _at(10)
            assert result["states"] == {"LEDGER_COMMITTED": 1, "PENDING": 1}
            assert runtime.state.get_item(future.evaluation_id).attempt_count == 0
            assert runtime.process_cycle(now_utc=T2)["clock_behind"]
            assert runtime.process_cycle(now_utc=_at(30, microseconds=1))["evaluations_expired"] == 1
            assert runtime.process_cycle(now_utc=T1)["clock_behind"]
            assert runtime.admit(future.trigger).state.value == "EXPIRED"


@pytest.mark.parametrize("crash_point", [
    "AFTER_MATERIALIZATION", "AFTER_LEDGER_PREPARE", "AFTER_LEDGER_APPEND", "AFTER_LINK_BEFORE_COMMIT",
])
def test_restart_reconciles_prepared_work_before_expiring(crash_point, tmp_path):
    root = tmp_path / "runtime"
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _strict_runtime(root, history, runtime_policy=_policy()) as runtime:
            item = runtime.admit(_trigger(at=T0))
            _close_runtime_frontier(runtime, (item.trigger,))
            with pytest.raises(ShadowDecisionRuntimeCrashV1):
                runtime.process_cycle(now_utc=T1, crash_point=crash_point)
        with _strict_runtime(root, history, runtime_policy=_policy()) as runtime:
            runtime.process_cycle(now_utc=T3, canonical_drain=True)
            state = runtime.state.get_item(item.evaluation_id).state.value
            assert state == ("EXPIRED" if crash_point == "AFTER_MATERIALIZATION" else "LEDGER_COMMITTED")
            assert runtime.state._active_counts() == 0
            result = replay_shadow_decision_runtime_v1(runtime, replay_root=tmp_path / "replay", allow_test_root=True)
            assert result["status"] == "MATCH"


def test_deferred_head_blocks_canonical_gap_then_expires_before_retry(tmp_path):
    calls = []

    def provider(trigger):
        calls.append(trigger.trigger_id)
        if trigger.token_address == TOKEN_A:
            raise ShadowDecisionRuntimeErrorV1(ShadowDecisionFailureCodeV1.MISSING_SOURCE, transient=True)
        return _contexts(trigger)

    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        for token in (TOKEN_A, TOKEN_B):
            _populate(history, token)
        with _strict_runtime(tmp_path / "runtime", history, provider=provider,
                             runtime_policy=_policy(retry_backoff_seconds=60)) as runtime:
            head = runtime.admit(_trigger(at=T0))
            later = runtime.admit(_trigger(TOKEN_B, at=_at(2), order=2))
            _close_runtime_frontier(runtime, (head.trigger, later.trigger))
            assert runtime.process_cycle(now_utc=T1)["states"] == {"DEFERRED": 1, "PENDING": 1}
            assert calls == [head.trigger.trigger_id]
            assert runtime.process_cycle(now_utc=_at(11))["states"] == {"EXPIRED": 1, "LEDGER_COMMITTED": 1}
            assert calls == [head.trigger.trigger_id, later.trigger.trigger_id]
            assert runtime.state.get_item(head.evaluation_id).attempt_count == 1
            assert runtime.state.cursors()[0]["trigger_id"] == later.trigger.trigger_id


def test_waiting_and_admitted_expire_under_same_budget_and_release_slots(tmp_path, monkeypatch):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_B)
        policy = _policy(max_pending_global=1, max_pending_per_token=1, max_evaluations_per_cycle=1)
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=policy) as runtime:
            admit = runtime.admit(_trigger(at=_at(1), order=2))
            wait = runtime.admit(_trigger(at=T0))
            quiet = runtime.admit(_trigger(TOKEN_B, at=T2, order=3))
            _close_runtime_frontier(runtime, (admit.trigger, wait.trigger, quiet.trigger))
            expirations = []
            expire = runtime.state.expire_item

            def observe(item, **kwargs):
                expirations.append((item.trigger.trigger_id, item.admission_state.value))
                return expire(item, **kwargs)

            monkeypatch.setattr(runtime.state, "expire_item", observe)
            for expected in (1, 1, 0):
                assert runtime.process_cycle(now_utc=T3, drain_all=True, record_telemetry=False)[
                    "expired_this_cycle"
                ] == expected
            assert expirations == [(wait.trigger.trigger_id, "WAITING"), (admit.trigger.trigger_id, "ADMITTED")]
            assert runtime.state.get_item(quiet.evaluation_id).state.value == "LEDGER_COMMITTED"
            assert runtime.state._active_counts() == 0
            assert runtime.state._active_by_token == {}


def test_expiration_and_receipt_roll_back_together_then_restart(tmp_path, monkeypatch):
    root = tmp_path / "runtime"
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _strict_runtime(root, history, runtime_policy=_policy()) as runtime:
            item = runtime.admit(_trigger())
            _close_runtime_frontier(runtime, (item.trigger,))

            def crash(_evaluation_id):
                raise ShadowDecisionRuntimeCrashV1("inside expiration transaction")

            monkeypatch.setattr(runtime.state, "_mark_scheduled", crash)
            with pytest.raises(ShadowDecisionRuntimeCrashV1, match="expiration transaction"):
                runtime.process_cycle(now_utc=T3)
            row, = runtime.state.signal_replay_rows(canonical=True)
            assert row["state"] == "PENDING" and row["expiration_json"] is None
            assert runtime.state._active_counts() == 1
        with _strict_runtime(root, history, runtime_policy=_policy()) as runtime:
            assert runtime.process_cycle(now_utc=T3)["evaluations_expired"] == 1
            assert runtime.admit(item.trigger).state.value == "EXPIRED"
            assert runtime.state._active_counts() == 0


def test_expiry_selection_and_rolling_are_bounded_beyond_terminal_history(tmp_path, monkeypatch):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        policy = _policy(max_pending_global=500, max_pending_per_token=500, max_evaluations_per_cycle=100)
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=policy) as runtime:
            triggers = tuple(_trigger(order=index + 1) for index in range(401))
            for trigger in triggers:
                runtime.admit(trigger)
            _close_runtime_frontier(runtime, triggers)
            for _ in range(4):
                assert runtime.process_cycle(now_utc=T3, record_telemetry=False)["expired_this_cycle"] == 100

            calls = []
            db = runtime.state._connection
            db.set_progress_handler(lambda: calls.append(1) and 0, 1)
            try:
                candidates = runtime.state.signal_work_items(now_utc=_at(30), limit=1, canonical=True)
            finally:
                db.set_progress_handler(None, 0)
            assert [item.trigger.trigger_id for item in candidates] == [triggers[-1].trigger_id]
            assert len(calls) < 200  # index seeks plus one typed item, independent of the terminal prefix
            assert runtime.process_cycle(now_utc=T3, record_telemetry=False)["expired"] == 401
            rows, _ = snapshot_shadow_decision_segment_for_replay_v1(runtime, after_sequence=0, limit=400)
            prefix = rows.signal_boundary.prefix()

            def no_history(*args, **kwargs):
                pytest.fail("rolling replay read the full source history")

            monkeypatch.setattr(runtime.state, "all_items", no_history)
            monkeypatch.setattr(runtime.state, "known_trigger_ids", no_history)
            monkeypatch.setattr(runtime.state, "publication_frontier", no_history)
            monkeypatch.setattr(runtime.ledger, "entries", no_history)
            tail, sequence = snapshot_shadow_decision_segment_for_replay_v1(
                runtime, after_sequence=0, limit=1,
                after_position=prefix["verified_position"], prefix_digest=prefix["verified_signal_digest"],
            )
            assert sequence == 0 and tail.triggers == (triggers[-1],)
            assert tail.signal_boundary.prefix()["verified_position"] == 401


@pytest.mark.parametrize("expired_positions", [(0,), (1,), (2,), (0, 1, 2)])
def test_full_and_rolling_replay_cover_ordered_gaps_and_expiry_only(tmp_path, expired_positions):
    root = tmp_path / "runtime"
    replay_root = tmp_path / "rolling"
    policy = _policy(max_evaluations_per_cycle=1)
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        triggers = tuple(_trigger(at=_at(20 * index), order=index + 1) for index in range(3))
        with _strict_runtime(root, history, runtime_policy=policy) as runtime:
            items = [runtime.admit(trigger) for trigger in triggers]
            _close_runtime_frontier(runtime, triggers)
        for index in range(3):
            now = _at(20 * index + (11 if index in expired_positions else 10))
            with _strict_runtime(root, history, runtime_policy=policy) as runtime:
                runtime.process_cycle(now_utc=now, record_telemetry=False)
        with _strict_runtime(root, history, runtime_policy=policy) as runtime:
            sequence, position, digest = 0, 0, None
            for index in range(3):
                snapshot, sequence = snapshot_shadow_decision_segment_for_replay_v1(
                    runtime, after_sequence=sequence, limit=1, after_position=position, prefix_digest=digest,
                )
                result = replay_shadow_decision_runtime_v1(
                    snapshot=snapshot, replay_root=replay_root, allow_test_root=True, incremental=True,
                )
                assert result["status"] == "MATCH" and result["head_sequence"] == sequence
                assert result["expired_count"] == (index in expired_positions)
                position, digest = result["verified_position"], result["verified_signal_digest"]
            assert position == 3
            full = replay_shadow_decision_runtime_v1(runtime, replay_root=tmp_path / "full", allow_test_root=True)
            assert full["status"] == "MATCH" and full["verified_signal_digest"] == digest
            assert full["expired_count"] == len(expired_positions)
            assert runtime.ledger.entries_total == 3 - len(expired_positions)
            assert [entry.content.evaluation_id for entry in runtime.ledger.entries()] == [
                item.evaluation_id for index, item in enumerate(items) if index not in expired_positions
            ]
            assert len(runtime.state.cursors()) == (sequence > 0)
            if sequence:
                last = max(index for index in range(3) if index not in expired_positions)
                assert runtime.state.cursors()[0]["trigger_id"] == triggers[last].trigger_id


def test_full_replay_preserves_late_append_order_and_expired_earlier_trigger(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history, runtime_policy=_policy()) as runtime:
            newest = runtime.admit(_trigger(at=_at(20), order=3))
            runtime.process_cycle(now_utc=_at(22))
            late = runtime.admit(_trigger(at=_at(17), order=2))
            stale = runtime.admit(_trigger(at=_at(5)))
            runtime.process_cycle(now_utc=_at(27))
            assert runtime.state.get_item(late.evaluation_id).late_arrival is True
            assert runtime.state.get_item(stale.evaluation_id).state.value == "EXPIRED"
            assert runtime.state.cursors()[0]["trigger_id"] == newest.trigger.trigger_id
            result = replay_shadow_decision_runtime_v1(runtime, replay_root=tmp_path / "replay", allow_test_root=True)
            assert result["status"] == "MATCH" and result["expired_count"] == 1


@pytest.mark.parametrize("corruption", ["missing", "age", "reason", "expiry_time", "policy", "disjoint", "frontier", "contradiction"])
def test_replay_rejects_missing_corrupt_and_disjoint_evidence(tmp_path, corruption):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy()) as runtime:
            item = runtime.admit(_trigger())
            _close_runtime_frontier(runtime, (item.trigger,))
            runtime.process_cycle(now_utc=T3)
            db = runtime.state._connection
            item_table = "shadow_decision_runtime_item_v1"
            updates = {
                "missing": "expiration_json=NULL",
                "disjoint": "closed_position=NULL",
                "contradiction": "ledger_entry_id='contradictory'",
            }
            fields = {
                "age": ("age_microseconds", 30_000_001), "reason": ("reason", "UNKNOWN"),
                "policy": ("signal_validity_seconds", 20), "expiry_time": ("assessed_at_utc", _at(31)),
            }
            if corruption in updates:
                db.execute(f"UPDATE {item_table} SET {updates[corruption]}")
            elif corruption == "frontier":
                db.execute("DELETE FROM shadow_decision_publication_closed_trigger_v1")
            else:
                original, = db.execute(f"SELECT expiration_json FROM {item_table}").fetchone()
                receipt = json.loads(original)
                name, value = fields[corruption]
                receipt[name] = value
                db.execute(f"UPDATE {item_table} SET expiration_json=?,expiration_digest=?",
                           (json.dumps(receipt), canonical_digest(receipt)))
            for snapshot in (
                partial(snapshot_shadow_decision_segment_for_replay_v1, after_sequence=0),
                snapshot_shadow_decision_runtime_for_replay_v1,
            ):
                with pytest.raises((ShadowDecisionRuntimeStateErrorV1, ShadowDecisionRuntimeSafetyErrorV1)):
                    snapshot(runtime)


def test_replay_rejects_removed_snapshot_proof_and_changed_prefix(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        with _strict_runtime(tmp_path / "runtime", history, runtime_policy=_policy()) as runtime:
            item = runtime.admit(_trigger())
            _close_runtime_frontier(runtime, (item.trigger,))
            runtime.process_cycle(now_utc=T3)
            snapshot = snapshot_shadow_decision_runtime_for_replay_v1(runtime)
            with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1, match="PROOF_REQUIRED"):
                replay_shadow_decision_runtime_v1(
                    snapshot=replace(snapshot, signal_boundary=None, triggers=()),
                    replay_root=tmp_path / "replay", allow_test_root=True,
                )
            with pytest.raises(ShadowDecisionRuntimeSafetyErrorV1, match="PREFIX_CHANGED"):
                verify_sealed_signal_prefix_v1(runtime, position=1, sequence=0, digest="f" * 64)


def _campaign_trigger(chain, index, at):
    sample = _trigger(at=at, order=index)
    return ShadowDecisionTriggerV1.create(
        chain=chain, network="mainnet", token_address=TOKEN_A if chain == "solana" else "0x" + "a" * 40,
        trigger_kind=sample.trigger_kind, trigger_identity=sample.trigger_identity,
        evaluated_at_utc=at, durable_order=index, source_digest=sample.source_digest,
    )


def _record(store, trigger):
    store.record_source(
        source_name="synthetic", source_row_id=trigger.trigger_id, source_digest=trigger.source_digest,
        source_event_at_utc=trigger.evaluated_at_utc, available_at_utc=trigger.evaluated_at_utc,
        metadata={}, triggers=(trigger,), risk_records=({
            "context_id": trigger.trigger_id, "trigger_id": trigger.trigger_id,
            "chain": trigger.chain, "network": trigger.network, "token_address": trigger.token_address,
            "available_at_utc": trigger.evaluated_at_utc, "complete": False, "missing_fields": ["portfolio"],
            "payload": {"known_fields": {"system": {"execution_enabled": False}}},
        },),
    )


def test_manager_rolling_final_drain_checkpoint_offline_and_sealed_sampler(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_module, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "utc_now", lambda: T3)
    monkeypatch.setattr(campaign, "ROLLING_REPLAY_SEGMENT_LIMIT", 1)
    paths = campaign.create_campaign_v1(
        "expiry-lab", campaign.CampaignPolicyV1(signal_validity_seconds=10),
        repository_root=tmp_path, code_head=HEAD, created_at_utc=T0,
    )
    manager = campaign.ProspectiveCalibrationCampaignV1(paths)
    with ExitStack() as stack:
        for chain in campaign.CHAINS:
            intake = DurableDecisionIntakeBridgePathsV1.create(paths.intake_root(chain), allow_test_root=True)
            with SignalSourceHistoryStoreV1(intake.history_db):
                pass
            bridge_state = stack.enter_context(DecisionIntakeBridgeStateStoreV1(
                intake.state_db, policy_digest="test", risk_seed_digest="test",
            ))
            count = 3 if chain == "solana" else 2
            for index, at in enumerate((T0, T1, T2)[:count], 1):
                _record(bridge_state, _campaign_trigger(chain, index, at))
            # At T2 only the oldest trigger is expired. Do not close newer
            # source members until the final stop barrier.
            bridge_state.close_publication_frontier(
                closed_through_utc=_at(5), producer_closed_at_utc=T2, closed_prefix=True,
            )
            bridge = SimpleNamespace(chain=chain, state=bridge_state, paths=intake,
                                     strict_evidence=False, admission=None)
            bridge.freeze_existing_publication_frontier = partial(
                DurableDecisionIntakeBridgeV1.freeze_existing_publication_frontier, bridge,
            )
            manager.bridges[chain] = bridge
            manager.capture_workers[chain] = FakeCaptureWorkerV1(SimpleNamespace(cycle=lambda **_: {}))

        manager._reopen_main_thread_runtimes_after_parallel_drain()
        stack.callback(manager._close_main_thread_runtimes_for_parallel_drain)
        for runtime in manager.runtimes.values():
            assert runtime.process_cycle(now_utc=T2)["evaluations_expired"] == 1
        rolling = manager._rolling_replay()
        assert all(record["verified_position"] == 1 and record["verified_sequence"] == 0
                   for record in rolling["chains"].values())
        assert manager._rolling_replay() == rolling
        drain = manager._drain_pipeline(max_cycles=5, timeout_seconds=10)
        assert drain["blocking_total"] == drain["admitted_delta"] == 0
        assert all(chain["expired"] == 2 for chain in drain["per_chain"].values())
        checkpoint = manager._checkpoint()
        assert checkpoint["identity_audit"]["failures"] == 0
        assert checkpoint["durable_counts"]["expired_evaluations"] == dict.fromkeys(campaign.CHAINS, 2)
        tails, heads = manager._freeze_replay_tails()
        final = manager._replay(tails, timeout_seconds=10, incremental=True)
        for chain in campaign.CHAINS:
            assert final[chain]["status"] == "MATCH" and final[chain]["expired_count"] == 1
            assert final[chain]["verified_position"] == heads[chain]["verified_position"]
            assert final[chain]["verified_signal_digest"] == heads[chain]["verified_signal_digest"]
        for runtime in manager.runtimes.values():
            runtime.close(clean=True)
        manager.runtimes.clear()
    campaign._transition(paths, "CLOSED")
    offline = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "offline", executed_code_head=HEAD,
    )
    assert offline["status"] == "MATCH" and offline["sources_unchanged"]
    assert offline["chains"]["robinhood"]["expected_count"] == 0
    assert offline["chains"]["solana"]["expected_count"] == 1
    assert all(chain["expired_count"] == 2 for chain in offline["chains"].values())
    before = offline_replay_v1._digest_tree(paths.repository_root / "data")
    sample = sample_signal_expirations_v1(paths, seed="synthetic-c3", limit=1)
    assert sample == sample_signal_expirations_v1(paths, seed="synthetic-c3", limit=1)
    all_receipts = sample_signal_expirations_v1(paths, seed="synthetic-c3", limit=2)
    for chain in campaign.CHAINS:
        assert sample["chains"][chain]["sample"] == all_receipts["chains"][chain]["sample"][:1]
        assert sample["chains"][chain]["expired"] == 2
    assert offline_replay_v1._digest_tree(paths.repository_root / "data") == before
    state = paths.runtime_root("solana") / "state/runtime.sqlite3"
    with closing(sqlite3.connect(state)) as connection:
        evaluation_id, assessed, original_json, original_digest = connection.execute(
            """SELECT evaluation_id,updated_at_utc,expiration_json,expiration_digest
               FROM shadow_decision_runtime_item_v1 WHERE closed_position=1"""
        ).fetchone()
        receipt = json.loads(original_json)
        receipt["assessed_at_utc"] = _at(21)
        receipt["age_microseconds"] = 21_000_000
        update = """UPDATE shadow_decision_runtime_item_v1
                    SET updated_at_utc=?,expiration_json=?,expiration_digest=? WHERE evaluation_id=?"""
        connection.execute(update, (_at(21), json.dumps(receipt), canonical_digest(receipt), evaluation_id))
        connection.commit()
    rewritten = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "rewritten", chains=("solana",), executed_code_head=HEAD,
    )
    assert rewritten["status"] == "ERROR" and "SEALED_SIGNAL_PROOF_MISMATCH" in rewritten["chains"]["solana"]["error"]
    with closing(sqlite3.connect(state)) as connection:
        connection.execute(update, (assessed, original_json, original_digest, evaluation_id))
        connection.commit()
    with closing(sqlite3.connect(paths.intake_root("solana") / "bridge-state.sqlite3")) as connection:
        connection.execute("DELETE FROM decision_intake_publication_closed_trigger_v1")
        connection.commit()
    corrupted = offline_replay_v1.offline_replay_campaign_v1(
        paths, work_dir=tmp_path / "rejected", chains=("solana",), executed_code_head=HEAD,
    )
    assert corrupted["status"] == "ERROR" and "INTAKE_FRONTIER_MISMATCH" in corrupted["chains"]["solana"]["error"]
