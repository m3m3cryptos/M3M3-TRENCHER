from __future__ import annotations

import json
import sqlite3

import pytest

from m3m3.campaign.prospective_shadow_finalization_v1 import (
    ProcessExitV1, ProspectiveFinalizationErrorV1, ProspectiveProcessRegistryV1,
    ProspectiveShadowFinalizerV1,
)
from m3m3.campaign.prospective_decision_drain_v1 import (
    FINAL_REPLAY_REPORT_SCHEMA_V1, ProspectiveDecisionDrainContractV1,
    freeze_final_trigger_frontier_v1, persist_final_replay_report_v1,
)
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1


class FakeControl:
    def __init__(self, alive=(), births=None):
        self.live = set(alive)
        self.wait_codes = {pid: 0 for pid in alive}
        self.births = dict(births or {pid: float(pid) for pid in alive})
        self.terminated = []
        self.killed = []

    def alive(self, pid):
        return pid in self.live

    def process_create_time(self, pid):
        return self.births.get(pid) if pid in self.live else None

    def wait(self, pid, timeout):
        code = self.wait_codes.get(pid)
        if code is not None:
            self.live.discard(pid)
        return code

    def terminate_tree(self, pid):
        self.terminated.append(pid)

    def kill_tree(self, pid):
        self.killed.append(pid)


def _registry(tmp_path, *, clock=lambda: "2026-10-16T10:00:00Z"):
    return ProspectiveProcessRegistryV1(
        tmp_path / "run", run_id="prospective-fixture", clock=clock,
    )


def _start(registry, component, pid, session="one"):
    registry.start(
        component, wrapper_pid=999, worker_pid=pid,
        expected_stop_utc="2026-10-16T16:00:00Z", session_id=session,
    )


def _empty_decision_contract(tmp_path):
    root = tmp_path / "decision-data"
    intake = root / "intake.sqlite3"
    runtime = root / "runtime.sqlite3"
    ledger = root / "ledger.sqlite3"
    root.mkdir(parents=True)
    with sqlite3.connect(intake) as connection:
        connection.execute(
            """CREATE TABLE decision_intake_trigger_v1(
                   trigger_id TEXT PRIMARY KEY,evaluated_at_utc TEXT NOT NULL,
                   durable_order INTEGER NOT NULL)"""
        )
    with sqlite3.connect(runtime) as connection:
        connection.executescript(
            """CREATE TABLE shadow_decision_trigger_v1(trigger_id TEXT PRIMARY KEY);
               CREATE TABLE shadow_decision_runtime_item_v1(
                   trigger_id TEXT NOT NULL,evaluation_id TEXT PRIMARY KEY,
                   state TEXT NOT NULL,ledger_entry_id TEXT);"""
        )
    ShadowDecisionLedgerStoreV1(ledger).close()
    contract = ProspectiveDecisionDrainContractV1(
        "prospective-fixture", intake, runtime, ledger,
        root / "frontier.json", root / "convergence.json",
        root / "replay.json",
    )
    freeze_final_trigger_frontier_v1(
        contract, producer_closed_at_utc="2026-10-16T16:00:00Z",
    )
    persist_final_replay_report_v1(contract, {
        "schema_version": FINAL_REPLAY_REPORT_SCHEMA_V1, "status": "MATCH",
    })
    return contract


def test_collector_nonzero_is_failed_and_never_normal_finalization(tmp_path):
    registry = _registry(tmp_path)
    _start(registry, "collector", 10)
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(),
    )
    assert not finalizer.collector_segment_exit(
        exit_code=1, reported_stop_reason="PROCESS_FAILED",
        scheduled_restart=True,
    )
    assert registry.latest("collector")["status"] == "FAILED"
    called = []
    with pytest.raises(ProspectiveFinalizationErrorV1, match="collector"):
        finalizer.finalize(
            outcome_finalizer=lambda: called.append("outcome") or 0,
            dataset_finalizer=lambda: called.append("dataset") or 0,
        )
    assert called == []
    assert registry.value["status"] == "FINALIZATION_FAILED"
    assert registry.latest("finalizer")["worker_exit_code"] == 1


def test_collector_crash_coordinates_shutdown_of_all_other_writers(tmp_path):
    registry = _registry(tmp_path)
    _start(registry, "collector", 10)
    for component, pid in (
        ("decision_runtime", 20), ("intake", 30), ("market_producer", 40),
    ):
        _start(registry, component, pid)
    control = FakeControl(alive=(20, 30, 40))
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control,
    )
    requested = []
    assert not finalizer.settle_collector_segment(
        exit_code=1, reported_stop_reason="PROCESS_FAILED",
        scheduled_restart=True,
        graceful_requests={
            component: (lambda name=component: requested.append(name))
            for component in (
                "decision_runtime", "intake", "market_producer",
            )
        },
        shutdown_timeout_seconds=0,
    )
    assert requested == ["market_producer", "intake", "decision_runtime"]
    assert registry.active_components() == ()
    assert all(
        registry.latest(component)["worker_exit_code"] == 0
        for component in ("decision_runtime", "intake", "market_producer")
    )


def test_scheduled_restart_is_distinct_and_second_session_finishes(tmp_path):
    registry = _registry(tmp_path)
    _start(registry, "collector", 10, "segment-1")
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(),
    )
    assert finalizer.collector_segment_exit(
        exit_code=0, reported_stop_reason="DURATION_REACHED",
        scheduled_restart=True,
    )
    assert registry.latest("collector")["stop_reason"] == "SCHEDULED_RESTART"
    _start(registry, "collector", 11, "segment-2")
    assert not finalizer.collector_segment_exit(
        exit_code=0, reported_stop_reason="DURATION_REACHED",
        scheduled_restart=False,
    )
    sessions = registry.value["components"]["collector"]
    assert [item["exit_code"] for item in sessions] == [0, 0]
    assert [item["stop_reason"] for item in sessions] == [
        "SCHEDULED_RESTART", "DURATION_REACHED",
    ]
    assert {item["expected_stop_utc"] for item in sessions} == {
        "2026-10-16T16:00:00Z",
    }


def test_process_registry_reopens_without_losing_restart_history(tmp_path):
    registry = _registry(tmp_path)
    _start(registry, "collector", 10, "segment-1")
    registry.stop(ProcessExitV1(
        "collector", 0, "SCHEDULED_RESTART",
        "2026-10-16T11:00:00Z", "SELF_STOP",
    ))
    reopened = ProspectiveProcessRegistryV1(
        registry.root, run_id="prospective-fixture",
        clock=lambda: "2026-10-16T11:00:01Z",
    )
    _start(reopened, "collector", 11, "segment-2")
    sessions = reopened.value["components"]["collector"]
    assert [item["session_id"] for item in sessions] == [
        "segment-1", "segment-2",
    ]
    assert sessions[0]["worker_exit_code"] == 0
    with pytest.raises(ProspectiveFinalizationErrorV1, match="identity"):
        ProspectiveProcessRegistryV1(
            registry.root, run_id="different-run",
        )


def test_success_shutdown_barrier_then_finalizers(tmp_path):
    registry = _registry(tmp_path)
    control = FakeControl(alive=(20, 30, 40))
    _start(registry, "collector", 10)
    _start(registry, "decision_runtime", 20)
    _start(registry, "intake", 30)
    _start(registry, "market_producer", 40)
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control,
        decision_drain=_empty_decision_contract(tmp_path),
    )
    finalizer.collector_segment_exit(
        exit_code=0, reported_stop_reason="DURATION_REACHED",
        scheduled_restart=False,
    )
    requested = []
    results = finalizer.shutdown_writers({
        component: (lambda name=component: requested.append(name))
        for component in ("decision_runtime", "intake", "market_producer")
    })
    assert [item.component for item in results] == [
        "market_producer", "intake", "decision_runtime",
    ]
    assert requested == ["market_producer", "intake", "decision_runtime"]
    report = finalizer.finalize(
        outcome_finalizer=lambda: 0, dataset_finalizer=lambda: 0,
    )
    assert report["status"] == "COMPLETE"
    assert report["finalization_barrier"] == "VERIFIED"
    durable = json.loads((
        registry.root / "reports" / "finalization.json"
    ).read_text())
    assert durable["exit_codes"] == {
        "dataset_final": 0, "finalizer": 0, "outcome_final": 0,
    }
    assert registry.latest("finalizer")["worker_exit_code"] == 0
    assert registry.latest("finalizer")["wrapper_exit_code"] == 0


def test_missing_final_replay_blocks_outcome_and_dataset(tmp_path):
    registry = _registry(tmp_path)
    contract = _empty_decision_contract(tmp_path)
    contract.replay_report_path.unlink()
    _start(registry, "collector", 10)
    for component, pid in (
        ("market_producer", 20), ("intake", 30), ("decision_runtime", 40),
    ):
        _start(registry, component, pid)
        registry.stop(ProcessExitV1(
            component, 0,
            "FRONTIER_DRAINED" if component == "decision_runtime" else "GRACEFUL_STOP",
            "2026-10-16T16:00:00Z", "SELF_STOP",
        ))
    registry.stop(ProcessExitV1(
        "collector", 0, "DURATION_REACHED",
        "2026-10-16T16:00:00Z", "SELF_STOP",
    ))
    called = []
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(), decision_drain=contract,
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="REPLAY_NOT_MATCH"):
        finalizer.finalize(
            outcome_finalizer=lambda: called.append("outcome") or 0,
            dataset_finalizer=lambda: called.append("dataset") or 0,
        )
    assert called == []
    assert registry.value["status"] == "FINALIZATION_FAILED"


def test_shutdown_timeout_fails_and_blocks_finalizers(tmp_path):
    registry = _registry(tmp_path)
    control = FakeControl(alive=(20,))
    control.wait_codes[20] = None
    _start(registry, "decision_runtime", 20)
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control,
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="did not stop"):
        finalizer.stop_component(
            "decision_runtime", graceful_request=lambda: None,
            graceful_timeout_seconds=0, escalation_timeout_seconds=0,
        )
    assert control.terminated == [20]
    assert control.killed == [20]
    assert registry.latest("decision_runtime")["status"] == "FAILED"


def test_separate_wrapper_and_worker_exit_codes_are_durable(tmp_path):
    registry = _registry(tmp_path)
    _start(registry, "collector", 10)
    registry.stop(ProcessExitV1(
        "collector", 0, "DURATION_REACHED",
        "2026-10-16T16:00:00Z", "SELF_STOP",
    ))
    registry.record_wrapper_exit(
        "collector", exit_code=7,
        actual_stop_utc="2026-10-16T16:00:01Z",
    )
    record = registry.latest("collector")
    assert record["worker_exit_code"] == 0
    assert record["wrapper_exit_code"] == 7
    assert record["status"] == "FAILED"
    assert registry.value["status"] == "FAILED"


def test_dead_unsettled_worker_is_not_inferred_as_success(tmp_path):
    registry = _registry(tmp_path)
    _start(registry, "decision_runtime", 20)
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(),
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="recorded code"):
        finalizer.stop_component(
            "decision_runtime", graceful_request=lambda: None,
        )
    record = registry.latest("decision_runtime")
    assert record["worker_exit_code"] == 3
    assert record["stop_reason"] == "EXIT_CODE_UNAVAILABLE"
    assert record["status"] == "FAILED"


def test_writer_guard_blocks_finalization_even_after_process_exit(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text("20", encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=999, worker_pid=20,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    registry.stop(ProcessExitV1(
        "decision_runtime", 0, "GRACEFUL_STOP",
        "2026-10-16T16:00:00Z", "SELF_STOP",
    ))
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(),
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="writer guard"):
        finalizer.assert_finalization_barrier()


def test_finalizer_failure_persists_its_real_nonzero_contract(tmp_path):
    registry = _registry(tmp_path)
    _start(registry, "collector", 10)
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(),
    )
    finalizer.collector_segment_exit(
        exit_code=0, reported_stop_reason="DURATION_REACHED",
        scheduled_restart=False,
    )
    with pytest.raises(RuntimeError, match="outcome failed"):
        finalizer.finalize(
            outcome_finalizer=lambda: (_ for _ in ()).throw(
                RuntimeError("outcome failed")
            ),
            dataset_finalizer=lambda: 0,
        )
    assert registry.latest("outcome_final")["worker_exit_code"] == 1
    assert registry.latest("finalizer")["worker_exit_code"] == 1
    assert registry.value["status"] == "FINALIZATION_FAILED"
    report = json.loads((
        registry.root / "reports" / "finalization.json"
    ).read_text(encoding="utf-8"))
    assert report["status"] == "FINALIZATION_FAILED"
    assert report["exit_codes"] == {"finalizer": 1}
    assert report["error_type"] == "RuntimeError"


def test_any_critical_failure_stops_collector_and_every_other_writer(tmp_path):
    registry = _registry(tmp_path)
    for component, pid in (
        ("collector", 10), ("decision_runtime", 20),
        ("intake", 30), ("market_producer", 40),
    ):
        _start(registry, component, pid)
    control = FakeControl(alive=(10, 20, 40))
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control,
    )
    requested = []
    stopped = finalizer.contain_component_failure(
        "intake", exit_code=1,
        graceful_requests={
            component: (lambda name=component: requested.append(name))
            for component in (
                "collector", "decision_runtime", "market_producer",
            )
        },
        timeout_seconds=0,
    )
    assert [item.component for item in stopped] == [
        "collector", "market_producer", "decision_runtime",
    ]
    assert requested == ["collector", "market_producer", "decision_runtime"]
    assert registry.active_components() == ()
    assert registry.value["status"] == "FAILED"
    assert registry.latest("intake")["worker_exit_code"] == 1
    assert all(not control.alive(pid) for pid in (10, 20, 30, 40))
    called = []
    with pytest.raises(ProspectiveFinalizationErrorV1, match="run failed"):
        finalizer.finalize(
            outcome_finalizer=lambda: called.append("outcome") or 0,
            dataset_finalizer=lambda: called.append("dataset") or 0,
        )
    assert called == []


def test_reconcile_dead_runtime_recovers_only_stale_owned_guard(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({"pid": 20, "owner_id": "dead"}), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=999, worker_pid=20,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    reconciled = registry.reconcile(FakeControl())
    assert reconciled == ("decision_runtime",)
    assert not guard.exists()
    record = registry.latest("decision_runtime")
    assert record["status"] == "STALE_RECOVERED"
    assert record["writer_guard_recovered"] is True
    assert record["stop_reason"] == "STALE_WRITER_GUARD_RECOVERED"
    assert registry.active_components() == ()


def test_reconcile_never_removes_guard_owned_by_live_process(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 21, "owner_id": "live", "process_create_time": 21.0,
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=999, worker_pid=20,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    registry.reconcile(FakeControl(alive=(21,)))
    assert guard.exists()
    record = registry.latest("decision_runtime")
    assert record["status"] == "FAILED"
    assert record["stop_reason"] == "WRITER_GUARD_OWNER_ALIVE"


def test_reconcile_never_deletes_malformed_writer_guard(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text("not-json", encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=999, worker_pid=20,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    registry.reconcile(FakeControl())
    assert guard.exists()
    record = registry.latest("decision_runtime")
    assert record["status"] == "FAILED"
    assert record["stop_reason"] == "WRITER_GUARD_INVALID"


def test_forced_runtime_stop_recovers_dead_owner_writer_guard(tmp_path):
    class TerminatingControl(FakeControl):
        def terminate_tree(self, pid):
            super().terminate_tree(pid)
            self.wait_codes[pid] = 15

    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 20, "owner_id": "runtime", "process_create_time": 20.0,
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=999, worker_pid=20,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    control = TerminatingControl(alive=(20,))
    control.wait_codes[20] = None
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control,
    )
    result = finalizer.stop_component(
        "decision_runtime", graceful_request=lambda: None,
        graceful_timeout_seconds=0, escalation_timeout_seconds=0,
    )
    assert result.exit_code == 15
    assert not guard.exists()
    assert registry.latest("decision_runtime")["writer_guard_recovered"] is True


def test_forced_termination_with_live_real_owner_fails_closed(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 18268, "owner_id": "real-owner",
        "process_create_time": 100.0,
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=21256, worker_pid=21256,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    control = FakeControl(alive=(18268,), births={18268: 100.0})
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control,
        guard_recovery_timeout_seconds=0,
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="remains live"):
        finalizer._recover_stale_writer_guard("decision_runtime")
    assert guard.exists()
    assert registry.latest("decision_runtime")[
        "writer_guard_recovery_error"
    ]


def test_reused_pid_with_different_birth_identity_is_never_deleted(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 18268, "owner_id": "original",
        "process_create_time": 100.0,
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=21256, worker_pid=21256,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry,
        control=FakeControl(alive=(18268,), births={18268: 200.0}),
        guard_recovery_timeout_seconds=0,
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="PID_REUSED"):
        finalizer._recover_stale_writer_guard("decision_runtime")
    assert guard.exists()


def test_writer_guard_recovery_retries_teardown_race(tmp_path):
    class RacingControl(FakeControl):
        def __init__(self):
            super().__init__(alive=(18268,), births={18268: 100.0})
            self.checks = 0

        def alive(self, pid):
            self.checks += 1
            if self.checks > 1:
                self.live.discard(pid)
            return super().alive(pid)

    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 18268, "owner_id": "race", "process_create_time": 100.0,
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=21256, worker_pid=21256,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=RacingControl(),
        guard_recovery_timeout_seconds=1,
        guard_recovery_interval_seconds=0,
    )
    assert finalizer._recover_stale_writer_guard("decision_runtime") is True
    assert not guard.exists()
    events = registry.latest("decision_runtime")["writer_guard_recovery_events"]
    assert [event["outcome"] for event in events] == [
        "WAITING_FOR_OWNER_EXIT", "CONFIRMING_OWNER_DEAD", "RECOVERED",
    ]


def test_writer_guard_recovery_error_is_durable(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text("not-json", encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=21256, worker_pid=21256,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(),
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="invalid"):
        finalizer._recover_stale_writer_guard("decision_runtime")
    reopened = ProspectiveProcessRegistryV1(
        registry.root, run_id="prospective-fixture",
    )
    record = reopened.latest("decision_runtime")
    assert record["writer_guard_recovery_events"][-1]["outcome"] == "INVALID"
    assert "writer_guard_recovery_error" in record


def test_final_reconciliation_removes_confirmed_dead_stale_guard(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 18268, "owner_id": "dead", "process_create_time": 100.0,
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=21256, worker_pid=21256,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    registry.stop(ProcessExitV1(
        "decision_runtime", 15, "PROCESS_FAILED",
        "2026-10-20T11:42:47Z", "TERMINATE_TREE",
    ))
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=FakeControl(),
    )
    finalizer.reconcile_failure_cleanup()
    assert not guard.exists()
    assert registry.value["failure_cleanup_audit"]["status"] == "CLEAN"


def test_cleanup_never_reports_clean_for_ambiguous_writer_guard(tmp_path):
    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 18268, "owner_id": "legacy-live",
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=21256, worker_pid=21256,
        expected_stop_utc=None, session_id="one", writer_guard=guard,
    )
    registry.stop(ProcessExitV1(
        "decision_runtime", 15, "PROCESS_FAILED",
        "2026-10-20T11:42:47Z", "TERMINATE_TREE",
    ))
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry,
        control=FakeControl(alive=(18268,), births={18268: 100.0}),
        guard_recovery_timeout_seconds=0,
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="cleanup audit"):
        finalizer.reconcile_failure_cleanup()
    assert guard.exists()
    assert registry.value["failure_cleanup_audit"]["status"] == "FAILED"


def test_real_run_owner_wrapper_fixture_retries_then_recovers(tmp_path):
    class RunFixtureControl(FakeControl):
        def __init__(self):
            super().__init__(
                alive=(21256, 18268), births={21256: 50.0, 18268: 100.0},
            )
            self.wait_codes[21256] = None
            self.owner_checks = 0

        def terminate_tree(self, pid):
            super().terminate_tree(pid)
            self.wait_codes[pid] = 15

        def alive(self, pid):
            if pid == 18268:
                self.owner_checks += 1
                if self.owner_checks > 1:
                    self.live.discard(pid)
            return super().alive(pid)

    registry = _registry(tmp_path)
    guard = tmp_path / "runtime.writer.lock"
    guard.write_text(json.dumps({
        "pid": 18268, "owner_id": "70a-real-run",
        "process_create_time": 100.0,
    }), encoding="utf-8")
    registry.start(
        "decision_runtime", wrapper_pid=21256, worker_pid=21256,
        expected_stop_utc=None, session_id="real-run", writer_guard=guard,
    )
    control = RunFixtureControl()
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control,
        guard_recovery_timeout_seconds=1,
        guard_recovery_interval_seconds=0,
    )
    result = finalizer.stop_component(
        "decision_runtime", graceful_request=lambda: None,
        graceful_timeout_seconds=0, escalation_timeout_seconds=0,
    )
    assert result.exit_code == 15
    assert control.terminated == [21256]
    assert not guard.exists()
    assert registry.latest("decision_runtime")["writer_guard_recovered"] is True
