from __future__ import annotations

from types import SimpleNamespace
import json
import sqlite3

import pytest

import m3m3.campaign.prospective_decision_drain_v1 as drain_module
from m3m3.campaign.prospective_decision_drain_v1 import (
    FINAL_REPLAY_REPORT_SCHEMA_V1, ProspectiveDecisionDrainContractV1,
    ProspectiveDecisionDrainErrorV1, freeze_final_trigger_frontier_v1,
    inspect_decision_convergence_v1, persist_final_replay_report_v1,
)
from m3m3.campaign.prospective_shadow_finalization_v1 import (
    ProcessExitV1, ProspectiveFinalizationErrorV1, ProspectiveProcessRegistryV1,
    ProspectiveShadowFinalizerV1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    ShadowDecisionLedgerVerificationStatusV1,
)
from m3m3.decision.signal_contract_v1 import canonical_utc
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1


T0 = "2026-10-18T13:00:00Z"


def _stores(tmp_path, *, run_id="prospective-fixture"):
    root = tmp_path / "stores"
    root.mkdir()
    intake = root / "intake.sqlite3"
    runtime = root / "runtime.sqlite3"
    ledger = root / "ledger.sqlite3"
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
    return ProspectiveDecisionDrainContractV1(
        run_id, intake, runtime, ledger, root / "frontier.json",
        root / "convergence.json", root / "replay.json",
    )


def _insert_intake(contract, rows):
    with sqlite3.connect(contract.intake_state_db) as connection:
        connection.executemany(
            "INSERT INTO decision_intake_trigger_v1 VALUES(?,?,?)", rows,
        )


def _insert_runtime(contract, rows):
    with sqlite3.connect(contract.runtime_state_db) as connection:
        connection.executemany(
            "INSERT INTO shadow_decision_trigger_v1 VALUES(?)",
            ((row[0],) for row in rows),
        )
        connection.executemany(
            "INSERT INTO shadow_decision_runtime_item_v1 VALUES(?,?,?,?)",
            rows,
        )


class _FakeLedgerReader:
    def __init__(self, evaluations):
        self._evaluations = tuple(evaluations)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def entries(self):
        return tuple(
            SimpleNamespace(
                content=SimpleNamespace(evaluation_id=evaluation_id),
                ledger_entry_id=f"ledger-{evaluation_id}",
            )
            for evaluation_id in self._evaluations
        )

    def verify(self):
        return SimpleNamespace(
            status=ShadowDecisionLedgerVerificationStatusV1.VALID,
        )


class _Control:
    def __init__(self, live=()):
        self.live = set(live)
        self.requested = []

    def alive(self, pid):
        return pid in self.live

    def wait(self, pid, timeout):
        self.live.discard(pid)
        return 0

    def terminate_tree(self, pid):
        self.live.discard(pid)

    def kill_tree(self, pid):
        self.live.discard(pid)


def _registry(tmp_path):
    value = ProspectiveProcessRegistryV1(
        tmp_path / "coordination", run_id="prospective-fixture",
        clock=lambda: T0,
    )
    for component, pid in (
        ("collector", 10), ("market_producer", 20),
        ("intake", 30), ("decision_runtime", 40),
    ):
        value.start(
            component, wrapper_pid=pid, worker_pid=pid,
            expected_stop_utc=None, session_id="one",
        )
    value.stop(ProcessExitV1(
        "collector", 0, "DURATION_REACHED", T0, "SELF_STOP",
    ))
    return value


def test_publish_at_shutdown_is_included_and_frozen_frontier_is_immutable(tmp_path):
    contract = _stores(tmp_path)
    original = tuple((f"trigger-{index:05d}", T0, index) for index in range(14_947))
    late = tuple((f"trigger-{index:05d}", T0, index) for index in range(14_947, 14_955))
    _insert_intake(contract, original)
    _insert_intake(contract, late)

    frontier = freeze_final_trigger_frontier_v1(
        contract, producer_closed_at_utc=T0,
    )
    assert frontier.durable_trigger_count == 14_955
    assert frontier.max_position == (canonical_utc(T0), 14_954, "trigger-14954")

    _insert_intake(contract, (("published-after-freeze", T0, 14_955),))
    with pytest.raises(
        ProspectiveDecisionDrainErrorV1, match="changed after producer closure",
    ):
        freeze_final_trigger_frontier_v1(contract, producer_closed_at_utc=T0)


def test_exact_14947_plus_8_converges_as_14955(monkeypatch, tmp_path):
    contract = _stores(tmp_path)
    intake_rows = tuple(
        (f"trigger-{index:05d}", T0, index) for index in range(14_955)
    )
    runtime_rows = tuple(
        (trigger_id, f"evaluation-{index:05d}", "LEDGER_COMMITTED",
         f"ledger-evaluation-{index:05d}")
        for index, (trigger_id, _, _) in enumerate(intake_rows)
    )
    _insert_intake(contract, intake_rows)
    _insert_runtime(contract, runtime_rows)
    evaluations = tuple(row[1] for row in runtime_rows)
    monkeypatch.setattr(
        drain_module, "ShadowDecisionLedgerReaderV1",
        lambda _: _FakeLedgerReader(evaluations),
    )
    freeze_final_trigger_frontier_v1(contract, producer_closed_at_utc=T0)

    result = inspect_decision_convergence_v1(contract, require_replay=False)

    assert result.converged
    assert (
        result.durable_trigger_count,
        result.consumed_trigger_count,
        result.ledger_entry_count,
    ) == (14_955, 14_955, 14_955)
    assert result.pending == 0
    assert result.oldest_unconsumed is None


def test_equal_counts_with_different_trigger_identities_fail_closed(
    monkeypatch, tmp_path,
):
    contract = _stores(tmp_path)
    _insert_intake(contract, (("trigger-a", T0, 1), ("trigger-b", T0, 2)))
    runtime_rows = (
        ("trigger-a", "evaluation-a", "LEDGER_COMMITTED", "ledger-evaluation-a"),
        ("trigger-c", "evaluation-c", "LEDGER_COMMITTED", "ledger-evaluation-c"),
    )
    _insert_runtime(contract, runtime_rows)
    monkeypatch.setattr(
        drain_module, "ShadowDecisionLedgerReaderV1",
        lambda _: _FakeLedgerReader(("evaluation-a", "evaluation-c")),
    )
    freeze_final_trigger_frontier_v1(contract, producer_closed_at_utc=T0)

    result = inspect_decision_convergence_v1(contract, require_replay=False)

    assert not result.converged
    assert result.durable_trigger_count == result.consumed_trigger_count == 2
    assert "TRIGGER_IDENTITY_MISMATCH" in result.reasons
    assert result.oldest_unconsumed["trigger_id"] == "trigger-b"


@pytest.mark.parametrize(
    ("state", "ledger_entry_id", "expected_reason"),
    (
        ("FAILED", None, "RUNTIME_FAILED"),
        ("LEDGER_PENDING", None, "LEDGER_PENDING"),
        ("LEDGER_COMMITTED", None, "BROKEN_LEDGER_LINK"),
    ),
)
def test_drain_never_converges_with_failed_pending_or_broken_link(
    monkeypatch, tmp_path, state, ledger_entry_id, expected_reason,
):
    contract = _stores(tmp_path)
    _insert_intake(contract, (("trigger-a", T0, 1),))
    _insert_runtime(contract, ((
        "trigger-a", "evaluation-a", state, ledger_entry_id,
    ),))
    monkeypatch.setattr(
        drain_module, "ShadowDecisionLedgerReaderV1",
        lambda _: _FakeLedgerReader(("evaluation-a",)),
    )
    freeze_final_trigger_frontier_v1(contract, producer_closed_at_utc=T0)

    result = inspect_decision_convergence_v1(contract, require_replay=False)

    assert not result.converged
    assert expected_reason in result.reasons
    assert "LEDGER_IDENTITY_MISMATCH" in result.reasons


def test_replay_missing_or_diverged_never_converges(tmp_path):
    contract = _stores(tmp_path)
    freeze_final_trigger_frontier_v1(contract, producer_closed_at_utc=T0)
    missing = inspect_decision_convergence_v1(contract, require_replay=True)
    assert not missing.converged
    assert missing.replay_status == "MISSING"
    assert "REPLAY_NOT_MATCH" in missing.reasons

    persist_final_replay_report_v1(contract, {
        "schema_version": FINAL_REPLAY_REPORT_SCHEMA_V1,
        "status": "DIVERGED",
    })
    diverged = inspect_decision_convergence_v1(contract, require_replay=True)
    assert not diverged.converged
    assert diverged.replay_status == "DIVERGED"


def test_coordinated_shutdown_uses_exact_upstream_downstream_state_machine(tmp_path):
    contract = _stores(tmp_path)
    registry = _registry(tmp_path)
    control = _Control(live=(20, 30, 40))
    calls = []
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control, decision_drain=contract,
        clock=lambda: T0,
    )

    result = finalizer.coordinated_final_drain(
        graceful_requests={
            component: (lambda name=component: calls.append(f"stop:{name}"))
            for component in ("market_producer", "intake", "decision_runtime")
        },
        drain_intake_to_final_market_frontier=lambda: calls.append("drain:intake") or 0,
        replay_finalizer=lambda: {
            "schema_version": FINAL_REPLAY_REPORT_SCHEMA_V1, "status": "MATCH",
        },
        convergence_poll_seconds=0,
    )

    assert result.converged
    assert calls == [
        "stop:market_producer", "drain:intake", "stop:intake",
        "stop:decision_runtime",
    ]
    state = json.loads(finalizer.shutdown_state_path.read_text(encoding="utf-8"))
    assert [event["state"] for event in state["history"]] == [
        "COLLECTOR_STOPPED", "STOP_MARKET", "MARKET_STOPPED",
        "DRAIN_INTAKE_TO_FINAL_MARKET_FRONTIER", "STOP_INTAKE",
        "INTAKE_STOPPED", "FREEZE_FINAL_TRIGGER_FRONTIER", "RUNTIME_DRAINING",
        "CONVERGENCE", "STOP_RUNTIME", "VERIFY_LEDGER_AND_REPLAY",
        "FINALIZATION_VERIFIED",
    ]
    assert registry.latest("decision_runtime")["stop_reason"] == "FRONTIER_DRAINED"


def test_lag_timeout_fails_finalization_and_never_verifies(tmp_path):
    contract = _stores(tmp_path)
    _insert_intake(contract, (("unconsumed", T0, 1),))
    registry = _registry(tmp_path)
    control = _Control(live=(20, 30, 40))
    ticks = [0.0]
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=control, decision_drain=contract,
        clock=lambda: T0, monotonic=lambda: ticks[0],
        sleep=lambda seconds: ticks.__setitem__(0, ticks[0] + max(seconds, 1.0)),
    )

    with pytest.raises(ProspectiveFinalizationErrorV1, match="timed out"):
        finalizer.coordinated_final_drain(
            graceful_requests={
                component: (lambda: None)
                for component in ("market_producer", "intake", "decision_runtime")
            },
            drain_intake_to_final_market_frontier=lambda: 0,
            replay_finalizer=lambda: pytest.fail("replay must not run with lag"),
            convergence_timeout_seconds=2,
            convergence_poll_seconds=1,
        )
    assert registry.value["status"] == "FINALIZATION_FAILED"
    state = json.loads(finalizer.shutdown_state_path.read_text(encoding="utf-8"))
    assert state["state"] == "FINALIZATION_FAILED"
    assert all(event["state"] != "FINALIZATION_VERIFIED" for event in state["history"])


def test_barrier_rejects_live_market_even_with_exact_empty_frontier(tmp_path):
    contract = _stores(tmp_path)
    freeze_final_trigger_frontier_v1(contract, producer_closed_at_utc=T0)
    persist_final_replay_report_v1(contract, {
        "schema_version": FINAL_REPLAY_REPORT_SCHEMA_V1, "status": "MATCH",
    })
    registry = _registry(tmp_path)
    finalizer = ProspectiveShadowFinalizerV1(
        registry=registry, control=_Control(live=(20, 30, 40)),
        decision_drain=contract,
    )
    with pytest.raises(ProspectiveFinalizationErrorV1, match="live writers"):
        finalizer.assert_finalization_barrier()


def test_frontier_freeze_is_restart_idempotent(tmp_path):
    contract = _stores(tmp_path)
    _insert_intake(contract, (("trigger-a", T0, 1),))
    first = freeze_final_trigger_frontier_v1(
        contract, producer_closed_at_utc=T0,
    )
    second = freeze_final_trigger_frontier_v1(
        contract, producer_closed_at_utc="2026-10-18T13:00:30Z",
    )
    assert first == second
    assert second.producer_closed_at_utc == canonical_utc(T0)
