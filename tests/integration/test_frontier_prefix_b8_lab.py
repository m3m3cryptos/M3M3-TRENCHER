"""B8 integration lab: constrained closes under crash, and the downstream runtime.

Offline, deterministic, shadow-only.  Complements ``tests/unit/test_frontier_prefix_b8.py``
(rule and invariants) with the two properties that need more than the bridge:

* a crash in the middle of a constrained close leaves a consistent frontier and
  the run converges without duplicate or lost triggers;
* with a standing intake backlog the runtime/ledger keeps committing decisions
  (the failed 24h run stopped doing so), and the final freeze still hands the
  runtime every durable trigger.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from m3m3.campaign.shadow_decision_runtime_v1 import (
    ShadowDecisionRuntimeConfigV1, ShadowDecisionRuntimeV1,
    _JsonlTriggerSourceV1, _JsonRiskContextProviderV1,
)
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionRuntimePolicyV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryReaderV1
from tests.integration.test_crash_restart_lab_e6 import (
    LabCrash, _SqlGate, insert_fused, ts,
)
from tests.unit.test_durable_decision_intake_bridge_v1 import HEAD
from tests.unit.test_frontier_prefix_b8 import Lane, bootstrap


def _scenario_rows(cycle: int) -> tuple[tuple[int, int], ...]:
    """Nine fresh rows per cycle (batch is 4), plus late rows in two cycles."""
    base = 1_000 + cycle * 100
    rows = [(token, base + step * 10 + token) for step in range(3) for token in range(3)]
    return tuple(rows)


LATE_ROWS = {3: ((3, 2), (4, 3)), 6: ((3, 4), (4, 5), (0, 6))}


def _drive(lane: Lane, *, crash=None) -> dict:
    """Run the fixed scenario; ``crash`` = (mode, n-th constrained close)."""
    bootstrap(lane)
    closes = {"seen": 0}
    crashed = {"count": 0}

    def arm() -> None:
        if crash is None or crashed["count"]:
            return
        mode, nth = crash
        bridge = lane.bridge
        original = bridge.state.close_publication_frontier

        def close(**kwargs):
            closes["seen"] += 1
            hit = closes["seen"] == nth
            if hit and mode == "BEFORE_CLOSE":
                raise LabCrash(mode)
            if hit and mode == "INSIDE_CLOSE":
                # closed-trigger rows are inserted, the frontier row is not yet
                real = bridge.state._connection
                bridge.state._connection = _SqlGate(
                    real, "INSERT INTO decision_intake_publication_frontier_v1", 1)
                try:
                    return original(**kwargs)
                finally:
                    bridge.state._connection = real
            result = original(**kwargs)
            if hit and mode == "AFTER_CLOSE":
                raise LabCrash(mode)
            return result

        bridge.state.close_publication_frontier = close

    arm()
    for cycle in range(10):
        lane.add(*_scenario_rows(cycle))
        if cycle in LATE_ROWS:
            lane.add(*LATE_ROWS[cycle], track=False)
        while True:
            try:
                lane.cycle()
                break
            except LabCrash:
                crashed["count"] += 1
                lane.reopen()
                lane.check_invariants()  # rollback left a coherent frontier
                continue
    lane.drain()
    return {"crashes": crashed["count"], "closes": closes["seen"]}


@pytest.mark.parametrize("mode", ("BEFORE_CLOSE", "INSIDE_CLOSE", "AFTER_CLOSE"))
@pytest.mark.parametrize("nth", (2, 5))
def test_crash_in_the_middle_of_a_constrained_close_converges_exactly(tmp_path, mode, nth):
    reference = Lane(tmp_path, batch=4, name="reference")
    crashing = Lane(tmp_path, batch=4, name=f"crash-{mode}-{nth}")
    try:
        _drive(reference)
        outcome = _drive(crashing, crash=(mode, nth))
        assert outcome["crashes"] == 1
        # a constrained close really was interrupted
        assert any(t["frontier_cut_constrained"] for t in crashing.telemetry)
        states = []
        for lane_ in (reference, crashing):
            state = lane_.bridge.state
            triggers = state.ordered_triggers()
            frontier = state.publication_frontier()
            ids = [t.trigger_id for t in triggers]
            assert len(ids) == len(set(ids))
            states.append((len(triggers), state.stats()["processed_rows"],
                           set(frontier["trigger_ids"]) == set(ids),
                           frontier["identity_digest"] == canonical_digest(
                               {"identities": tuple(sorted(ids))})))
        assert states[0] == states[1]  # no loss, no duplicate, fully closed at the end
        assert states[0][2] and states[0][3]
    finally:
        reference.stack.close()
        crashing.stack.close()


# ------------------------------------------------------------ downstream runtime
class _Runtime:
    def __init__(self, lane: Lane, base: Path):
        self.lane, self.base = lane, base
        self.history = SignalSourceHistoryReaderV1(lane.root / "source-history.sqlite3")
        self.now = ts(0)
        self.runtime = ShadowDecisionRuntimeV1(
            root=base / "runtime",
            config=ShadowDecisionRuntimeConfigV1(
                SignalMaterializationRepositoriesV1(history=self.history),
                _JsonRiskContextProviderV1(lane.root / "risk-contexts.json"),
                runtime_policy=ShadowDecisionRuntimePolicyV1(max_evaluations_per_cycle=50),
            ),
            allow_test_root=True, code_head=HEAD, now=lambda: self.now,
            trigger_source=_JsonlTriggerSourceV1(lane.root / "triggers.jsonl"),
        )

    def settle(self, now: str, *, cycles: int = 12) -> int:
        self.now = now
        for _ in range(cycles):
            result = self.runtime.process_cycle(now_utc=now)
        return int(self.runtime.ledger.entries_total)

    def close(self) -> None:
        self.runtime.close()
        self.history.close()


def test_runtime_and_ledger_keep_growing_while_the_intake_backlog_never_drains(tmp_path):
    lane = Lane(tmp_path, batch=3)
    runtime = None
    try:
        # seed history so every decision can materialize; bootstrap the bridge
        bootstrap(lane)
        runtime = _Runtime(lane, tmp_path)
        committed = [runtime.settle(ts(lane.clock))]
        backlog = []
        for cycle in range(14):
            lane.add(*_scenario_rows(cycle))
            telemetry = lane.cycle()
            backlog.append(telemetry["backlog"])
            frontier = lane.bridge.state.publication_frontier_meta()
            committed.append(runtime.settle(ts(lane.clock)))
            # the runtime commits exactly the closed prefix, never beyond it
            assert committed[-1] <= frontier["durable_trigger_count"]
            assert runtime.runtime.state.publication_frontier()["durable_trigger_count"] \
                == frontier["durable_trigger_count"]
        assert min(backlog) > 0, "the intake backlog must stay non-empty"
        # strictly more decisions every cycle although the backlog never drained
        assert all(b > a for a, b in zip(committed, committed[1:]))
        # final freeze: every durable trigger is handed to the runtime
        total = lane.bridge.state.stats()["trigger_count"]
        frozen = lane.bridge.freeze_existing_publication_frontier(
            evaluated_at_utc=ts(lane.clock + 10))
        assert frozen["after_count"] == total
        final = runtime.settle(ts(lane.clock + 10), cycles=40)
        assert final == total
        assert runtime.runtime.state.publication_frontier()["durable_trigger_count"] == total
        assert runtime.runtime.state.stats(now_utc=runtime.now)["pending"] == 0
        reader = ShadowDecisionLedgerReaderV1(
            tmp_path / "runtime" / "ledger" / "shadow-decisions.sqlite3")
        try:
            assert reader.verify().status.value == "VALID"
        finally:
            reader.close()
    finally:
        if runtime is not None:
            runtime.close()
        lane.stack.close()
