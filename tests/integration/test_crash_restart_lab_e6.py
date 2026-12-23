"""E6 crash and restart lab for the decision pipeline.

Pipeline under test (offline, deterministic, shadow-only), one lane per run:

    fused snapshots + source history -> intake bridge -> decision runtime
    -> shadow ledger -> prospective evidence capture

Every scenario drives the same phase plan.  A *reference* run never crashes.  A
*crash* run injects exactly one failure (or the same failure twice in a row) at
one named point, abandons every object without a clean close (the plain
``close()`` only releases handles: it never records the clean-close marker, so
it is what an operator-visible kill leaves behind), reopens everything fresh on
the same files and repeats the interrupted phase.  The final durable state must
be indistinguishable from the reference run.

Fixture scale and the single-lane choice are deliberate: this is a CI lab that
has to stay under a minute.  All crash points are exceptions raised at the
named line, so the lab is fully deterministic (no signals, no timing).
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

import m3m3.campaign.durable_decision_intake_bridge_v1 as bridge_module
from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgeV1,
)
from m3m3.campaign.prospective_evidence_capture_v1 import (
    ProspectiveCaptureConfigV1, ProspectiveEvidenceCaptureV1,
)
from m3m3.campaign.shadow_decision_runtime_v1 import (
    ShadowDecisionRuntimeConfigV1, ShadowDecisionRuntimeV1,
    _JsonlTriggerSourceV1, _JsonRiskContextProviderV1,
    replay_shadow_decision_runtime_v1,
)
from m3m3.data_contract.observation import ObservationValue
from m3m3.decision.adapters.common_v1 import SignalSourceBindingV1
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1,
)
from m3m3.decision.materializers.common_v1 import append_signal_source_snapshot_v1
from m3m3.decision.materializers.signal_materialization_v1 import (
    SignalMaterializationRepositoriesV1,
)
from m3m3.decision.prospective_evidence_contract_v1 import ProspectiveCapturePolicyV1
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    ShadowDecisionRuntimeCrashV1, ShadowDecisionRuntimePolicyV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.fusion.v1 import (
    TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations,
)
from m3m3.risk.contracts import RiskAssessment
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureCrashInjectionV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerReaderV1
from m3m3.storage.signal_source_history_v1 import (
    SignalSourceHistoryReaderV1, SignalSourceHistoryStoreV1,
)
from tests.unit.test_durable_decision_intake_bridge_v1 import HEAD, _risk_seed


T0 = datetime(2026, 10, 14, 10, 0, tzinfo=timezone.utc)
TOKENS = tuple(f"{index:x}So1{index:x}".ljust(43, "1") for index in range(1, 6))
SECURITY_AT = -7200  # seconds before T0: the history source predates every phase


def ts(seconds: int) -> str:
    return (T0 + timedelta(seconds=seconds)).isoformat(
        timespec="seconds").replace("+00:00", "Z")


class LabCrash(RuntimeError):
    """Injected failure standing in for a killed process."""


CRASH_TYPES = (LabCrash, ShadowDecisionRuntimeCrashV1, ProspectiveCaptureCrashInjectionV1)


# ----------------------------------------------------------------- fixtures
def _fused_candidate(token: str, seconds: int, *, chain: str = "SOL"):
    observed = ts(seconds)
    price = 1.0 + TOKENS.index(token) + seconds / 10.0

    def value(item: float, unit: str, path: str):
        return ObservationValue.observed(
            item, unit=unit, source_path=path, observed_at=observed,
        )

    source = SourceObservation(
        hashlib.sha256(f"{observed}:{chain}:{token}".encode()).hexdigest(),
        chain, token, observed, TOKEN_INFO_SOURCE_IDENTIFIER,
        {
            "liquidity_usd": value(100_000.0 + seconds, "USD", "$.liquidity"),
            "holder_count": value(100, "count", "$.holders"),
            "price_usd": value(price, "USD", "$.price"),
            "market_cap_usd": value(500_000.0 + seconds, "USD", "$.market_cap"),
            "volume_24h_usd": value(50_000.0, "USD", "$.volume"),
        },
    )
    return fuse_observations((source,), fused_at_utc=observed)


def insert_fused(path: Path, rows: list[tuple[str, int]]) -> None:
    """Insert fused snapshots as one durable batch (one writer transaction)."""
    connection = open_fused_v1(path)
    try:
        with connection:
            for token, seconds in rows:
                append_fused_snapshot(connection, _fused_candidate(token, seconds))
    finally:
        connection.close()


@dataclass(frozen=True)
class Phase:
    name: str
    boundary: int            # seconds after T0: the bridge/runtime/capture boundary
    rows: tuple[tuple[str, int], ...]   # (token, fused_at seconds) inserted first
    late: tuple[tuple[str, int], ...] = ()  # rows whose fused_at is <= an earlier boundary


def _grid(tokens, times):
    return tuple((token, seconds) for seconds in times for token in tokens)


def standard_plan() -> tuple[Phase, ...]:
    """Three phases; B and C carry rows that arrive after an older frontier closed."""
    return (
        Phase("A", 1_000, _grid(TOKENS, range(0, 600, 100))),
        Phase("B", 2_000, _grid(TOKENS, range(600, 1_000, 100)),
              late=_grid(TOKENS[:3], (150, 350, 550))),
        Phase("C", 3_000, _grid(TOKENS, range(1_000, 1_500, 100)),
              late=_grid(TOKENS[3:], (250, 450))),
    )


def small_plan() -> tuple[Phase, ...]:
    """CI-sized plan used by the crash-point matrix (about 36 triggers, 2 tokens)."""
    two = TOKENS[:2]
    return (
        Phase("A", 1_000, _grid(two, range(0, 300, 100))),
        Phase("B", 2_000, _grid(two, range(300, 500, 100)), late=_grid(two, (150,))),
        Phase("C", 3_000, _grid(two, range(500, 700, 100)), late=_grid(two[1:], (250,))),
    )


# ------------------------------------------------------------- crash arming
@dataclass
class Arm:
    """One injected failure.  ``times`` consecutive attempts of the phase crash."""
    stage: str          # bridge | runtime | capture
    point: str
    phase: str = "A"        # capture arms must use the last phase ("C")
    nth: int = 3        # k-th occurrence (bridge) / cycle number (runtime)
    times: int = 1
    fired: int = 0

    @property
    def live(self) -> bool:
        return self.fired < self.times


class _SqlGate:
    """Connection proxy raising on the n-th statement that starts with ``prefix``."""

    def __init__(self, connection, prefix: str, nth: int):
        object.__setattr__(self, "_inner", connection)
        object.__setattr__(self, "_prefix", prefix)
        object.__setattr__(self, "_left", nth)

    def execute(self, sql, *args):
        if " ".join(sql.split()).startswith(self._prefix):
            object.__setattr__(self, "_left", self._left - 1)
            if self._left == 0:
                raise LabCrash(f"INSIDE_RECORD_SOURCE:{self._prefix}")
        return self._inner.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def _arm_bridge(bridge: DurableDecisionIntakeBridgeV1, arm: Arm) -> None:
    point, nth = arm.point, arm.nth
    if point in {"BEFORE_RECORD_SOURCE", "AFTER_RECORD_SOURCE"}:
        original = bridge.state.record_source
        calls = [0]

        def record_source(**kwargs):
            calls[0] += 1
            if point == "BEFORE_RECORD_SOURCE" and calls[0] == nth:
                raise LabCrash(point)
            result = original(**kwargs)
            if point == "AFTER_RECORD_SOURCE" and calls[0] == nth:
                # state committed, in-memory index not yet told (discard lost)
                raise LabCrash(point)
            return result

        bridge.state.record_source = record_source
    elif point == "AFTER_HISTORY_CAPTURE":
        original = bridge._capture_history
        calls = [0]

        def capture(write, available):
            result = original(write, available)
            calls[0] += 1
            if calls[0] == nth:
                raise LabCrash(point)
            return result

        bridge._capture_history = capture
    elif point == "INSIDE_RECORD_SOURCE":
        # mid-transaction: BEGIN IMMEDIATE done, trigger rows inserted, risk row not
        bridge.state._connection = _SqlGate(
            bridge.state._connection,
            "INSERT INTO decision_intake_risk_context_v1", nth,
        )
    elif point in {"BEFORE_EXPORT", "BEFORE_TELEMETRY"}:
        name = "_maybe_export" if point == "BEFORE_EXPORT" else None
        if name:
            def export(**kwargs):
                raise LabCrash(point)

            bridge._maybe_export = export
        else:
            def telemetry(*args, **kwargs):
                raise LabCrash(point)

            bridge.state.append_telemetry = telemetry
    else:
        raise AssertionError(f"unknown bridge crash point {point}")


BRIDGE_POINTS = (
    "BEFORE_RECORD_SOURCE", "AFTER_RECORD_SOURCE", "AFTER_HISTORY_CAPTURE",
    "INSIDE_RECORD_SOURCE", "BEFORE_EXPORT", "BEFORE_TELEMETRY",
)
RUNTIME_POINTS = (
    "BEFORE_MATERIALIZATION", "AFTER_MATERIALIZATION", "AFTER_FUSION",
    "AFTER_DECISION", "AFTER_RISK_EVALUATION", "AFTER_LEDGER_PREPARE",
    "AFTER_LEDGER_APPEND", "BEFORE_MARK_COMMITTED", "AFTER_LINK_BEFORE_COMMIT",
)
CAPTURE_POINTS = (
    "AFTER_DECISION_DISCOVERY", "AFTER_SCHEDULE_INSERT", "AFTER_OUTCOME_APPEND",
    "BEFORE_CAPTURE_STATE_COMMIT", "AFTER_DATASET_BUILD", "BEFORE_FINAL_STATE_COMMIT",
)


# ---------------------------------------------------------------------- lab
class Lab:
    """One lane: sources, bridge, runtime, capture, all on files under ``base``."""

    RUNTIME_BATCH = 7           # evaluations per runtime cycle: forces multi-cycle drains
    BRIDGE_BATCH = 12           # rows per bridge cycle: forces multi-cycle intake

    def __init__(self, base: Path, *, plan=None, arm: Arm | None = None):
        self.base = Path(base)
        self.plan = standard_plan() if plan is None else plan
        self.arm = arm
        self.sources = self.base / "sources"
        self.sources.mkdir(parents=True)
        self.fused = self.sources / "fused.sqlite3"
        self.history = self.sources / "history.sqlite3"
        self.bridge_root = self.base / "bridge"
        self.runtime_root = self.base / "runtime"
        self.capture_root = self.base / "capture"
        self.bridge_policy = DurableDecisionIntakePolicyV1(
            batch_per_source=self.BRIDGE_BATCH, max_rows_per_cycle=self.BRIDGE_BATCH,
            trigger_every_snapshot=True,
        )
        self.opens: list[dict[str, Any]] = []   # (stage, integrity mode, previous close)
        self._last_close: dict[str, str] = {}
        self.crash_log: list[str] = []
        self.decode_counts: list[int] = []
        connection = open_fused_v1(self.fused)
        connection.close()
        with SignalSourceHistoryStoreV1(self.history) as store:
            for token in TOKENS:
                append_signal_source_snapshot_v1(
                    store, component="security",
                    source=SignalSourceBindingV1(
                        "solana", "mainnet", token, ts(SECURITY_AT),
                        "fixture:security", "v1", f"security-{token}",
                        RiskAssessment(
                            status="LEGACY_ASSESSMENT", hard_reject=False,
                            risk_score=20, quality_score=80, confidence="HIGH",
                            reject_reasons=(),
                        ),
                    ), persisted_at_utc=ts(SECURITY_AT),
                )

    # -- bookkeeping ------------------------------------------------------
    def _opened(self, stage: str, mode: str) -> None:
        self.opens.append({
            "stage": stage, "mode": mode,
            "previous_close": self._last_close.get(stage, "NONE"),
        })

    def _closed(self, stage: str, how: str) -> None:
        self._last_close[stage] = how

    def _armed(self, stage: str, phase: str) -> Arm | None:
        arm = self.arm
        if arm is not None and arm.stage == stage and arm.phase == phase and arm.live:
            return arm
        return None

    # -- stages -----------------------------------------------------------
    def bridge_stage(self, phase: Phase, arm: Arm | None) -> int:
        bridge = DurableDecisionIntakeBridgeV1(
            root=self.bridge_root,
            sources=DurableDecisionIntakeSourcePathsV1(
                fused_snapshots=self.fused, source_history=self.history,
            ),
            chain="solana", network="mainnet", allow_test_root=True,
            code_head=HEAD, policy=self.bridge_policy, risk_seed=_risk_seed(),
        )
        self._opened("bridge", bridge.state.integrity_check_mode)
        cycles = 0
        try:
            if arm is not None:
                _arm_bridge(bridge, arm)
            decodes = [0]
            original_decode = bridge._fused_candidate

            def counted(*args, **kwargs):
                decodes[0] += 1
                return original_decode(*args, **kwargs)

            bridge._fused_candidate = counted
            for _ in range(200):
                before = decodes[0]
                telemetry = bridge.process_cycle(evaluated_at_utc=ts(phase.boundary))
                self.decode_counts.append({
                    "phase": phase.name, "decodes": decodes[0] - before,
                    "selected": telemetry["rows_selected"],
                    "restart_cycle": _ == 0,
                })
                cycles += 1
                if telemetry["backlog"] == 0 and telemetry["publication_frontier"]:
                    break
            else:  # pragma: no cover
                raise AssertionError("bridge did not converge")
        except BaseException:
            bridge.close()
            self._closed("bridge", "CRASH")
            raise
        bridge.close(clean=True)
        self._closed("bridge", "CLEAN")
        return cycles

    def _runtime(self, now: str, history):
        return ShadowDecisionRuntimeV1(
            root=self.runtime_root,
            config=ShadowDecisionRuntimeConfigV1(
                SignalMaterializationRepositoriesV1(history=history),
                _JsonRiskContextProviderV1(self.bridge_root / "risk-contexts.json"),
                runtime_policy=ShadowDecisionRuntimePolicyV1(
                    max_evaluations_per_cycle=self.RUNTIME_BATCH,
                ),
            ),
            allow_test_root=True, code_head=HEAD, now=lambda: now,
            trigger_source=_JsonlTriggerSourceV1(self.bridge_root / "triggers.jsonl"),
        )

    def runtime_stage(self, phase: Phase, arm: Arm | None) -> int:
        now = ts(phase.boundary)
        history = SignalSourceHistoryReaderV1(self.bridge_root / "source-history.sqlite3")
        try:
            runtime = self._runtime(now, history)
        except BaseException:
            history.close()
            raise
        self._opened("runtime", runtime.state.integrity_check_mode)
        cycles = 0
        try:
            for number in range(1, 500):
                crash = arm.point if arm is not None and number == arm.nth else None
                snapshot = runtime.process_cycle(now_utc=now, crash_point=crash)
                cycles += 1
                if snapshot["pending"] == 0:
                    break
            else:  # pragma: no cover
                raise AssertionError("runtime did not converge")
        except BaseException:
            runtime.close()
            history.close()
            self._closed("runtime", "CRASH")
            raise
        runtime.close(clean=True)
        history.close()
        self._closed("runtime", "CLEAN")
        return cycles

    def capture_config(self) -> ProspectiveCaptureConfigV1:
        return ProspectiveCaptureConfigV1(
            self.runtime_root, self.fused, HEAD,
            ProspectiveCapturePolicyV1(
                horizons_seconds=(300,), max_decisions_discovered_per_cycle=500,
                max_observations_per_cycle=500,
            ),
            require_source_immutability=False,  # sources keep growing by design
        )

    def capture_stage(self, phase: Phase, arm: Arm | None) -> dict[str, Any]:
        now = ts(phase.boundary)
        capture = ProspectiveEvidenceCaptureV1(
            root=self.capture_root, config=self.capture_config(),
            allow_test_root=True, clock=lambda: now,
        )
        capture.start()
        self._opened("capture", "n/a")
        try:
            for number in range(1, 4):  # fixed: discovery, outcomes, settle
                failpoint = arm.point if arm is not None and number == 1 else None
                capture.cycle(boundary_utc=now, _failpoint=failpoint)
            summary = capture_summary(capture)
        except BaseException:
            capture.close(clean_shutdown=False, verify_sources=False)
            self._closed("capture", "CRASH")
            raise
        capture.close()
        self._closed("capture", "CLEAN")
        return summary

    # -- driver -------------------------------------------------------------
    def run_phase(self, phase: Phase) -> dict[str, Any]:
        insert_fused(self.fused, list(phase.rows) + list(phase.late))
        summary: dict[str, Any] = {}
        for _attempt in range(10):
            try:
                self._pass(phase, summary)
                return summary
            except CRASH_TYPES as crash:
                self.crash_log.append(f"{phase.name}:{type(crash).__name__}:{crash}")
                for stage in ("bridge", "runtime", "capture"):
                    arm = self._armed(stage, phase.name)
                    if arm is not None and self._stage_crashed(stage):
                        arm.fired += 1
        raise AssertionError("phase did not recover")  # pragma: no cover

    def _stage_crashed(self, stage: str) -> bool:
        return self._last_close.get(stage) == "CRASH"

    def _pass(self, phase: Phase, summary: dict[str, Any]) -> None:
        summary["bridge_cycles"] = self.bridge_stage(phase, self._armed("bridge", phase.name))
        summary["runtime_cycles"] = self.runtime_stage(phase, self._armed("runtime", phase.name))
        if phase is self.plan[-1]:  # capture is the slowest stage: once, at the end
            summary["capture"] = self.capture_stage(
                phase, self._armed("capture", phase.name))

    def run_all(self) -> list[dict[str, Any]]:
        return [self.run_phase(phase) for phase in self.plan]


def capture_summary(capture: ProspectiveEvidenceCaptureV1) -> dict[str, Any]:
    tasks = capture.state.tasks()
    return {
        "cursor": capture.state.cursor_sequence,
        "tasks": sorted(
            (t.task_id, t.ledger_sequence, t.ledger_entry_id, t.evaluation_id,
             t.horizon_seconds, t.target_at_utc, t.state.value, t.observation_id)
            for t in tasks
        ),
        "observations": sorted(
            (o.observation_id, o.status.value) for o in capture.outcomes.observations()
        ),
    }


# -------------------------------------------------------------- state views
def _rows(path: Path, sql: str) -> list[tuple]:
    connection = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)
    try:
        return [tuple(row) for row in connection.execute(sql)]
    finally:
        connection.close()


def ledger_view(lab: Lab) -> dict[str, Any]:
    reader = ShadowDecisionLedgerReaderV1(lab.runtime_root / "ledger" / "shadow-decisions.sqlite3")
    try:
        entries = reader.entries()
        verification = reader.verify()
        return {
            "status": verification.status.value,
            "rows": [
                (e.sequence, e.ledger_entry_id, e.content.evaluation_id, e.entry_hash,
                 e.previous_entry_hash, canonical_digest(e.content.to_dict()))
                for e in entries
            ],
        }
    finally:
        reader.close()


def bridge_view(lab: Lab) -> dict[str, Any]:
    path = lab.bridge_root / "bridge-state.sqlite3"
    return {
        "triggers": _rows(
            path, "SELECT trigger_id,evaluated_at_utc,durable_order,trigger_json "
                  "FROM decision_intake_trigger_v1 ORDER BY trigger_id"),
        "risk": _rows(
            path, "SELECT context_id,trigger_id,complete,payload_json "
                  "FROM decision_intake_risk_context_v1 ORDER BY trigger_id"),
        "processed": _rows(
            path, "SELECT source_name,source_row_id,source_digest,source_event_at_utc,"
                  "available_at_utc "
                  "FROM decision_intake_processed_source_v1 ORDER BY 1,2"),
    }


def runtime_view(lab: Lab) -> dict[str, Any]:
    path = lab.runtime_root / "state" / "runtime.sqlite3"
    return {
        "states": _rows(
            path, "SELECT state,COUNT(*) FROM shadow_decision_runtime_item_v1 GROUP BY state"),
        "items": _rows(
            path, "SELECT evaluation_id,trigger_id,state,ledger_entry_id "
                  "FROM shadow_decision_runtime_item_v1 ORDER BY evaluation_id"),
        "cursors": _rows(
            path, "SELECT token_address,evaluated_at_utc,durable_order,trigger_id,"
                  "evaluation_id,ledger_entry_id FROM shadow_decision_runtime_cursor_v1 "
                  "ORDER BY token_address"),
    }


def final_view(lab: Lab, summaries: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "ledger": ledger_view(lab), "bridge": bridge_view(lab),
        "runtime": runtime_view(lab), "capture": summaries[-1]["capture"],
    }


def assert_integrity_modes(lab: Lab) -> None:
    """FULL after any non-clean close, SKIPPED_CLEAN_CLOSE right after a clean one."""
    for record in lab.opens:
        if record["stage"] == "capture":
            continue
        expected = "SKIPPED_CLEAN_CLOSE" if record["previous_close"] == "CLEAN" else "FULL"
        assert record["mode"] == expected, record


def assert_equivalent(reference: dict[str, Any], actual: dict[str, Any]) -> None:
    ref_ledger, got_ledger = reference["ledger"], actual["ledger"]
    assert got_ledger["status"] == "VALID"
    ids = [row[2] for row in got_ledger["rows"]]
    entry_ids = [row[1] for row in got_ledger["rows"]]
    assert len(ids) == len(set(ids)), "duplicate evaluation_id"
    assert len(entry_ids) == len(set(entry_ids)), "duplicate ledger_entry_id"
    assert set(ids) == {row[2] for row in ref_ledger["rows"]}
    ref_triggers = {row[0] for row in reference["bridge"]["triggers"]}
    assert {row[0] for row in actual["bridge"]["triggers"]} == ref_triggers
    assert actual["bridge"]["triggers"] == reference["bridge"]["triggers"]
    assert actual["bridge"]["risk"] == reference["bridge"]["risk"]
    assert actual["bridge"]["processed"] == reference["bridge"]["processed"]
    # Same decision content per evaluation_id.
    assert {row[2]: row[5] for row in got_ledger["rows"]} == {
        row[2]: row[5] for row in ref_ledger["rows"]}
    # The reference order is canonical (frontier-closed prefix order), so sequence
    # numbers and the whole hash chain must also be identical.
    assert got_ledger["rows"] == ref_ledger["rows"]
    assert actual["runtime"] == reference["runtime"]
    # Capture: every ledger entry discovered exactly once per horizon.
    tasks = actual["capture"]["tasks"]
    assert len({task[0] for task in tasks}) == len(tasks)
    assert {task[2] for task in tasks} == set(entry_ids)
    assert actual["capture"] == reference["capture"]


# ------------------------------------------------------------------- tests
@pytest.fixture(scope="module")
def reference(tmp_path_factory):
    lab = Lab(tmp_path_factory.mktemp("e6-reference"), plan=small_plan())
    started = time.perf_counter()
    summaries = lab.run_all()
    elapsed = time.perf_counter() - started
    view = final_view(lab, summaries)
    return lab, view, elapsed


def test_full_size_reference_run_is_clean_and_complete(reference):
    lab, view, elapsed = reference
    print(f"reference elapsed {elapsed:.1f}s ledger={len(view['ledger']['rows'])}")
    assert view["ledger"]["status"] == "VALID"
    assert lab.crash_log == []
    assert len(view["ledger"]["rows"]) == len(view["bridge"]["triggers"]) > 30
    assert view["runtime"]["states"] == [("LEDGER_COMMITTED", len(view["ledger"]["rows"]))]
    assert_integrity_modes(lab)


def _crash_run(tmp_path, arm: Arm, *, plan=None):
    lab = Lab(tmp_path / "lab", plan=small_plan() if plan is None else plan, arm=arm)
    summaries = lab.run_all()
    return lab, final_view(lab, summaries)


def _check_recovered(reference, lab, view, arm: Arm):
    _, ref_view, _ = reference
    assert arm.fired == arm.times, f"{arm} never fired: crash point not reached"
    assert len(lab.crash_log) == arm.times, lab.crash_log
    assert_equivalent(ref_view, view)
    assert_integrity_modes(lab)
    # at least one reopen after a crash really took the FULL check path
    crashed = [o for o in lab.opens if o["previous_close"] == "CRASH"]
    assert crashed and all(o["mode"] == "FULL" for o in crashed if o["stage"] != "capture")


@pytest.mark.parametrize("point", BRIDGE_POINTS)
def test_bridge_crash_points_recover_exactly(reference, tmp_path, point):
    arm = Arm("bridge", point)
    lab, view = _crash_run(tmp_path, arm)
    _check_recovered(reference, lab, view, arm)


@pytest.mark.parametrize("point", RUNTIME_POINTS)
def test_runtime_crash_points_recover_exactly(reference, tmp_path, point):
    arm = Arm("runtime", point, nth=2)
    lab, view = _crash_run(tmp_path, arm)
    _check_recovered(reference, lab, view, arm)


@pytest.mark.parametrize("point", CAPTURE_POINTS)
def test_capture_failpoints_recover_exactly(reference, tmp_path, point):
    arm = Arm("capture", point, phase="C")
    lab, view = _crash_run(tmp_path, arm)
    _check_recovered(reference, lab, view, arm)


# ------------------------------------------------------------ repeat crashes
@pytest.mark.parametrize("stage,point,nth,phase", (
    ("bridge", "AFTER_RECORD_SOURCE", 3, "A"),
    ("runtime", "AFTER_LEDGER_APPEND", 2, "A"),
    ("capture", "AFTER_SCHEDULE_INSERT", 1, "C"),
))
def test_same_crash_twice_in_a_row_then_recovery(reference, tmp_path, stage, point, nth, phase):
    arm = Arm(stage, point, phase=phase, nth=nth, times=2)
    lab, view = _crash_run(tmp_path, arm)
    _check_recovered(reference, lab, view, arm)
    # two consecutive crashes: the second reopen follows a crashed reopen
    assert sum(1 for o in lab.opens if o["previous_close"] == "CRASH") >= 2


# ----------------------------------------------------------------- late data
def _canon(seconds: int) -> str:
    return ts(seconds).replace("Z", ".000000Z")


def _expected_late() -> dict[tuple[str, str], int]:
    """Rows inserted after an earlier boundary closed carry fused_at <= that boundary,
    so the durable rule makes them available at their own cycle boundary."""
    counts: dict[tuple[str, str], int] = {}
    for phase in small_plan()[1:]:
        for _token, seconds in (*phase.rows, *phase.late):
            key = (_canon(seconds), _canon(phase.boundary))
            counts[key] = counts.get(key, 0) + 1
    return counts


LATE_EXPECTED = _expected_late()


def _late_rows(view):
    counts: dict[tuple[str, str], int] = {}
    for source, _row, _digest, event_at, available in view["bridge"]["processed"]:
        if source == "FUSED_SNAPSHOTS" and event_at != available:
            counts[(event_at, available)] = counts.get((event_at, available), 0) + 1
    return counts


def test_late_rows_use_the_boundary_exactly_once_in_the_reference(reference):
    _, view, _ = reference
    assert _late_rows(view) == LATE_EXPECTED
    boundaries = {_canon(2_000), _canon(3_000)}
    # every late row produced exactly its two snapshot triggers, stamped with the
    # boundary and never with the older fused_at (no retroactive decision time)
    stamped = [json.loads(row[3]) for row in view["bridge"]["triggers"] if row[1] in boundaries]
    assert len(stamped) == 2 * sum(LATE_EXPECTED.values())
    old = {_canon(sec) for sec in (150, 250, 300, 400, 500, 600)}
    assert not any(row[1] in old for row in view["bridge"]["triggers"])
    # and the ledger entries carry the boundary as their evaluation time
    ledger = ShadowDecisionLedgerReaderV1(
        lab_ledger_path(reference[0]))
    try:
        times = [e.content.evaluated_at_utc for e in ledger.entries()]
    finally:
        ledger.close()
    assert sum(1 for t in times if t in boundaries) == len(stamped)


def lab_ledger_path(lab: Lab) -> Path:
    return lab.runtime_root / "ledger" / "shadow-decisions.sqlite3"


@pytest.mark.parametrize("stage,point,phase,nth", (
    ("bridge", "AFTER_RECORD_SOURCE", "B", 2),
    ("bridge", "INSIDE_RECORD_SOURCE", "C", 1),
    ("runtime", "AFTER_LEDGER_PREPARE", "B", 2),
    ("runtime", "AFTER_LINK_BEFORE_COMMIT", "C", 1),
))
def test_late_data_survives_a_crash_in_the_late_phase(reference, tmp_path, stage, point, phase, nth):
    arm = Arm(stage, point, phase=phase, nth=nth)
    lab, view = _crash_run(tmp_path, arm)
    _check_recovered(reference, lab, view, arm)
    assert _late_rows(view) == LATE_EXPECTED
    # earlier decisions are not rewritten by later late arrivals: the entries
    # created in phase A are a stable prefix identical to the reference.
    _, ref_view, _ = reference
    phase_a = sum(1 for row in ref_view["bridge"]["triggers"] if row[1] < _canon(2_000))
    assert phase_a >= 12
    assert view["ledger"]["rows"][:phase_a] == ref_view["ledger"]["rows"][:phase_a]


# ---------------------------------------------------------------- replay
def test_runtime_replay_matches_after_a_crash_recovery(tmp_path):
    import shutil

    arm = Arm("runtime", "AFTER_LEDGER_APPEND", nth=2)
    lab, _view = _crash_run(tmp_path, arm)
    copy = tmp_path / "replay-copy"
    shutil.copytree(lab.runtime_root, copy / "runtime")
    shutil.copytree(lab.bridge_root, copy / "bridge")
    history = SignalSourceHistoryReaderV1(copy / "bridge" / "source-history.sqlite3")
    try:
        config = ShadowDecisionRuntimeConfigV1(
            SignalMaterializationRepositoriesV1(history=history),
            _JsonRiskContextProviderV1(copy / "bridge" / "risk-contexts.json"),
            runtime_policy=ShadowDecisionRuntimePolicyV1(
                max_evaluations_per_cycle=lab.RUNTIME_BATCH),
        )
        with ShadowDecisionRuntimeV1(
            root=copy / "runtime", config=config, allow_test_root=True, code_head=HEAD,
            now=lambda: ts(3_000),
            trigger_source=_JsonlTriggerSourceV1(copy / "bridge" / "triggers.jsonl"),
        ) as runtime:
            report = replay_shadow_decision_runtime_v1(
                runtime, replay_root=copy / "replay", allow_test_root=True,
            )
        assert report["status"] == "MATCH"
    finally:
        history.close()


# --------------------------------------------------- spike and backlog drain
def _spike_plan(tokens, per_token):
    return (Phase("A", 90_000, _grid(tokens, range(0, per_token * 100, 100))),
            Phase("B", 91_000, ()), Phase("C", 92_000, ()))


def test_spike_backlog_crash_mid_drain_restart_no_loss_no_duplicate(tmp_path):
    """100 triggers arrive at once; bridge crashes mid-drain, runtime crashes mid-drain."""
    plan = _spike_plan(TOKENS[:2], 25)
    reference_lab = Lab(tmp_path / "ref", plan=plan)
    reference_lab.RUNTIME_BATCH = 25
    reference_lab.BRIDGE_BATCH = 30
    ref_view = final_view(reference_lab, reference_lab.run_all())
    total = len(ref_view["ledger"]["rows"])
    assert total >= 100
    for arm in (Arm("bridge", "AFTER_RECORD_SOURCE", nth=30),
                Arm("runtime", "AFTER_LEDGER_APPEND", nth=3)):
        lab = Lab(tmp_path / f"crash-{arm.stage}", plan=plan, arm=arm)
        lab.RUNTIME_BATCH = 25
        lab.BRIDGE_BATCH = 30
        view = final_view(lab, lab.run_all())
        assert arm.fired == 1
        assert_equivalent(ref_view, view)
        assert_integrity_modes(lab)
        assert len(view["ledger"]["rows"]) == total


@pytest.mark.slow
def test_thousands_of_pending_rows_bounded_decodes_across_a_crash(tmp_path):
    """1000 fused rows arrive in one burst; per-cycle decodes stay bounded (B6 index)."""
    batch = 200
    plan = (Phase("A", 500_000, _grid(TOKENS[:2], range(0, 500 * 100, 100))),)
    arm = Arm("bridge", "AFTER_RECORD_SOURCE", nth=350)
    lab = Lab(tmp_path / "spike", plan=plan, arm=arm)
    lab.BRIDGE_BATCH = batch
    lab.bridge_policy = DurableDecisionIntakePolicyV1(
        batch_per_source=batch, max_rows_per_cycle=batch, trigger_every_snapshot=True,
    )
    phase = plan[0]
    insert_fused(lab.fused, list(phase.rows))
    assert len(phase.rows) == 1_000
    crashes = 0
    for _ in range(3):
        try:
            lab.bridge_stage(phase, lab._armed("bridge", "A"))
            break
        except CRASH_TYPES:
            crashes += 1
            arm.fired += 1
    assert crashes == 1
    view = bridge_view(lab)
    fused_done = [r for r in view["processed"] if r[0] == "FUSED_SNAPSHOTS"]
    assert len(fused_done) == 1_000                     # no loss
    assert len({r[1] for r in fused_done}) == 1_000     # no duplicate
    ids = [r[0] for r in view["triggers"]]
    assert len(ids) == len(set(ids)) and len(ids) >= 2_000
    for item in lab.decode_counts:
        # cycles after the first of a process never rescan the backlog
        if not item["restart_cycle"]:
            assert item["decodes"] <= item["selected"], item
        else:
            assert item["decodes"] <= 1_000 + batch, item
    steady = [c for c in lab.decode_counts if not c["restart_cycle"]]
    assert steady and max(c["decodes"] for c in steady) <= batch
    assert_integrity_modes(lab)
