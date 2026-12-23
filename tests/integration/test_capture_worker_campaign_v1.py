"""Integration tests for the capture worker (D2-A) with real captures and the manager.

T2 parity, T9 crash recovery and T10 concurrency use real SQLite captures.
T3 and T5c exercise manager methods with recording workers and fake bridges.
"""

from __future__ import annotations

from contextlib import closing, nullcontext
from dataclasses import replace
import json
from pathlib import Path
import random
import shutil
import sqlite3
import threading
import time

import pytest

from m3m3.campaign import prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.capture_worker_v1 import (
    CaptureWorkerFailedV1,
    CaptureWorkerV1,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1,
    ProspectiveCalibrationCampaignV1,
    CampaignPathsV1,
    create_campaign_v1,
)
from m3m3.campaign.prospective_evidence_capture_v1 import ProspectiveEvidenceCaptureV1
from m3m3.storage.prospective_evidence_v1 import ProspectiveCaptureCrashInjectionV1
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1
from tests.unit.test_capture_worker_v1 import FakeCapture, _clock, _wait_for
from tests.unit.test_prospective_evidence_capture_v1 import (
    HEAD,
    TOKENS,
    _at,
    _complete_series,
    _config,
    _content,
    _sources,
)
from tests.fakes_capture_worker_v1 import PhaseBlockingCapture
from tests.unit.test_c1_audit import _prepare_run_through_stop


def _capture(root: Path, decision_root: Path, fused: Path, *, immutable: bool = False,
             clock=None) -> ProspectiveEvidenceCaptureV1:
    return ProspectiveEvidenceCaptureV1(
        root=root, config=_config(decision_root, fused, immutable=immutable),
        allow_test_root=True, clock=clock or (lambda: _at(500)),
    )


def _copy_sources(base_decision: Path, base_fused: Path, target: Path):
    decision = target / "decision"
    fused = target / "fused.sqlite3"
    shutil.copytree(base_decision, decision)
    shutil.copy2(base_fused, fused)
    return decision, fused


def _append_decision(decision_root: Path, index: int, token: str) -> None:
    ledger = decision_root / "ledger" / "shadow-decisions.sqlite3"
    with ShadowDecisionLedgerStoreV1(ledger) as store:
        store.append(_content(index, token=token), created_at_utc=_at(index))


def _state_view(root: Path) -> dict:
    """Read the finished capture stores with plain connections (no worker, no lock)."""
    with closing(sqlite3.connect(root / "capture-state.sqlite3")) as connection:
        tasks = connection.execute(
            "SELECT * FROM prospective_capture_task_v1 ORDER BY task_id").fetchall()
        meta = connection.execute(
            "SELECT cursor_sequence, cursor_entry_id, cycle, dataset_build_number "
            "FROM prospective_capture_meta_v1").fetchall()
    with closing(sqlite3.connect(root / "outcomes" / "state" / "outcomes.sqlite3")) as connection:
        observations = connection.execute(
            "SELECT observation_id, status FROM outcome_observation_v1 ORDER BY observation_id"
        ).fetchall()
    return {"tasks": tasks, "meta": meta, "observations": observations}


def _sequential(root: Path, decision: Path, fused: Path, plan) -> None:
    capture = _capture(root, decision, fused)
    capture.start()
    try:
        for boundary, appended in plan:
            for index, token in appended:
                _append_decision(decision, index, token)
            capture.cycle(boundary_utc=boundary)
    finally:
        capture.close(clean_shutdown=True, verify_sources=True)


@pytest.mark.parametrize("rollback", [False, True], ids=["normal_no_yield", "six_minute_rollback"])
def test_manager_and_capture_keep_committed_outcomes_through_wall_clock_rollback(tmp_path, monkeypatch, rollback):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    policy = CampaignPolicyV1(duration_seconds=3600, cycle_interval_seconds=0.1)
    create_campaign_v1(paths.campaign_id, policy, repository_root=tmp_path, code_head=HEAD,
                       created_at_utc=_at(0))
    manager = _prepare_run_through_stop(paths, monkeypatch)
    paths.stop_request.unlink()
    decision, _, fused, _ = _sources(tmp_path / "inputs", decisions=1)
    _complete_series(fused, TOKENS[0])
    _complete_series(fused, TOKENS[1])
    config = replace(_config(decision, fused, immutable=False), dataset_builds_enabled=False)
    boundary = _at(420)
    now = [boundary]
    boundaries = []
    behind_probes = []

    def wall_clock():
        value = now[0]
        if value == _at(60):
            behind_probes.append(time.monotonic())
        return value

    class RecordingCapture(ProspectiveEvidenceCaptureV1):
        def cycle(self, *, boundary_utc, **kwargs):
            boundaries.append(boundary_utc)
            return super().cycle(boundary_utc=boundary_utc, **kwargs)

    capture_root = tmp_path / "capture"
    worker = CaptureWorkerV1(
        "solana", lambda: RecordingCapture(root=capture_root, config=config, allow_test_root=True),
        interval_seconds=0.05, clock=wall_clock,
    )
    class IdleCapture(FakeCapture):
        def cycle(self, *, should_yield=None, **kwargs):
            return super().cycle(**kwargs)

    idle_worker = CaptureWorkerV1("robinhood", IdleCapture, interval_seconds=None, clock=lambda: now[0])

    class Idle:
        def pinned_cycle(self):
            return nullcontext(self.process_cycle)

        def process_cycle(self, **kwargs):
            at = kwargs.get("evaluated_at_utc") or kwargs["now_utc"]
            assert at >= boundary
            return {}

        def load(self):
            return []

        def acquire(self, candidates):
            assert now[0] >= boundary
            return candidates

    manager.bridges = dict.fromkeys(campaign_module.CHAINS, Idle())
    manager.runtimes = dict.fromkeys(campaign_module.CHAINS, Idle())
    manager.capture_workers = {"solana": worker, "robinhood": idle_worker}
    manager.acquirer = manager._fused_loader = Idle()
    manager.evidence_store = object()
    real_pipeline = manager._pipeline_cycle

    def start_workers():
        for item in manager.capture_workers.values():
            item.start(timeout_seconds=10)
        assert _wait_for(lambda: worker.cycles_completed >= 1)
        real_pipeline()

    committed = []
    steps = 0
    requests = []
    cycles_before_rollback = None
    real_drain = manager._drain_checkpoint

    def drain(**kwargs):
        report = real_drain(**kwargs)
        requests.append(report)
        return report

    def manager_clock():
        # The pipeline is paused while the clock is behind. Let the capture
        # worker observe the rollback before advancing the synthetic clock.
        if now[0] == _at(60) and requests and requests[0].get("clock_behind") and len(behind_probes) >= 3:
            assert all(stamp >= boundary for stamp in boundaries)
            assert _state_view(capture_root)["observations"] == committed
            assert paths.checkpoint_request.exists()
            assert worker.cycles_completed == cycles_before_rollback
            now[0] = _at(421)
        return now[0]

    def step():
        nonlocal steps, cycles_before_rollback
        steps += 1
        if steps == 1:
            cycle = real_pipeline()
            committed.extend(_state_view(capture_root)["observations"])
            assert committed
            # Step the clock while no capture cycle is in flight, so a cycle that
            # read the old boundary cannot complete after the baseline count.
            worker.hold(timeout_seconds=10)
            now[0] = _at(60) if rollback else boundary
            cycles_before_rollback = worker.cycles_completed
            worker.resume(timeout_seconds=10)
            _append_decision(decision, 2, TOKENS[1])
            campaign_module._atomic_json(paths.checkpoint_request, {})
            return cycle  # The rollback occurred after pipeline work, before the drain.
        assert now[0] >= boundary
        now[0] = _at(421)
        # Capture can observe 421 before the manager retries the deferred
        # checkpoint. A stop takes precedence over that retry in the run loop.
        if not paths.checkpoint_request.exists() and any(stamp == _at(421) for stamp in boundaries):
            campaign_module._atomic_json(paths.stop_request, {})
        assert steps < 20, "capture failed to resume at a real wall-clock boundary"
        return real_pipeline()

    monkeypatch.setattr(campaign_module, "utc_now", manager_clock)
    monkeypatch.setattr(campaign_module, "PIPELINE_CLOCK_CATCHUP_MAX_SECONDS", 5.0)
    monkeypatch.setattr(manager, "_open_pipeline", start_workers)
    monkeypatch.setattr(manager, "_pipeline_cycle", step)
    monkeypatch.setattr(manager, "_write_heartbeat", lambda **_: None)
    monkeypatch.setattr(manager, "_write_evidence_report", lambda **_: None)
    monkeypatch.setattr(manager, "_drain_checkpoint", drain)
    monkeypatch.setattr(manager, "_rolling_replay", lambda: None)
    monkeypatch.setattr(manager, "_close_pipeline", lambda **_: [
        item.stop(clean=True, timeout_seconds=10) for item in manager.capture_workers.values()
    ])
    assert manager.run() == 0
    assert campaign_module._read_json(paths.lifecycle)["state"] == "CLOSED"
    assert requests[-1]["identity"]["failures"] == 0
    if rollback:
        assert requests[0]["clock_behind"] and len(behind_probes) >= 3
        assert all(later - earlier >= 0.04 for earlier, later in zip(behind_probes, behind_probes[1:]))
    final = _state_view(capture_root)["observations"]
    assert len(final) > len(committed) and set(committed) <= set(final)
    assert len({identity for identity, _ in final}) == len(final)


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5, 6])
def test_worker_cycles_match_sequential_cycles_on_identical_inputs(tmp_path: Path, seed: int) -> None:
    rng = random.Random(seed)
    tokens = TOKENS[: rng.randint(1, 3)]
    base_decision, _, base_fused, _ = _sources(
        tmp_path / "base", tokens=tokens, decisions=rng.randint(len(tokens), 5),
    )
    for token in tokens:
        _complete_series(base_fused, token)
    boundaries = [_at(second) for second in sorted(rng.sample(range(350, 900), rng.randint(3, 5)))]
    appends = [
        (boundary, [(10 + index * 3 + n, rng.choice(tokens)) for n in range(rng.randint(0, 2))])
        for index, boundary in enumerate(boundaries)
    ]
    plan = [(boundary, appended) for boundary, appended in appends]

    seq_decision, seq_fused = _copy_sources(base_decision, base_fused, tmp_path / "seq")
    _sequential(tmp_path / "seq" / "capture", seq_decision, seq_fused, plan)

    wrk_decision, wrk_fused = _copy_sources(base_decision, base_fused, tmp_path / "wrk")
    worker = CaptureWorkerV1(
        "solana",
        lambda: _capture(tmp_path / "wrk" / "capture", wrk_decision, wrk_fused),
        interval_seconds=None,
    )
    worker.start(timeout_seconds=30)
    worker.hold(timeout_seconds=30)
    for boundary, appended in plan:
        for index, token in appended:
            _append_decision(wrk_decision, index, token)
        worker.sync(boundary, timeout_seconds=30)
    worker.stop(clean=True, timeout_seconds=30)

    expected = _state_view(tmp_path / "seq" / "capture")
    actual = _state_view(tmp_path / "wrk" / "capture")
    assert actual["tasks"] == expected["tasks"]
    assert sorted(actual["observations"]) == sorted(expected["observations"])
    assert actual["meta"] == expected["meta"]
    assert expected["tasks"], "fixture must create real capture work"


def test_checkpoint_drain_orders_hold_bridge_runtime_sync_and_identity_audit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.root.mkdir(parents=True)
    events: list[str] = []
    drain_boundary = "2026-10-24T10:00:00.000000Z"

    class Bridge:
        def __init__(self, chain):
            self.chain = chain

        def pinned_cycle(self):
            return nullcontext(self.process_cycle)

        def process_cycle(self, *, evaluated_at_utc: str, should_yield=None) -> dict:
            events.append(f"bridge:{self.chain}:{evaluated_at_utc}")
            return {}

    class Runtime:
        def __init__(self, chain):
            self.chain = chain

        def process_cycle(self, *, now_utc: str, should_yield=None) -> dict:
            events.append(f"runtime:{self.chain}:{now_utc}")
            return {}

    class RecordingWorker:
        def __init__(self, chain):
            self.chain = chain

        def hold(self, *, timeout_seconds: float) -> None:
            events.append(f"hold:{self.chain}")

        def sync(self, boundary_utc: str, *, force_dataset: bool = False,
                 timeout_seconds: float, deadline_monotonic=None) -> dict:
            events.append(f"sync:{self.chain}:{boundary_utc}")
            return {}

    chains = ("solana", "robinhood")
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.bridges = {chain: Bridge(chain) for chain in chains}
    instance.runtimes = {chain: Runtime(chain) for chain in chains}
    instance.capture_workers = {chain: RecordingWorker(chain) for chain in chains}
    identities = iter(({"failures": 1}, {"failures": 0}))

    def audit(_paths, **_):
        events.append("identity")
        return next(identities)

    monkeypatch.setattr(campaign_module, "utc_now", lambda: drain_boundary)
    monkeypatch.setattr(campaign_module, "_identity_audit", audit)
    result = instance._drain_checkpoint(max_cycles=3, timeout_seconds=10)

    assert result["cycle"] == 2
    assert events == [
        "hold:solana", "hold:robinhood",
        f"bridge:solana:{drain_boundary}", f"bridge:robinhood:{drain_boundary}",
        f"runtime:solana:{drain_boundary}", f"sync:solana:{drain_boundary}",
        f"runtime:robinhood:{drain_boundary}", f"sync:robinhood:{drain_boundary}",
        "identity",
        f"runtime:solana:{drain_boundary}", f"sync:solana:{drain_boundary}",
        f"runtime:robinhood:{drain_boundary}", f"sync:robinhood:{drain_boundary}",
        "identity",
    ]


def test_pipeline_cycle_refuses_to_run_when_a_capture_worker_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = CaptureWorkerV1(
        "solana", lambda: FakeCapture(fail_on=1), interval_seconds=None,
    )
    worker.start(timeout_seconds=5)
    worker.hold(timeout_seconds=5)
    with pytest.raises(CaptureWorkerFailedV1):
        worker.sync("2026-10-15T12:00:01.000000Z", timeout_seconds=5)
    loads: list[str] = []
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.acquirer = object()
    instance.evidence_store = object()
    instance._fused_loader = type("Loader", (), {
        "load": lambda self: loads.append("loaded") or (),
    })()
    instance.capture_workers = {"solana": worker}
    with pytest.raises(CaptureWorkerFailedV1, match="CAPTURE_WORKER_FAILED:solana"):
        instance._pipeline_cycle()
    assert loads == []  # fail closed before any candidate is loaded


def test_failed_capture_worker_fails_the_run_closed(tmp_path: Path, monkeypatch) -> None:
    policy = CampaignPolicyV1(duration_seconds=60, cycle_interval_seconds=0.1,
                              checkpoint_interval_seconds=60)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD)
    campaign = ProspectiveCalibrationCampaignV1(paths, policy)
    worker = CaptureWorkerV1(
        "solana", lambda: FakeCapture(fail_on=1), interval_seconds=0.02,
        clock=_clock(),
    )
    worker.start(timeout_seconds=5)
    assert _wait_for(lambda: worker.state == "FAILED")
    campaign.acquirer = object()
    campaign.evidence_store = object()
    campaign.capture_workers = {"solana": worker}
    for name in ("_start_market", "_wait_market_store", "_open_pipeline", "_stop_market"):
        monkeypatch.setattr(campaign, name, lambda *a, **k: None)
    monkeypatch.setattr(campaign_module, "_table_count", lambda *a, **k: 0)
    campaign._checkpoint = lambda **_: {
        "recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": "c" * 64}

    assert campaign.run() == 1

    lifecycle = json.loads(paths.lifecycle.read_text(encoding="utf-8"))
    assert lifecycle["state"] == "FAILED"
    assert lifecycle["reason_codes"] == ["CaptureWorkerFailedV1"]
    failure = json.loads((paths.root / "reports/finalization-failure.json").read_text(encoding="utf-8"))
    assert failure["exception_type"] == "CaptureWorkerFailedV1"
    assert failure["capture_worker_alive_at_cleanup"] == {"solana": False}
    assert "CAPTURE_WORKER_FAILED:solana" in failure["message"]
    assert worker.state == "FAILED"


def test_worker_crash_then_restart_recovers_to_the_uncrashed_reference(tmp_path: Path) -> None:
    base_decision, _, base_fused, _ = _sources(tmp_path / "base", tokens=TOKENS[:2], decisions=2)
    for token in TOKENS[:2]:
        _complete_series(base_fused, token)
    boundaries = [_at(500), _at(600), _at(700)]
    # One new decision arrives before the second cycle, so the crash can hit discovery.
    plan = [(boundaries[0], []), (boundaries[1], [(3, TOKENS[0])]), (boundaries[2], [])]

    seq_decision, seq_fused = _copy_sources(base_decision, base_fused, tmp_path / "seq")
    _sequential(tmp_path / "seq" / "capture", seq_decision, seq_fused, plan)
    reference = _state_view(tmp_path / "seq" / "capture")

    class FailpointOnCall:
        """Forwards to the real capture; the k-th cycle carries a durable crash point."""

        def __init__(self, inner, point, call):
            self._inner, self._point, self._call, self._seen = inner, point, call, 0

        def start(self):
            self._inner.start()

        def cycle(self, *, boundary_utc, force_dataset=False, should_abort=None):
            self._seen += 1
            failpoint = self._point if self._seen == self._call else None
            return self._inner.cycle(
                boundary_utc=boundary_utc, _failpoint=failpoint,
                should_abort=should_abort,
            )

        def close(self, **kwargs):
            self._inner.close(**kwargs)

    for point in ("AFTER_DECISION_DISCOVERY", "AFTER_SCHEDULE_INSERT"):
        run_dir = tmp_path / point.lower()
        decision, fused = _copy_sources(base_decision, base_fused, run_dir)
        root = run_dir / "capture"
        crashing = CaptureWorkerV1(
            "solana",
            lambda: FailpointOnCall(_capture(root, decision, fused), point, call=2),
            interval_seconds=None,
        )
        crashing.start(timeout_seconds=30)
        crashing.hold(timeout_seconds=30)
        crashing.sync(boundaries[0], timeout_seconds=30)
        _append_decision(decision, *plan[1][1][0])
        with pytest.raises(CaptureWorkerFailedV1) as failed:
            crashing.sync(boundaries[1], timeout_seconds=30)
        assert isinstance(failed.value.__cause__, ProspectiveCaptureCrashInjectionV1), point
        assert crashing.state == "FAILED"

        # Restart on the same root and re-run the boundaries from the crashed one on.
        restarted = CaptureWorkerV1(
            "solana", lambda: _capture(root, decision, fused), interval_seconds=None,
        )
        restarted.start(timeout_seconds=30)
        restarted.hold(timeout_seconds=30)
        for boundary in boundaries[1:]:
            restarted.sync(boundary, timeout_seconds=30)
        restarted.stop(clean=True, timeout_seconds=30)

        recovered = _state_view(root)
        assert recovered["tasks"] == reference["tasks"], point
        assert recovered["observations"] == reference["observations"], point
        assert len({row[0] for row in recovered["observations"]}) == len(recovered["observations"])


def test_autonomous_cycles_with_concurrent_ledger_writes_match_the_sequential_reference(
    tmp_path: Path,
) -> None:
    decision, ledger, fused, _ = _sources(tmp_path / "base", tokens=TOKENS[:2], decisions=2)
    for token in TOKENS[:2]:
        _complete_series(fused, token)
    root = tmp_path / "live" / "capture"
    clock_values: list[str] = []
    next_boundary = _clock(start=500)

    def recorded_clock() -> str:
        value = next_boundary()
        clock_values.append(value)
        return value

    errors: list[BaseException] = []
    live_decision = tmp_path / "live" / "decision"
    live_fused = tmp_path / "live" / "fused.sqlite3"
    shutil.copytree(decision, live_decision)
    shutil.copy2(fused, live_fused)
    worker = CaptureWorkerV1(
        "solana",
        lambda: _capture(root, live_decision, live_fused, immutable=False),
        interval_seconds=0.05, clock=recorded_clock,
    )
    worker.start(timeout_seconds=30)
    try:
        # Main thread: ledger appends and read-only queries while autonomous cycles run.
        outcome_db = root / "outcomes" / "state" / "outcomes.sqlite3"
        for index in range(3, 9):
            try:
                _append_decision(live_decision, index, TOKENS[index % 2])
                if outcome_db.exists():
                    with closing(sqlite3.connect(f"file:{outcome_db}?mode=ro", uri=True)) as conn:
                        conn.execute("SELECT COUNT(*) FROM outcome_observation_v1").fetchone()
            except sqlite3.Error as error:  # pragma: no cover - reported below
                errors.append(error)
            time.sleep(0.05)
        assert _wait_for(lambda: worker.cycles_completed >= 5, timeout=10)
        worker.hold(timeout_seconds=30)
        final = _at(10_000)
        worker.sync(final, timeout_seconds=30)
        worker.stop(clean=True, timeout_seconds=30)
    finally:
        if worker.state not in ("STOPPED", "FAILED"):  # pragma: no cover - cleanup only
            worker.stop(clean=False, timeout_seconds=30)

    assert errors == []
    assert worker.state == "STOPPED"
    # Reference: the same boundaries in order, over the same final data.
    ref_decision, ref_fused = _copy_sources(live_decision, live_fused, tmp_path / "ref")
    _sequential(tmp_path / "ref" / "capture", ref_decision, ref_fused,
                [(boundary, []) for boundary in clock_values] + [(final, [])])
    expected = _state_view(tmp_path / "ref" / "capture")
    actual = _state_view(root)
    # Cycle timing is run-dependent here: ledger rows arrive mid-run, so the
    # dataset build cadence and the boundary at which each task was first seen
    # legitimately differ. Compare everything else, including every outcome.
    timing_dependent = {15, 18, 19}  # dataset_build_id, created_at_utc, updated_at_utc

    def semantic(rows):
        return [tuple(v for i, v in enumerate(row) if i not in timing_dependent) for row in rows]

    assert semantic(actual["tasks"]) == semantic(expected["tasks"])
    assert sorted(actual["observations"]) == sorted(expected["observations"])
    assert actual["meta"][0][:3] == expected["meta"][0][:3]  # cursor sequence, entry, cycle


def test_every_checkpoint_in_run_holds_the_workers_and_resumes_them_after(
    tmp_path: Path, monkeypatch,
) -> None:
    """The first checkpoint and every in-loop checkpoint run with workers HELD."""
    policy = CampaignPolicyV1(duration_seconds=1.5, cycle_interval_seconds=0.1,
                              checkpoint_interval_seconds=1)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD)
    campaign = ProspectiveCalibrationCampaignV1(paths, policy)
    events: list[str] = []

    class RecordingWorker:
        state = "RUNNING"
        cycles_completed = 0
        last_payload = None

        def raise_if_failed(self) -> None:
            return None

        def hold(self, *, timeout_seconds: float) -> None:
            events.append("hold")
            self.state = "HELD"

        def resume(self, *, timeout_seconds: float) -> None:
            events.append("resume")
            self.state = "RUNNING"

        def stop(self, *, clean: bool, timeout_seconds: float) -> None:
            events.append(f"stop:{clean}")

    worker = RecordingWorker()
    campaign.capture_workers = {"solana": worker}
    for name in ("_start_market", "_wait_market_store", "_open_pipeline", "_pipeline_cycle",
                 "_stop_market", "_refresh_full_evidence_report"):
        monkeypatch.setattr(campaign, name, lambda *a, **k: None)
    monkeypatch.setattr(campaign_module, "_table_count", lambda *a, **k: 5)
    monkeypatch.setattr(campaign_module, "_finalization_transition", lambda *a, **k: None)

    def drain_checkpoint(**_):
        worker.hold(timeout_seconds=1)  # what the real _drain_checkpoint does first
        events.append("drain")

    def checkpoint(**_):
        assert worker.state == "HELD", "a checkpoint ran while the capture worker was RUNNING"
        events.append("checkpoint")
        return {"recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": "c" * 64}

    def rolling_replay():
        assert worker.state == "HELD"
        events.append("rolling_replay")

    campaign._drain_checkpoint = drain_checkpoint
    campaign._checkpoint = checkpoint
    campaign._rolling_replay = rolling_replay
    campaign._run_finalization = lambda reasons: {
        "recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": "c" * 64}

    assert campaign.run() == 0
    # First checkpoint: hold → checkpoint → resume, before any loop work.
    assert events[:3] == ["hold", "checkpoint", "resume"]
    # At least one in-loop checkpoint, each one closed by a resume.
    loop = events[3:]
    assert loop.count("drain") >= 1
    assert loop.count("hold") == loop.count("resume") == loop.count("drain")
    for index, event in enumerate(loop):
        if event == "rolling_replay":
            assert loop[index + 1] == "resume"
    assert worker.state == "RUNNING"


@pytest.mark.parametrize("release_during_abandon", [False, True])
def test_run_failure_abandons_worker_and_never_opens_live_capture_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, release_during_abandon: bool,
) -> None:
    policy = CampaignPolicyV1(duration_seconds=60, cycle_interval_seconds=0.1,
                              checkpoint_interval_seconds=60)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD)
    campaign = ProspectiveCalibrationCampaignV1(paths, policy)
    entered, release = threading.Event(), threading.Event()
    capture = PhaseBlockingCapture(entered=entered, release=release)
    worker = CaptureWorkerV1(
        "solana", lambda: capture, interval_seconds=0.01,
        clock=lambda: "2026-10-24T10:00:00.000000Z",
    )
    worker.start(timeout_seconds=5)
    assert entered.wait(2)
    campaign.capture_workers = {"solana": worker}
    for name in ("_start_market", "_wait_market_store", "_open_pipeline", "_stop_market"):
        monkeypatch.setattr(campaign, name, lambda *a, **k: None)
    monkeypatch.setattr(campaign_module, "CAPTURE_WORKER_HOLD_TIMEOUT_SECONDS", 0.02)
    monkeypatch.setattr(campaign_module, "CAPTURE_WORKER_ABANDON_WAIT_SECONDS", 0.2)

    capture_db = paths.prospective_root("solana") / "capture-state.sqlite3"
    capture_db.parent.mkdir(parents=True, exist_ok=True)
    capture_db.write_bytes(b"owned by the capture thread")
    real_connect = sqlite3.connect
    opened_capture_dbs: list[str] = []

    def guarded_connect(database, *args, **kwargs):
        if Path(database).resolve() == capture_db.resolve():
            opened_capture_dbs.append(str(database))
            raise AssertionError("manager opened a capture-owned DB during cleanup")
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", guarded_connect)
    if release_during_abandon:
        threading.Timer(0.05, release.set).start()

    assert campaign.run() == 1
    failure = json.loads((paths.root / "reports/finalization-failure.json").read_text(encoding="utf-8"))
    assert failure["capture_worker_alive_at_cleanup"] == {
        "solana": not release_during_abandon,
    }
    assert opened_capture_dbs == []
    assert capture_db.read_bytes() == b"owned by the capture thread"
    assert json.loads(paths.lifecycle.read_text(encoding="utf-8"))["state"] == "FAILED"

    release.set()
    assert _wait_for(lambda: not worker.is_thread_alive())
    assert capture.closed == [(False, False)]


def test_real_worker_hold_precedes_identity_audit(tmp_path: Path, monkeypatch) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.root.mkdir(parents=True)
    entered, release = threading.Event(), threading.Event()
    capture = PhaseBlockingCapture(entered=entered, release=release)
    worker = CaptureWorkerV1(
        "solana", lambda: capture, interval_seconds=0.01,
        clock=lambda: "2026-10-24T10:00:00.000000Z",
    )
    worker.start(timeout_seconds=5)
    assert entered.wait(2)
    robinhood_release = threading.Event()
    robinhood_release.set()
    robinhood_capture = PhaseBlockingCapture(
        entered=threading.Event(), release=robinhood_release,
    )
    robinhood_worker = CaptureWorkerV1(
        "robinhood", lambda: robinhood_capture, interval_seconds=None,
        clock=lambda: "2026-10-24T10:00:00.000000Z",
    )
    robinhood_worker.start(timeout_seconds=5)

    class Bridge:
        def __init__(self, chain): self.chain = chain
        def pinned_cycle(self): return nullcontext(self.process_cycle)
        def process_cycle(self, *, evaluated_at_utc, should_yield=None): return {}

    class Runtime:
        def __init__(self, chain): self.chain = chain
        def process_cycle(self, *, now_utc, should_yield=None): return {}

    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.bridges = {"solana": Bridge("solana"), "robinhood": Bridge("robinhood")}
    instance.runtimes = {"solana": Runtime("solana"), "robinhood": Runtime("robinhood")}
    instance.capture_workers = {"solana": worker, "robinhood": robinhood_worker}
    audit_seen = threading.Event()
    audit_in_flight: list[int] = []
    monkeypatch.setattr(campaign_module, "utc_now", lambda: "2026-10-24T10:00:00.000000Z")

    def audit(_paths, **_):
        audit_in_flight.append(capture.in_flight)
        audit_seen.set()
        return {"failures": 0}

    monkeypatch.setattr(campaign_module, "_identity_audit", audit)
    result: list[dict] = []
    errors: list[BaseException] = []

    def drain():
        try:
            result.append(instance._drain_checkpoint(max_cycles=2, timeout_seconds=5))
        except BaseException as exc:  # surfaced in assertion on the caller thread
            errors.append(exc)

    thread = threading.Thread(target=drain)
    thread.start()
    try:
        assert not audit_seen.wait(0.05), "identity audit ran while capture cycle was in flight"
    finally:
        release.set()
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert errors == []
    assert result and audit_seen.is_set()
    assert audit_in_flight and all(value == 0 for value in audit_in_flight)
    assert capture.cycles >= 2
    worker.stop(clean=True, timeout_seconds=5)
    robinhood_worker.stop(clean=True, timeout_seconds=5)


def test_final_cleanup_skips_all_capture_db_access_while_worker_is_alive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = create_campaign_v1("campaign-1", CampaignPolicyV1(), repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=_at(0))
    capture_db = paths.prospective_root("solana") / "capture-state.sqlite3"
    capture_db.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(capture_db) as connection:
        connection.execute("CREATE TABLE sentinel(value TEXT)")
    entered, release = threading.Event(), threading.Event()
    capture = PhaseBlockingCapture(entered=entered, release=release)
    worker = CaptureWorkerV1("solana", lambda: capture, interval_seconds=0.01)
    worker.start(timeout_seconds=5)
    # Leave the real in-flight cycle blocked after abandonment.
    assert entered.wait(2)
    worker.abandon(timeout_seconds=0.01)

    campaign = object.__new__(ProspectiveCalibrationCampaignV1)
    campaign.paths = paths
    campaign.capture_workers = {"solana": worker}
    campaign._measure_open_writers = lambda roots: {"count": 0}
    campaign._measure_orphan_processes = lambda: {"processes": []}
    monkeypatch.setattr(campaign_module, "_table_count", lambda *a, **k: 0)
    monkeypatch.setattr(campaign_module, "_temporal_audit", lambda *a, **k: {"violations": 0})
    monkeypatch.setattr(campaign_module, "_unresolved_pending_snapshots", lambda *a, **k: 0)
    monkeypatch.setattr(
        campaign_module, "_identity_audit",
        lambda *_: (_ for _ in ()).throw(AssertionError("identity audit opened capture stores")),
    )

    real_connect = sqlite3.connect
    opened: list[str] = []

    def guarded_connect(database, *args, **kwargs):
        if str(database) in (str(capture_db.resolve()), f"{capture_db.resolve().as_uri()}?mode=rw"):
            opened.append(str(database))
            raise AssertionError("live capture database was opened")
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", guarded_connect)
    try:
        with pytest.raises(RuntimeError, match="^FINAL_SQLITE_INTEGRITY_FAILED$"):
            campaign._final_sqlite_cleanup()
        report = json.loads((paths.root / "reports/final-cleanup.json").read_text(encoding="utf-8"))
        assert worker.is_thread_alive()
        assert worker.abandoned is True
        assert opened == []
        assert report["databases"][str(capture_db.resolve())] == {"error": "STORE_WRITER_STILL_ACTIVE"}
    finally:
        release.set()
        assert _wait_for(lambda: not worker.is_thread_alive())


def test_clean_close_stops_held_real_worker_before_final_sqlite_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = create_campaign_v1("campaign-1", CampaignPolicyV1(), repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=_at(0))
    decision_root, _, fused, _ = _sources(tmp_path / "sources", tokens=TOKENS[:1], decisions=1)
    capture = _capture(paths.prospective_root("solana"), decision_root, fused)
    close_calls: list[tuple[int, bool, bool]] = []
    real_close = capture.close

    def recording_close(*, clean_shutdown=True, verify_sources=True):
        close_calls.append((threading.get_ident(), clean_shutdown, verify_sources))
        return real_close(clean_shutdown=clean_shutdown, verify_sources=verify_sources)

    capture.close = recording_close
    worker = CaptureWorkerV1("solana", lambda: capture, interval_seconds=None)
    worker.start(timeout_seconds=10)
    worker.hold(timeout_seconds=10)
    caller_thread = threading.get_ident()

    class Bridge:
        def publish_exports(self): return None
        def close(self, *, clean): return None

    class Runtime:
        def close(self, *, clean): return None

    campaign = object.__new__(ProspectiveCalibrationCampaignV1)
    campaign.paths = paths
    campaign.capture_workers = {"solana": worker}
    campaign.bridges = {"solana": Bridge()}
    campaign.runtimes = {"solana": Runtime()}
    campaign.history_readers = {}
    campaign.source_store = None
    campaign.evidence_store = None
    campaign.developer_memory = None
    campaign._measure_open_writers = lambda roots: {"count": 0}
    campaign._measure_orphan_processes = lambda: {"processes": []}

    campaign._close_pipeline(clean=True)

    assert len(close_calls) == 1
    assert close_calls[0][0] != caller_thread
    assert close_calls[0][1:] == (True, True)
    assert not worker.is_thread_alive()
    assert worker.state == "STOPPED"
    assert worker.abandoned is False

    identity_audits: list[dict] = []
    real_identity_audit = campaign_module._identity_audit

    def record_identity_audit(audit_paths, **kwargs):
        result = real_identity_audit(audit_paths, **kwargs)
        identity_audits.append(result)
        return result

    monkeypatch.setattr(campaign_module, "_identity_audit", record_identity_audit)
    report = campaign._final_sqlite_cleanup()
    capture_db = paths.prospective_root("solana") / "capture-state.sqlite3"
    row = report["databases"][str(capture_db.resolve())]
    assert row["wal_checkpoint"] is not None
    assert row["quick_check"] == row["integrity_check"] == "ok"
    assert identity_audits and report["identity_failures"] == identity_audits[0]["failures"]
    assert report["identity_failures"] != campaign_module.UNKNOWN


def test_run_failure_records_abandon_error_without_masking_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    policy = CampaignPolicyV1(duration_seconds=60, cycle_interval_seconds=0.1,
                              checkpoint_interval_seconds=60)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD)
    campaign = ProspectiveCalibrationCampaignV1(paths, policy)

    class Worker:
        state = "FAILED"

        def abandon(self, *, timeout_seconds):
            raise RuntimeError("ABANDON_INJECTED_FAILURE")

        def is_thread_alive(self): return False
        def stop(self, *, clean, timeout_seconds): return None

    campaign.capture_workers = {"solana": Worker()}
    monkeypatch.setattr(
        campaign, "_start_market",
        lambda: (_ for _ in ()).throw(ValueError("ORIGINAL_RUN_FAILURE")),
    )
    monkeypatch.setattr(campaign, "_stop_market", lambda: None)

    assert campaign.run() == 1
    failure = json.loads(
        (paths.root / "reports/finalization-failure.json").read_text(encoding="utf-8")
    )
    assert failure["exception_type"] == "ValueError"
    assert failure["message"] == "ORIGINAL_RUN_FAILURE"
    assert failure["capture_worker_abandon_errors"] == {
        "solana": "RuntimeError: ABANDON_INJECTED_FAILURE",
    }
