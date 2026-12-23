"""Cycle profile: bounded, exception safe, O(1) per record and without effect.

The profiler (``reports/cycle-profile.jsonl``) and the per-decision timing
recorder are observation only.  These tests pin that they (1) record what they
promise with a fake clock, (2) stay bounded (line cap, file cap, one
rotation, ring buffers), (3) never fail the profiled code and never swallow its
exceptions, (4) cost the same however many records came before, and (5) leave
every ledger byte, evaluation id and checkpoint audit unchanged.
"""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import pytest

import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.cycle_profile_v1 import (
    MAXIMUM_LINE_BYTES, BoundedJsonlFileV1, CycleProfilerV1, DecisionTimingRecorderV1,
    StageLapV1, provider_snapshot_v1, resource_sampler_v1, summarize_values,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, ProspectiveCalibrationCampaignV1, build_checkpoint_v1,
)
from m3m3.decision.signal_contract_v1 import parse_utc
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1

from test_shadow_decision_runtime_v1 import (
    T0, T1, T2, T3, TOKEN_A, _populate, _runtime, _trigger,
)


class FakeClock:
    def __init__(self) -> None:
        self.value = 100.0

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def _lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def _profiler(tmp_path: Path, clock: FakeClock | None = None, **kwargs) -> CycleProfilerV1:
    clock = clock or FakeClock()
    return CycleProfilerV1(
        tmp_path / "reports" / "cycle-profile.jsonl", clock=clock,
        wall=lambda: "2026-11-13T10:00:00.000000Z", **kwargs,
    )


# --------------------------------------------------------------------------- records


def test_record_has_stage_durations_counts_detail_and_both_clocks(tmp_path):
    clock = FakeClock()
    profiler = _profiler(tmp_path, clock)
    with profiler.record("cycle"):
        with profiler.stage("acquire"):
            clock.advance(2.5)
        for _ in range(3):
            with profiler.stage("bridge.solana"):
                clock.advance(0.25)
        profiler.set(backlog=7)
        profiler.add_seconds("external", 1.5)
        clock.advance(0.5)
    (line,) = _lines(profiler.path)
    assert line["schema"] == "m3m3-cycle-profile/v1" and line["kind"] == "cycle"
    assert line["stages"] == {"acquire": 2.5, "bridge.solana": 0.75, "external": 1.5}
    assert line["n"] == {"bridge.solana": 3}
    assert line["detail"] == {"backlog": 7}
    assert line["mono_s"] == 3.75 and line["outcome"] == "ok"
    assert line["t0"].endswith("Z") and line["t1"].endswith("Z") and line["pe"] == 0


def test_stage_exception_propagates_unchanged_and_is_recorded_as_error(tmp_path):
    clock = FakeClock()
    profiler = _profiler(tmp_path, clock)
    boom = ValueError("stage failed")
    with pytest.raises(ValueError) as raised:
        with profiler.record("cycle"):
            with profiler.stage("runtime.solana"):
                clock.advance(1.0)
                raise boom
    assert raised.value is boom
    (line,) = _lines(profiler.path)
    assert line["outcome"] == "error:ValueError" and line["stages"]["runtime.solana"] == 1.0


def test_stage_and_set_without_an_open_record_or_from_another_thread_are_noops(tmp_path):
    profiler = _profiler(tmp_path)
    with profiler.stage("orphan"):
        pass
    profiler.set(x=1)
    with profiler.record("checkpoint"):
        threading.Thread(target=lambda: (profiler.set(x=1), profiler.stage("w").__enter__())).start()
        time.sleep(0.05)
    (line,) = _lines(profiler.path)
    assert line["stages"] == {} and "detail" not in line and profiler.errors == 0


def test_resources_are_sampled_only_for_cycle_and_checkpoint_records(tmp_path):
    profiler = _profiler(tmp_path, resource_sampler=lambda: {"rss": 5})
    for kind in ("cycle", "drain", "checkpoint"):
        with profiler.record(kind):
            pass
    assert ["res" in line for line in _lines(profiler.path)] == [True, False, True]


def test_value_sanitisation_keeps_lines_finite_and_bounded(tmp_path):
    profiler = _profiler(tmp_path)
    with profiler.record("cycle"):
        profiler.set(nan=float("nan"), inf=float("inf"), text="x" * 5000,
                     deep={"a": {"b": {"c": {"d": {"e": {"f": {"g": 1}}}}}}},
                     many=list(range(1000)), obj=object())
    (line,) = _lines(profiler.path)
    detail = line["detail"]
    assert detail["nan"] is None and detail["inf"] is None
    assert len(detail["text"]) <= 160 and len(detail["many"]) <= 96 and detail["obj"] is None


def test_oversized_line_is_truncated_to_the_core_fields(tmp_path):
    profiler = _profiler(tmp_path)
    with profiler.record("cycle"):
        profiler.set(**{f"k{i}": {f"s{j}": "y" * 150 for j in range(90)} for i in range(90)})
    (line,) = _lines(profiler.path)
    assert line["truncated"] is True and "detail" not in line
    assert profiler.path.stat().st_size < MAXIMUM_LINE_BYTES


# --------------------------------------------------------------------------- bounds


def test_file_cap_and_single_rotation(tmp_path):
    cap = 4096
    target = BoundedJsonlFileV1(tmp_path / "p.jsonl", max_bytes=cap)
    for index in range(400):
        assert target.append_line(json.dumps({"i": index, "pad": "z" * 60}))
        assert target.path.stat().st_size <= cap
    assert target.rotations >= 2
    assert target.rotated_path.exists() and target.rotated_path.stat().st_size <= cap
    assert {path.name for path in tmp_path.iterdir()} == {"p.jsonl", "p.jsonl.1"}
    kept = [json.loads(line)["i"] for line in target.rotated_path.read_text().splitlines()]
    current = [json.loads(line)["i"] for line in target.path.read_text().splitlines()]
    assert kept + current == list(range(kept[0], 400))  # newest contiguous, oldest dropped


def test_line_larger_than_the_cap_is_dropped_and_counted(tmp_path):
    target = BoundedJsonlFileV1(tmp_path / "p.jsonl", max_bytes=1024)
    assert target.append_line("x" * 2000) is False
    assert target.dropped == 1 and not target.path.exists()


def test_failed_rotation_drops_instead_of_growing_past_the_cap(tmp_path, monkeypatch):
    import m3m3.campaign.cycle_profile_v1 as module
    target = BoundedJsonlFileV1(tmp_path / "p.jsonl", max_bytes=1024)
    target.append_line("a" * 900)
    def refuse(*_args, **_kwargs):
        raise PermissionError("locked")
    monkeypatch.setattr(module, "replace_with_retry", refuse)
    assert target.append_line("b" * 900) is False
    assert target.dropped == 1 and target.path.stat().st_size <= 1024


def test_invalid_cap_is_rejected(tmp_path):
    with pytest.raises(ValueError):
        BoundedJsonlFileV1(tmp_path / "p.jsonl", max_bytes=10)


# --------------------------------------------------------------------------- exception safety


def test_profiler_failures_are_counted_and_never_reach_the_profiled_code(tmp_path):
    reports = tmp_path / "reports"
    reports.write_text("a file where the directory should be")  # every append fails
    def bad_sampler():
        raise RuntimeError("sampler broke")
    profiler = CycleProfilerV1(
        reports / "cycle-profile.jsonl", resource_sampler=bad_sampler,
    )
    result = []
    with profiler.record("cycle"):
        with profiler.stage("acquire"):
            result.append("ran")
    assert result == ["ran"] and profiler.errors >= 2
    assert profiler.safe(lambda: 1 / 0) is None
    # ... but the stage's own exception still wins over a profiler failure.
    with pytest.raises(KeyError):
        with profiler.record("cycle"):
            with profiler.stage("runtime.solana"):
                raise KeyError("stage")


def test_broken_clock_or_wall_does_not_fail_the_cycle(tmp_path):
    def broken() -> float:
        raise OSError("clock")
    profiler = CycleProfilerV1(tmp_path / "p.jsonl", clock=broken, wall=lambda: "w")
    with profiler.record("cycle"):
        with profiler.stage("x"):
            pass
    assert profiler.errors >= 1


# --------------------------------------------------------------------------- helpers


def test_stage_lap_uses_the_injected_clock():
    clock = FakeClock()
    lap = StageLapV1(clock)
    clock.advance(1.5); lap.mark("load")
    clock.advance(0.5); lap.mark("write")
    lap.add("write.sub", 0.25)
    assert lap.snapshot() == {"load": 1.5, "write": 0.5, "write.sub": 0.25}
    assert lap.total() == 2.0


def test_summarize_values_nearest_rank_and_exact_max():
    assert summarize_values([]) == {"count": 0, "p50": 0.0, "p95": 0.0, "max": 0.0}
    summary = summarize_values(range(1, 101), count=500, maximum=900.0)
    assert summary == {"count": 500, "p50": 50.0, "p95": 95.0, "max": 900.0}


def test_resource_sampler_stats_wal_files_without_opening_databases(tmp_path):
    (tmp_path / "a.sqlite3-wal").write_bytes(b"w" * 123)
    sample = resource_sampler_v1(
        repository_root=tmp_path,
        wal_files={"a": tmp_path / "a.sqlite3", "missing": tmp_path / "m.sqlite3"},
    )()
    assert sample["wal"] == {"a": 123} and sample["wal_total"] == 123
    assert sample["rss"] > 0 and sample["disk_free"] > 0 and sample["threads"] >= 1
    assert not (tmp_path / "a.sqlite3").exists()  # stat only, nothing created/opened


def test_provider_snapshot_reads_existing_status_and_tolerates_gaps():
    class Solana:
        def status(self):
            return {
                "budget": {"requests_in_window": 2, "window_seconds": 60},
                "operation_budgets": {"a": {"requests_in_window": 3}, "b": {"requests_in_window": 1}},
                "health": {"budget_rejected": 4, "requests_started": 9, "rate_limited": 1},
                "cooldowns": {"a": {"seconds_remaining": 12.5}},
            }

    class Broken:
        def status(self):
            raise RuntimeError("no")

    acquirer = type("A", (), {"solana_rpc": Solana(), "gmgn": Broken()})()
    result = provider_snapshot_v1(acquirer)
    assert result["solana_rpc"] == {
        "req_window": 6, "window_s": 60, "budget_rejected": 4, "started": 9,
        "rate_limited": 1, "cooldown_s": 12.5,
    }
    assert result["gmgn"] == {"error": True}
    assert provider_snapshot_v1(object()) == {}


# --------------------------------------------------------------------------- decision timings


def test_decision_timing_recorder_series_ring_and_reset():
    recorder = DecisionTimingRecorderV1(ring_size=4)
    for index in range(10):
        recorder.record_decision(
            parse=parse_utc, evaluated_at_utc="2026-11-13T10:00:00Z",
            first_seen_at_utc="2026-11-13T10:00:30Z",
            ledger_created_at_utc=f"2026-11-13T10:00:{30 + index:02d}Z",
            committed_at_utc="2026-11-13T10:01:00Z",
            evidence_observed_at_utc=("2026-11-13T09:59:00Z", None, "2026-11-13T09:59:50Z"),
        )
    summary = recorder.drain()
    assert summary["event_to_receipt"] == {"count": 10, "p50": 30.0, "p95": 30.0, "max": 30.0, "sampled": True}
    assert summary["receipt_to_decision"]["max"] == 9.0 and summary["receipt_to_decision"]["count"] == 10
    assert summary["receipt_to_commit_wall"]["p50"] == 30.0
    assert summary["evidence_age_newest"]["p50"] == 10.0
    assert summary["evidence_age_oldest"]["p50"] == 60.0
    assert all(len(ring) == 0 for ring in recorder._rings.values())  # reset
    assert recorder.drain() == {} and recorder.errors == 0


def test_decision_timing_recorder_swallows_bad_input():
    recorder = DecisionTimingRecorderV1()
    recorder.record_decision(
        parse=parse_utc, evaluated_at_utc="garbage", first_seen_at_utc="x",
        ledger_created_at_utc="y",
    )
    recorder.observe("event_to_receipt", float("nan"))
    assert recorder.errors == 1 and recorder.drain() == {}


# --------------------------------------------------------------------------- runtime: no effect


def _run_runtime(root: Path, tmp_path: Path, *, with_recorder: bool):
    with SignalSourceHistoryStoreV1(root / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(root / "runtime", history) as runtime:
            if with_recorder:
                runtime.decision_timing = DecisionTimingRecorderV1()
            runtime.admit(_trigger(order=1, at=T0))
            runtime.admit(_trigger(order=2, at=T1))
            runtime.admit(_trigger(order=3, at=T2))
            telemetry = runtime.process_cycle(now_utc=T3)
            entries = runtime.ledger.entries()
            digest = [
                (entry.sequence, entry.created_at_utc, entry.previous_entry_hash,
                 entry.entry_hash, entry.content.ledger_entry_id,
                 json.dumps(entry.content.to_dict(), sort_keys=True))
                for entry in entries
            ]
            items = sorted(
                (item.evaluation_id, item.trigger.trigger_id, item.state.value)
                for item in runtime.state.all_items()
            )
            return digest, items, telemetry, runtime.state.policy_fingerprint


def test_ledger_ids_and_policy_are_byte_identical_with_and_without_the_recorder(tmp_path):
    plain = _run_runtime(tmp_path / "plain", tmp_path, with_recorder=False)
    timed = _run_runtime(tmp_path / "timed", tmp_path, with_recorder=True)
    assert len(plain[0]) == 3
    assert plain[0] == timed[0]            # ledger hash chain, content, created_at
    assert plain[1] == timed[1]            # evaluation ids and trigger ids
    assert plain[3] == timed[3]            # policy fingerprint
    assert "decision_timing" not in plain[2]
    timing = timed[2]["decision_timing"]
    # admit() ran at T3 (runtime clock); the triggers were evaluated at T0/T1/T2.
    assert timing["event_to_receipt"]["count"] == 3 and timing["event_to_receipt"]["max"] == 30.0
    assert timing["receipt_to_decision"] == {"count": 3, "p50": 0.0, "p95": 0.0, "max": 0.0}
    assert timing["event_to_decision"]["max"] == 30.0
    assert timing["receipt_to_commit_wall"]["count"] == 3
    assert timing["evidence_age_newest"]["count"] == 3 and timing["evidence_age_oldest"]["max"] >= 0.0
    # Everything except the added telemetry key is the same too.
    comparable = lambda value: {k: v for k, v in value.items() if k not in {  # noqa: E731
        "decision_timing", "rss_bytes", "latency_ms"}}
    assert comparable(plain[2]) == comparable(timed[2])


def test_a_failing_recorder_cannot_fail_or_alter_a_committed_decision(tmp_path):
    class Exploding(DecisionTimingRecorderV1):
        def record_decision(self, **_kwargs):
            raise RuntimeError("recorder bug")

    plain = _run_runtime(tmp_path / "plain", tmp_path, with_recorder=False)
    with SignalSourceHistoryStoreV1(tmp_path / "x" / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "x" / "runtime", history) as runtime:
            runtime.decision_timing = Exploding()
            for order, at in ((1, T0), (2, T1), (3, T2)):
                runtime.admit(_trigger(order=order, at=at))
            runtime.process_cycle(now_utc=T3)
            assert [entry.entry_hash for entry in runtime.ledger.entries()] == [row[3] for row in plain[0]]
            assert runtime.decision_timing.errors == 3
            assert {item.state.value for item in runtime.state.all_items()} == {"LEDGER_COMMITTED"}


def test_runtime_cycle_profile_breaks_the_cycle_into_named_stages(tmp_path):
    with SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3") as history:
        _populate(history, TOKEN_A)
        with _runtime(tmp_path / "runtime", history) as runtime:
            runtime.admit(_trigger(order=1, at=T0))
            runtime.process_cycle(now_utc=T3)
            profile = runtime.last_cycle_profile
    assert profile["attempted"] == 1 and profile["total_s"] >= 0
    assert {"admit_waiting", "evaluate", "telemetry"} <= set(profile["stages"])


# --------------------------------------------------------------------------- manager


def _campaign(tmp_path: Path, profiler) -> ProspectiveCalibrationCampaignV1:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.feature_root.mkdir(parents=True)
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance._cycle_profiler = profiler
    instance.runtimes, instance.capture_workers = {}, {}
    instance._fused_loader = type("Loader", (), {"load": lambda self: ()})()

    class Acquirer:
        gate = type("Gate", (), {"policy_digest": "gate"})()
        scheduler_stats = {"queued": 3}
        solana_rpc = None
        gmgn = None
        def acquire(self, candidates):
            return ("a",)

    class Evidence:
        def plan_count(self):
            return 0
        def summary_light(self):
            return {"snapshots": 1}
        def summary(self):
            return {"snapshots": 1, "acquisition": {}}

    class Bridge:
        last_cycle_profile = {"stages": {"load_candidates": 0.1}, "backlog_end": 4}
        def process_cycle(self, *, evaluated_at_utc, receipt_clock=None):
            return {"backlog": 4, "rows_selected": 2, "huge_map": {"x": 1}}

    instance.acquirer, instance.evidence_store = Acquirer(), Evidence()
    instance.bridges = {"solana": Bridge(), "robinhood": Bridge()}
    return instance


def test_pipeline_cycle_profile_line_has_stages_queues_and_providers(tmp_path, monkeypatch):
    profiler = CycleProfilerV1(tmp_path / "reports" / "cycle-profile.jsonl")
    campaign = _campaign(tmp_path, profiler)
    with profiler.record("cycle"):
        result = campaign._pipeline_cycle()
    assert result["acquired"] == 1
    (line,) = _lines(profiler.path)
    assert {"load_fused_candidates", "acquire", "bridge.solana", "bridge.robinhood",
            "report.plans", "report.summary", "report.write"} <= set(line["stages"])
    intake = line["detail"]["chains"]["solana"]["intake"]
    assert intake["backlog"] == 4 and intake["rows_selected"] == 2
    assert intake["stages"] == {"load_candidates": 0.1} and "huge_map" not in intake
    assert line["detail"]["scheduler"] == {"queued": 3} and line["detail"]["providers"] == {}


def test_pipeline_cycle_ignores_a_broken_profiler_but_not_a_broken_stage(tmp_path, monkeypatch):
    (tmp_path / "blocked").write_text("not a directory")
    profiler = CycleProfilerV1(tmp_path / "blocked" / "cycle-profile.jsonl")
    campaign = _campaign(tmp_path, profiler)
    with profiler.record("cycle"):
        assert campaign._pipeline_cycle()["acquired"] == 1
    assert profiler.errors >= 1
    class Broken:
        def process_cycle(self, *, evaluated_at_utc, receipt_clock=None):
            raise RuntimeError("bridge stage failed")
    campaign.bridges["solana"] = Broken()
    with pytest.raises(RuntimeError, match="bridge stage failed"):
        with profiler.record("cycle"):
            campaign._pipeline_cycle()


def test_a_campaign_without_a_profiler_attribute_still_runs(tmp_path, monkeypatch):
    campaign = _campaign(tmp_path, None)
    del campaign._cycle_profiler
    assert campaign._pipeline_cycle()["acquired"] == 1


def test_profiler_can_be_disabled_by_environment_and_is_not_in_the_contract(tmp_path, monkeypatch):
    from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPolicyV1, create_campaign_v1
    policy = CampaignPolicyV1(duration_seconds=3600, checkpoint_interval_seconds=600)
    monkeypatch.setenv("M3M3_CYCLE_PROFILE_DISABLED", "1")
    off = create_campaign_v1("campaign-off", policy, repository_root=tmp_path, code_head="a" * 40)
    assert ProspectiveCalibrationCampaignV1(off, policy)._profiler().enabled is False
    monkeypatch.delenv("M3M3_CYCLE_PROFILE_DISABLED")
    on = create_campaign_v1("campaign-on", policy, repository_root=tmp_path, code_head="a" * 40)
    assert ProspectiveCalibrationCampaignV1(on, policy)._profiler().enabled is True
    text = on.contract.read_text().lower()
    assert "cycle_profile" not in text and "cycle-profile" not in text


def test_checkpoint_audits_are_identical_with_and_without_the_profiler(tmp_path, monkeypatch):
    from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPolicyV1, create_campaign_v1

    monkeypatch.setattr(campaign_module, "utc_now", lambda: "2026-11-13T10:00:00.000000Z")
    started = "2026-11-13T09:00:00.000000Z"
    plain_paths, timed_paths = (
        create_campaign_v1("campaign-a", CampaignPolicyV1(), repository_root=tmp_path / lane,
                           code_head="a" * 40, created_at_utc=started)
        for lane in ("a", "b")
    )
    for paths in (plain_paths, timed_paths):
        paths.feature_root.mkdir(parents=True)
    profiler = CycleProfilerV1(tmp_path / "elsewhere" / "cycle-profile.jsonl")
    plain = build_checkpoint_v1(plain_paths, started_at_utc=started)
    with profiler.record("checkpoint"):
        timed = build_checkpoint_v1(timed_paths, started_at_utc=started, profiler=profiler)
    for key in ("checkpoint_id", "durable_counts", "component_coverage", "provider_health",
                "signal_health", "outcomes", "temporal_audit", "identity_audit",
                "market_health", "sqlite_integrity", "safety", "chain_reports"):
        assert plain[key] == timed[key], key
    (line,) = _lines(profiler.path)
    assert {"checkpoint.temporal_audit", "checkpoint.identity_audit", "checkpoint.signal_health",
            "checkpoint.market_health", "checkpoint.sqlite_integrity",
            "checkpoint.directory_bytes"} <= set(line["stages"])


# --------------------------------------------------------------------------- cost


def test_per_record_cost_does_not_grow_with_the_number_of_prior_records(tmp_path):
    sampler = resource_sampler_v1(
        repository_root=tmp_path,
        wal_files={f"db{i}": tmp_path / f"db{i}.sqlite3" for i in range(14)},
    )
    for index in range(14):
        (tmp_path / f"db{index}.sqlite3-wal").write_bytes(b"w" * 10)
    profiler = CycleProfilerV1(
        tmp_path / "reports" / "p.jsonl", max_bytes=256 * 1024 * 1024,
        resource_sampler=sampler,
    )

    def batch(count: int) -> float:
        started = time.perf_counter()
        for _ in range(count):
            with profiler.record("cycle"):
                with profiler.stage("a"):
                    pass
                profiler.set(backlog=1, chains={"solana": {"x": 1}})
        return (time.perf_counter() - started) / count

    batch(20)  # warm up
    first = min(batch(100) for _ in range(3))
    for _ in range(3000):
        with profiler.record("cycle"):
            pass
    later = min(batch(100) for _ in range(3))
    assert later < first * 3 + 0.002, (first, later)
    assert later < 0.01  # far below 1 % of a 60 s cycle
    assert len(profiler._stack) == 0 and profiler.errors == 0


# --------------------------------------------------------------------------- bridge


def test_bridge_exposes_stage_breakdown_without_touching_telemetry_or_outputs(tmp_path):
    from test_durable_decision_intake_bridge_v1 import (
        T3 as BRIDGE_T3, _bridge, _create_sources, _risk_seed,
    )
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
        assert bridge.last_cycle_profile == {}
        telemetry = bridge.process_cycle(evaluated_at_utc=BRIDGE_T3)
        profile = bridge.last_cycle_profile
        assert "stages" not in telemetry and "last_cycle_profile" not in telemetry
        assert {"load_candidates", "selection_backlog", "writes", "writes.available_at",
                "writes.record_source", "post_select_backlog", "frontier_close",
                "stats", "telemetry_build", "telemetry_write"} <= set(profile["stages"])
        assert profile["backlog_start"] == telemetry["backlog"] + telemetry["rows_selected"] or \
            profile["backlog_start"] >= profile["backlog_end"]
        assert profile["backlog_end"] == telemetry["backlog"] == 0
        assert profile["event_to_intake_s"]["count"] == telemetry["rows_selected"] > 0
        assert profile["event_to_intake_s"]["max"] > 0
        assert profile["oldest_pending_event_age_s"] is not None
        second = bridge.process_cycle(evaluated_at_utc=BRIDGE_T3)
        assert second["rows_selected"] == 0
        assert bridge.last_cycle_profile["oldest_pending_event_age_s"] is None


def test_directory_bytes_ignores_the_cycle_profile_files(tmp_path):
    reports = tmp_path / "reports"
    reports.mkdir()
    (reports / "other.json").write_bytes(b"x" * 10)
    (reports / "cycle-profile.jsonl").write_bytes(b"y" * 1000)
    (reports / "cycle-profile.jsonl.1").write_bytes(b"z" * 1000)
    assert campaign_module._directory_bytes(tmp_path) == 10


def test_profiler_construction_failure_falls_back_to_null_profiler(tmp_path, monkeypatch):
    from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPolicyV1, create_campaign_v1

    def explode(*args, **kwargs):
        raise RuntimeError("sampler unavailable")

    monkeypatch.setattr(campaign_module, "resource_sampler_v1", explode)
    policy = CampaignPolicyV1(duration_seconds=3600, checkpoint_interval_seconds=600)
    paths = create_campaign_v1("campaign-broken-profiler", policy, repository_root=tmp_path, code_head="a" * 40)
    assert ProspectiveCalibrationCampaignV1(paths, policy)._profiler().enabled is False
