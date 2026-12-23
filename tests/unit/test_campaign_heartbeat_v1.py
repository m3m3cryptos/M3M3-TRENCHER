"""E1: heartbeat and restart/gap record (observation only, exception safe)."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.campaign_heartbeat_v1 import (
    HEARTBEAT_SCHEMA_V1, append_restart_record_v1, restart_summary_v1,
    written_by_another_process_v1,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPathsV1, CampaignPolicyV1, ProspectiveCalibrationCampaignV1,
    campaign_status_v1, create_campaign_v1,
)

HEAD = "a" * 40


class _State:
    integrity_check_mode = "SKIPPED_CLEAN_CLOSE"


class _Owner:
    def __init__(self, generation=None):
        self.state = _State()
        self._generation = generation
        outer = self

        class Store(_State):
            def publication_frontier_meta(self):
                return None if outer._generation is None else {
                    "generation": outer._generation, "closed_through_utc": "x",
                    "producer_closed_at_utc": "y"}

        self.state = Store()


def _campaign(tmp_path: Path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.bridges = {"solana": _Owner(7), "robinhood": _Owner(None)}
    instance.runtimes = {"solana": _Owner(), "robinhood": _Owner()}
    return instance, paths


def _heartbeat(paths):
    return json.loads((paths.root / "reports/heartbeat.json").read_text(encoding="utf-8"))


def test_heartbeat_is_rewritten_per_cycle_with_process_identity_and_cursors(tmp_path):
    campaign, paths = _campaign(tmp_path)
    campaign._last_cycle_result = {
        "runtimes": {"solana": {"evaluations_total": 41}},
        "captures": {"solana": {"cursor_sequence": 9}},
    }
    assert campaign._write_heartbeat() is True
    first = _heartbeat(paths)
    assert first["schema_version"] == HEARTBEAT_SCHEMA_V1
    assert first["cycle_count"] == 1 and first["pid"] == os.getpid()
    assert first["process_create_time"] is not None
    assert first["cursors"]["solana"] == {
        "frontier_generation": 7, "evaluations_total": 41, "capture_cursor_sequence": 9}
    assert first["cursors"]["robinhood"] == {
        "frontier_generation": None, "evaluations_total": None, "capture_cursor_sequence": None}
    campaign._write_heartbeat()
    second = _heartbeat(paths)
    assert second["cycle_count"] == 2
    assert second["last_cycle_completed_utc"] >= first["last_cycle_completed_utc"]
    assert not list((paths.root / "reports").glob(".heartbeat.json.*"))  # atomic: no temp left


def test_no_restart_record_on_first_start_or_for_the_same_process(tmp_path):
    campaign, paths = _campaign(tmp_path)
    assert campaign._record_restart(None, previous_state="STARTING",
                                    restarted_at_utc="2026-11-01T00:00:00Z") is False
    campaign._write_heartbeat()
    same = _heartbeat(paths)
    assert campaign._record_restart(same, previous_state="RUNNING",
                                    restarted_at_utc="2026-11-01T00:00:00Z") is False
    assert not (paths.root / "reports/restarts.jsonl").exists()


def test_restart_after_a_simulated_crash_records_the_gap(tmp_path):
    campaign, paths = _campaign(tmp_path)
    old = {
        "schema_version": HEARTBEAT_SCHEMA_V1, "campaign_id": "campaign-1", "cycle_count": 120,
        "last_cycle_completed_utc": "2026-11-01T00:00:00.000000Z",
        "pid": 2_000_000_000, "process_create_time": 1.0,
        "cursors": {"solana": {"frontier_generation": 3}},
    }
    assert written_by_another_process_v1(old, pid=os.getpid(), create_time=5.0)
    assert campaign._record_restart(
        old, previous_state="RUNNING", restarted_at_utc="2026-11-01T00:05:30.500000Z",
    ) is True
    (line,) = (paths.root / "reports/restarts.jsonl").read_text(encoding="utf-8").splitlines()
    record = json.loads(line)
    assert record["gap_seconds"] == 330.5
    assert record["previous_heartbeat"] == old
    assert record["previous_lifecycle_state"] == "RUNNING"
    assert record["restarted_at_utc"] == "2026-11-01T00:05:30.500000Z"
    assert record["integrity_check_modes"]["bridge.solana"] == "SKIPPED_CLEAN_CLOSE"
    assert record["integrity_check_modes"]["runtime.robinhood"] == "SKIPPED_CLEAN_CLOSE"
    assert restart_summary_v1(paths.root / "reports") == {
        "count": 1, "last_gap_seconds": 330.5, "last_restarted_at_utc": "2026-11-01T00:05:30.500000Z"}


def test_same_pid_with_another_create_time_is_a_different_process():
    hb = {"pid": 10, "process_create_time": 100.0}
    assert written_by_another_process_v1(hb, pid=10, create_time=500.0) is True
    assert written_by_another_process_v1(hb, pid=10, create_time=100.4) is False
    assert written_by_another_process_v1({"pid": 10}, pid=10, create_time=1.0) is False


def test_restart_file_is_bounded_with_one_rotation(tmp_path):
    path = tmp_path / "restarts.jsonl"
    for index in range(40):
        assert append_restart_record_v1(path, {"i": index, "pad": "x" * 100}, max_bytes=2048)
    assert path.stat().st_size <= 2048 and path.with_name("restarts.jsonl.1").exists()
    assert append_restart_record_v1(path, {"pad": "x" * 5000}, max_bytes=2048) is False


def test_write_failures_never_raise(tmp_path):
    campaign, paths = _campaign(tmp_path)
    paths.root.mkdir(parents=True, exist_ok=True)
    (paths.root / "reports").write_text("a file where the directory should be")
    assert campaign._write_heartbeat() is False
    assert campaign._heartbeat_errors == 1
    old = {"pid": 2_000_000_000, "process_create_time": 1.0,
           "last_cycle_completed_utc": "2026-11-01T00:00:00Z"}
    assert campaign._record_restart(old, previous_state=None,
                                    restarted_at_utc="2026-11-01T00:01:00Z") is False
    assert restart_summary_v1(paths.root / "reports")["count"] == 0
    # a bridge without a state store does not break the heartbeat either
    (paths.root / "reports").unlink()
    campaign.bridges = {"solana": object()}
    assert campaign._write_heartbeat() is True


def test_run_loop_writes_heartbeats_and_records_a_restart(tmp_path, monkeypatch):
    policy = CampaignPolicyV1(duration_seconds=1.5, cycle_interval_seconds=0.1, checkpoint_interval_seconds=1)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD)

    def run_once() -> int:
        campaign = ProspectiveCalibrationCampaignV1(paths, policy)
        monkeypatch.setattr(campaign_module, "_table_count", lambda *a, **k: 5)
        for name in ("_start_market", "_wait_market_store", "_open_pipeline", "_pipeline_cycle",
                     "_drain_checkpoint", "_stop_market", "_close_pipeline", "_rolling_replay",
                     "_refresh_full_evidence_report"):
            monkeypatch.setattr(campaign, name, lambda *a, **k: None)
        campaign._checkpoint = lambda: {
            "recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": "c" * 64}
        campaign._run_finalization = lambda reasons: {
            "recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": "c" * 64}
        monkeypatch.setattr(campaign_module, "_finalization_transition", lambda *a, **k: None)
        return campaign.run()

    assert run_once() == 0
    first = _heartbeat(paths)
    assert first["cycle_count"] >= 2 and first["pid"] == os.getpid()
    assert not (paths.root / "reports/restarts.jsonl").exists()  # first start: no record
    assert campaign_status_v1(paths)["restarts"] == {
        "count": 0, "last_gap_seconds": None, "last_restarted_at_utc": None}

    # Simulate a hard kill of the previous manager: a heartbeat from another pid.
    crashed = dict(first, pid=2_000_000_000, process_create_time=1.0,
                   last_cycle_completed_utc="2026-01-01T00:00:00.000000Z")
    campaign_module._atomic_json(paths.root / "reports/heartbeat.json", crashed)
    policy2_state = json.loads(paths.lifecycle.read_text(encoding="utf-8"))["state"]
    assert run_once() == 0
    (line,) = (paths.root / "reports/restarts.jsonl").read_text(encoding="utf-8").splitlines()
    record = json.loads(line)
    assert record["previous_heartbeat"]["pid"] == 2_000_000_000
    assert record["gap_seconds"] > 0
    assert record["previous_lifecycle_state"] == policy2_state
    status = campaign_status_v1(paths)
    assert status["restarts"]["count"] == 1 and status["restarts"]["last_gap_seconds"] == record["gap_seconds"]
