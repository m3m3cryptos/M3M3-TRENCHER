"""Item 2: frontier age/stall in the cycle profile (observation only)."""
from __future__ import annotations

import json
from pathlib import Path

import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.cycle_profile_v1 import CycleProfilerV1
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    FRONTIER_STALL_THRESHOLD_SECONDS, CampaignPathsV1, ProspectiveCalibrationCampaignV1,
    _frontier_view_v1,
)
from m3m3.storage.decision_intake_bridge_state_v1 import DecisionIntakeBridgeStateStoreV1

CLOSED = "2026-11-01T00:00:00Z"
THROUGH = "2026-10-31T23:59:00Z"


def _state(tmp_path: Path, *, closed: bool):
    state = DecisionIntakeBridgeStateStoreV1(
        tmp_path / "bridge-state.sqlite3", policy_digest="p" * 64, risk_seed_digest="r" * 64,
    )
    if closed:
        state.close_publication_frontier(closed_through_utc=THROUGH, producer_closed_at_utc=CLOSED)
    return state


class _B:
    def __init__(self, state):
        self.state = state


def test_values_match_the_state_store_and_age_is_now_minus_producer_close(tmp_path):
    state = _state(tmp_path, closed=True)
    try:
        meta = state.publication_frontier_meta()
        view = _frontier_view_v1(_B(state), backlog=3, now_utc="2026-11-01T00:10:00Z")
    finally:
        state.close()
    assert view["frontier_generation"] == meta["generation"]
    assert view["frontier_closed_through_utc"] == meta["closed_through_utc"]
    assert view["frontier_producer_closed_at_utc"] == meta["producer_closed_at_utc"]
    assert view["frontier_age_seconds"] == 600.0
    assert view["frontier_stalled"] is False


def test_no_frontier_gives_nulls_and_not_stalled(tmp_path):
    state = _state(tmp_path, closed=False)
    try:
        view = _frontier_view_v1(_B(state), backlog=99, now_utc="2026-11-01T00:10:00Z")
    finally:
        state.close()
    assert view == {
        "frontier_generation": None, "frontier_closed_through_utc": None,
        "frontier_producer_closed_at_utc": None, "frontier_age_seconds": None,
        "frontier_stalled": False,
    }


def test_stalled_flag_needs_old_frontier_and_a_backlog(tmp_path):
    state = _state(tmp_path, closed=True)
    try:
        old = "2026-11-01T01:00:00Z"  # 3600 s after close
        assert FRONTIER_STALL_THRESHOLD_SECONDS < 3600
        assert _frontier_view_v1(_B(state), backlog=1, now_utc=old)["frontier_stalled"] is True
        assert _frontier_view_v1(_B(state), backlog=0, now_utc=old)["frontier_stalled"] is False
        assert _frontier_view_v1(_B(state), backlog=None, now_utc=old)["frontier_stalled"] is False
        edge = "2026-11-01T00:30:00Z"  # exactly the threshold: not exceeded
        assert _frontier_view_v1(_B(state), backlog=5, now_utc=edge)["frontier_stalled"] is False
    finally:
        state.close()


def test_view_never_raises():
    assert _frontier_view_v1(object(), backlog=1, now_utc="2026-11-01T00:00:00Z") == {
        "frontier_error": True}

    class Boom:
        class state:  # noqa: N801
            @staticmethod
            def publication_frontier_meta():
                raise RuntimeError("db gone")

    assert _frontier_view_v1(Boom, backlog=1, now_utc=CLOSED) == {"frontier_error": True}


def test_cycle_profile_line_carries_frontier_fields_and_a_broken_read_does_not_break_the_cycle(tmp_path):
    state = _state(tmp_path, closed=True)

    class Bridge(_B):
        last_cycle_profile = {"backlog_end": 2}

        def process_cycle(self, *, evaluated_at_utc, receipt_clock=None):
            return {"backlog": 2}

    class Acquirer:
        gate = type("Gate", (), {"policy_digest": "g"})()
        scheduler_stats: dict = {}
        solana_rpc = gmgn = None

        def acquire(self, candidates):
            return ()

    class Evidence:
        def plan_count(self):
            return 0

        def summary_light(self):
            return {}

        def summary(self):
            return {"acquisition": {}}

    try:
        paths = CampaignPathsV1.create("campaign-1", tmp_path)
        paths.feature_root.mkdir(parents=True)
        profiler = CycleProfilerV1(tmp_path / "reports" / "cycle-profile.jsonl")
        campaign = object.__new__(ProspectiveCalibrationCampaignV1)
        campaign.paths, campaign._cycle_profiler = paths, profiler
        campaign.runtimes, campaign.capture_workers = {}, {}
        campaign._fused_loader = type("L", (), {"load": lambda self: ()})()
        campaign.acquirer, campaign.evidence_store = Acquirer(), Evidence()
        campaign.bridges = {"solana": Bridge(state), "robinhood": Bridge(None)}
        with profiler.record("cycle"):
            assert campaign._pipeline_cycle()["acquired"] == 0
        line = json.loads(profiler.path.read_text(encoding="utf-8").splitlines()[-1])
        sol = line["detail"]["chains"]["solana"]["intake"]
        assert sol["frontier_generation"] == 1 and sol["frontier_producer_closed_at_utc"] == state.publication_frontier_meta()["producer_closed_at_utc"]
        assert sol["frontier_age_seconds"] > FRONTIER_STALL_THRESHOLD_SECONDS
        assert sol["frontier_stalled"] is True and sol["backlog_end"] == 2
        assert line["detail"]["chains"]["robinhood"]["intake"]["frontier_error"] is True
        assert line["outcome"] == "ok"
    finally:
        state.close()
    assert campaign_module.FRONTIER_STALL_THRESHOLD_SECONDS == 1800.0
