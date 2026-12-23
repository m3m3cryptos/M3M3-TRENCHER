from __future__ import annotations

import threading

from m3m3.dashboard import read_model_v1 as rm


def _model(tmp_path, monkeypatch, build_seconds: float):
    builds = []
    release = threading.Event()

    def build(self):
        builds.append(threading.current_thread().name)
        if len(builds) > 1:
            release.wait(timeout=5)
        return {"selected_run_id": None, "runs": [], "n": len(builds)}, build_seconds

    monkeypatch.setattr(rm.DashboardReadModelV1, "_build_run_index", build)
    model = rm.DashboardReadModelV1(tmp_path, "run-a")
    return model, builds, release


def test_slow_expired_run_index_is_served_stale_while_one_thread_rebuilds(tmp_path, monkeypatch):
    model, builds, release = _model(tmp_path, monkeypatch, rm.RUN_INDEX_SLOW_BUILD_SECONDS + 1)
    assert model._cached_run_index()["n"] == 1
    model._run_index_cache_deadline = 0.0
    assert model._cached_run_index()["n"] == 1
    assert model._cached_run_index()["n"] == 1
    release.set()
    for thread in threading.enumerate():
        if thread.name == "dashboard-run-index-refresh":
            thread.join(timeout=5)
    assert builds == [threading.current_thread().name, "dashboard-run-index-refresh"]
    assert model._cached_run_index()["n"] == 2


def test_fast_expired_run_index_rebuilds_synchronously(tmp_path, monkeypatch):
    model, builds, release = _model(tmp_path, monkeypatch, 0.0)
    release.set()
    assert model._cached_run_index()["n"] == 1
    model._run_index_cache_deadline = 0.0
    assert model._cached_run_index()["n"] == 2
    assert all(name != "dashboard-run-index-refresh" for name in builds)
