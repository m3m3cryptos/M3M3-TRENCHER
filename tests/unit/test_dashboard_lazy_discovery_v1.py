"""Run discovery must not open SQLite; heavy metrics are lazy and cached only
for terminal runs (regression: 190 GB read at dashboard startup)."""
from __future__ import annotations

import json
import os
import sqlite3
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psutil
import pytest

from m3m3.dashboard import read_model_v1 as rm
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1, DashboardRunIndexV1

NOW = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
FAILED, CLOSED, LIVE = "run-a-failed", "run-b-closed", "run-c-live"


def _listing(root: Path) -> dict[str, tuple[int, int]]:
    return {
        item.relative_to(root).as_posix(): (item.stat().st_size, item.stat().st_mtime_ns)
        for item in sorted(root.rglob("*")) if item.is_file()
    }


def _iso(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def _db(path: Path, statements: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    for statement in statements:
        connection.execute(statement)
    connection.commit()
    connection.close()
    stamp = (NOW - timedelta(seconds=30)).timestamp() if LIVE in path.parts else (
        NOW - timedelta(hours=5)
    ).timestamp()
    os.utime(path, (stamp, stamp))


def _make_run(root: Path, run_id: str, state: str) -> None:
    shadow = root / "data/shadow"
    _json(shadow / "calibration_campaign/v1" / run_id / "lifecycle.json", {
        "state": state, "created_at_utc": _iso(NOW - timedelta(hours=30)),
        "updated_at_utc": _iso(NOW - timedelta(seconds=30 if state == "RUNNING" else 18000)),
    })
    _db(shadow / "v6_8_3b" / run_id / "shadow.sqlite3", [
        "CREATE TABLE shadow_v1_observations(id INTEGER)",
        "CREATE TABLE fused_v1_snapshots(id INTEGER)",
        "CREATE TABLE market_provider_health_v1(provider_name TEXT, status TEXT)",
        "INSERT INTO shadow_v1_observations VALUES(1),(2),(3)",
    ])
    _db(shadow / "decision_runtime/v6_8_1" / run_id / "state/runtime.sqlite3", [
        "CREATE TABLE shadow_decision_runtime_item_v1(state TEXT)",
        "CREATE TABLE shadow_decision_publication_frontier_v1(singleton INTEGER, generation INTEGER)",
        "INSERT INTO shadow_decision_runtime_item_v1 VALUES('FAILED')",
        "INSERT INTO shadow_decision_publication_frontier_v1 VALUES(1, 4)",
    ])
    _db(shadow / "decision_runtime/v6_8_1" / run_id / "ledger/shadow-decisions.sqlite3", [
        "CREATE TABLE shadow_decision_ledger_v1(id INTEGER)",
        "INSERT INTO shadow_decision_ledger_v1 VALUES(1),(2)",
    ])
    _db(shadow / "prospective_evidence/v6_8_3a" / run_id / "outcomes/state/outcomes.sqlite3", [
        "CREATE TABLE t(id INTEGER)",
    ])
    _db(shadow / "feature_evidence/v6_8_13" / run_id / "feature-evidence.sqlite3", [
        "CREATE TABLE feature_evidence_provider_health_v1(sequence INTEGER, provider_name TEXT, status_json TEXT)",
        "CREATE TABLE feature_evidence_snapshot_v1(acquisition_id TEXT, component_name TEXT, availability TEXT)",
        "CREATE TABLE feature_evidence_acquisition_plan_v1(plan_id TEXT)",
    ])


@pytest.fixture()
def repo(tmp_path):
    rm._TERMINAL_METRICS_CACHE.clear()
    rm._RUN_LIVENESS_CACHE.clear()
    _make_run(tmp_path, FAILED, "FAILED")
    _make_run(tmp_path, CLOSED, "CLOSED")
    _make_run(tmp_path, LIVE, "RUNNING")
    yield tmp_path
    rm._TERMINAL_METRICS_CACHE.clear()
    rm._RUN_LIVENESS_CACHE.clear()


@pytest.fixture()
def connects(monkeypatch):
    """Record every sqlite3.connect issued by the read model."""
    opened: list[str] = []
    real = sqlite3.connect

    def counting(target, *args, **kwargs):
        opened.append(str(target))
        return real(target, *args, **kwargs)

    monkeypatch.setattr(rm, "sqlite3", types.SimpleNamespace(
        connect=counting, Error=sqlite3.Error, Row=sqlite3.Row,
        Connection=sqlite3.Connection,
    ))
    return opened


def test_discovery_and_startup_open_no_sqlite(repo, connects, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    before = _listing(repo)
    model = DashboardReadModelV1(repo)  # server/mobile startup path
    listing = model.runs()
    DashboardRunIndexV1(repo, now_utc=NOW).payload()
    model.select_run()
    assert connects == []
    after = _listing(repo)
    assert after == before, "discovery must not create or touch any file"
    assert not [name for name in after if name.endswith(("-wal", "-shm"))]
    by_id = {run["run_id"]: run for run in listing["runs"]}
    assert set(by_id) == {FAILED, CLOSED, LIVE}
    assert by_id[LIVE]["status"] == "LIVE"
    assert listing["selected_run_id"] == LIVE
    assert by_id[LIVE]["metrics_state"] == "LAZY"
    assert by_id[LIVE]["pending_count"] is None
    assert by_id[LIVE]["provider_summary"] == {"status": None, "providers": []}
    assert by_id[LIVE]["frontier"]["lifecycle_state"] is None


def test_opening_one_run_touches_only_that_runs_databases(repo, connects, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    model = DashboardReadModelV1(repo)
    status = model.select_run(CLOSED).status()
    assert connects, "detail must read the run's databases"
    assert all(CLOSED in target for target in connects)
    assert not any(FAILED in target or LIVE in target for target in connects)
    assert status["counts"]["decisions"] == 2
    assert status["counts"]["market_observations"] == 3
    assert status["counts"]["failed"] == 1
    assert status["frontier"]["generation"] == 4


def test_terminal_run_metrics_are_cached_in_memory(repo, connects, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    first = selected.status()
    opened_first = len(connects)
    assert opened_first > 0
    assert selected.status() == first
    after_providers = len(connects)
    selected.providers()
    selected.status()
    assert len(connects) == after_providers, "terminal metrics must be served from RAM"
    # A changed database invalidates the entry.
    ledger = repo / "data/shadow/decision_runtime/v6_8_1" / FAILED / "ledger/shadow-decisions.sqlite3"
    connection = sqlite3.connect(ledger)
    connection.execute("INSERT INTO shadow_decision_ledger_v1 VALUES(3)")
    connection.commit(); connection.close()
    os.utime(ledger, (NOW.timestamp(), NOW.timestamp() + 7))
    assert selected.status()["counts"]["decisions"] == 3
    # Nothing was written to disk: full listing is identical across reads.
    listing = _listing(repo)
    selected.status(); selected.providers()
    assert _listing(repo) == listing


def test_live_run_metrics_use_only_the_bounded_live_cache(repo, connects, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    rm._LIVE_METRICS_CACHE.clear()
    selected = DashboardReadModelV1(repo).select_run(LIVE)
    first_status = selected.status()
    first = len(connects)
    assert first > 0
    # Within the live TTL a repeat may reuse signature-matched reads, never more work.
    assert selected.status() == first_status
    repeat = len(connects) - first
    assert repeat <= first
    # A live run never enters the terminal (unbounded) cache.
    assert not rm._TERMINAL_METRICS_CACHE
    # Once the live entries expire, the run is read from SQLite again.
    real = rm.time.monotonic
    monkeypatch.setattr(rm.time, "monotonic", lambda: real() + rm.LIVE_METRICS_MAX_AGE_SECONDS + 1)
    before = len(connects)
    assert selected.status() == first_status
    assert len(connects) > before, "expired live metrics must be recomputed"
    assert not rm._TERMINAL_METRICS_CACHE


def test_terminal_run_with_live_process_is_not_read_nor_cached(repo, connects, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    created = psutil.Process(os.getpid()).create_time()
    _json(repo / "data/shadow/calibration_campaign/v1" / FAILED / "process/manager.json", {
        "pid": os.getpid(), "process_create_time": created,
    })
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    status = selected.status()
    assert connects == []
    # Not opened by policy: unavailable, never a counted zero.
    assert status["counts"]["decisions"] is None
    assert status["counts_availability"]["decisions"] == "UNAVAILABLE"
    assert not rm._TERMINAL_METRICS_CACHE


def _cached() -> set[str]:
    return {key[2] for key in rm._TERMINAL_METRICS_CACHE}


def _status_decisions(model) -> int:
    return model.status()["counts"]["decisions"]


def test_failed_read_is_not_cached_as_zero(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    real = rm._connect_read_only
    failing = [True]

    def flaky(path, *, immutable=False):
        if failing[0] and path.name == "shadow-decisions.sqlite3":
            return None
        return real(path, immutable=immutable)

    monkeypatch.setattr(rm, "_connect_read_only", flaky)
    assert _status_decisions(selected) is None
    assert "status_counts" not in _cached(), "a failed read must not be memoised"
    failing[0] = False
    assert _status_decisions(selected) == 2
    assert "status_counts" in _cached()


def test_failed_query_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    ledger = repo / "data/shadow/decision_runtime/v6_8_1" / FAILED / "ledger/shadow-decisions.sqlite3"
    connection = sqlite3.connect(ledger)
    connection.execute("DROP TABLE shadow_decision_ledger_v1")
    connection.commit(); connection.close()
    os.utime(ledger, (NOW.timestamp() - 18000, NOW.timestamp() - 18000))
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    assert _status_decisions(selected) is None
    assert "status_counts" not in _cached()


def test_missing_database_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    # Isolate the all(path.is_file()) guard from the failure counter.
    monkeypatch.setattr(rm, "_note_read_failure", lambda: None)
    (repo / "data/shadow/feature_evidence/v6_8_13" / FAILED / "feature-evidence.sqlite3").unlink()
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    selected.providers()
    assert "providers" not in _cached()


def test_future_dated_mtime_cannot_hide_live_run(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    future = NOW.timestamp() + 3600
    for database in (repo / "data/shadow").rglob("*.sqlite3"):
        if LIVE in database.parts:
            os.utime(database, (future, future))
    run = {item["run_id"]: item for item in DashboardRunIndexV1(repo).payload()["runs"]}[LIVE]
    assert run["status"] == "LIVE", run["classification_reasons"]


def test_unreadable_or_out_of_range_mtime_counts_as_activity_now():
    class Broken:
        name = "x.sqlite3"

        def __init__(self, error):
            self.error = error

        def with_name(self, name):
            return self

        def stat(self):
            raise self.error

    for error in (PermissionError("x"), OSError("x"), ValueError("y"), OverflowError("z")):
        moments = rm._database_file_activity(Broken(error))
        assert moments and rm._clamp_activity(moments, NOW) == [NOW, NOW][: len(moments)]
    for error in (FileNotFoundError("gone"), NotADirectoryError("gone")):
        assert rm._database_file_activity(Broken(error)) == []

    class Huge(Broken):
        def stat(self):
            return types.SimpleNamespace(st_mtime=1e30, st_size=1)

    assert set(rm._clamp_activity(rm._database_file_activity(Huge(None)), NOW)) == {NOW}


def test_json_activity_orders_runs_not_file_mtime(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    before = {r["run_id"]: r["last_activity_at"] for r in DashboardRunIndexV1(repo).payload()["runs"]}
    for database in (repo / "data/shadow").rglob("*.sqlite3"):
        if CLOSED in database.parts:
            os.utime(database, (NOW.timestamp() - 5, NOW.timestamp() - 5))  # "touched"
    after = {r["run_id"]: r["last_activity_at"] for r in DashboardRunIndexV1(repo).payload()["runs"]}
    assert after[CLOSED] == before[CLOSED]
    assert after[CLOSED] == rm._canonical_utc(NOW - timedelta(seconds=18000))


def test_db_mtime_is_fallback_when_no_json_activity(tmp_path, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    _db(tmp_path / "data/shadow/v6_8_3b/only-db/shadow.sqlite3", ["CREATE TABLE t(id INTEGER)"])
    run = DashboardRunIndexV1(tmp_path).payload()["runs"][0]
    assert run["last_activity_at"] == rm._canonical_utc(NOW - timedelta(hours=5))


def test_unknown_run_status_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    _json(repo / "data/shadow/v6_8_3b" / FAILED / "process/process-registry.json", {})
    (repo / "data/shadow/v6_8_3b" / FAILED / "process/process-registry.json").write_text("{bad")
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    assert selected._current_run_record()["status"] == "UNKNOWN"
    selected.status()
    assert not rm._TERMINAL_METRICS_CACHE


def test_recently_written_database_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    for database in (repo / "data/shadow").rglob("*.sqlite3"):
        if FAILED in database.parts:
            os.utime(database, (NOW.timestamp() - 10, NOW.timestamp() - 10))
    DashboardReadModelV1(repo).select_run(FAILED).status()
    assert not rm._TERMINAL_METRICS_CACHE


def test_run_turning_live_between_compute_and_recheck_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    real = selected._status_heavy_metrics

    def compute_then_go_live():
        value = real()
        _json(repo / "data/shadow/calibration_campaign/v1" / FAILED / "lifecycle.json", {
            "state": "RUNNING", "updated_at_utc": _iso(NOW),
        })
        return value

    monkeypatch.setattr(selected, "_status_heavy_metrics", compute_then_go_live)
    selected.status()
    assert not rm._TERMINAL_METRICS_CACHE


def test_process_appearing_between_compute_and_recheck_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    real = selected._status_heavy_metrics

    def compute_then_process():
        value = real()
        _json(repo / "data/shadow/calibration_campaign/v1" / FAILED / "process/manager.json", {
            "pid": os.getpid(), "process_create_time": psutil.Process(os.getpid()).create_time(),
        })
        return value

    monkeypatch.setattr(selected, "_status_heavy_metrics", compute_then_process)
    selected.status()
    assert not rm._TERMINAL_METRICS_CACHE


def _set_mtime(repo: Path, run_id: str, moment: float) -> None:
    for database in (repo / "data/shadow").rglob("*.sqlite3"):
        if run_id in database.parts:
            os.utime(database, (moment, moment))


def _record(repo: Path, run_id: str) -> dict:
    return {r["run_id"]: r for r in DashboardRunIndexV1(repo).payload()["runs"]}[run_id]


def test_future_json_with_fresh_db_activity_stays_live(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    _json(repo / "data/shadow/calibration_campaign/v1" / LIVE / "lifecycle.json", {
        "state": "RUNNING", "updated_at_utc": _iso(NOW + timedelta(hours=2)),
    })
    _set_mtime(repo, LIVE, NOW.timestamp() - 30)
    assert _record(repo, LIVE)["status"] == "LIVE"


def test_future_json_alone_counts_as_activity_now(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    _json(repo / "data/shadow/calibration_campaign/v1" / LIVE / "lifecycle.json", {
        "state": "RUNNING", "updated_at_utc": _iso(NOW + timedelta(hours=2)),
    })
    _set_mtime(repo, LIVE, NOW.timestamp() - 86400)
    record = _record(repo, LIVE)
    assert record["status"] == "LIVE"
    assert record["last_activity_at"] == rm._canonical_utc(NOW)


def test_live_run_reports_freshest_evidence_json_first_otherwise(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    live = _record(repo, LIVE)  # JSON 30 s old, DB mtime 30 s old
    assert live["last_activity_at"] == rm._canonical_utc(NOW - timedelta(seconds=30))
    _set_mtime(repo, LIVE, NOW.timestamp() - 5)
    assert _record(repo, LIVE)["last_activity_at"] == rm._canonical_utc(NOW - timedelta(seconds=5))


@pytest.mark.parametrize("run_id", [FAILED, CLOSED])
def test_terminal_metadata_with_recent_db_activity_is_unknown(repo, monkeypatch, run_id):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    _set_mtime(repo, run_id, NOW.timestamp() - 10)
    record = _record(repo, run_id)
    assert record["status"] == "UNKNOWN"
    assert "RECENT_DB_ACTIVITY_WITH_TERMINAL_METADATA" in record["classification_reasons"]
    _set_mtime(repo, run_id, NOW.timestamp() - 400)
    assert _record(repo, run_id)["status"] == ("CLOSED" if run_id == CLOSED else "HISTORICAL")


def test_terminal_metadata_with_nonempty_recent_wal_is_unknown(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    wal = repo / "data/shadow/v6_8_3b" / CLOSED / "shadow.sqlite3-wal"
    wal.write_bytes(b"x" * 64)
    os.utime(wal, (NOW.timestamp() - 5, NOW.timestamp() - 5))
    assert _record(repo, CLOSED)["status"] == "UNKNOWN"


def test_cache_hit_requires_quiet_databases(repo, connects, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    selected.status()
    opened = len(connects)
    selected.status()
    assert len(connects) == opened  # served from RAM
    wal = repo / "data/shadow/decision_runtime/v6_8_1" / FAILED / "state/runtime.sqlite3-wal"
    wal.write_bytes(b"x" * 64)
    os.utime(wal, (NOW.timestamp() - 5, NOW.timestamp() - 5))
    selected.status()
    assert len(connects) > opened, "a fresh non-empty -wal must bypass the cache"


def test_nested_computation_cannot_erase_outer_read_failure(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    runtime = selected._runtime_path

    def outer():
        selected._one(repo / "does-not-exist.sqlite3", "SELECT 1")  # noted failure
        selected._terminal_cached("inner", (runtime,), lambda: {"ok": 1})
        return {"outer": 1}

    assert selected._terminal_cached("outer", (runtime,), outer) == {"outer": 1}
    assert "outer" not in _cached()
    assert "inner" in _cached()


def test_database_changing_during_compute_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    selected = DashboardReadModelV1(repo).select_run(FAILED)
    real = selected._status_heavy_metrics
    ledger = repo / "data/shadow/decision_runtime/v6_8_1" / FAILED / "ledger/shadow-decisions.sqlite3"

    def compute_then_change():
        value = real()
        connection = sqlite3.connect(ledger)
        connection.execute("INSERT INTO shadow_decision_ledger_v1 VALUES(9)")
        connection.commit(); connection.close()
        old = NOW.timestamp() - 18000
        os.utime(ledger, (old + 7, old + 7))  # still quiet; mtime differs
        return value

    monkeypatch.setattr(selected, "_status_heavy_metrics", compute_then_change)
    selected.status()
    assert "status_counts" not in _cached()


def test_contradictory_lifecycle_run_is_not_cached(repo, monkeypatch):
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    _json(repo / "data/shadow/v6_8_3b" / CLOSED / "process/process-registry.json", {
        "status": "RUNNING", "components": {"market_producer": [{"status": "RUNNING"}]},
    })
    selected = DashboardReadModelV1(repo).select_run(CLOSED)
    record = selected._current_run_record()
    assert record["status"] == "UNKNOWN"
    assert "CONTRADICTORY_LIFECYCLE_EVIDENCE" in record["classification_reasons"]
    selected.status()
    assert not rm._TERMINAL_METRICS_CACHE
