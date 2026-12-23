from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

import psutil

import pytest

from m3m3.dashboard import read_model_v1 as rm
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1, DashboardRunIndexV1


def _iso(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")


def _campaign(root: Path, run_id: str, state: str, stamp: datetime) -> Path:
    path = root / "data/shadow/calibration_campaign/v1" / run_id
    _write_json(path / "lifecycle.json", {
        "state": state, "created_at_utc": _iso(stamp - timedelta(hours=1)),
        "updated_at_utc": _iso(stamp),
    })
    return path


def _market_db(root: Path, run_id: str, stamp: datetime, *, wal: bool = False) -> Path:
    path = root / "data/shadow/v6_8_3b" / run_id / "shadow.sqlite3"
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    if wal:
        connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, created_at_utc TEXT)")
    connection.execute("INSERT INTO t (created_at_utc) VALUES (?)", (_iso(stamp),))
    connection.commit()
    connection.close()
    # Discovery classifies from file mtimes, never from SQLite content.
    os.utime(path, (stamp.timestamp(), stamp.timestamp()))
    return path


def _snapshot(root: Path) -> dict[str, tuple[int, int]]:
    return {
        item.relative_to(root).as_posix(): (item.stat().st_size, item.stat().st_mtime_ns)
        for item in sorted(root.rglob("*")) if item.is_file()
    }


@pytest.fixture(autouse=True)
def _clear_cache():
    rm._RUN_LIVENESS_CACHE.clear()
    yield
    rm._RUN_LIVENESS_CACHE.clear()


def test_slow_index_build_does_not_misclassify_fresh_live_run(tmp_path, monkeypatch):
    t0 = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
    clock = [t0]
    monkeypatch.setattr(rm, "_utc_now", lambda: clock[0])
    # An older, cleanly closed run that old code wrongly selected.
    _campaign(tmp_path, "a-old", "CLOSED", t0 - timedelta(days=2))
    _market_db(tmp_path, "a-old", t0 - timedelta(days=2))
    # The live run: its newest durable activity lands during the slow build.
    _campaign(tmp_path, "z-live", "RUNNING", t0 - timedelta(minutes=10))
    live_db = _market_db(tmp_path, "z-live", t0 + timedelta(minutes=9))

    real_activity = rm._database_file_activity

    def slow_activity(path):
        result = real_activity(path)
        if Path(path) == live_db:
            clock[0] = t0 + timedelta(minutes=10)  # the build took minutes
        return result

    monkeypatch.setattr(rm, "_database_file_activity", slow_activity)
    index = DashboardRunIndexV1(tmp_path)  # clock read at t0 here
    payload = index.payload()
    by_id = {run["run_id"]: run for run in payload["runs"]}
    assert by_id["z-live"]["status"] == "LIVE", by_id["z-live"]["classification_reasons"]
    assert by_id["a-old"]["status"] == "CLOSED"
    assert payload["selected_run_id"] == "z-live"


def test_genuinely_stale_active_run_stays_historical(tmp_path, monkeypatch):
    t0 = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(rm, "_utc_now", lambda: t0)
    _campaign(tmp_path, "stale", "RUNNING", t0 - timedelta(minutes=30))
    _market_db(tmp_path, "stale", t0 - timedelta(minutes=30))
    run = DashboardRunIndexV1(tmp_path).payload()["runs"][0]
    assert run["status"] == "HISTORICAL"
    assert "STALE_ACTIVE_METADATA" in run["classification_reasons"]


def test_explicit_now_stays_fixed(tmp_path):
    t0 = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
    _campaign(tmp_path, "r", "RUNNING", t0)
    _market_db(tmp_path, "r", t0)
    run = DashboardRunIndexV1(tmp_path, now_utc=_iso(t0)).payload()["runs"][0]
    assert run["status"] == "LIVE"


def test_zero_byte_wal_does_not_change_signature(tmp_path):
    path = _market_db(tmp_path, "r", datetime(2026, 11, 12, tzinfo=timezone.utc))
    before = rm._file_signature(path)
    wal = path.with_name(path.name + "-wal")
    wal.write_bytes(b"")
    assert rm._file_signature(path) == before
    wal.write_bytes(b"x" * 64)  # real writer activity must still count
    assert rm._file_signature(path) != before


def test_immutable_signature_ignores_wal(tmp_path):
    path = _market_db(tmp_path, "r", datetime(2026, 11, 12, tzinfo=timezone.utc))
    before = rm._file_signature(path, immutable=True)
    path.with_name(path.name + "-wal").write_bytes(b"x" * 64)
    assert rm._file_signature(path, immutable=True) == before


def test_live_metrics_cache_invalidates_on_commits_and_stopping(tmp_path, monkeypatch):
    now = datetime.now(timezone.utc)
    campaign = _campaign(tmp_path, "live-cache", "RUNNING", now)
    source = _market_db(tmp_path, "live-cache", now)
    model = DashboardReadModelV1(tmp_path, "live-cache")
    calls = []

    def compute():
        calls.append(True)
        row = model._one(source, "SELECT COUNT(*) AS count FROM t")
        return {"count": row["count"] if row is not None else None}

    def cached():
        return model._file_cached("test_counts", (source,), compute)

    with closing(sqlite3.connect(source)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("INSERT INTO t DEFAULT VALUES")
        writer.commit()
        assert cached() == {"count": 2}
        assert cached() == {"count": 2}
        assert len(calls) == 1
        writer.execute("INSERT INTO t DEFAULT VALUES")
        writer.commit()
        assert cached() == {"count": 3}
        _write_json(campaign / "lifecycle.json", {"state": "STOPPING"})
        with monkeypatch.context() as patch:
            patch.setattr(rm, "_connect_read_only", lambda *a, **k: pytest.fail("SQLite opened while STOPPING"))
            assert cached() == {"count": None}


def test_failed_run_files_are_untouched(tmp_path, monkeypatch):
    t0 = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
    run_id = "failed-24h"
    _campaign(tmp_path, run_id, "FAILED", t0 - timedelta(hours=3))
    # A WAL-mode DB with committed frames still in the -wal, as after a crash.
    scratch = tmp_path.parent / (tmp_path.name + "-scratch")
    scratch.mkdir()
    db = _market_db(scratch, run_id, t0 - timedelta(hours=3), wal=True)
    holder = sqlite3.connect(db)
    holder.execute("PRAGMA wal_autocheckpoint=0")
    holder.execute("INSERT INTO t (created_at_utc) VALUES (?)", (_iso(t0 - timedelta(hours=2)),))
    holder.commit()
    target = tmp_path / "data/shadow/v6_8_3b" / run_id
    target.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        source = db.with_name(db.name + suffix)
        if source.exists():
            shutil.copy2(source, target / source.name)
    holder.close()
    # Siblings the way a dead run leaves them: a 0-byte -wal and a -shm.
    runtime_db = tmp_path / "data/shadow/decision_runtime/v6_8_1" / run_id / "state/runtime.sqlite3"
    runtime_db.parent.mkdir(parents=True)
    connection = sqlite3.connect(runtime_db)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("CREATE TABLE shadow_decision_runtime_item_v1(state TEXT, updated_at_utc TEXT)")
    connection.execute("INSERT INTO shadow_decision_runtime_item_v1 VALUES('FAILED', ?)", (_iso(t0),))
    connection.commit()
    connection.close()
    runtime_db.with_name("runtime.sqlite3-wal").write_bytes(b"")
    runtime_db.with_name("runtime.sqlite3-shm").write_bytes(b"\0" * 32768)

    before = _snapshot(tmp_path)
    DashboardRunIndexV1(tmp_path, now_utc=_iso(t0)).payload()
    after_first = _snapshot(tmp_path)
    model = DashboardReadModelV1(tmp_path, run_id)  # per-request reads too
    model._runtime_counts()
    DashboardRunIndexV1(tmp_path, now_utc=_iso(t0)).payload()
    after_second = _snapshot(tmp_path)

    assert after_first == before and after_second == before


@pytest.mark.parametrize(("state", "classification", "expected"), [
    ("FAILED", None, "immutable"),
    ("CLOSED", None, "immutable"),
    ("STOPPING", None, "none"),
    ("RUNNING", None, "ro"),
    ("DEGRADED", None, "ro"),
    ("STARTING", None, "ro"),
    ("RUNNING", "INVALID", "ro"),  # possibly still live: stay conservative
    ("", "INVALID", "immutable"),
    ("", "ABORTED", "immutable"),
    ("", "VALID", "ro"),
    ("", None, "ro"),
])
def test_sqlite_access_policy(tmp_path, state, classification, expected):
    if classification is not None:
        _write_json(tmp_path / "classification.json", {"classification": classification})
    assert rm._campaign_sqlite_access(tmp_path, state) == expected


@pytest.mark.parametrize(("state", "expected"), [
    ("FAILED", True), ("CLOSED", True), ("RUNNING", False),
])
def test_index_and_model_connect_with_policy(tmp_path, monkeypatch, state, expected):
    t0 = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
    _campaign(tmp_path, "r", state, t0)
    db = _market_db(tmp_path, "r", t0)
    seen: list[bool] = []
    real = rm._connect_read_only

    def spy(path, *, immutable=False):
        seen.append(immutable)
        return real(path, immutable=immutable)

    monkeypatch.setattr(rm, "_connect_read_only", spy)
    DashboardReadModelV1(tmp_path, "r")._one(db, "SELECT COUNT(*) FROM t")
    DashboardRunIndexV1(tmp_path, now_utc=_iso(t0)).payload()
    assert seen and all(flag is expected for flag in seen)


def test_stopping_run_opens_no_sqlite(tmp_path, monkeypatch):
    t0 = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
    _campaign(tmp_path, "r", "STOPPING", t0)
    _market_db(tmp_path, "r", t0)
    monkeypatch.setattr(rm.sqlite3, "connect", lambda *a, **k: pytest.fail("sqlite opened"))
    DashboardRunIndexV1(tmp_path, now_utc=_iso(t0)).payload()


# --- FAILED does not prove the run's writers are gone ------------------------

T0 = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
SELF_BIRTH = psutil.Process().create_time()


def _manager(root: Path, run_id: str, *, pid: int, create_time: float | None) -> None:
    _write_json(root / "data/shadow/calibration_campaign/v1" / run_id / "process/manager.json", {
        "pid": pid, "process_create_time": create_time, "started_at_utc": _iso(T0),
    })


def _dead_pid() -> int:
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait()
    return process.pid


def _failed_run(root: Path, run_id: str = "f") -> Path:
    _campaign(root, run_id, "FAILED", T0)
    return _market_db(root, run_id, T0, wal=True)


def _paths(root: Path, run_id: str = "f") -> rm.DashboardPathsV1:
    return rm.DashboardPathsV1(root, run_id)


def _access(root: Path, run_id: str = "f", state: str = "FAILED") -> str:
    paths = _paths(root, run_id)
    return rm._campaign_sqlite_access(paths.campaign, state, run_paths=paths, fresh=True)


def test_failed_run_with_live_manager_opens_no_sqlite_and_touches_nothing(tmp_path, monkeypatch):
    _failed_run(tmp_path)
    _manager(tmp_path, "f", pid=os.getpid(), create_time=SELF_BIRTH)
    before = _snapshot(tmp_path)
    monkeypatch.setattr(rm.sqlite3, "connect", lambda *a, **k: pytest.fail("sqlite opened"))
    payload = DashboardRunIndexV1(tmp_path, now_utc=_iso(T0)).payload()
    model = DashboardReadModelV1(tmp_path, "f")
    assert model._one(model._market_path, "SELECT 1") is None
    assert model._all(model._market_path, "SELECT 1") == []
    assert payload["runs"][0]["status"] != "LIVE"
    assert _snapshot(tmp_path) == before


def test_failed_run_with_dead_processes_is_immutable(tmp_path):
    _failed_run(tmp_path)
    _manager(tmp_path, "f", pid=_dead_pid(), create_time=SELF_BIRTH)
    assert _access(tmp_path) == "immutable"


def test_failed_run_without_any_pid_artifact_is_immutable(tmp_path):
    _failed_run(tmp_path)
    assert _access(tmp_path) == "immutable"


def test_pid_reuse_is_treated_as_dead(tmp_path):
    _failed_run(tmp_path)
    # Alive PID, but it was created long after the recorded process.
    _manager(tmp_path, "f", pid=os.getpid(), create_time=SELF_BIRTH - 3600)
    assert _access(tmp_path) == "immutable"


def test_market_supervisor_and_workers_count_as_writers(tmp_path):
    _failed_run(tmp_path)
    market = tmp_path / "data/shadow/v6_8_3b/f"
    after_birth = _iso(datetime.fromtimestamp(SELF_BIRTH + 5, timezone.utc))
    before_birth = _iso(datetime.fromtimestamp(SELF_BIRTH - 3600, timezone.utc))
    # Supervisor record older than this process: the PID was reused -> dead.
    _write_json(market / "shadow_supervisor.json", {
        "supervisor_pid": os.getpid(), "started_at_utc": before_birth, "workers": {},
    })
    assert _access(tmp_path) == "immutable"
    # A worker whose recorded start is after the process birth -> alive.
    _write_json(market / "shadow_supervisor.json", {
        "supervisor_pid": _dead_pid(), "started_at_utc": before_birth,
        "workers": {"w": {"pid": os.getpid(), "started_at_utc": after_birth}},
    })
    assert _access(tmp_path) == "none"
    _write_json(market / "shadow_supervisor.json", {"workers": {}})
    _write_json(market / "shadow_supervisor.lock", {"pid": os.getpid()})
    assert _access(tmp_path) == "none"  # no start time: cannot rule the PID out


def test_registry_sessions_and_runtime_pid_count_as_writers(tmp_path):
    _failed_run(tmp_path)
    started = _iso(datetime.fromtimestamp(SELF_BIRTH + 5, timezone.utc))
    registry = tmp_path / "data/shadow/v6_8_3b/f/process/process-registry.json"
    _write_json(registry, {"components": {"x": [
        {"wrapper_pid": _dead_pid(), "worker_pid": os.getpid(), "start_utc": started, "status": "FAILED"},
    ]}})
    assert _access(tmp_path) == "none"
    _write_json(registry, {"components": {}})
    pid_file = tmp_path / "data/shadow/decision_runtime/v6_8_1/f/process/pid.json"
    _write_json(pid_file, {"pid": os.getpid(), "started_at_utc": started})
    assert _access(tmp_path) == "none"


def test_unreadable_pid_artifact_fails_closed(tmp_path):
    _failed_run(tmp_path)
    path = tmp_path / "data/shadow/calibration_campaign/v1/f/process/manager.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{not-json", encoding="utf-8")
    assert _access(tmp_path) == "none"


def test_invalid_classification_also_requires_dead_writers(tmp_path):
    _write_json(tmp_path / "data/shadow/calibration_campaign/v1/f/classification.json",
                {"classification": "INVALID"})
    _manager(tmp_path, "f", pid=os.getpid(), create_time=SELF_BIRTH)
    assert _access(tmp_path, state="") == "none"
    _manager(tmp_path, "f", pid=_dead_pid(), create_time=SELF_BIRTH)
    assert _access(tmp_path, state="") == "immutable"


def test_closed_run_is_unchanged_even_with_a_live_process(tmp_path):
    _campaign(tmp_path, "c", "CLOSED", T0)
    _manager(tmp_path, "c", pid=os.getpid(), create_time=SELF_BIRTH)
    assert _access(tmp_path, "c", "CLOSED") == "immutable"


def test_liveness_is_cached_for_requests_but_rechecked_by_index(tmp_path, monkeypatch):
    _failed_run(tmp_path)
    calls = []
    real = rm._run_process_evidence
    monkeypatch.setattr(rm, "_run_process_evidence", lambda paths: calls.append(1) or real(paths))
    paths = _paths(tmp_path)
    for _ in range(3):
        rm._campaign_sqlite_access(paths.campaign, "FAILED", run_paths=paths)
    assert len(calls) == 1
    rm._campaign_sqlite_access(paths.campaign, "FAILED", run_paths=paths, fresh=True)
    assert len(calls) == 2


def test_robinhood_sibling_inherits_companion_campaign_policy(tmp_path, monkeypatch):
    _campaign(tmp_path, "camp", "FAILED", T0)  # only the companion has a campaign dir
    sibling = "camp-robinhood"
    db = _market_db(tmp_path, sibling, T0, wal=True)
    paths = _paths(tmp_path, sibling)
    assert paths.campaign.name == "camp"
    assert rm._campaign_sqlite_access(paths.campaign, "FAILED", run_paths=paths, fresh=True) == "immutable"
    seen: list[bool] = []
    real = rm._connect_read_only

    def spy(path, *, immutable=False):
        seen.append(immutable)
        return real(path, immutable=immutable)

    monkeypatch.setattr(rm, "_connect_read_only", spy)
    DashboardReadModelV1(tmp_path, sibling)._one(db, "SELECT COUNT(*) FROM t")
    assert seen == [True]
    # A live manager of the companion campaign also silences the sibling.
    _manager(tmp_path, "camp", pid=os.getpid(), create_time=SELF_BIRTH)
    rm._RUN_LIVENESS_CACHE.clear()  # per-request reads cache the verdict briefly
    monkeypatch.setattr(rm.sqlite3, "connect", lambda *a, **k: pytest.fail("sqlite opened"))
    assert DashboardReadModelV1(tmp_path, sibling)._one(db, "SELECT 1") is None


def test_price_watch_status_uses_only_the_selected_campaign_reports(tmp_path):
    older = _campaign(tmp_path, "without-watch", "CLOSED", T0)
    _write_json(older / "contract.json", {"policy": {}})
    expected = _campaign(tmp_path, "with-watch", "CLOSED", T0 + timedelta(minutes=1))
    _write_json(expected / "contract.json", {"policy": {
        "admitted_token_watch": {"provider": "coingecko-demo"},
    }})
    without = DashboardReadModelV1(tmp_path, "without-watch")
    with_watch = DashboardReadModelV1(tmp_path, "with-watch")

    assert without.status()["admitted_token_watch"] == {"status": "DISABLED"}
    assert with_watch.status()["admitted_token_watch"] == {
        "status": "AWAITING_REPORT", "provider": "coingecko-demo",
    }
    report = expected / "reports/admitted-token-watch.json"
    content = {
        "provider": "coingecko-demo", "as_of_utc": _iso(T0),
        "covered_horizons_60s": 0, "covered_horizons_120s": 7,
        "outstanding_horizons": -1, "requests_reserved_total": 10,
        "last_request": {"details": {"private_field": "never forward this"}},
    }
    _write_json(report, content)
    assert with_watch.status()["admitted_token_watch"] == {
        "status": "REPORTED", "provider": "coingecko-demo", "as_of_utc": rm._canonical_utc(T0),
        "covered_horizons_60s": 0, "covered_horizons_120s": 7,
        "outstanding_horizons": None, "requests_reserved_total": 10,
    }
    assert without.status()["admitted_token_watch"] == {"status": "DISABLED"}

    _write_json(report, {**content, "provider": "synthetic-fixture"})
    assert with_watch.status()["admitted_token_watch"] == {"status": "UNAVAILABLE"}
