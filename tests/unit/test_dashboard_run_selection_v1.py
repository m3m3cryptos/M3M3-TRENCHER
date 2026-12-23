from __future__ import annotations

import hashlib
from datetime import datetime
from http.server import ThreadingHTTPServer
import http.client
import json
import os
from pathlib import Path
import sqlite3
import threading
from urllib.parse import quote

import pytest

from m3m3.dashboard.fixture_v1 import FixtureReadModelV1
from m3m3.dashboard.read_model_v1 import (
    DashboardReadModelV1, DashboardRunIndexV1,
    RUN_CLASSIFICATION_POLICY, RUN_CLASSIFICATION_POLICY_DIGEST,
)
from m3m3.dashboard.server import STATIC_ROOT, create_handler


NOW = "2026-10-23T12:05:00Z"


def _write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")


def _create_runtime(root: Path, run_id: str, updated_at: str, decisions: int = 0) -> None:
    runtime = root / "data/shadow/decision_runtime/v6_8_1" / run_id
    state = runtime / "state/runtime.sqlite3"
    state.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(state) as connection:
        connection.executescript("""
            CREATE TABLE shadow_decision_runtime_item_v1(state TEXT, updated_at_utc TEXT);
            CREATE TABLE shadow_decision_publication_frontier_v1(
                singleton INTEGER PRIMARY KEY, generation INTEGER,
                lifecycle_state TEXT, final_frozen INTEGER
            );
        """)
        connection.execute(
            "INSERT INTO shadow_decision_runtime_item_v1 VALUES(?,?)",
            ("LEDGER_COMMITTED", updated_at),
        )
        connection.execute(
            "INSERT INTO shadow_decision_publication_frontier_v1 VALUES(1,3,'PUBLISHED',0)",
        )
    ledger = runtime / "ledger/shadow-decisions.sqlite3"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(ledger) as connection:
        connection.execute("""
            CREATE TABLE shadow_decision_ledger_v1(
                sequence INTEGER PRIMARY KEY, content_json TEXT, chain TEXT,
                network TEXT, token_address TEXT, evaluated_at_utc TEXT,
                analytical_decision TEXT, risk_decision TEXT,
                evaluation_id TEXT, ledger_entry_id TEXT
            )
        """)
        for sequence in range(1, decisions + 1):
            connection.execute(
                "INSERT INTO shadow_decision_ledger_v1 VALUES(?,?,?,?,?,?,?,?,?,?)",
                (sequence, "{}", "solana", "mainnet", f"token-{sequence}",
                 updated_at, "WATCH", "DEFER", f"eval-{sequence}", f"ledger-{sequence}"),
            )


def _create_provider(root: Path, run_id: str, provider_status: str) -> None:
    path = root / "data/shadow/feature_evidence/v6_8_9" / run_id / "feature-evidence.sqlite3"
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        connection.executescript("""
            CREATE TABLE feature_evidence_provider_health_v1(
                sequence INTEGER, provider_name TEXT, status_json TEXT
            );
            CREATE TABLE feature_evidence_snapshot_v1(
                snapshot_id TEXT, acquisition_id TEXT, component_name TEXT,
                availability TEXT, evaluated_at_utc TEXT
            );
            CREATE TABLE feature_evidence_acquisition_plan_v1(plan_id TEXT);
        """)
        connection.execute(
            "INSERT INTO feature_evidence_provider_health_v1 VALUES(1,'gmgn',?)",
            (json.dumps({"status": provider_status, "health": {
                "requests_started": 2, "successes": 2,
                "failures": 0, "rate_limited": 0,
            }}),),
        )


def _stamp_databases(root: Path, run_id: str, stamp: str) -> None:
    """Run discovery reads activity from file mtimes, never SQLite content."""
    moment = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
    for database in (root / "data/shadow").rglob("*.sqlite3"):
        if run_id in database.parts:
            os.utime(database, (moment, moment))


def _create_run(
    root: Path, run_id: str, *, lifecycle: str, updated_at: str,
    decisions: int = 0, provider_status: str = "DISABLED", corrupt: bool = False,
) -> None:
    orchestration = root / "data/shadow/v6_8_3b" / run_id
    registry_path = orchestration / "process/process-registry.json"
    if corrupt:
        registry_path.parent.mkdir(parents=True, exist_ok=True)
        registry_path.write_text("{not-json", encoding="utf-8")
        return
    active = lifecycle == "LIVE"
    closed = lifecycle == "CLOSED"
    registry_status = "RUNNING" if active else "COMPLETE" if closed else "STOPPED"
    component_status = "RUNNING" if active else "STOPPED"
    _write_json(registry_path, {
        "schema_version": "m3m3-prospective-process-registry/v1",
        "run_id": run_id, "status": registry_status, "execution_enabled": False,
        "components": {"market_producer": [{
            "status": component_status, "start_utc": "2026-10-23T11:00:00Z",
            "actual_stop_utc": None if active else updated_at, "exit_code": None if active else 0,
        }]},
    })
    runtime_lifecycle = "RUNNING" if active else "STOPPED" if closed else "UNOBSERVED"
    _write_json(
        root / "data/shadow/decision_runtime/v6_8_1" / run_id / "process/lifecycle.json",
        {"schema_version": "m3m3-shadow-decision-runtime-lifecycle/v1",
         "run_id": run_id, "created_at_utc": updated_at,
         "updated_at_utc": updated_at, "lifecycle_state": runtime_lifecycle,
         "shutdown_state": "CLEAN" if closed else None},
    )
    if closed:
        _write_json(orchestration / "reports/finalization.json", {
            "schema_version": "m3m3-prospective-finalization-report/v1",
            "run_id": run_id, "status": "COMPLETE", "finalization_barrier": "VERIFIED",
            "finished_at_utc": updated_at,
            "decision_convergence": {"replay_status": "MATCH", "ledger_verification": "VALID"},
        })
    _create_runtime(root, run_id, updated_at, decisions)
    _create_provider(root, run_id, provider_status)
    _stamp_databases(root, run_id, updated_at)
    _write_json(root / "data/shadow/calibration_readiness/v6_8_4" / run_id / "readiness-report.json", {
        "schema_version": "m3m3-calibration-readiness-report/v1",
        "readiness": {"verdict": f"NOT_READY_{run_id}", "blockers": [run_id]},
        "decision": {"run": run_id}, "risk": {"run": run_id},
        "outcome": {"coverage": {"300": {"run": run_id}}},
    })


def _request(server: ThreadingHTTPServer, path: str) -> tuple[int, dict]:
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
    connection.request("GET", path)
    response = connection.getresponse()
    body = json.loads(response.read())
    connection.close()
    return response.status, body


@pytest.fixture()
def fixture_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_handler(FixtureReadModelV1()))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)


def test_no_runs_is_deterministic_and_fail_soft(tmp_path):
    payload = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()
    assert payload["runs"] == [] and payload["selected_run_id"] is None
    assert DashboardReadModelV1(tmp_path).select_run().status()["run_status"] == "UNKNOWN"


def test_live_is_preferred_over_newer_historical_and_closed(tmp_path):
    _create_run(tmp_path, "run-live", lifecycle="LIVE", updated_at="2026-10-23T12:04:59Z")
    _create_run(tmp_path, "run-closed", lifecycle="CLOSED", updated_at="2026-10-23T11:50:00Z")
    _create_run(tmp_path, "run-newer-history", lifecycle="HISTORICAL", updated_at="2026-10-23T12:05:00Z")
    payload = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()
    assert payload["selected_run_id"] == "run-live"
    assert {item["run_id"]: item["status"] for item in payload["runs"]} == {
        "run-newer-history": "HISTORICAL", "run-live": "LIVE", "run-closed": "CLOSED",
    }


def test_latest_closed_is_fallback_before_newer_historical(tmp_path):
    _create_run(tmp_path, "closed-old", lifecycle="CLOSED", updated_at="2026-10-23T10:00:00Z")
    _create_run(tmp_path, "closed-new", lifecycle="CLOSED", updated_at="2026-10-23T11:00:00Z")
    _create_run(tmp_path, "historical-newest", lifecycle="HISTORICAL", updated_at="2026-10-23T12:00:00Z")
    assert DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()["selected_run_id"] == "closed-new"


def test_stale_active_is_historical_not_live(tmp_path):
    _create_run(tmp_path, "stale-run", lifecycle="LIVE", updated_at="2026-10-23T10:00:00Z")
    record = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()["runs"][0]
    assert record["status"] == "HISTORICAL"
    assert record["classification_reasons"] == ["STALE_ACTIVE_METADATA"]


def test_corrupt_run_is_unknown_and_does_not_break_index(tmp_path):
    _create_run(tmp_path, "corrupt-run", lifecycle="HISTORICAL", updated_at=NOW, corrupt=True)
    record = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()["runs"][0]
    assert record["status"] == "UNKNOWN"
    assert record["classification_reasons"] == ["CORRUPT_DURABLE_METADATA"]


def test_order_and_policy_digest_are_deterministic(tmp_path):
    _create_run(tmp_path, "run-a", lifecycle="HISTORICAL", updated_at="2026-10-23T11:00:00Z")
    _create_run(tmp_path, "run-b", lifecycle="HISTORICAL", updated_at="2026-10-23T11:00:00Z")
    first = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()
    second = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()
    expected = hashlib.sha256(json.dumps(
        RUN_CLASSIFICATION_POLICY, sort_keys=True, separators=(",", ":"),
    ).encode()).hexdigest()
    assert first == second
    assert [item["run_id"] for item in first["runs"]] == ["run-b", "run-a"]
    assert first["classification_policy_digest"] == RUN_CLASSIFICATION_POLICY_DIGEST == expected


def test_run_index_is_briefly_cached_to_avoid_sqlite_request_storms(tmp_path, monkeypatch):
    calls = 0
    original = DashboardRunIndexV1.payload

    def counted(self, **kwargs):
        nonlocal calls
        calls += 1
        return original(self, **kwargs)

    monkeypatch.setattr(DashboardRunIndexV1, "payload", counted)
    model = DashboardReadModelV1(tmp_path, "missing-run")
    assert model.runs() == model.runs()
    assert calls == 1


@pytest.mark.parametrize("run_id", ["../secret", r"..\\secret", r"C:\\absolute"])
def test_invalid_run_id_is_rejected(fixture_server, run_id):
    status, payload = _request(fixture_server, "/api/v1/status?run_id=" + quote(run_id, safe=""))
    assert status == 400 and payload == {"error": "INVALID_RUN_ID"}


def test_unknown_run_id_is_404(fixture_server):
    status, payload = _request(fixture_server, "/api/v1/status?run_id=unknown-safe-run")
    assert status == 404 and payload == {"error": "RUN_NOT_FOUND"}


def test_auto_and_explicit_selection_are_isolated(fixture_server):
    status, automatic = _request(fixture_server, "/api/v1/status")
    assert status == 200 and automatic["run_id"] == FixtureReadModelV1.LIVE_RUN_ID
    for endpoint in ("status", "providers", "readiness", "decisions", "outcomes", "tokens"):
        status, payload = _request(
            fixture_server,
            f"/api/v1/{endpoint}?run_id={FixtureReadModelV1.CLOSED_RUN_ID}",
        )
        assert status == 200 and payload["run_id"] == FixtureReadModelV1.CLOSED_RUN_ID


def test_gmgn_health_is_per_run(fixture_server):
    _, live = _request(fixture_server, "/api/v1/providers?run_id=fixture-live-v1")
    _, closed = _request(fixture_server, "/api/v1/providers?run_id=fixture-dashboard-v1")
    live_gmgn = next(item for item in live["providers"] if item["provider_name"] == "gmgn")
    closed_gmgn = next(item for item in closed["providers"] if item["provider_name"] == "gmgn")
    assert live_gmgn["status"] == "AVAILABLE" and live_gmgn["successes"] == 8
    assert closed_gmgn["status"] == "DISABLED" and closed_gmgn["successes"] == 0


def test_real_read_model_does_not_cross_contaminate_runs(tmp_path):
    _create_run(tmp_path, "run-a", lifecycle="CLOSED", updated_at="2026-10-23T10:00:00Z",
                decisions=1, provider_status="AVAILABLE")
    _create_run(tmp_path, "run-b", lifecycle="CLOSED", updated_at="2026-10-23T11:00:00Z",
                decisions=2, provider_status="DEGRADED")
    catalog = DashboardReadModelV1(tmp_path)
    first = catalog.select_run("run-a")
    second = catalog.select_run("run-b")
    assert first.status()["counts"]["decisions"] == 1
    assert second.status()["counts"]["decisions"] == 2
    assert first.readiness()["blockers"] == ["run-a"]
    assert second.readiness()["blockers"] == ["run-b"]
    assert first.outcomes()["horizons"]["300"]["run"] == "run-a"
    assert second.outcomes()["horizons"]["300"]["run"] == "run-b"
    first_gmgn = next(item for item in first.providers()["providers"] if item["provider_name"] == "gmgn")
    second_gmgn = next(item for item in second.providers()["providers"] if item["provider_name"] == "gmgn")
    assert first_gmgn["status"] == "AVAILABLE"
    assert second_gmgn["status"] == "DEGRADED"


def test_historical_stopped_semantics_are_explicit(fixture_server):
    _, payload = _request(fixture_server, "/api/v1/status?run_id=fixture-dashboard-v1")
    stopped = [item for item in payload["components"] if item["status"] == "STOPPED"]
    assert stopped and all(item["display_status"] == "STOPPED · RUN CLOSED" for item in stopped)


def test_fixture_has_live_and_closed_runs(fixture_server):
    status, payload = _request(fixture_server, "/api/v1/runs")
    assert status == 200
    assert [item["status"] for item in payload["runs"]] == ["LIVE", "CLOSED"]
    assert payload["selected_run_id"] == FixtureReadModelV1.LIVE_RUN_ID


def test_frontend_has_selector_and_conservative_polling():
    html = (STATIC_ROOT / "index.html").read_text(encoding="utf-8")
    script = (STATIC_ROOT / "app.js").read_text(encoding="utf-8")
    assert 'id="run-selector"' in html
    assert "LIVE_REFRESH_MS = 10000" in script
    assert 'selectedRunStatus === "LIVE"' in script
    assert "run_id=${encodeURIComponent(runId)}" in script


def test_real_readers_remain_read_only(tmp_path):
    _create_run(tmp_path, "closed-run", lifecycle="CLOSED", updated_at="2026-10-23T11:00:00Z", decisions=2)
    databases = sorted(tmp_path.rglob("*.sqlite3"))
    before = {path: (hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns) for path in databases}
    model = DashboardReadModelV1(tmp_path)
    selected = model.select_run()
    selected.status(); selected.providers(); selected.decisions(); selected.readiness(); selected.outcomes(); selected.tokens()
    selected.activity(); selected.analytics(); selected.engines()
    after = {path: (hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns) for path in databases}
    assert after == before
    assert not list(tmp_path.rglob("*-wal")) and not list(tmp_path.rglob("*-shm"))


def _create_calibration_campaign_post_close(root: Path, campaign_id: str, *, closed_at: str) -> None:
    """Post-close layout: campaign folder plus per-chain sub-run folders."""
    _write_json(root / "data/shadow/calibration_campaign/v1" / campaign_id / "lifecycle.json", {
        "schema_version": "m3m3-prospective-calibration-lifecycle/v1",
        "campaign_id": campaign_id, "state": "CLOSED", "updated_at_utc": closed_at,
    })
    # Per-chain sub-runs are indexed by the runtime root and the orchestration
    # root; the chain-suffixed sub-run is newer, the case that was selected.
    _create_run(root, f"{campaign_id}-robinhood", lifecycle="CLOSED", updated_at="2026-10-23T12:00:00Z", decisions=1848)
    _create_run(root, f"{campaign_id}-solana", lifecycle="CLOSED", updated_at="2026-10-23T11:59:00Z")


def test_post_close_campaign_is_selected_not_its_chain_subrun(tmp_path):
    campaign_id = "test-30m-20260101-000000"
    _create_calibration_campaign_post_close(tmp_path, campaign_id, closed_at="2026-10-23T11:50:00Z")
    payload = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()
    run_ids = [item["run_id"] for item in payload["runs"]]
    assert f"{campaign_id}-robinhood" not in run_ids
    assert f"{campaign_id}-solana" not in run_ids
    assert payload["selected_run_id"] == campaign_id
    assert DashboardReadModelV1(tmp_path).run_id == campaign_id
    record = next(item for item in payload["runs"] if item["run_id"] == campaign_id)
    assert record["status"] == "CLOSED"


def test_chain_suffixed_run_without_campaign_folder_is_still_indexed(tmp_path):
    """Older standalone layouts whose base id is not a campaign folder keep working."""
    _create_run(tmp_path, "legacy-run-robinhood", lifecycle="CLOSED", updated_at="2026-10-23T11:00:00Z")
    payload = DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()
    assert payload["selected_run_id"] == "legacy-run-robinhood"


def test_campaign_folder_with_chain_suffix_is_not_a_subrun(tmp_path):
    _write_json(tmp_path / "data/shadow/calibration_campaign/v1/base-run/lifecycle.json", {
        "schema_version": "m3m3-prospective-calibration-lifecycle/v1",
        "campaign_id": "base-run", "state": "CLOSED", "updated_at_utc": "2026-10-23T11:00:00Z",
    })
    _write_json(tmp_path / "data/shadow/calibration_campaign/v1/base-run-robinhood/lifecycle.json", {
        "schema_version": "m3m3-prospective-calibration-lifecycle/v1",
        "campaign_id": "base-run-robinhood", "state": "CLOSED", "updated_at_utc": "2026-10-23T11:00:00Z",
    })
    run_ids = {item["run_id"] for item in DashboardRunIndexV1(tmp_path, now_utc=NOW).payload()["runs"]}
    assert run_ids == {"base-run", "base-run-robinhood"}


# --- calibration campaign component status (JSON only, no registry) ---------

def _campaign_now(offset_seconds: float = 0.0) -> str:
    from datetime import timedelta, timezone as _tz
    return (datetime.now(_tz.utc) - timedelta(seconds=offset_seconds)).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _write_live_campaign(
    root: Path, campaign_id: str, *, state: str = "RUNNING", cycle_age: float = 0.0,
    manager_pid: int | None = None, manager_create_time: float | None = None,
) -> None:
    import psutil
    campaign = root / "data/shadow/calibration_campaign/v1" / campaign_id
    me = psutil.Process()
    _write_json(campaign / "lifecycle.json", {
        "schema_version": "m3m3-prospective-calibration-lifecycle/v1",
        "campaign_id": campaign_id, "state": state, "updated_at_utc": _campaign_now(cycle_age),
    })
    _write_json(campaign / "contract.json", {
        "campaign_id": campaign_id, "chains": ["solana", "robinhood"],
        "policy": {"cycle_interval_seconds": 60.0},
    })
    _write_json(campaign / "process/manager.json", {
        "schema_version": "m3m3-prospective-manager/v1", "campaign_id": campaign_id,
        "pid": me.pid if manager_pid is None else manager_pid,
        "process_create_time": me.create_time() if manager_create_time is None else manager_create_time,
    })
    _write_json(campaign / "reports/heartbeat.json", {
        "schema_version": "m3m3-campaign-heartbeat/v1", "campaign_id": campaign_id,
        "last_cycle_completed_utc": _campaign_now(cycle_age),
    })
    _write_json(root / "data/shadow/v6_8_3b" / campaign_id / "shadow_supervisor.json", {
        "state": "RUNNING", "supervisor_pid": me.pid, "process_create_time": me.create_time(),
        "last_heartbeat_utc": _campaign_now(cycle_age),
    })
    chain_detail = {
        chain: {
            "intake": {"backlog": 0, "intake_paused": False},
            "runtime": {"failures": 0, "evaluations_total": 5},
            "capture": {"cursor_sequence": 9},
        }
        for chain in ("solana", "robinhood")
    }
    record = {
        "v": 1, "schema": "m3m3-cycle-profile/v1", "kind": "cycle", "seq": 3, "pid": me.pid,
        "t0": _campaign_now(cycle_age + 0.5), "t1": _campaign_now(cycle_age),
        "outcome": "ok", "stages": {"acquire": 0.1}, "pe": 0,
        "detail": {"acquired": 4, "chains": chain_detail},
    }
    profile = campaign / "reports/cycle-profile.jsonl"
    profile.parent.mkdir(parents=True, exist_ok=True)
    profile.write_text(
        json.dumps({**record, "seq": 2}) + "\n" + json.dumps(record) + "\n", encoding="utf-8",
    )


def _components(root: Path, campaign_id: str) -> dict[str, dict]:
    status = DashboardReadModelV1(root, campaign_id).status()
    return {item["name"]: item for item in status["components"]}


def test_running_campaign_with_recent_cycles_has_derived_components(tmp_path):
    _write_live_campaign(tmp_path, "camp-live", cycle_age=2)
    status = DashboardReadModelV1(tmp_path, "camp-live").status()
    components = {item["name"]: item for item in status["components"]}
    assert set(components) >= {"market", "intake", "runtime", "collector"}
    assert {components[name]["status"] for name in ("market", "intake", "runtime", "collector")} == {"RUNNING"}
    assert status["run_id"] == "camp-live"
    assert status["system_status"] == "RUNNING"
    assert status["runtime_state"] == "RUNNING"


@pytest.mark.parametrize("supervisor_state,market_state,system_state", [
    ("FAILED", "FAILED", "FAILED"),
    ("RUNNING", "UNAVAILABLE", "DEGRADED"),
    (None, "UNAVAILABLE", "DEGRADED"),
])
def test_fresh_manager_does_not_mask_market_supervisor(tmp_path, supervisor_state, market_state, system_state):
    campaign_id = "camp-market"
    _write_live_campaign(tmp_path, campaign_id)
    path = tmp_path / "data/shadow/v6_8_3b" / campaign_id / "shadow_supervisor.json"
    if supervisor_state is None:
        path.unlink()
    else:
        supervisor = json.loads(path.read_text(encoding="utf-8"))
        supervisor["state"] = supervisor_state
        if supervisor_state == "RUNNING":
            supervisor["last_heartbeat_utc"] = _campaign_now(600)
        _write_json(path, supervisor)
    status = DashboardReadModelV1(tmp_path, campaign_id).status()
    assert {item["name"]: item["status"] for item in status["components"]}["market"] == market_state
    assert status["runtime_state"] == "RUNNING"
    assert status["system_status"] == system_state


def test_fresh_heartbeat_maps_components_when_profile_detail_was_truncated(tmp_path):
    campaign_id = "camp-truncated"
    _write_live_campaign(tmp_path, campaign_id, cycle_age=2)
    reports = tmp_path / "data/shadow/calibration_campaign/v1" / campaign_id / "reports"
    heartbeat = json.loads((reports / "heartbeat.json").read_text(encoding="utf-8"))
    heartbeat["cursors"] = {
        chain: {"frontier_generation": 0, "evaluations_total": 0, "capture_cursor_sequence": 0}
        for chain in ("solana", "robinhood")
    }
    _write_json(reports / "heartbeat.json", heartbeat)
    profile = reports / "cycle-profile.jsonl"
    last = json.loads(profile.read_text(encoding="utf-8").splitlines()[-1])
    last.pop("detail")
    profile.write_text(json.dumps({**last, "truncated": True}) + "\n" +
                       json.dumps({**last, "kind": "checkpoint"}) + "\n", encoding="utf-8")
    components = _components(tmp_path, campaign_id)
    assert {components[name]["status"] for name in ("market", "intake", "runtime", "collector")} == {"RUNNING"}


def test_campaign_with_stale_cycles_is_not_running(tmp_path):
    _write_live_campaign(tmp_path, "camp-stale", cycle_age=600)  # 10 min vs 3 x 60 s
    components = _components(tmp_path, "camp-stale")
    assert {item["status"] for item in components.values()} == {"UNAVAILABLE"}
    assert DashboardReadModelV1(tmp_path, "camp-stale").status()["system_status"] == "UNAVAILABLE"


def test_campaign_with_dead_manager_is_not_running(tmp_path):
    _write_live_campaign(tmp_path, "camp-dead", cycle_age=1, manager_pid=999999999, manager_create_time=1.0)
    components = _components(tmp_path, "camp-dead")
    assert "RUNNING" not in {item["status"] for item in components.values()}


def test_closed_campaign_components_are_stopped(tmp_path):
    _write_live_campaign(tmp_path, "camp-closed", state="CLOSED", cycle_age=7200)
    status = DashboardReadModelV1(tmp_path, "camp-closed").status()
    process = [item for item in status["components"] if item["name"] in {"market", "intake", "runtime", "collector"}]
    assert {item["status"] for item in process} == {"STOPPED"}
    assert all(item["display_status"] == "STOPPED · RUN CLOSED" for item in process)
    assert status["system_status"] == "STOPPED"


def test_registry_present_keeps_existing_behaviour(tmp_path):
    _write_live_campaign(tmp_path, "camp-registry", cycle_age=2)
    _write_json(tmp_path / "data/shadow/v6_8_3b/camp-registry/process/process-registry.json", {
        "schema_version": "m3m3-prospective-process-registry/v1", "run_id": "camp-registry",
        "status": "STOPPED", "execution_enabled": False,
        "components": {"intake": [{"status": "STOPPED", "start_utc": "2026-10-23T11:00:00Z"}]},
    })
    components = _components(tmp_path, "camp-registry")
    assert components["intake"]["status"] == "STOPPED"
    assert components["intake"]["last_update"] == "2026-10-23T11:00:00Z"
    assert components["market"]["status"] == "UNAVAILABLE"  # no registry entry, as before


def test_cycle_profile_tail_read_is_bounded_and_skips_partial_line(tmp_path):
    from m3m3.dashboard.read_model_v1 import _read_last_jsonl_record_v1
    path = tmp_path / "cycle-profile.jsonl"
    lines = [json.dumps({"seq": index, "pad": "x" * 500}) for index in range(400)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert _read_last_jsonl_record_v1(path, max_bytes=2048)["seq"] == 399
    path.write_text("\n".join(lines) + "\n" + '{"seq": 400, "pad"', encoding="utf-8")
    assert _read_last_jsonl_record_v1(path, max_bytes=2048) is None
    assert _read_last_jsonl_record_v1(tmp_path / "missing.jsonl") is None
