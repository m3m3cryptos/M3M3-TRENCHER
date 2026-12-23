"""An unavailable source must never be reported as a counted zero.

``null`` + ``UNAVAILABLE``: store absent, unreadable or not opened by policy.
``0`` + ``AVAILABLE``: the store was read and the table is empty.
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from m3m3.dashboard import read_model_v1 as rm
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1

NOW = datetime(2026, 11, 12, 10, 0, 0, tzinfo=timezone.utc)
COUNT_KEYS = ("market_observations", "fused_snapshots", "decisions", "failed", "pending")


def _db(path: Path, statements: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    for statement in statements:
        connection.execute(statement)
    connection.commit()
    connection.close()
    stamp = (NOW - timedelta(hours=5)).timestamp()
    os.utime(path, (stamp, stamp))


def _lifecycle(root: Path, run_id: str, state: str) -> None:
    path = root / "data/shadow/calibration_campaign/v1" / run_id / "lifecycle.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        "state": state, "created_at_utc": "2026-11-11T04:00:00Z",
        "updated_at_utc": "2026-11-12T05:00:00Z",
    }), encoding="utf-8")


def _market(root: Path, run_id: str, rows: bool) -> None:
    _db(root / "data/shadow/v6_8_3b" / run_id / "shadow.sqlite3", [
        "CREATE TABLE shadow_v1_observations(id INTEGER)",
        "CREATE TABLE fused_v1_snapshots(id INTEGER)",
        *(["INSERT INTO shadow_v1_observations VALUES(1),(2),(3)",
           "INSERT INTO fused_v1_snapshots VALUES(1)"] if rows else []),
    ])


def _decision_stores(root: Path, run_id: str, rows: bool) -> None:
    base = root / "data/shadow/decision_runtime/v6_8_1" / run_id
    _db(base / "ledger/shadow-decisions.sqlite3", [
        "CREATE TABLE shadow_decision_ledger_v1(id INTEGER)",
        *(["INSERT INTO shadow_decision_ledger_v1 VALUES(1),(2)"] if rows else []),
    ])
    _db(base / "state/runtime.sqlite3", [
        "CREATE TABLE shadow_decision_runtime_item_v1(state TEXT)",
        "CREATE TABLE shadow_decision_publication_frontier_v1(singleton INTEGER, generation INTEGER)",
        *(["INSERT INTO shadow_decision_runtime_item_v1 VALUES('FAILED'),('PENDING'),('COMPLETE')"] if rows else []),
    ])


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    rm._TERMINAL_METRICS_CACHE.clear()
    rm._RUN_LIVENESS_CACHE.clear()
    monkeypatch.setattr(rm, "_utc_now", lambda: NOW)
    yield
    rm._TERMINAL_METRICS_CACHE.clear()
    rm._RUN_LIVENESS_CACHE.clear()


def _status(root: Path, run_id: str) -> dict:
    return DashboardReadModelV1(root).select_run(run_id).status()


def test_run_root_without_market_db_reports_unavailable_not_zero(tmp_path):
    """Robinhood logical-root shape: decisions exist, no market database."""
    run = "run-no-market"
    _lifecycle(tmp_path, run, "CLOSED")
    _decision_stores(tmp_path, run, rows=True)
    status = _status(tmp_path, run)
    assert status["counts"]["market_observations"] is None
    assert status["counts"]["fused_snapshots"] is None
    assert status["counts"]["decisions"] == 2
    assert status["counts"]["failed"] == 1 and status["counts"]["pending"] == 2  # FAILED is not COMPLETE/LEDGER_COMMITTED
    assert status["counts_availability"] == {
        "market_observations": "UNAVAILABLE", "fused_snapshots": "UNAVAILABLE",
        "decisions": "AVAILABLE", "failed": "AVAILABLE", "pending": "AVAILABLE",
    }


def test_capped_dashboard_reads_queue_tally_and_excludes_terminal_dispositions(tmp_path):
    run = "run-capped"
    _lifecycle(tmp_path, run, "CLOSED")
    _db(tmp_path / "data/shadow/decision_runtime/v6_8_1" / run / "state/runtime.sqlite3", [
        "CREATE TABLE shadow_decision_runtime_queue_counts_v1(state TEXT, item_count INTEGER)",
        """INSERT INTO shadow_decision_runtime_queue_counts_v1 VALUES
           ('NOT_ADMITTED_LOAD',500),('EXPIRED',1),('PENDING',1),('LEDGER_COMMITTED',1)""",
    ])
    status = _status(tmp_path, run)
    assert status["counts"]["pending"] == 1
    assert status["counts"]["failed"] == 0


def test_empty_tables_are_a_counted_zero(tmp_path):
    run = "run-empty"
    _lifecycle(tmp_path, run, "CLOSED")
    _market(tmp_path, run, rows=False)
    _decision_stores(tmp_path, run, rows=False)
    status = _status(tmp_path, run)
    assert {key: status["counts"][key] for key in COUNT_KEYS} == dict.fromkeys(COUNT_KEYS, 0)
    assert set(status["counts_availability"].values()) == {"AVAILABLE"}
    assert set(status["counts_availability"]) == set(COUNT_KEYS)


def test_populated_tables_are_available(tmp_path):
    run = "run-full"
    _lifecycle(tmp_path, run, "CLOSED")
    _market(tmp_path, run, rows=True)
    _decision_stores(tmp_path, run, rows=True)
    status = _status(tmp_path, run)
    assert status["counts"]["market_observations"] == 3
    assert status["counts"]["fused_snapshots"] == 1
    assert set(status["counts_availability"].values()) == {"AVAILABLE"}


def test_stopping_run_opens_no_sqlite_and_reports_unavailable(tmp_path, monkeypatch):
    run = "run-stopping"
    _lifecycle(tmp_path, run, "STOPPING")
    _market(tmp_path, run, rows=True)
    _decision_stores(tmp_path, run, rows=True)
    opened: list[str] = []
    real = sqlite3.connect

    def spy(target, *args, **kwargs):
        opened.append(str(target))
        return real(target, *args, **kwargs)

    monkeypatch.setattr(rm.sqlite3, "connect", spy)
    status = _status(tmp_path, run)
    assert opened == [], "STOPPING must not open SQLite"
    assert all(status["counts"][key] is None for key in COUNT_KEYS)
    assert set(status["counts_availability"].values()) == {"UNAVAILABLE"}
    assert status["frontier"]["final_frozen"] is None


def test_unreadable_table_is_unavailable_not_zero(tmp_path):
    run = "run-broken"
    _lifecycle(tmp_path, run, "CLOSED")
    _market(tmp_path, run, rows=True)
    _decision_stores(tmp_path, run, rows=True)
    ledger = tmp_path / "data/shadow/decision_runtime/v6_8_1" / run / "ledger/shadow-decisions.sqlite3"
    connection = sqlite3.connect(ledger)
    connection.execute("DROP TABLE shadow_decision_ledger_v1")
    connection.commit(); connection.close()
    status = _status(tmp_path, run)
    assert status["counts"]["decisions"] is None
    assert status["counts_availability"]["decisions"] == "UNAVAILABLE"
    assert status["counts"]["market_observations"] == 3


def test_missing_runtime_store_makes_failed_and_pending_unavailable(tmp_path):
    run = "run-no-runtime"
    _lifecycle(tmp_path, run, "CLOSED")
    _market(tmp_path, run, rows=True)
    status = _status(tmp_path, run)
    assert status["counts"]["failed"] is None and status["counts"]["pending"] is None
    assert status["counts_availability"]["failed"] == "UNAVAILABLE"
    assert status["blocker_count"] is None  # readiness absent: not 0 blockers


def test_other_payloads_do_not_invent_zero(tmp_path):
    run = "run-bare"
    _lifecycle(tmp_path, run, "CLOSED")
    model = DashboardReadModelV1(tmp_path).select_run(run)
    assert model.readiness()["blocker_count"] is None
    queue = model.providers()["evidence_queue"]
    assert queue["pending"] is None and queue["acquisition_attempts"] is None
    assert model.decisions()["reason_sample_size"] is None
    engines = {item["engine_id"]: item for item in model.engines()["engines"]}
    for engine_id in ("signal_fusion", "decision_gate", "risk_gate", "outcome_observer",
                      "evidence_acquisition", "wallet_intelligence"):
        assert engines[engine_id]["count"] is None, engine_id
    assert model.analytics()["blocker_count"] is None
    status = model.status()
    ledger = next(item for item in status["components"] if item["name"] == "ledger")
    assert ledger["failures"] is None and ledger["lag"] is None
    assert status["frontier"]["final_frozen"] is None


def test_empty_evidence_store_counts_zero_for_engines(tmp_path):
    run = "run-empty-evidence"
    _lifecycle(tmp_path, run, "CLOSED")
    _db(tmp_path / "data/shadow/feature_evidence/v6_8_13" / run / "feature-evidence.sqlite3", [
        "CREATE TABLE feature_evidence_snapshot_v1(component_name TEXT, availability TEXT, materialized_at_utc TEXT)",
        "CREATE TABLE feature_evidence_acquisition_plan_v1(plan_id TEXT)",
        "CREATE TABLE feature_evidence_provider_health_v1(sequence INTEGER, provider_name TEXT, status_json TEXT)",
    ])
    model = DashboardReadModelV1(tmp_path).select_run(run)
    engines = {item["engine_id"]: item for item in model.engines()["engines"]}
    assert engines["evidence_acquisition"]["count"] == 0
    assert engines["wallet_intelligence"]["count"] == 0


def test_validator_enforces_count_availability_consistency(tmp_path):
    run = "run-validate"
    _lifecycle(tmp_path, run, "CLOSED")
    _decision_stores(tmp_path, run, rows=True)
    status = _status(tmp_path, run)
    rm.validate_dashboard_payload_v1("status", status)
    bad = {**status, "counts_availability": {**status["counts_availability"], "decisions": "UNAVAILABLE"}}
    with pytest.raises(ValueError, match="inconsistent"):
        rm.validate_dashboard_payload_v1("status", bad)
    bad = {**status, "counts_availability": {"decisions": "MAYBE"}}
    with pytest.raises(ValueError, match="invalid"):
        rm.validate_dashboard_payload_v1("status", bad)
    # Older payloads without the sibling stay valid.
    legacy = {key: value for key, value in status.items() if key != "counts_availability"}
    rm.validate_dashboard_payload_v1("status", legacy)


def test_web_dashboard_renders_null_counts_as_unavailable():
    source = (Path(rm.__file__).parent / "static/app.js").read_text(encoding="utf-8")
    assert "const fmtCount" in source and '"UNAVAILABLE"' in source
    for name in ("pending", "failed", "decisions"):
        assert f"fmt(status.counts?.{name})" not in source, name
        assert f"fmtCount(status.counts?.{name})" in source, name


def _finalization(root: Path, run_id: str, value: object) -> None:
    path = root / "data/shadow/v6_8_3b" / run_id / "reports/finalization.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def _ledger_component(root: Path, run_id: str) -> dict:
    status = DashboardReadModelV1(root).select_run(run_id).status()
    return next(item for item in status["components"] if item["name"] == "ledger")


@pytest.mark.parametrize(("convergence", "failures", "lag"), (
    ({"broken_links": None, "durable_trigger_count": None, "ledger_entry_count": None}, None, None),
    ({}, None, None),
    ({"broken_links": "3", "durable_trigger_count": True, "ledger_entry_count": 4}, None, None),
    ({"broken_links": 0, "durable_trigger_count": 9, "ledger_entry_count": 7}, 0, 2),
    ({"broken_links": 3, "durable_trigger_count": 5, "ledger_entry_count": 5}, 3, 0),
))
def test_ledger_component_only_counts_real_numbers(tmp_path, convergence, failures, lag):
    run = "run-conv"
    _lifecycle(tmp_path, run, "CLOSED")
    _finalization(tmp_path, run, {"decision_convergence": convergence})
    component = _ledger_component(tmp_path, run)
    assert component["failures"] == failures and component["lag"] == lag
    if failures is not None:
        assert isinstance(component["failures"], int)


def test_migration_message_distinguishes_unavailable_from_counted_zero(tmp_path):
    unreadable = "run-mig-unavailable"
    _lifecycle(tmp_path, unreadable, "CLOSED")
    migration = DashboardReadModelV1(tmp_path).select_run(unreadable).engines()["migration_evidence"]
    assert migration["status"] == "UNAVAILABLE" and migration["count"] is None
    assert migration["message"] == "MIGRATION EVIDENCE UNAVAILABLE"

    empty = "run-mig-empty"
    _lifecycle(tmp_path, empty, "CLOSED")
    _db(tmp_path / "data/shadow/feature_evidence/v6_8_13" / empty / "feature-evidence.sqlite3", [
        "CREATE TABLE feature_evidence_snapshot_v1(component_name TEXT, availability TEXT, materialized_at_utc TEXT)",
    ])
    migration = DashboardReadModelV1(tmp_path).select_run(empty).engines()["migration_evidence"]
    assert migration["count"] == 0 and migration["message"] == "NO MIGRATION EVIDENCE"


def test_web_uses_one_helper_for_every_nullable_count():
    source = (Path(rm.__file__).parent / "static/app.js").read_text(encoding="utf-8")
    for expression in ("status.blocker_count", "engine.count", "migration.count",
                       "payload.evidence_queue?.pending", "payload.evidence_queue?.acquisition_attempts"):
        assert f"fmtCount({expression})" in source, expression
        assert f"fmt({expression})" not in source, expression


@pytest.mark.parametrize("bad", (None, [], "text", 7, [None], {"replay_status": None}))
def test_null_or_wrong_typed_finalization_fields_never_crash(tmp_path, bad):
    run = "run-bad-final"
    _lifecycle(tmp_path, run, "CLOSED")
    _finalization(tmp_path, run, {"decision_convergence": bad})
    model = DashboardReadModelV1(tmp_path)
    record = next(item for item in model.runs()["runs"] if item["run_id"] == run)
    assert record["decision_count"] is None
    assert record["ledger_status"] == "UNAVAILABLE" and record["replay_status"] == "UNAVAILABLE"
    assert record["frontier"]["final_frozen"] is None
    component = _ledger_component(tmp_path, run)
    assert component["failures"] is None and component["lag"] is None
    assert model.select_run(run).status()["ledger_status"] == "UNAVAILABLE"


def test_wrong_typed_registry_and_evidence_report_never_crash(tmp_path):
    run = "run-bad-registry"
    _lifecycle(tmp_path, run, "CLOSED")
    registry = tmp_path / "data/shadow/v6_8_3b" / run / "process/process-registry.json"
    registry.parent.mkdir(parents=True, exist_ok=True)
    registry.write_text(json.dumps({"components": {
        "market_producer": "boom", "intake": [None], "decision_runtime": ["x"],
        "collector": [{"status": "RUNNING"}],
    }}), encoding="utf-8")
    status = DashboardReadModelV1(tmp_path).select_run(run).status()
    by_name = {item["name"]: item for item in status["components"]}
    assert by_name["market"]["failures"] is None
    assert by_name["collector"]["status"] == "RUNNING"
    assert status["runtime_state"] == "UNAVAILABLE"


def test_wrong_typed_ledger_content_never_crashes_token_payload(tmp_path):
    run = "run-bad-content"
    _lifecycle(tmp_path, run, "CLOSED")
    model = DashboardReadModelV1(tmp_path).select_run(run)
    for content in ("[]", "null", '{"meta": null}', '{"meta": "x"}'):
        row = {"content_json": content, "chain": "solana", "network": "mainnet",
               "token_address": "So11111111111111111111111111111111111111112",
               "evaluated_at_utc": "2026-11-12T00:00:00Z", "analytical_decision": "WATCH",
               "risk_decision": "BLOCK", "evaluation_id": "e", "ledger_entry_id": "l"}
        payload = model._token_payload(row, detail=True)
        assert payload["aggregate_score"] is None


def test_locked_database_is_unavailable_not_zero(tmp_path, monkeypatch):
    run = "run-locked"
    _lifecycle(tmp_path, run, "RUNNING")  # mode=ro reads
    _market(tmp_path, run, rows=True)
    _decision_stores(tmp_path, run, rows=True)
    ledger = tmp_path / "data/shadow/decision_runtime/v6_8_1" / run / "ledger/shadow-decisions.sqlite3"
    locker = sqlite3.connect(ledger, isolation_level=None)
    locker.execute("BEGIN EXCLUSIVE")
    real = sqlite3.connect
    monkeypatch.setattr(rm.sqlite3, "connect", lambda *a, **k: real(*a, **{**k, "timeout": 0.05}))
    try:
        status = _status(tmp_path, run)
    finally:
        locker.execute("ROLLBACK"); locker.close()
    assert status["counts"]["decisions"] is None
    assert status["counts_availability"]["decisions"] == "UNAVAILABLE"
    assert status["counts"]["market_observations"] == 3  # other stores still read
    assert "status_counts" not in {key[2] for key in rm._TERMINAL_METRICS_CACHE}


def test_scanner_and_market_intake_engine_counts_are_null(tmp_path):
    run = "run-engines"
    _lifecycle(tmp_path, run, "CLOSED")
    _db(tmp_path / "data/shadow/decision_runtime/v6_8_1" / run / "ledger/shadow-decisions.sqlite3", [
        "CREATE TABLE shadow_decision_ledger_v1(id INTEGER, created_at_utc TEXT)",
        "INSERT INTO shadow_decision_ledger_v1 VALUES(1,'2026-11-12T00:00:00Z'),(2,'2026-11-12T00:01:00Z')",
    ])
    engines = {item["engine_id"]: item for item in
               DashboardReadModelV1(tmp_path).select_run(run).engines()["engines"]}
    assert engines["scanner"]["count"] is None
    assert engines["market_intake"]["count"] is None
    assert engines["decision_gate"]["count"] == 2  # counted engines unaffected
