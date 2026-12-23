from __future__ import annotations

from contextlib import closing, nullcontext
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from tests.fakes_capture_worker_v1 import FakeCaptureWorkerV1
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CHECKPOINT_SCHEMA,
    SCHEMA_VERSION,
    CampaignContractReadErrorV1,
    CampaignPathsV1,
    CampaignPolicyV1,
    ProspectiveCalibrationCampaignV1,
    _spawn_manager,
    _signal_health,
    build_checkpoint_v1,
    campaign_contract_v1,
    campaign_status_v1,
    create_campaign_v1,
)
from m3m3.dashboard.read_model_v1 import DashboardPathsV1, DashboardRunIndexV1
from m3m3.events.feature_evidence_v1 import FeatureEvidenceSnapshotV1
from m3m3.storage import evidence_provenance_comparison_v1 as comparison_store
from m3m3.storage.evidence_provenance_v1 import MARKET_STREAM
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1
import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.prospective_calibration_campaign_v1 import _duplicate_final_snapshots
from m3m3.campaign.prospective_calibration_campaign_v1 import _unresolved_pending_snapshots


HEAD = "a" * 40
T0 = "2026-10-24T10:00:00.000000Z"


def _write(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")


def _campaign_with_contract(tmp_path: Path) -> CampaignPathsV1:
    return create_campaign_v1(
        "campaign-1", CampaignPolicyV1(), repository_root=tmp_path, code_head=HEAD, created_at_utc=T0,
    )


def test_checkpoint_publishes_pending_rotation_and_carries_completed_failure(tmp_path, monkeypatch):
    paths = _campaign_with_contract(tmp_path)
    rotations = campaign_module._LiveIntegrityRotation()
    release = threading.Event()
    scan_started = threading.Event()

    def scan(stores, full_check, *, cancelled):
        assert not full_check
        scan_started.set()
        assert release.wait(5)
        return {stores[0].as_posix(): {"quick_check": "corrupt", "elapsed_seconds": 1}}

    monkeypatch.setattr(campaign_module, "_sqlite_integrity", scan)
    try:
        first = build_checkpoint_v1(paths, started_at_utc=T0, live_integrity=rotations)
        assert scan_started.wait(2)
        assert first["sqlite_integrity_status"] == "PENDING"
        assert "SQLITE_INTEGRITY_PENDING" in first["readiness"]["blockers"]
        second = build_checkpoint_v1(paths, started_at_utc=T0, live_integrity=rotations)
        assert second["sqlite_integrity_rotation_next"] == first["sqlite_integrity_rotation_next"]
        release.set()
        rotations.worker.join(2)
        third = build_checkpoint_v1(paths, started_at_utc=T0, live_integrity=rotations)
        assert third["sqlite_integrity_status"] == "FAILED"
        assert third["sqlite_integrity_rotation_next"] == first["sqlite_integrity_rotation_next"] + 1
        assert third["sqlite_integrity_failures"][0]["last_result"] == "corrupt"
        assert "sqlite_integrity_scan_started_at_utc" in third
    finally:
        release.set()
        rotations.stop()


def _append_market_health_rows(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS fused_v1_snapshots(
            snapshot_id TEXT PRIMARY KEY, chain TEXT, address TEXT, fused_at_utc TEXT, snapshot_json TEXT)""")
        db.executemany("INSERT INTO fused_v1_snapshots VALUES(?,?,?,?,?)", [
            (name, chain, name, T0, json.dumps({"features": {
                feature: {"availability": "VALUE"} for feature in features
            }})) for name, chain, features in rows
        ])


def _append_temporal_audit_rows(path, rows):
    later = "2026-10-24T10:00:01.000000Z"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS feature_evidence_snapshot_v1(
            snapshot_id TEXT PRIMARY KEY, availability TEXT, evaluated_at_utc TEXT,
            observed_at_utc TEXT, source_cutoff_utc TEXT, payload_json TEXT)""")
        db.executemany("INSERT INTO feature_evidence_snapshot_v1 VALUES(?,?,?,?,?,?)", [
            (name, availability, T0, later if violation else T0, T0, json.dumps({"reason_codes": reasons}))
            for name, availability, violation, reasons in rows
        ])


@pytest.mark.parametrize("reader_name,append_rows,batches,expected_count", [
    ("_market_health", _append_market_health_rows, [
        [("a", "solana", ("market_cap_usd",))],
        [("b", "Robinhood", ("liquidity_usd",)), ("c", "Solana", ())],
        [("d", "solana", ("market_cap_usd", "liquidity_usd"))],
        [("a", "robinhood", ("liquidity_usd",))],
    ], {"total": [1, 3, 4, 1], "liquidity_available": [0, 1, 2, 1]}),
    ("_temporal_audit", _append_temporal_audit_rows, [
        [("a", "AVAILABLE", False, ())],
        [("b", "PENDING", True, ()), ("c", "AVAILABLE", True, ())],
        [("d", "AVAILABLE", False, ("POST_T_UNSAFE",))],
        [("a", "AVAILABLE", True, ())],
    ], {"checked": [1, 2, 3, 1], "violations": [0, 1, 1, 1]}),
], ids=["market", "temporal"])
def test_checkpoint_health_tail_matches_full_across_appends_restart_and_replacement(
    tmp_path, reader_name, append_rows, batches, expected_count,
):
    read = getattr(campaign_module, reader_name)
    path = tmp_path / "store.sqlite3"
    tail = campaign_module._CheckpointHealthTail()
    for step, rows in enumerate(batches):
        if step == 3:
            replacement = tmp_path / "replacement.sqlite3"
            append_rows(replacement, rows)
            replacement.replace(path)
        else:
            append_rows(path, rows)
        full = read(path, strict=True)
        assert {key: full[key] for key in expected_count} == {key: counts[step] for key, counts in expected_count.items()}
        assert read(path, strict=True, tail=tail) == full
        if step == 1:
            tail = campaign_module._CheckpointHealthTail()
            assert read(path, strict=True, tail=tail) == full


def test_market_health_tail_detects_deletion_even_with_an_append(tmp_path):
    path = tmp_path / "existing-market.sqlite3"
    tail = campaign_module._CheckpointHealthTail()
    _append_market_health_rows(path, [("removed", "solana", ("market_cap_usd",)), ("retained", "solana", ())])
    assert campaign_module._market_health(path, strict=True, tail=tail)["market_cap_available"] == 1
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DELETE FROM fused_v1_snapshots WHERE snapshot_id='removed'")
    _append_market_health_rows(path, [("appended", "robinhood", ("liquidity_usd",))])
    report = campaign_module._market_health(path, strict=True, tail=tail)
    assert report == campaign_module._market_health(path, strict=True)
    assert report["total"] == 2 and report["market_cap_available"] == 0


def test_full_checkpoint_uses_full_market_health_and_synchronous_integrity(tmp_path, monkeypatch):
    paths = _campaign_with_contract(tmp_path)
    rotation = campaign_module._LiveIntegrityRotation()
    reads = campaign_module._market_health
    integrity = campaign_module._sqlite_integrity
    stores = campaign_module._checkpoint_stores(paths)
    caller = threading.current_thread()
    checks = []

    def market(path, *, strict=False, tail=None):
        assert tail is None
        return reads(path, strict=strict)

    def scan(scanned, full_check, *, cancelled=None):
        assert threading.current_thread() is caller
        assert scanned == stores and full_check is True and cancelled is None
        # Give every planned store a readable database at the integrity stage.
        for path in stores:
            path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE fixture (value)")
        checks.append(scanned)
        return integrity(scanned, full_check)

    monkeypatch.setattr(campaign_module, "_market_health", market)
    monkeypatch.setattr(campaign_module, "_sqlite_integrity", scan)
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0, full_audit=True, live_integrity=rotation)
    assert checks == [stores]
    assert rotation.worker is None
    assert checkpoint["sqlite_integrity_status"] == "COMPLETE"
    assert checkpoint["sqlite_integrity_rotation_next"] is None
    assert set(checkpoint["sqlite_integrity"]) == {path.resolve().as_posix() for path in stores}
    assert {(row["quick_check"], row["integrity_check"]) for row in checkpoint["sqlite_integrity"].values()} == {("ok", "ok")}


def test_rotation_discards_success_from_replaced_store(tmp_path):
    store = tmp_path / "store.sqlite3"
    replacement = tmp_path / "replacement.sqlite3"
    for path in (store, replacement):
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE fixture(value)")
    rotation = campaign_module._LiveIntegrityRotation()
    try:
        assert rotation.poll((store,), False, 0) is None
        first = rotation.worker
        first.join(2)
        assert not first.is_alive()
        assert rotation.poll((store,), False, 0)[1][store.resolve().as_posix()]["quick_check"] == "ok"
        replacement.replace(store)
        assert rotation.poll((store,), False, 0) is None
        assert rotation.worker is not first
        rotation.worker.join(2)
        assert rotation.poll((store,), False, 0)[1][store.resolve().as_posix()]["quick_check"] == "ok"
    finally:
        rotation.stop()


def test_rotation_stop_cancels_and_joins_running_worker(tmp_path, monkeypatch):
    started = threading.Event()
    rotation = campaign_module._LiveIntegrityRotation()

    def scan(stores, full_check, *, cancelled):
        started.set()
        assert rotation.cancelled.wait(2) and cancelled()
        return {}

    monkeypatch.setattr(campaign_module, "_sqlite_integrity", scan)
    rotation.schedule(((tmp_path / "store.sqlite3",), False, 0))
    try:
        assert started.wait(2)
        rotation.stop()
        assert rotation.cancelled.is_set()
        assert not rotation.worker.is_alive()
    finally:
        rotation.cancelled.set()
        rotation.worker.join(2)


@pytest.mark.parametrize("change", ["identity", "job"])
def test_checkpoint_retains_superseded_scan_failure(tmp_path, monkeypatch, change):
    paths = _campaign_with_contract(tmp_path)
    slot_stores, _, _, _ = campaign_module._checkpoint_integrity_plan(paths, False)
    store = slot_stores[0]
    store.parent.mkdir(parents=True, exist_ok=True)
    store.write_bytes(b"corrupt SQLite store")
    identity = list(campaign_module._LiveIntegrityRotation._identity(store))
    replacement = store.with_suffix(".replacement")
    with closing(sqlite3.connect(replacement)) as db:
        db.execute("CREATE TABLE fixture(value)")
    rotation = campaign_module._LiveIntegrityRotation()
    rotation.schedule((tuple(slot_stores), change == "job", 99 if change == "job" else 0))
    try:
        rotation.worker.join(2)
        assert not rotation.worker.is_alive()
        if change == "identity":
            replacement.replace(store)

        # A failed publication must leave the discarded evidence available for retry.
        with monkeypatch.context() as patch:
            def fail_publish(self, checkpoint):
                raise OSError("publication interrupted")

            patch.setattr(campaign_module._CheckpointHistory, "publish", fail_publish)
            with pytest.raises(OSError, match="publication interrupted"):
                build_checkpoint_v1(paths, started_at_utc=T0, live_integrity=rotation)
        rotation.worker.join(2)
        checkpoint = build_checkpoint_v1(paths, started_at_utc=T0, live_integrity=rotation)
        assert checkpoint["sqlite_integrity_status"] == "FAILED"
        published = json.loads(paths.checkpoint_latest.read_text(encoding="utf-8"))
        failure = next(row for row in published["sqlite_integrity_failures"]
                       if row["path"] == store.resolve().as_posix() and row["check"] == "quick")
        assert len(failure["superseded"]) == 1
        observation = failure["superseded"][0]
        assert observation["store_identity"] == identity
        assert observation["rotation_slot"] == (0 if change == "identity" else 99)
        assert observation["last_error"] == "DatabaseError"
        assert "SQLITE_INTEGRITY_FAILED" in checkpoint["readiness"]["blockers"]
    finally:
        rotation.stop()


def test_checkpoint_reports_unexpected_scan_worker_death(tmp_path, monkeypatch):
    class ScanFault(BaseException):
        pass

    def scan(stores, full_check, *, cancelled):
        raise ScanFault()

    paths = _campaign_with_contract(tmp_path)
    rotation = campaign_module._LiveIntegrityRotation()
    monkeypatch.setattr(campaign_module, "_sqlite_integrity", scan)
    try:
        assert build_checkpoint_v1(paths, started_at_utc=T0, live_integrity=rotation)["sqlite_integrity_status"] == "PENDING"
        rotation.worker.join(2)
        assert not rotation.worker.is_alive()
        checkpoint = build_checkpoint_v1(paths, started_at_utc=T0, live_integrity=rotation)
        assert checkpoint["sqlite_integrity_status"] == "FAILED"
        assert [row["last_error"] for row in checkpoint["sqlite_integrity_failures"]] == ["ScanFault"]
    finally:
        rotation.stop()


def test_flag_off_live_checkpoint_and_summary_match_86ba3be(tmp_path, monkeypatch):
    monkeypatch.setattr(campaign_module, "utc_now", lambda: T0)
    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: 100.0)
    monkeypatch.setattr(campaign_module.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**40, total=2**41))
    directory_bytes = campaign_module._directory_bytes

    def fixed_directory_size(*args, **kwargs):
        directory_bytes(*args, **kwargs)  # Preserve store discovery while fixing the byte inputs.
        return 0

    monkeypatch.setattr(campaign_module, "_directory_bytes", fixed_directory_size)
    paths = _campaign_with_contract(tmp_path)
    instance = ProspectiveCalibrationCampaignV1(paths)
    report_path = paths.feature_root / "report.json"
    _write(report_path, {"acquisition_report_mode": "CARRIED_FROM_LAST_FULL"})
    instance.acquirer = SimpleNamespace(gate=SimpleNamespace(policy_digest="gate"), scheduler_stats={})
    monkeypatch.setattr(instance, "_drain_checkpoint", lambda **_: {"status": "READY"})
    monkeypatch.setattr(instance, "_rolling_replay", lambda: None)
    with FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3") as store:
        instance.evidence_store = store
        checkpoint, _ = instance._live_checkpoint(100.0, full_audit=False)
    assert json.loads(paths.checkpoint_latest.read_text(encoding="utf-8")) == checkpoint
    stored_digest = checkpoint.pop("checkpoint_digest")
    assert stored_digest == campaign_module.canonical_digest(checkpoint)
    normalized = json.dumps(checkpoint).replace(tmp_path.as_posix(), "<root>")
    normalized = normalized.replace(os.path.normcase(str(tmp_path)).replace("\\", "/"), "<root>")
    summary = json.loads(report_path.read_text(encoding="utf-8"))
    assert summary.get("acquisition_report_mode") == "FULL"
    assert (campaign_module.canonical_digest(json.loads(normalized)), campaign_module.canonical_digest(summary)) == (
        "fa7ccc2a0facd2f85ba294c55f94c23acb76685c99f3c9896eb0a83d1d63ca1c",
        "5b38ae7dbddc415644ab08ba0467b29b4002354c6499e3cc1eea1b2a667f643c",
    )


def test_checkpoint_cadence_checks_start_and_stop_boundaries(tmp_path, monkeypatch):
    paths = _campaign_with_contract(tmp_path)
    at = datetime.fromisoformat(T0)
    second = at + timedelta(minutes=80)
    with monkeypatch.context() as patch:
        patch.setattr(campaign_module, "utc_now", lambda: second.isoformat())
        build_checkpoint_v1(paths, started_at_utc=T0)
    cutoff = second + timedelta(minutes=20)
    cadence = campaign_module._checkpoint_cadence(paths, T0, cutoff.isoformat(), 1800, lambda: None)
    assert cadence["gap_exceeds_twice_interval"] is True
    assert cadence["longest_gap_seconds"] == 4800
    assert cadence["live_publications"] == 1


def _snapshot(*, component: str = "security", availability: str = "AVAILABLE",
              observed: str = T0, evaluated: str = T0, cutoff: str = T0,
              acquisition: str = "a" * 64, identity: str = "source",
              reason_codes: tuple[str, ...] = ()) -> FeatureEvidenceSnapshotV1:
    return FeatureEvidenceSnapshotV1(
        component_name=component, chain="solana", network="mainnet",
        token_address="So11111111111111111111111111111111111111112",
        evaluated_at_utc=evaluated, observed_at_utc=observed,
        materialized_at_utc=evaluated, source_cutoff_utc=cutoff,
        source="rpc", provider="solana_rpc", source_identity=identity,
        availability=availability, quality=0.9 if availability != "PENDING" else 0.0,
        normalized_feature_values={} if availability == "PENDING" else {"ok": True},
        raw_evidence_references=(), reason_codes=reason_codes, acquisition_id=acquisition,
    )


def _ledger(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        connection.execute("""CREATE TABLE shadow_decision_ledger_v1(
          sequence INTEGER PRIMARY KEY, chain TEXT, token_address TEXT,
          evaluation_id TEXT, analytical_decision TEXT, risk_decision TEXT,
          content_json TEXT)""")
        for number, row in enumerate(rows, 1):
            connection.execute(
                "INSERT INTO shadow_decision_ledger_v1 VALUES(?,?,?,?,?,?,?)",
                (number, row.get("chain", "solana"), row.get("token", f"T{number}"),
                 row.get("evaluation_id", f"E{number}"), row.get("decision", "WATCH"),
                 row.get("risk", "DEFER"), json.dumps({"meta": row.get("meta", {})})),
            )


def test_contract_is_versioned_deterministic_and_shadow_only(tmp_path: Path) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    policy = CampaignPolicyV1(duration_seconds=60, cycle_interval_seconds=1,
                              checkpoint_interval_seconds=10)
    first = campaign_contract_v1(paths, policy, created_at_utc=T0, code_head=HEAD)
    second = campaign_contract_v1(paths, policy, created_at_utc=T0, code_head=HEAD)
    assert first == second
    assert first["schema_version"] == SCHEMA_VERSION
    assert first["outcome_horizons_seconds"] == [300, 600, 1800, 3600]
    assert first["safety"] == {
        "shadow_only": True, "execution_enabled": False,
        "signer_present": False, "private_key_present": False,
        "swap_enabled": False, "orders_enabled": False,
        "live_money_possible": False, "gmgn_read_only_only": True,
    }
    assert first["corpus_names"] == ["historical", "prospective-v1", "combined-eligible"]


@pytest.mark.parametrize(
    "content,cause",
    [("{", json.JSONDecodeError), ("[]", ValueError)],
    ids=["malformed-json", "wrong-shape"],
)
def test_campaign_paths_fail_closed_when_contract_cannot_be_read(tmp_path, content, cause):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.contract.parent.mkdir(parents=True)
    paths.contract.write_text(content, encoding="utf-8")

    with pytest.raises(CampaignContractReadErrorV1, match="CAMPAIGN_CONTRACT_UNREADABLE") as error:
        _ = paths.chains
    assert isinstance(error.value.__cause__, cause)
    assert campaign_module.campaign_checkpoint_readiness_blockers_v1(paths) == [
        "CAMPAIGN_CHAIN_SCOPE_UNVERIFIABLE",
    ]


def test_campaign_paths_without_contract_keep_historical_two_chain_scope(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    assert not paths.contract.exists()
    assert paths.chains == ("solana", "robinhood")


def test_campaign_paths_keep_both_chains_for_legacy_contract(tmp_path):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    contract = campaign_contract_v1(paths, CampaignPolicyV1(), created_at_utc=T0, code_head=HEAD)
    del contract["chains"], contract["contract_digest"]
    contract["contract_digest"] = campaign_module.canonical_digest(contract)
    _write(paths.contract, contract)
    assert paths.chains == ("solana", "robinhood")


@pytest.mark.parametrize("enabled", [False, True])
def test_liquidity_verification_is_frozen_on_resume(tmp_path, enabled):
    options = dict(duration_seconds=60, checkpoint_interval_seconds=10, reference_scheduler="v2")
    policy = CampaignPolicyV1(**options, liquidity_loss_verification=enabled)
    paths = create_campaign_v1("lookup-policy", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=T0)
    contract = json.loads(paths.contract.read_bytes())
    assert contract["policy"].get("liquidity_loss_verification") is (True if enabled else None)
    assert campaign_module._policy_from_contract(contract) == policy
    manager = ProspectiveCalibrationCampaignV1(paths)
    assert manager._reference_collector().liquidity_loss_verification is enabled
    changed = CampaignPolicyV1(**options, liquidity_loss_verification=not enabled)
    with pytest.raises(ValueError, match="IMMUTABLE_CAMPAIGN_CONTRACT_MISMATCH"):
        create_campaign_v1("lookup-policy", changed, repository_root=tmp_path, code_head=HEAD, created_at_utc=T0)
    with pytest.raises(SystemExit) as exc:
        campaign_module.main(["resume", "--campaign-id", paths.campaign_id, "--liquidity-loss-verification"])
    assert exc.value.code == 2


def test_liquidity_verification_start_requires_v2():
    with pytest.raises(ValueError, match="requires reference scheduler v2"):
        CampaignPolicyV1(liquidity_loss_verification=True)
    with pytest.raises(SystemExit) as exc:
        campaign_module.main(["start", "--liquidity-loss-verification"])
    assert exc.value.code == 2
    args = campaign_module._parser().parse_args(["start", "--reference-scheduler", "v2", "--liquidity-loss-verification"])
    assert args.liquidity_loss_verification


def test_contract_is_immutable_and_campaign_id_is_path_safe(tmp_path: Path) -> None:
    policy = CampaignPolicyV1(duration_seconds=60, cycle_interval_seconds=1,
                              checkpoint_interval_seconds=10)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=T0)
    before = paths.contract.read_bytes()
    create_campaign_v1("campaign-1", policy, repository_root=tmp_path,
                       code_head=HEAD, created_at_utc=T0)
    assert paths.contract.read_bytes() == before
    with pytest.raises(ValueError, match="invalid campaign_id"):
        CampaignPathsV1.create("../escape", tmp_path)


@pytest.mark.parametrize("field,value", [
    ("duration_seconds", 0), ("cycle_interval_seconds", 0),
    ("checkpoint_interval_seconds", 0), ("max_concurrency", 9),
    ("gmgn_mode", "required"),
])
def test_resource_policy_is_bounded(field: str, value: object) -> None:
    arguments = {field: value}
    with pytest.raises(ValueError):
        CampaignPolicyV1(**arguments)


def test_dataset_build_interval_is_bounded_and_spaced_by_default() -> None:
    assert CampaignPolicyV1().dataset_build_interval_seconds == 21600.0
    assert CampaignPolicyV1().in_campaign_dataset_builds is False
    for value in (59, 30 * 86400 + 1):
        with pytest.raises(ValueError, match="dataset build interval"):
            CampaignPolicyV1(dataset_build_interval_seconds=value)


def test_checkpoint_counts_every_campaign_data_root(tmp_path: Path) -> None:
    paths = _campaign_with_contract(tmp_path)
    build = paths.prospective_root("robinhood") / "calibration-datasets/build-000001"
    build.mkdir(parents=True)
    (build / "dataset.jsonl").write_bytes(b"x" * 4096)
    runtime = paths.runtime_root("solana") / "state"
    runtime.mkdir(parents=True)
    (runtime / "runtime.sqlite3").write_bytes(b"y" * 1024)
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["resource_health"]["campaign_bytes"] >= 4096 + 1024


def _guard_reasons(tmp_path, monkeypatch, *, duration_seconds, growth_per_hour):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(duration_seconds=duration_seconds)
    instance.contract = {"created_at_utc": T0}
    recorded = "2026-10-24T12:00:00.000000Z"
    monkeypatch.setattr(campaign_module, "build_checkpoint_v1", lambda *a, **k: {
        "checkpoint_id": "c", "recorded_at_utc": recorded,
        "durable_counts": {"market_fused_snapshots": 1, "feature_snapshots_final": 1},
        "temporal_audit": {"violations": 0},
        "resource_health": {
            "campaign_bytes": 1, "disk_free_bytes": 10 ** 15,
            "growth_bytes_per_hour": growth_per_hour,
            "forecast_30d_bytes": growth_per_hour * 720,
        },
    })
    monkeypatch.setattr(campaign_module, "_transition", lambda *a, **k: None)
    instance._checkpoint()
    return instance._last_checkpoint_reasons


def test_disk_forecast_guard_projects_the_planned_duration(tmp_path, monkeypatch) -> None:
    gib = 1024 ** 3
    # 1 GiB/h: a 24h campaign needs 24 GiB (fits), 30 days would need 720 GiB.
    assert _guard_reasons(tmp_path / "a", monkeypatch, duration_seconds=86400,
                          growth_per_hour=gib) == []
    assert _guard_reasons(tmp_path / "b", monkeypatch, duration_seconds=30 * 86400,
                          growth_per_hour=gib) == ["DISK_GROWTH_FORECAST_EXCEEDS_BUDGET"]


def test_comparison_storage_budget_retains_committed_prefix(tmp_path, monkeypatch):
    paths = CampaignPathsV1.create("disk-budget", tmp_path)
    paths.market_root.mkdir(parents=True)
    monkeypatch.setattr(comparison_store, "COMPARISON_JOURNAL_MAX_BYTES", 64 * 1024)
    stored = paths.market_db.with_name(paths.market_db.name + ".provenance-v1") / "journal.sqlite3"

    with comparison_store.open_comparison_journal_v1(paths.market_db, MARKET_STREAM) as journal, journal.transaction():
        journal.save("first-page", "x" * 8192)

    def append_batch():
        with comparison_store.open_comparison_journal_v1(paths.market_db, MARKET_STREAM) as journal, journal.transaction():
            journal.save("second-page", "x" * (64 * 1024))

    retained = stored.stat().st_size
    assert comparison_store.attempt_comparison_v1("fixture", append_batch) == {
        "status": "ERROR", "code": "COMPARISON_STORAGE_LIMIT",
    }
    with pytest.raises(ValueError, match="COMPARISON_STORAGE_LIMIT"):
        with comparison_store.open_comparison_journal_v1(paths.market_db, MARKET_STREAM):
            pass
    assert stored.stat().st_size == retained < 64 * 1024


@pytest.mark.parametrize("enabled", [False, True], ids=["off", "on"])
@pytest.mark.parametrize("scenario", ["market_commit", "journal_removal"])
def test_resource_guard_during_comparison_activity(tmp_path, monkeypatch, caplog, enabled, scenario):
    from m3m3.fusion.materializer_v1 import materialize_cycle
    from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
    from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1

    mib = 1024 * 1024
    minimum = 3 * 1024 * mib
    policy = CampaignPolicyV1(duration_seconds=60, checkpoint_interval_seconds=1, minimum_free_disk_bytes=minimum)
    paths = create_campaign_v1("storage", policy, repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=T0)
    manager = ProspectiveCalibrationCampaignV1(paths)
    monkeypatch.setattr(manager, "_cycle_profiler", campaign_module.NULL_PROFILER)
    for method in ("_start_market", "_wait_market_store", "_open_pipeline", "_drain_checkpoint",
                   "_stop_market", "_refresh_full_evidence_report", "_rolling_replay", "_publish_close"):
        monkeypatch.setattr(manager, method, lambda *args, **kwargs: None)
    monkeypatch.setenv(comparison_store.COMPARISON_ENV, str(int(enabled)))
    for key, value in manager._sanitise_process_environment().items():
        if key == "M3M3_SHADOW_ONLY" or key.startswith("M3M3_EVIDENCE_PROVENANCE_"):
            monkeypatch.setenv(key, value)
    clock = T0
    cycle_sample = False
    samples = []
    closed_with = []
    monkeypatch.setattr(campaign_module, "utc_now", lambda: clock)
    monkeypatch.setattr(manager, "_run_finalization", closed_with.extend)
    stored = paths.market_db.with_name(paths.market_db.name + ".provenance-v1") / "journal.sqlite3"
    rollback = stored.with_name(stored.name + "-journal")
    headroom = 4096 if scenario == "market_commit" else -mib
    disk_type = type(shutil.disk_usage(tmp_path))

    def cycle():
        nonlocal clock, cycle_sample
        clock = "2026-10-24T10:00:02.000000Z"
        if enabled and scenario == "journal_removal":
            rollback.parent.mkdir()
            rollback.write_bytes(b"x" * (8 * mib))
        cycle_sample = True
        return {}

    def advance(_started):
        nonlocal clock
        clock = manager.contract["deadline_utc"]

    def available(path):
        nonlocal cycle_sample
        if Path(path) == paths.repository_root and cycle_sample:
            cycle_sample = False
            if scenario == "market_commit":
                assert materialize_cycle(market).persisted == 1
            else:
                if enabled:
                    assert rollback.is_file()
                rollback.unlink(missing_ok=True)
            # Charge the modeled market commit only if it actually writes its journal.
            allocated = 36 * 1024 if stored.exists() else 0
            samples.append(minimum + headroom - allocated)
            return disk_type(2 * minimum, 2 * minimum - samples[-1], samples[-1])
        free = minimum + headroom
        return disk_type(2 * minimum, 2 * minimum - free, free)

    monkeypatch.setattr(manager, "_pipeline_cycle", cycle)
    monkeypatch.setattr(manager, "_wait_for_pipeline_cycle", advance)
    monkeypatch.setattr(campaign_module.shutil, "disk_usage", available)
    with closing(open_shadow_v1(paths.market_db)) as market:
        if scenario == "market_commit":
            fixtures = Path(__file__).resolve().parents[1] / "fixtures"
            for name, endpoint in (("gmgn_v1_sol_discovery.json", "GMGN:market/trenches"),
                                   ("gmgn_v1_sol_token_info.json", "GMGN:token/info")):
                append_shadow_observation(market, normalize_gmgn_payload_v1(
                    json.loads((fixtures / name).read_bytes()), chain="sol",
                    captured_at_utc=T0, ingested_at_utc=T0, endpoint=endpoint,
                ))
            market.commit()
        assert manager.run() == 0

    if headroom < 0:
        stop = json.loads(paths.stop_request.read_bytes())
        assert stop["requested_by"] == "RESOURCE_GUARD"
        assert stop["reason_codes"] == closed_with == ["MINIMUM_FREE_DISK_BREACHED"]
    else:
        assert not paths.stop_request.exists()
        assert closed_with == []
        if enabled:
            assert "operation=market_scan code=COMPARISON_DISK_RESERVE" in caplog.text
    assert samples == [minimum + headroom]
    assert not rollback.exists()


def test_comparison_disk_reserve_around_legacy_minimum(tmp_path, monkeypatch, caplog):
    mib = 1024 * 1024
    minimum = 3 * 1024 * mib
    policy = CampaignPolicyV1(duration_seconds=60, minimum_free_disk_bytes=minimum)
    paths = create_campaign_v1("disk-sweep", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=T0)
    manager = ProspectiveCalibrationCampaignV1(paths)
    manager.evidence_store = object()
    manager.bridges = {"solana": object()}
    monkeypatch.setattr(campaign_module, "utc_now", lambda: T0)
    report = paths.root / "reports/provenance-comparison.json"
    disk_type = type(shutil.disk_usage(tmp_path))
    reserve = comparison_store.COMPARISON_DISK_RESERVE_BYTES
    free = minimum + reserve
    comparisons = []

    def compare(*_args, minimum_free_disk_bytes):
        comparisons.append(minimum_free_disk_bytes)
        return {"mode": "COMPARISON"}

    monkeypatch.setattr(campaign_module, "compare_campaign_v1", compare)
    monkeypatch.setattr(comparison_store.shutil, "disk_usage", lambda _: disk_type(2 * minimum, 2 * minimum - free, free))
    monkeypatch.setenv(comparison_store.COMPARISON_ENV, "1")
    manager._record_provenance_comparison()
    published = report.read_bytes()
    assert comparisons == [minimum]

    for headroom in (-mib, -36 * 1024, -4096, -1, 0, 1, 4096, 36 * 1024, mib, reserve - 1):
        free = minimum + headroom
        decisions = []
        for enabled in ("0", "1"):
            monkeypatch.setenv(comparison_store.COMPARISON_ENV, enabled)
            resources = manager._checkpoint()["resource_health"]
            assert resources["disk_free_bytes"] == free
            decisions.append(manager._last_checkpoint_reasons)
        assert decisions[0] == decisions[1]
        assert ("MINIMUM_FREE_DISK_BREACHED" in decisions[1]) == (headroom < 0)

    assert comparisons == [minimum]
    assert report.read_bytes() == published
    assert caplog.text.count("operation=report code=COMPARISON_DISK_RESERVE") == 1
    assert not paths.stop_request.exists()

    free = minimum + reserve
    manager._start_close_budget()
    manager._checkpoint()
    assert comparisons == [minimum]
    assert report.read_bytes() == published


def test_comparison_disk_reserve_covers_an_admitted_commit(tmp_path, monkeypatch):
    mib = 1024 * 1024
    minimum = 128 * mib
    policy = CampaignPolicyV1(duration_seconds=60, minimum_free_disk_bytes=minimum)
    paths = create_campaign_v1("disk-commit", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=T0)
    paths.market_root.mkdir(parents=True)
    manager = ProspectiveCalibrationCampaignV1(paths)
    monkeypatch.setattr(campaign_module, "utc_now", lambda: T0)
    disk_type = type(shutil.disk_usage(tmp_path))
    reserve = comparison_store.COMPARISON_DISK_RESERVE_BYTES
    commit_budget = comparison_store.COMPARISON_COMMIT_MAX_BYTES
    assert reserve == 128 * mib and commit_budget == 24 * mib
    legacy_allocation = reserve - commit_budget
    comparison_allocation = 0
    cross_at_commit = False
    samples = []

    def available(_):
        free = minimum + reserve - legacy_allocation - comparison_allocation
        return disk_type(4 * minimum, 4 * minimum - free, free)

    monkeypatch.setattr(comparison_store.shutil, "disk_usage", available)

    monkeypatch.setenv(comparison_store.COMPARISON_ENV, "0")
    assert manager._checkpoint()["resource_health"]["disk_free_bytes"] == minimum + commit_budget
    without_commit = manager._last_checkpoint_reasons

    check_reserve = comparison_store.require_comparison_disk_reserve_v1

    def admit(volume, minimum_free_disk_bytes):
        nonlocal legacy_allocation, comparison_allocation, cross_at_commit
        check_reserve(volume, minimum_free_disk_bytes)
        if cross_at_commit:
            cross_at_commit = False
            # Sample immediately after admission at the full database and rollback budget.
            legacy_allocation = reserve - commit_budget
            comparison_allocation = commit_budget
            samples.append(manager._checkpoint()["resource_health"]["disk_free_bytes"])

    monkeypatch.setattr(comparison_store, "require_comparison_disk_reserve_v1", admit)
    monkeypatch.setenv(comparison_store.COMPARISON_ENV, "1")
    legacy_allocation = 0
    with comparison_store.open_comparison_journal_v1(
        paths.market_db, MARKET_STREAM, minimum_free_disk_bytes=minimum,
    ) as journal:
        with journal.transaction():
            journal.save("page", "x" * (7 * mib))
            cross_at_commit = True

        assert samples == [minimum]
        assert manager._last_checkpoint_reasons == without_commit
        assert journal.state("page") == "x" * (7 * mib)
        with pytest.raises(ValueError, match="COMPARISON_DISK_RESERVE"):
            with journal.transaction():
                pytest.fail("transaction started below the reserve threshold")


def test_checkpoint_distinguishes_pending_history_from_unresolved(tmp_path: Path) -> None:
    paths = _campaign_with_contract(tmp_path)
    evidence_path = paths.feature_root / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(evidence_path) as store:
        store.append(_snapshot(availability="PENDING", identity="pending"))
        store.append(_snapshot(availability="AVAILABLE", identity="final"))
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["schema_version"] == CHECKPOINT_SCHEMA
    assert checkpoint["durable_counts"]["feature_snapshots_final"] == 1
    assert checkpoint["durable_counts"]["feature_snapshots_pending"] == 0
    assert checkpoint["identity_audit"]["duplicate_final_snapshots"] == 0
    assert checkpoint["temporal_audit"]["violations"] == 0


def test_campaign_bridges_publish_exports_only_at_first_cycle_and_clean_close() -> None:
    assert campaign_module.INTAKE_EXPORT_INTERVAL_SECONDS is None


def _closing_campaign(tmp_path: Path, calls: list[str], *, fail: bool = False):
    campaign, paths = _finalization_campaign(tmp_path)

    class Bridge:
        def publish_exports(self):
            calls.append("publish")
            if fail:
                raise PermissionError(13, "Access denied")

        def close(self, *, clean=False):
            calls.append("bridge-close")
            calls.append(f"bridge-clean={clean}")

    class Capture:
        def close(self, **_):
            calls.append("capture-close")

    campaign.bridges = {"solana": Bridge()}
    campaign.capture_workers = {"solana": FakeCaptureWorkerV1(Capture())}
    campaign.runtimes, campaign.history_readers = {}, {}
    campaign.source_store = campaign.evidence_store = campaign.developer_memory = None
    campaign._pipeline_closed = False
    return campaign


def test_clean_close_publishes_exports_before_anything_closes(tmp_path: Path) -> None:
    calls: list[str] = []
    campaign = _closing_campaign(tmp_path, calls)
    campaign._close_pipeline(clean=True)
    assert calls == ["publish", "capture-close", "bridge-close", "bridge-clean=True"]


def test_unclean_close_does_not_publish_exports(tmp_path: Path) -> None:
    calls: list[str] = []
    campaign = _closing_campaign(tmp_path, calls)
    campaign._close_pipeline(clean=False)
    assert "publish" not in calls and "bridge-close" in calls
    assert "bridge-clean=False" in calls


def test_export_publication_failure_fails_the_clean_close_without_half_closing(
    tmp_path: Path,
) -> None:
    calls: list[str] = []
    campaign = _closing_campaign(tmp_path, calls, fail=True)
    with pytest.raises(PermissionError):
        campaign._close_pipeline(clean=True)
    assert calls == ["publish"] and campaign._pipeline_closed is False
    campaign._close_pipeline(clean=False)  # the failure path still closes everything
    assert "bridge-close" in calls and campaign._pipeline_closed is True


def test_checkpoint_degrades_when_pending_cannot_be_measured(tmp_path: Path) -> None:
    paths = _campaign_with_contract(tmp_path)
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["durable_counts"]["feature_snapshots_pending"] == "UNKNOWN"


def test_unresolved_pending_is_unknown_when_database_is_missing(tmp_path: Path) -> None:
    paths = _campaign_with_contract(tmp_path)
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["durable_counts"]["feature_snapshots_pending"] == "UNKNOWN"


@pytest.mark.parametrize("damage", ["no_table", "not_a_database"])
def test_unresolved_pending_is_unknown_on_sqlite_error(tmp_path: Path, damage: str) -> None:
    paths = _campaign_with_contract(tmp_path)
    evidence_path = paths.feature_root / "feature-evidence.sqlite3"
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    if damage == "no_table":
        with closing(sqlite3.connect(evidence_path)) as connection:
            connection.execute("CREATE TABLE unrelated(x INTEGER)")
            connection.commit()
    else:
        evidence_path.write_bytes(b"this is not a sqlite database" * 100)
    assert _unresolved_pending_snapshots(evidence_path) == "UNKNOWN"
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["durable_counts"]["feature_snapshots_pending"] == "UNKNOWN"


def test_unresolved_pending_still_counts_real_values(tmp_path: Path) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    evidence_path = paths.feature_root / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(evidence_path) as store:
        store.append(_snapshot(availability="PENDING", identity="pending"))
    assert _unresolved_pending_snapshots(evidence_path) == 1


def test_checkpoint_pending_count_migrates_and_tracks_orphans(tmp_path: Path) -> None:
    from m3m3.storage.feature_evidence_v1 import SCHEMA_SQL

    paths = _campaign_with_contract(tmp_path)
    path = paths.feature_root / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(path) as store:
        store.append(_snapshot(availability="PENDING", identity="pending"))
        store.append(_snapshot(availability="PENDING", identity="another-pending"))
    with closing(sqlite3.connect(path)) as db:
        # Recreate the pre-migration schema with the same persisted rows.
        db.executescript("""DROP TRIGGER fes_pending_insert;
            DROP TRIGGER fes_pending_update;
            DROP TRIGGER fes_pending_delete;
            DROP INDEX fes_acquisition_component_availability;
            DROP TABLE feature_evidence_pending_count_v1;
            DROP TABLE feature_evidence_pending_group_v1;""")
        db.executescript(SCHEMA_SQL)
    assert _unresolved_pending_snapshots(path, False) == 2
    with FeatureEvidenceStoreV1(path) as store:
        assert _unresolved_pending_snapshots(path, False) == 2
        store.append(_snapshot(availability="AVAILABLE", identity="final"))
        assert _unresolved_pending_snapshots(path, False) == _unresolved_pending_snapshots(path) == 0
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DROP TRIGGER fes_no_delete")
        db.execute("DELETE FROM feature_evidence_snapshot_v1 WHERE availability='AVAILABLE'")
    assert _unresolved_pending_snapshots(path, False) == _unresolved_pending_snapshots(path) == 2
    for full_audit in (False, True):
        checkpoint = build_checkpoint_v1(paths, started_at_utc=T0, full_audit=full_audit)
        assert checkpoint["durable_counts"]["feature_snapshots_pending"] == 2


def test_periodic_and_full_checkpoints_detect_missing_evidence_lineage(tmp_path):
    paths = _campaign_with_contract(tmp_path)
    with FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3") as store:
        store.append(_snapshot(identity="missing-source-history"))
    for full_audit in (False, True):
        result = build_checkpoint_v1(paths, started_at_utc=T0, full_audit=full_audit)
        assert result["identity_audit"]["feature_snapshot_to_source_history_missing"] == 1
        assert result["identity_audit"]["status"] == "MISMATCH"
        assert "IDENTITY_CONTINUITY_MISMATCH" in result["readiness"]["blockers"]


def test_checkpoint_cli_requests_full_audit_and_waits_for_full_result(tmp_path, monkeypatch, capsys):
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    updates = iter((
        {"checkpoint_id": "rotating", "sqlite_integrity_rotation_next": 3},
        {"checkpoint_id": "full", "sqlite_integrity_rotation_next": None},
    ))
    def publish(_):
        payload = {
            "schema_version": campaign_module.CHECKPOINT_SCHEMA,
            "campaign_id": paths.campaign_id, "recorded_at_utc": T0, **next(updates),
        }
        payload["checkpoint_digest"] = campaign_module.canonical_digest(payload)
        campaign_module._atomic_json(paths.checkpoint_latest, payload)

    publish(None)
    monkeypatch.setattr(campaign_module.time, "sleep", publish)
    assert campaign_module.main(["checkpoint", "--campaign-id", paths.campaign_id, "--full-audit"]) == 0
    request = json.loads(paths.checkpoint_request.read_text(encoding="utf-8"))
    assert request["full_audit"] is True
    assert json.loads(capsys.readouterr().out)["checkpoint_id"] == "full"


@pytest.mark.parametrize("fault", ["corrupt_page", "index_mismatch"])
def test_checkpoint_integrity_rotation_and_full_audit_detect_fault(tmp_path: Path, fault: str) -> None:
    paths = _campaign_with_contract(tmp_path)
    path = paths.developer_memory_db
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("CREATE TABLE test(x,y); INSERT INTO test VALUES(1,2); CREATE INDEX probe ON test(x);")
        if fault == "index_mismatch":
            db.executescript("PRAGMA writable_schema=ON; UPDATE sqlite_schema SET sql="
                             "'CREATE INDEX probe ON test(y)' WHERE name='probe'; PRAGMA schema_version=100;")
        page = db.execute("SELECT rootpage FROM sqlite_schema WHERE name='test'").fetchone()[0]
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
    if fault == "corrupt_page":
        with path.open("r+b") as db_file:
            db_file.seek((page - 1) * page_size)
            db_file.write(b"\xff")

    def found(report):
        row = report["sqlite_integrity"].get(path.resolve().as_posix(), {})
        return "error" in row or any(row.get(key) not in (None, "ok")
                                     for key in ("quick_check", "integrity_check"))

    stores, _, _, _ = campaign_module._checkpoint_integrity_plan(paths, True)
    bound = len(stores) * (1 if fault == "corrupt_page" else 2)
    for _ in range(bound):
        if found(build_checkpoint_v1(paths, started_at_utc=T0)):
            break
    else:
        pytest.fail("checkpoint rotation missed the injected fault")
    assert found(build_checkpoint_v1(paths, started_at_utc=T0, full_audit=True))

def test_close_fails_closed_when_pending_cannot_be_measured(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    final = {
        "durable_counts": {"feature_snapshots_pending": "UNKNOWN"},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
    }
    campaign._drain_pipeline = lambda **_: {}
    campaign._checkpoint = lambda **_: final
    campaign._close_pipeline = lambda **kwargs: pytest.fail("close must stop before quiesce")

    with pytest.raises(RuntimeError, match="PENDING_EVIDENCE_UNMEASURABLE"):
        campaign._run_finalization([])

    status = json.loads(paths.finalization.read_text(encoding="utf-8"))
    assert status["finalization_status"] != "COMPLETE"
    assert not (paths.root / "reports/final-cleanup.json").exists()


def test_duplicate_finals_is_unknown_when_database_is_missing(tmp_path: Path) -> None:
    paths = _campaign_with_contract(tmp_path)
    assert _duplicate_final_snapshots(paths.feature_root / "feature-evidence.sqlite3") == "UNKNOWN"
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["identity_audit"]["duplicate_final_snapshots"] == "UNKNOWN"


@pytest.mark.parametrize("damage", ["no_table", "not_a_database"])
def test_duplicate_finals_is_unknown_on_sqlite_error(tmp_path: Path, damage: str) -> None:
    paths = _campaign_with_contract(tmp_path)
    evidence_path = paths.feature_root / "feature-evidence.sqlite3"
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    if damage == "no_table":
        with closing(sqlite3.connect(evidence_path)) as connection:
            connection.execute("CREATE TABLE unrelated(x INTEGER)")
            connection.commit()
    else:
        evidence_path.write_bytes(b"this is not a sqlite database" * 100)
    assert _duplicate_final_snapshots(evidence_path) == "UNKNOWN"
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["identity_audit"]["duplicate_final_snapshots"] == "UNKNOWN"


def test_duplicate_finals_zero_when_measured_clean(tmp_path: Path) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    evidence_path = paths.feature_root / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(evidence_path) as store:
        store.append(_snapshot(availability="AVAILABLE", identity="final"))
    assert _duplicate_final_snapshots(evidence_path) == 0


def test_duplicate_finals_still_counts_real_duplicates(tmp_path: Path) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    evidence_path = paths.feature_root / "feature-evidence.sqlite3"
    later = "2026-10-24T10:01:00.000000Z"
    with FeatureEvidenceStoreV1(evidence_path) as store:
        store.append(_snapshot(observed=later, evaluated=later, cutoff=later, identity="first"))
        store.append(_snapshot(observed=later, evaluated=later, cutoff=later, identity="second"))
    assert _duplicate_final_snapshots(evidence_path) == 1


def test_checkpoint_degrades_when_duplicate_finals_unmeasurable(tmp_path: Path, monkeypatch) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(duration_seconds=86400)
    instance.contract = {"created_at_utc": T0}
    monkeypatch.setattr(campaign_module, "build_checkpoint_v1", lambda *a, **k: {
        "checkpoint_id": "c", "recorded_at_utc": "2026-10-24T12:00:00.000000Z",
        "durable_counts": {"market_fused_snapshots": 1, "feature_snapshots_final": 1,
                           "feature_snapshots_pending": 0},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": "UNKNOWN"},
        "resource_health": {"campaign_bytes": 1, "disk_free_bytes": 10 ** 15,
                            "growth_bytes_per_hour": 0, "forecast_30d_bytes": 0},
    })
    monkeypatch.setattr(campaign_module, "_transition", lambda *a, **k: None)
    instance._checkpoint()
    assert instance._last_checkpoint_reasons == ["DUPLICATE_FINALS_UNMEASURABLE"]


def test_close_fails_closed_when_duplicate_finals_cannot_be_measured(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    final = {
        "durable_counts": {"feature_snapshots_pending": 0},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": "UNKNOWN"},
    }
    campaign._drain_pipeline = lambda **_: {}
    campaign._checkpoint = lambda **_: final
    campaign._close_pipeline = lambda **kwargs: pytest.fail("close must stop before quiesce")

    with pytest.raises(RuntimeError, match="DUPLICATE_FINALS_UNMEASURABLE"):
        campaign._run_finalization([])

    status = json.loads(paths.finalization.read_text(encoding="utf-8"))
    assert status["finalization_status"] != "COMPLETE"
    assert not (paths.root / "reports/final-cleanup.json").exists()


def test_checkpoint_detects_temporal_leakage_and_duplicate_final(tmp_path: Path) -> None:
    paths = _campaign_with_contract(tmp_path)
    evidence_path = paths.feature_root / "feature-evidence.sqlite3"
    later = "2026-10-24T10:01:00.000000Z"
    with FeatureEvidenceStoreV1(evidence_path) as store:
        store.append(_snapshot(observed=later, evaluated=later, cutoff=later, identity="first"))
        store.append(_snapshot(observed=later, evaluated=later, cutoff=later, identity="second"))
    # Simulate storage corruption bypassing the validated contract; the
    # campaign audit must still fail closed when it reads persisted rows.
    with sqlite3.connect(evidence_path) as connection:
        connection.execute("DROP TRIGGER fes_no_update")
        connection.execute(
            "UPDATE feature_evidence_snapshot_v1 SET evaluated_at_utc=?", (T0,),
        )
    checkpoint = build_checkpoint_v1(paths, started_at_utc=T0)
    assert checkpoint["temporal_audit"]["violations"] == 2
    assert checkpoint["identity_audit"]["duplicate_final_snapshots"] == 1


def test_signal_health_reads_current_nested_ledger_contract(tmp_path: Path) -> None:
    root = tmp_path / "runtime"
    _ledger(root / "ledger/shadow-decisions.sqlite3", [{
        "decision": "WATCH", "risk": "BLOCK",
        "meta": {"aggregate_score": 0.7, "decision_confidence": 0.6,
                 "decision_probability": 0.55},
    }, {
        "decision": "REJECT", "risk": "DEFER",
        "meta": {"aggregate_score": 0.3, "decision_confidence": 0.4,
                 "decision_probability": 0.45},
    }])
    health = _signal_health((root,))
    assert health["decisions"] == {"REJECT": 1, "WATCH": 1}
    assert health["risk_decisions"] == {"BLOCK": 1, "DEFER": 1}
    assert health["aggregate_score"]["count"] == 2
    assert health["confidence"]["variance"] > 0


def test_status_requires_live_pid_and_recent_durable_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    policy = CampaignPolicyV1(duration_seconds=60, cycle_interval_seconds=1,
                              checkpoint_interval_seconds=10)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=T0)
    now = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    _write(paths.manager_pid, {"pid": 123})
    _write(paths.lifecycle, {
        "schema_version": SCHEMA_VERSION, "campaign_id": paths.campaign_id,
        "sequence": 2, "state": "RUNNING", "updated_at_utc": now,
        "manager_pid": 123, "last_durable_evidence_at_utc": now,
        "last_checkpoint_id": "x", "reason_codes": [], "error": None,
    })
    monkeypatch.setattr("m3m3.campaign.prospective_calibration_campaign_v1._pid_alive", lambda pid: True)
    assert campaign_status_v1(paths)["live"] is True
    stale = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat().replace("+00:00", "Z")
    value = json.loads(paths.lifecycle.read_text(encoding="utf-8"))
    value["last_durable_evidence_at_utc"] = stale
    _write(paths.lifecycle, value)
    status = campaign_status_v1(paths)
    assert status["live"] is False
    assert "NO_RECENT_DURABLE_EVIDENCE" in status["reason_codes"]


def test_dashboard_discovers_campaign_and_uses_v6813_roots(tmp_path: Path) -> None:
    policy = CampaignPolicyV1(duration_seconds=60, cycle_interval_seconds=1,
                              checkpoint_interval_seconds=10)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=T0)
    _write(paths.lifecycle, {
        "schema_version": SCHEMA_VERSION, "campaign_id": paths.campaign_id,
        "sequence": 2, "state": "CLOSED", "updated_at_utc": T0,
        "manager_pid": None, "last_durable_evidence_at_utc": T0,
        "last_checkpoint_id": None, "reason_codes": [], "error": None,
    })
    record = next(row for row in DashboardRunIndexV1(tmp_path, now_utc=T0).records()
                  if row["run_id"] == "campaign-1")
    assert record["status"] == "CLOSED"
    dashboard = DashboardPathsV1(tmp_path, "campaign-1")
    paths.feature_root.mkdir(parents=True, exist_ok=True)
    paths.readiness_root.mkdir(parents=True, exist_ok=True)
    (paths.prospective_root("solana") / "outcomes").mkdir(parents=True, exist_ok=True)
    assert dashboard.feature_evidence == paths.feature_root
    assert dashboard.readiness == paths.readiness_root
    assert dashboard.outcome == paths.prospective_root("solana") / "outcomes"


def test_contract_contains_no_secret_material(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GMGN_API_KEY", "super-secret")
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    text = json.dumps(campaign_contract_v1(
        paths, CampaignPolicyV1(duration_seconds=60),
        created_at_utc=T0, code_head=HEAD,
    ))
    assert "super-secret" not in text
    assert "Authorization" not in text
    assert "GMGN_PRIVATE_KEY" not in text


def test_source_artifacts_are_not_opened_by_contract_or_status(tmp_path: Path) -> None:
    policy = CampaignPolicyV1(duration_seconds=60)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=T0)
    before = paths.contract.read_bytes()
    campaign_status_v1(paths)
    assert paths.contract.read_bytes() == before


@pytest.mark.skipif(sys.platform != "win32", reason="Windows process-creation flags")
def test_windows_manager_spawn_is_detached_from_start_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    captured: dict[str, object] = {}

    class Process:
        pid = 321

    def fake_popen(command: list[str], **kwargs: object) -> Process:
        captured["command"] = command
        captured.update(kwargs)
        return Process()

    monkeypatch.setattr(
        "m3m3.campaign.prospective_calibration_campaign_v1.subprocess.Popen",
        fake_popen,
    )
    assert _spawn_manager(paths) == 321
    flags = int(captured["creationflags"])
    import subprocess
    assert flags & subprocess.CREATE_NEW_PROCESS_GROUP
    assert flags & subprocess.CREATE_NO_WINDOW
    assert flags & subprocess.DETACHED_PROCESS
    assert captured["stdout"].closed is True


def test_final_sqlite_cleanup_checkpoints_owned_databases(tmp_path: Path) -> None:
    policy = CampaignPolicyV1(duration_seconds=60)
    paths = create_campaign_v1(
        "campaign-1", policy, repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    paths.market_root.mkdir(parents=True, exist_ok=True)
    database = paths.market_db
    connection = sqlite3.connect(database)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE durable(value INTEGER)")
        connection.execute("INSERT INTO durable VALUES(1)")
        connection.commit()
    finally:
        connection.close()
    campaign = ProspectiveCalibrationCampaignV1(paths, policy)
    report = campaign._final_sqlite_cleanup()
    row = report["databases"][str(database.resolve())]
    assert row["quick_check"] == "ok"
    assert row["integrity_check"] == "ok"
    assert report["residual_sidecars"] == []


def test_final_sqlite_cleanup_runs_sqlite_diagnostics_before_last_checkpoint(
    tmp_path: Path,
) -> None:
    """Report-building reads must not recreate sidecars after cleanup."""
    policy = CampaignPolicyV1(duration_seconds=60)
    paths = create_campaign_v1(
        "campaign-cleanup-order", policy, repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    feature_database = paths.feature_root / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(feature_database):
        pass
    with closing(sqlite3.connect(feature_database)) as connection:
        connection.execute("PRAGMA journal_mode=WAL")

    campaign = ProspectiveCalibrationCampaignV1(paths, policy)
    report = campaign._final_sqlite_cleanup()

    assert report["residual_sidecars"] == []
    assert not Path(f"{feature_database}-wal").exists()
    assert not Path(f"{feature_database}-shm").exists()


def test_orphaned_stopping_recovery_marks_failed_and_preserves_diagnostics(tmp_path: Path) -> None:
    paths = create_campaign_v1(
        "campaign-1", CampaignPolicyV1(duration_seconds=60), repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    campaign_module._transition(paths, "STOPPING", manager_pid=999999, reason_codes=[])
    campaign_module._finalization_transition(paths, "DRAIN_STARTED")

    result = campaign_module.recover_stopping_campaign_v1(paths)

    assert result["state"] == "FAILED"
    assert result["reason_codes"] == ["STOPPING_TIMEOUT"]
    finalization = json.loads(paths.finalization.read_text(encoding="utf-8"))
    assert finalization["finalization_status"] == "FAILED"
    diagnostic = json.loads((paths.root / "reports/finalization-failure.json").read_text(encoding="utf-8"))
    assert diagnostic["message"] == "STOPPING_TIMEOUT"


def test_finalization_phase_contract_rejects_invalid_values(tmp_path: Path) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    with pytest.raises(ValueError, match="invalid finalization transition"):
        campaign_module._finalization_transition(paths, "INVALID")


def _finalization_campaign(tmp_path: Path) -> tuple[ProspectiveCalibrationCampaignV1, CampaignPathsV1]:
    policy = CampaignPolicyV1(duration_seconds=60, finalization_timeout_seconds=60)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path,
                               code_head=HEAD, created_at_utc=T0)
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = policy
    instance.admission_profiles = {}
    instance.runtimes = {}
    return instance, paths


def test_finalization_drain_exception_never_reports_complete(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    campaign._drain_pipeline = lambda **_: (_ for _ in ()).throw(RuntimeError("drain failed"))

    with pytest.raises(RuntimeError, match="drain failed"):
        campaign._run_finalization([])

    finalization = json.loads(paths.finalization.read_text(encoding="utf-8"))
    assert finalization["finalization_phase"] == "DRAIN_STARTED"
    assert finalization["finalization_status"] == "RUNNING"


def test_replay_divergence_blocks_cleanup_and_closed(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    final = {
        "durable_counts": {"feature_snapshots_pending": 0},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
    }
    campaign._drain_pipeline = lambda **_: {}
    campaign._checkpoint = lambda **_: final
    campaign._replay = lambda *_, **__: {"solana": {"status": "DIVERGED"}}
    close_calls: list[bool] = []
    campaign._close_pipeline = lambda **kwargs: close_calls.append(kwargs["clean"])

    with pytest.raises(RuntimeError, match="REPLAY_DIVERGED"):
        campaign._run_finalization([])

    status = json.loads(paths.finalization.read_text(encoding="utf-8"))
    assert status["finalization_phase"] == "REPLAY_STARTED"
    assert close_calls == [True]
    assert not (paths.root / "reports/final-cleanup.json").exists()
    progress = json.loads((paths.root / "reports/replay-progress.json").read_text(encoding="utf-8"))
    assert progress["replay_status"] == "FAILED"


def test_immature_outcomes_do_not_block_finalization_barrier(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    final = {
        "durable_counts": {"feature_snapshots_pending": 0},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
        "outcomes": {"by_status": {"PENDING_HORIZON": 99}},
    }
    campaign._drain_pipeline = lambda **_: {}
    campaign._checkpoint = lambda **_: final
    campaign._replay = lambda *_, **__: {"solana": {"status": "MATCH"}}
    campaign._close_pipeline = lambda **_: None
    campaign._final_sqlite_cleanup = lambda **_: {"residual_sidecars": [], "open_writers": 0, "orphan_processes": []}

    campaign._run_finalization([])

    assert json.loads(paths.finalization.read_text(encoding="utf-8"))["finalization_phase"] == "FINAL_REPORT_WRITTEN"


def test_cleanup_failure_never_reaches_final_report(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    final = {
        "durable_counts": {"feature_snapshots_pending": 0},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
    }
    campaign._drain_pipeline = lambda **_: {}
    campaign._checkpoint = lambda **_: final
    campaign._replay = lambda *_, **__: {"solana": {"status": "MATCH"}}
    campaign._close_pipeline = lambda **_: None
    campaign._final_sqlite_cleanup = lambda **_: (_ for _ in ()).throw(RuntimeError("cleanup failed"))

    with pytest.raises(RuntimeError, match="cleanup failed"):
        campaign._run_finalization([])

    status = json.loads(paths.finalization.read_text(encoding="utf-8"))
    assert status["finalization_phase"] == "SQLITE_CLEANUP_STARTED"
    assert not (paths.root / "reports/final-report.json").exists()


@pytest.mark.parametrize("failure", ["FINAL_SQLITE_INTEGRITY_FAILED", "capture stop failed"])
def test_campaign_close_failures_publish_failed_lifecycle(tmp_path, monkeypatch, failure):
    paths = _campaign_with_contract(tmp_path)
    campaign = ProspectiveCalibrationCampaignV1(paths)
    _write(paths.stop_request, {"requested_at_utc": T0})
    for method in ("_start_market", "_wait_market_store", "_stop_market", "_open_pipeline"):
        monkeypatch.setattr(campaign, method, lambda: None)
    monkeypatch.setattr(campaign, "_drain_pipeline", lambda **_: {})

    checkpoint = {"checkpoint_id": "final-audit"}
    checkpoint_calls = []
    cleanup_calls = []

    def full_checkpoint(*, full_audit):
        checkpoint_calls.append(full_audit)
        campaign_module._checkpoint_integrity_history(
            checkpoint, {}, {paths.market_db.as_posix(): {
                "quick_check": "ok", "integrity_check": "row missing from index",
            }}, full_check=True, full_audit=full_audit, read_errors={},
        )
        return checkpoint

    def capture_close(*, clean_shutdown, verify_sources):
        assert verify_sources
        if clean_shutdown and failure == "capture stop failed":
            raise RuntimeError(failure)

    monkeypatch.setattr(campaign, "_checkpoint", full_checkpoint)
    monkeypatch.setattr(campaign, "_final_sqlite_cleanup", lambda **kw: cleanup_calls.append(kw["final_checkpoint"]))
    campaign.capture_workers["solana"] = FakeCaptureWorkerV1(SimpleNamespace(close=capture_close))

    assert campaign.run() == 1
    integrity_failure = failure == "FINAL_SQLITE_INTEGRITY_FAILED"
    assert checkpoint_calls == ([True] if integrity_failure else [])
    assert cleanup_calls == ([checkpoint] if integrity_failure else [])
    if integrity_failure:
        assert checkpoint["sqlite_integrity_failures"][0]["check"] == "integrity"
    lifecycle = json.loads(paths.lifecycle.read_bytes())
    finalization = json.loads(paths.finalization.read_bytes())
    assert (lifecycle["state"], lifecycle["error"]) == ("FAILED", failure)
    assert (finalization["finalization_phase"], finalization["finalization_status"]) == (
        "OUTCOME_RECONCILE_STARTED", "FAILED",
    )
    assert not (paths.root / "reports/replay.json").exists()
    assert not (paths.root / "reports/final-report.json").exists()


def test_finalization_budget_covers_measured_full_close_path_with_cleanup_reserve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The measured endurance path (about 621 s including cleanup) is bounded.

    This is an accounting test: work is represented by a deterministic clock,
    while the production phase order and budget gates remain unchanged.
    """
    policy = CampaignPolicyV1(duration_seconds=60)
    assert policy.finalization_timeout_seconds == 900.0
    paths = create_campaign_v1(
        "campaign-budget", policy, repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    campaign = object.__new__(ProspectiveCalibrationCampaignV1)
    campaign.paths = paths
    campaign.policy = policy
    campaign.admission_profiles = {}
    campaign.runtimes = {"solana": object()}
    clock = [0.0]
    cleanup_calls: list[bool] = []

    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: clock[0])

    def spend(seconds: float) -> None:
        clock[0] += seconds

    campaign._drain_pipeline = lambda **_: spend(118.0) or {}

    def checkpoint(**_) -> dict:
        spend(270.0)
        return {
            "durable_counts": {"feature_snapshots_pending": 0},
            "temporal_audit": {"violations": 0},
            "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
        }

    campaign._checkpoint = checkpoint

    class Snapshot:
        digest = "a" * 64

    def freeze():
        spend(52.0)
        return {"solana": Snapshot()}, {}

    campaign._freeze_replay_tails = freeze
    campaign._close_pipeline = lambda **_: None

    def replay(_snapshots, *, timeout_seconds: float, incremental: bool = False) -> dict:
        assert timeout_seconds == policy.replay_timeout_seconds
        spend(176.0)
        return {"solana": {"status": "MATCH"}}

    campaign._replay = replay

    def cleanup(**_) -> dict:
        cleanup_calls.append(True)
        spend(5.0)
        return {"residual_sidecars": [], "open_writers": 0, "orphan_processes": []}

    campaign._final_sqlite_cleanup = cleanup

    campaign._run_finalization([])

    assert cleanup_calls == [True]
    report = json.loads(
        (paths.root / "reports/finalization-budget.json").read_text(encoding="utf-8")
    )
    assert report["status"] == "COMPLETE"
    assert report["elapsed_seconds"] == pytest.approx(621.0)
    assert report["margin_seconds"] == pytest.approx(279.0)
    assert report["cleanup_report_reserve_seconds"] == 60.0
    assert [row["phase"] for row in report["phases"]] == [
        "DRAIN", "OUTCOME_RECONCILE", "FREEZE_AND_QUIESCE",
        "REPLAY", "SQLITE_CLEANUP", "FINAL_REPORT",
    ]
    assert all(row["status"] == "COMPLETE" for row in report["phases"])
    assert (paths.root / "reports/final-report.json").is_file()


def test_finalization_stops_capture_before_full_sweep_and_admission_freeze(tmp_path, monkeypatch):
    campaign, paths = _finalization_campaign(tmp_path)
    campaign.chains = ("solana",)
    campaign.policy = CampaignPolicyV1(duration_seconds=86400, checkpoint_interval_seconds=1800,
                                       finalization_timeout_seconds=1800)
    current = 0.0
    order = []

    def spend(stage, seconds):
        nonlocal current
        order.append(stage)
        current += seconds

    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: current)

    class Capture:
        def stop(self, *, clean, timeout_seconds):
            assert clean and timeout_seconds == 300
            spend("capture.stop", 45)

    campaign.capture_workers = {"solana": Capture()}
    campaign._drain_pipeline = lambda **_: spend("drain", 35) or {}

    def checkpoint(**_):
        spend("full_audit", 505)
        return {
            "durable_counts": {"feature_snapshots_pending": 0},
            "temporal_audit": {"violations": 0},
            "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
            "sqlite_integrity_elapsed_seconds": {"market": 103, "other_stores": 203},
        }

    campaign._checkpoint = checkpoint
    campaign._freeze_replay_tails = lambda: spend("freeze", 340) or ({}, {})
    campaign._close_pipeline = lambda **_: campaign._stop_capture_workers(clean=True)
    campaign._replay = lambda *_, **__: spend("replay", 120) or {"solana": {"status": "MATCH"}}
    campaign._final_sqlite_cleanup = lambda **_: spend("cleanup", 306) or {
        "residual_sidecars": [], "open_writers": 0, "orphan_processes": [],
    }

    # Under the old order only 20 seconds of the 900-second budget remained
    # at STOP. The captured report work requires 45 seconds in this model.
    assert 900 - (35 + 505 + 340) < 45
    campaign._run_finalization([])
    assert order == ["drain", "capture.stop", "full_audit", "freeze", "replay", "cleanup"]
    budget = json.loads((paths.root / "reports/finalization-budget.json").read_bytes())
    assert budget["phases"][1]["capture_stop"]["solana"]["elapsed_seconds"] == 45
    assert budget["phases"][2]["replay_tail_freeze_seconds"] == 340
    assert budget["cleanup_report_reserve_seconds"] == 306


def test_old_600_second_global_budget_cannot_consume_cleanup_reserve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    policy = CampaignPolicyV1(duration_seconds=60, finalization_timeout_seconds=600)
    paths = create_campaign_v1(
        "campaign-old-budget", policy, repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    campaign = object.__new__(ProspectiveCalibrationCampaignV1)
    campaign.paths = paths
    campaign.policy = policy
    campaign.admission_profiles = {}
    campaign.runtimes = {"solana": object()}
    clock = [0.0]
    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: clock[0])
    campaign._drain_pipeline = lambda **_: clock.__setitem__(0, clock[0] + 118.0) or {}

    def checkpoint(**_) -> dict:
        clock[0] += 270.0
        return {
            "durable_counts": {"feature_snapshots_pending": 0},
            "temporal_audit": {"violations": 0},
            "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
        }

    campaign._checkpoint = checkpoint

    class Snapshot:
        digest = "b" * 64

    def freeze():
        clock[0] += 52.0
        return {"solana": Snapshot()}, {}

    campaign._freeze_replay_tails = freeze
    campaign._close_pipeline = lambda **_: None

    def replay(_snapshots, *, timeout_seconds: float, incremental: bool = False) -> dict:
        # 600 - (118 + 270 + 52) - the 60 second cleanup reserve.
        assert timeout_seconds == pytest.approx(100.0)
        clock[0] += 176.0
        return {"solana": {"status": "MATCH"}}

    campaign._replay = replay
    campaign._final_sqlite_cleanup = lambda: pytest.fail("cleanup reserve was consumed")

    with pytest.raises(TimeoutError, match="STOPPING_TIMEOUT"):
        campaign._run_finalization([])

    report = json.loads(
        (paths.root / "reports/finalization-budget.json").read_text(encoding="utf-8")
    )
    assert report["status"] == "FAILED"
    assert report["error"]["phase"] == "REPLAY"
    assert report["margin_seconds"] == pytest.approx(-16.0)
    assert not (paths.root / "reports/final-report.json").exists()


@pytest.mark.parametrize("unreadable_outcomes", [False, True])
def test_final_drain_closes_admission_and_records_monotonic_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unreadable_outcomes: bool,
) -> None:
    paths = _campaign_with_contract(tmp_path)
    bridge_calls: list[str] = []

    class Bridge:
        def freeze_existing_publication_frontier(
            self, *, evaluated_at_utc: str,
        ) -> dict[str, int]:
            bridge_calls.append(evaluated_at_utc)
            return {"before_count": 0, "after_count": 0, "source_admissions": 0}

    class Runtime:
        def close(self) -> None:
            return None

        def process_cycle(self, *, now_utc: str, record_telemetry: bool,
                          ingest_source: bool,
                          canonical_drain: bool) -> dict[str, int]:
            return {
                "pending": 0, "failed": 0, "ledger_pending": 0,
                "oldest_pending_age_seconds": 0.0,
            }

    class Capture:
        def cycle(self, *, boundary_utc: str, force_dataset: bool = False) -> dict[str, int]:
            return {}

    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.bridges = {chain: Bridge() for chain in ("solana", "robinhood")}
    runtimes = {chain: Runtime() for chain in instance.bridges}
    instance.runtimes = dict(runtimes)
    instance.history_readers = {}
    instance.capture_workers = {chain: FakeCaptureWorkerV1(Capture()) for chain in instance.bridges}
    owner = threading.get_ident()
    worker_threads: list[int] = []
    def worker_session(chain, *, boundary, commands, results):
        worker_threads.append(threading.get_ident())
        instance._serve_runtime_drain_session(
            chain, runtimes[chain], boundary=boundary,
            commands=commands, results=results,
        )
    instance._worker_owned_runtime_session = worker_session
    instance._reopen_main_thread_runtimes_after_parallel_drain = lambda: None
    instance.policy = CampaignPolicyV1()
    monkeypatch.setattr(campaign_module, "utc_now", lambda: T0)
    audits = iter(({"failures": 1}, {"failures": 0}))
    monkeypatch.setattr(campaign_module, "_identity_audit", lambda _: next(audits))

    if unreadable_outcomes:
        db = paths.prospective_root("solana") / "outcomes/state/outcomes.sqlite3"
        db.parent.mkdir(parents=True)
        with closing(sqlite3.connect(db)) as connection:
            connection.executescript("CREATE TABLE outcome_observation_v1(id); DROP TABLE outcome_observation_v1;")
        with pytest.raises(sqlite3.OperationalError, match="no such table: outcome_observation_v1"):
            instance._drain_pipeline(max_cycles=3, timeout_seconds=10)
        reports = paths.root / "reports"
        progress = json.loads((reports / "drain-progress.jsonl").read_text(encoding="utf-8"))
        assert progress["nonblocking_total"] == "UNKNOWN"
        assert progress["nonblocking_by_component"]["future_outcomes"] == "UNKNOWN"
        assert json.loads((reports / "final-drain-timeout.json").read_text(encoding="utf-8"))[
            "last_progress"
        ] == progress
        return

    result = instance._drain_pipeline(max_cycles=3, timeout_seconds=10)

    assert result["admission_closed"] is True
    assert bridge_calls == [T0, T0]
    lines = (paths.root / "reports/drain-progress.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["iteration"] for line in lines] == [1, 2]
    assert result["blocking_total"] == 0
    assert worker_threads and all(value != owner for value in worker_threads)


@pytest.mark.parametrize("builds", [False, True])
def test_final_drain_waits_for_runtime_pending_and_exposes_monotonic_backlog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, builds: bool,
) -> None:
    paths = _campaign_with_contract(tmp_path)

    class Bridge:
        def freeze_existing_publication_frontier(
            self, *, evaluated_at_utc: str,
        ) -> dict[str, int]:
            return {"before_count": 0, "after_count": 0, "source_admissions": 0}

    class Runtime:
        def __init__(self) -> None:
            self.calls = 0

        def close(self) -> None:
            return None

        def process_cycle(self, *, now_utc: str, record_telemetry: bool,
                          ingest_source: bool,
                          canonical_drain: bool) -> dict[str, int]:
            self.calls += 1
            pending = 1 if self.calls == 1 else 0
            return {
                "pending": pending, "failed": 0, "ledger_pending": 0,
                "oldest_pending_age_seconds": float(pending),
            }

    class Capture:
        def __init__(self) -> None:
            self.calls = 0
            self.forced: list[bool] = []

        def cycle(self, *, boundary_utc: str, force_dataset: bool = False) -> dict[str, int]:
            self.calls += 1
            self.forced.append(force_dataset)
            return {}

    captures = {chain: Capture() for chain in ("solana", "robinhood")}
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.bridges = {chain: Bridge() for chain in captures}
    runtimes = {chain: Runtime() for chain in captures}
    instance.runtimes = dict(runtimes)
    instance.history_readers = {}
    instance.capture_workers = {chain: FakeCaptureWorkerV1(c) for chain, c in captures.items()}
    def worker_session(chain, *, boundary, commands, results):
        instance._serve_runtime_drain_session(
            chain, runtimes[chain], boundary=boundary,
            commands=commands, results=results,
        )
    instance._worker_owned_runtime_session = worker_session
    instance._reopen_main_thread_runtimes_after_parallel_drain = lambda: None
    instance.policy = CampaignPolicyV1(in_campaign_dataset_builds=builds)
    monkeypatch.setattr(campaign_module, "utc_now", lambda: T0)
    monkeypatch.setattr(campaign_module, "_identity_audit", lambda _: {"failures": 0})

    instance._drain_pipeline(max_cycles=3, timeout_seconds=10)

    progress = [json.loads(line) for line in (
        paths.root / "reports/drain-progress.jsonl"
    ).read_text(encoding="utf-8").splitlines()]
    assert [row["blocking_total"] for row in progress] == [2, 0]
    assert [row["admitted_delta"] for row in progress] == [0, 0]
    assert all(capture.calls == 1 for capture in captures.values())
    # The close forces a dataset build only when in-campaign builds are on.
    assert all(capture.forced == [builds] for capture in captures.values())


def test_recovery_marks_dead_replay_manager_failed(tmp_path: Path) -> None:
    paths = create_campaign_v1(
        "campaign-1", CampaignPolicyV1(duration_seconds=60), repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    campaign_module._transition(paths, "RUNNING", manager_pid=999999, reason_codes=[])
    campaign_module._finalization_transition(paths, "REPLAY_STARTED")

    result = campaign_module.recover_stopping_campaign_v1(paths)

    assert result["state"] == "FAILED"
    assert result["error"] == "FINALIZATION_MANAGER_EXITED"
    finalization = json.loads(paths.finalization.read_text(encoding="utf-8"))
    assert finalization["finalization_status"] == "FAILED"
    assert finalization["finalization_phase"] == "REPLAY_STARTED"


def test_replay_attempt_progress_is_durable_and_retries_preserve_prior_attempts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = create_campaign_v1(
        "campaign-1", CampaignPolicyV1(duration_seconds=60), repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(duration_seconds=60)
    roots: list[Path] = []

    def fake_replay(*, replay_root: Path, progress_callback, **kwargs):
        roots.append(replay_root)
        progress_callback({
            "replay_started_at": T0, "replay_total_entries": 2,
            "replay_processed_entries": 2, "replay_remaining_entries": 0,
            "replay_last_sequence": 1, "replay_last_entry_id": "entry-2",
            "replay_last_progress_at": T0, "replay_status": "COMPLETE",
        })
        return {"status": "MATCH"}

    monkeypatch.setattr(campaign_module, "replay_shadow_decision_runtime_v1", fake_replay)
    snapshots = {"solana": object()}
    assert instance._replay(snapshots, timeout_seconds=10)["solana"]["status"] == "MATCH"
    assert instance._replay(snapshots, timeout_seconds=10)["solana"]["status"] == "MATCH"

    progress = json.loads((paths.root / "reports/replay-progress.json").read_text(encoding="utf-8"))
    assert progress["replay_status"] == "COMPLETE"
    assert progress["replay_processed_entries"] == progress["replay_total_entries"] == 2
    assert roots[0].parent.name == "0001"
    assert roots[1].parent.name == "0002"
    assert progress["attempt"] == 2
    assert progress["replay_started_at"]


def test_replay_publication_failure_is_terminal_and_preserves_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A completed worker is not accepted when its final report cannot publish."""
    paths = create_campaign_v1(
        "campaign-1", CampaignPolicyV1(duration_seconds=60), repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(duration_seconds=60)

    def fake_replay(*, progress_callback, **kwargs):
        progress_callback({
            "replay_started_at": T0, "replay_total_entries": 1,
            "replay_processed_entries": 1, "replay_remaining_entries": 0,
            "replay_last_sequence": 1, "replay_last_entry_id": "entry-1",
            "replay_last_progress_at": T0, "replay_status": "COMPLETE",
        })
        return {"status": "MATCH"}

    original_atomic_json = campaign_module._atomic_json

    def fail_final_replay_report(path: Path, value: object) -> None:
        if path == paths.root / "reports/replay.json":
            raise OSError("publication unavailable")
        original_atomic_json(path, value)

    monkeypatch.setattr(campaign_module, "replay_shadow_decision_runtime_v1", fake_replay)
    monkeypatch.setattr(campaign_module, "_atomic_json", fail_final_replay_report)

    with pytest.raises(OSError, match="publication unavailable"):
        instance._replay({"solana": object()}, timeout_seconds=10)

    timeout = json.loads((paths.root / "reports/replay-timeout.json").read_text(encoding="utf-8"))
    assert timeout["exception_type"] == "OSError"
    assert timeout["progress"]["replay_status"] == "COMPLETE"


def test_replay_progress_retains_last_valid_progress_timestamp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = create_campaign_v1(
        "campaign-1", CampaignPolicyV1(duration_seconds=60), repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(duration_seconds=60)

    def fake_replay(*, progress_callback, **kwargs):
        progress_callback({
            "replay_started_at": T0, "replay_total_entries": 2,
            "replay_processed_entries": 1, "replay_remaining_entries": 1,
            "replay_last_sequence": 1, "replay_last_entry_id": "entry-1",
            "replay_last_progress_at": T0, "replay_status": "RUNNING",
        })
        progress_callback({
            "replay_started_at": T0, "replay_total_entries": 2,
            "replay_processed_entries": 2, "replay_remaining_entries": 0,
            "replay_last_sequence": 2, "replay_last_entry_id": "entry-1",
            "replay_last_progress_at": None, "replay_status": "COMPLETE",
        })
        return {"status": "MATCH"}

    monkeypatch.setattr(campaign_module, "replay_shadow_decision_runtime_v1", fake_replay)
    instance._replay({"solana": object()}, timeout_seconds=10)
    progress = json.loads((paths.root / "reports/replay-progress.json").read_text(encoding="utf-8"))
    assert progress["replay_last_progress_at"] == T0


def test_replay_progress_publication_is_coalesced_and_terminal_is_durable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Durable progress remains monotonic without an fsync per worker batch."""
    paths = create_campaign_v1(
        "campaign-1", CampaignPolicyV1(duration_seconds=60), repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(duration_seconds=60)
    writes: list[int] = []
    original_atomic_json = campaign_module._atomic_json

    def record_progress(path: Path, value: object) -> None:
        if path == paths.root / "reports/replay-progress.json":
            writes.append(int(value["replay_processed_entries"]))
        original_atomic_json(path, value)

    def fake_replay(*, progress_callback, **kwargs):
        for processed in (100, 499, 500, 999, 1000):
            progress_callback({
                "replay_started_at": T0, "replay_total_entries": 1000,
                "replay_processed_entries": processed,
                "replay_remaining_entries": 1000 - processed,
                "replay_last_sequence": processed,
                "replay_last_entry_id": f"entry-{processed}",
                "replay_last_progress_at": T0,
                "replay_status": "COMPLETE" if processed == 1000 else "RUNNING",
            })
        return {"status": "MATCH"}

    monkeypatch.setattr(campaign_module, "_atomic_json", record_progress)
    monkeypatch.setattr(campaign_module, "replay_shadow_decision_runtime_v1", fake_replay)
    result = instance._replay({"solana": object()}, timeout_seconds=10)

    assert result["solana"]["status"] == "MATCH"
    assert writes == [0, 500, 1000]
    progress = json.loads((paths.root / "reports/replay-progress.json").read_text())
    assert progress["replay_status"] == "COMPLETE"
    assert progress["replay_processed_entries"] == 1000


def test_two_chain_replay_workers_are_concurrent_and_thread_confined(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = create_campaign_v1(
        "campaign-1", CampaignPolicyV1(duration_seconds=60), repository_root=tmp_path,
        code_head=HEAD, created_at_utc=T0,
    )
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(duration_seconds=60)
    barrier = threading.Barrier(2, timeout=5)
    owners: dict[str, int] = {}
    roots: dict[str, Path] = {}

    def fake_replay(*, replay_root: Path, progress_callback, **kwargs):
        chain = replay_root.name
        owners[chain] = threading.get_ident()
        roots[chain] = replay_root
        barrier.wait()
        progress_callback({
            "replay_started_at": T0, "replay_total_entries": 1,
            "replay_processed_entries": 1, "replay_remaining_entries": 0,
            "replay_last_sequence": 1, "replay_last_entry_id": f"entry-{chain}",
            "replay_last_progress_at": T0, "replay_status": "COMPLETE",
        })
        return {"status": "MATCH"}

    monkeypatch.setattr(campaign_module, "replay_shadow_decision_runtime_v1", fake_replay)
    result = instance._replay(
        {"solana": object(), "robinhood": object()}, timeout_seconds=10,
    )

    assert tuple(result) == ("solana", "robinhood")
    assert owners.keys() == {"solana", "robinhood"}
    assert owners["solana"] != owners["robinhood"]
    assert roots["solana"].parent == roots["robinhood"].parent
    assert roots["solana"] != roots["robinhood"]
    progress = json.loads((paths.root / "reports/replay-progress.json").read_text(encoding="utf-8"))
    assert set(progress["chains"]) == {"solana", "robinhood"}
    assert progress["replay_processed_entries"] == progress["replay_total_entries"] == 2


def test_default_disk_budget_covers_observed_thirty_day_smoke_forecast() -> None:
    assert CampaignPolicyV1().max_disk_bytes == 150 * 1024 * 1024 * 1024


@pytest.mark.parametrize("comparison", [False, True])
def test_pipeline_uses_boundary_after_acquisition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, comparison: bool,
) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.root.mkdir(parents=True)
    paths.feature_root.mkdir(parents=True)
    boundaries: list[str] = []
    events: list[str] = []

    class Acquirer:
        gate = type("Gate", (), {"policy_digest": "gate"})()
        scheduler_stats: dict[str, int] = {}
        def acquire(self, candidates: object) -> tuple[str, ...]:
            events.append("acquire")
            return ("acquired",)

    class Evidence:
        def plan_count(self) -> int:
            return 0
        def summary_light(self) -> dict[str, int]:
            return {}
        def summary(self) -> dict[str, int]:
            return {"acquisition": {}}

    class Bridge:
        def process_cycle(self, *, evaluated_at_utc: str, receipt_clock=None) -> dict[str, int]:
            events.append("bridge")
            boundaries.append(evaluated_at_utc)
            return {}

    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.policy = CampaignPolicyV1(minimum_free_disk_bytes=0)
    instance.acquirer = Acquirer()
    instance.evidence_store = Evidence()
    instance.bridges = {chain: Bridge() for chain in ("solana", "robinhood")}
    instance.runtimes = {}
    instance.capture_workers = {}
    def boundary() -> str:
        events.append("boundary")
        return "2026-10-24T10:00:01.000000Z"
    monkeypatch.setattr(campaign_module, "utc_now", boundary)
    monkeypatch.setattr(campaign_module, "comparison_enabled_v1", lambda: comparison)

    def broken_comparison(*_args, **_kwargs):
        events.append("comparison_error")
        raise sqlite3.DatabaseError("comparison write failed")

    monkeypatch.setattr(campaign_module, "compare_campaign_v1", broken_comparison)
    instance._fused_loader = type("Loader", (), {"load": lambda self: ()})()
    result = instance._pipeline_cycle()
    assert result == {"acquired": 1, "bridges": {"solana": {}, "robinhood": {}}, "runtimes": {}, "captures": {}}
    assert boundaries == ["2026-10-24T10:00:01.000000Z"] * 2
    assert events[:4] == ["acquire", "boundary", "bridge", "bridge"]
    assert events.count("comparison_error") == int(comparison)
    assert not comparison or events[-1] == "comparison_error"
    report = paths.root / "reports/provenance-comparison.json"
    if comparison:
        assert json.loads(report.read_text(encoding="utf-8")) == {"status": "ERROR", "code": "DatabaseError"}
    else:
        assert not report.exists()


@pytest.mark.parametrize("startup", [False, True])
def test_stop_during_gmgn_pacing_enters_finalization_without_more_calls(tmp_path, monkeypatch, startup):
    from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
        EvidenceCandidateV1, LiveFeatureEvidenceAcquirerV1,
    )
    from m3m3.ingestion.gmgn.client import GMGNResponse
    from m3m3.ingestion.gmgn.evidence_provider_v1 import GMGNEvidenceProviderV1

    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    policy = CampaignPolicyV1(duration_seconds=86400, gmgn_max_requests_per_minute=60)
    paths = create_campaign_v1("pacing-stop", policy, repository_root=tmp_path, code_head=HEAD)
    manager = ProspectiveCalibrationCampaignV1(paths, policy)
    for name in ("_start_market", "_wait_market_store", "_open_pipeline", "_stop_market", "_publish_close"):
        monkeypatch.setattr(manager, name, lambda *args, **kwargs: None)
    if startup:
        monkeypatch.setattr(manager, "_open_pipeline", lambda: manager._pipeline_cycle(open_missing=True))
    monkeypatch.setattr(manager, "_checkpoint", lambda: {
        "recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": HEAD,
    })
    monkeypatch.setattr(manager, "_write_heartbeat", lambda: True)

    calls = []
    waiting = threading.Event()
    times = {}

    class Client:
        def run(self, args, **options):
            calls.append(args[1])
            assert calls == ["info"]
            return GMGNResponse({"holder_count": 3}, "", "", 0)

    def sleep(delay):
        waiting.set()
        time.sleep(delay)

    def request_stop():
        if waiting.wait(2):
            time.sleep(0.125)
            times["request"] = time.monotonic()
            _write(paths.stop_request, {"requested_at_utc": campaign_module.utc_now(), "requested_by": "CLI"})

    def begin_finalization(_reasons):
        times["finalization"] = time.monotonic()
        times["budget"] = manager._close_wait(float("inf"))
        return {}

    monkeypatch.setattr(manager, "_run_finalization", begin_finalization)
    gmgn = GMGNEvidenceProviderV1(
        client=Client(), enabled=True, min_interval_seconds=0.25,
        max_requests_per_minute=60, sleep=sleep,
    )
    observed = campaign_module.utc_now()
    candidates = tuple(
        EvidenceCandidateV1("solana", "mainnet", "1" * 31 + str(index),
                            observed, f"market:{index}", "a" * 64, {"buy_count_24h": 3})
        for index in range(1, 9)
    )
    manager._fused_loader = type("Loader", (), {"load": lambda self: candidates})()
    with FeatureEvidenceStoreV1(tmp_path / "evidence.db") as evidence, \
            SignalSourceHistoryStoreV1(tmp_path / "history.db") as history:
        manager.evidence_store = evidence
        manager.acquirer = LiveFeatureEvidenceAcquirerV1(
            evidence_store=evidence, source_history_store=history, gmgn=gmgn,
            gmgn_cycle_seconds=20, cancelled=paths.stop_request.exists,
        )
        run_acquisition = manager.acquirer.acquire

        def acquire(candidates):
            times["start"] = time.monotonic()
            result = run_acquisition(candidates)
            times["returned"] = time.monotonic()
            return result

        monkeypatch.setattr(manager.acquirer, "acquire", acquire)
        stopper = threading.Thread(target=request_stop, daemon=True)
        stopper.start()
        try:
            assert manager.run() == 0
        finally:
            stopper.join(2)

    assert calls == ["info"]
    assert getattr(manager, "_startup_interrupted", False) == startup
    assert times["finalization"] - times["request"] < 1
    assert times["budget"] > policy.finalization_timeout_seconds - 1
    print(
        f"paced acquisition returned in {times['returned'] - times['start']:.3f}s, "
        f"stop to acquisition return {times['returned'] - times['request']:.3f}s, "
        f"stop to finalization {times['finalization'] - times['request']:.3f}s, "
        f"C5 budget remaining {times['budget']:.3f}s",
    )


def test_checkpoint_drain_uses_fixed_cutoff_without_acquisition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.root.mkdir(parents=True)
    bridge_boundaries: list[str] = []
    downstream_boundaries: list[str] = []

    class Bridge:
        def pinned_cycle(self):
            return nullcontext(self.process_cycle)

        def process_cycle(self, *, evaluated_at_utc: str, should_yield=None) -> dict[str, int]:
            bridge_boundaries.append(evaluated_at_utc)
            return {}

    class Runtime:
        def process_cycle(self, *, now_utc: str, should_yield=None) -> dict[str, int]:
            downstream_boundaries.append(now_utc)
            return {}

    class Capture:
        def cycle(self, *, boundary_utc: str) -> dict[str, int]:
            downstream_boundaries.append(boundary_utc)
            return {}

    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.bridges = {chain: Bridge() for chain in ("solana", "robinhood")}
    instance.runtimes = {chain: Runtime() for chain in ("solana", "robinhood")}
    instance.capture_workers = {
        chain: FakeCaptureWorkerV1(Capture()) for chain in ("solana", "robinhood")}
    identities = iter(({"failures": 1}, {"failures": 0}))
    monkeypatch.setattr(campaign_module, "utc_now", lambda: "2026-10-24T10:00:00.000000Z")
    monkeypatch.setattr(campaign_module, "_identity_audit", lambda _, **__: next(identities))
    result = instance._drain_checkpoint(max_cycles=3, timeout_seconds=10)
    assert result["cycle"] == 2
    assert result["identity"]["failures"] == 0
    assert bridge_boundaries == ["2026-10-24T10:00:00.000000Z"] * 2
    assert set(downstream_boundaries) == {"2026-10-24T10:00:00.000000Z"}


def test_checkpoint_drain_yields_inside_round_and_leaves_remainder(tmp_path, monkeypatch):
    current = 0.0
    work = {"solana": [1, 2, 3], "robinhood": [4, 5, 6]}
    ledger = {chain: [] for chain in work}
    audit_calls = []

    class Bridge:
        def pinned_cycle(self):
            return nullcontext(self.process_cycle)

        def process_cycle(self, **_):
            return {}

    class Runtime:
        def __init__(self, chain):
            self.chain = chain

        def process_cycle(self, *, now_utc, should_yield):
            nonlocal current
            while work[self.chain]:
                if should_yield():
                    return {"deadline_reached": True}
                ledger[self.chain].append(work[self.chain].pop(0))
                current += 1
            return {}

    class Capture:
        def cycle(self, **_):
            return {}

    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = CampaignPathsV1.create("campaign-1", tmp_path)
    instance.bridges = {chain: Bridge() for chain in work}
    instance.runtimes = {chain: Runtime(chain) for chain in work}
    instance.capture_workers = {chain: FakeCaptureWorkerV1(Capture()) for chain in work}
    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: current)
    monkeypatch.setattr(campaign_module, "_identity_audit", lambda *_args, **_kw: audit_calls.append(True) or {"failures": 0})
    deferred = instance._drain_checkpoint(timeout_seconds=2)
    assert deferred["status"] == "DEFERRED"
    assert deferred["stage"] == "drain.runtime.solana"
    assert current == 2
    assert ledger == {"solana": [1, 2], "robinhood": []}
    assert audit_calls == []
    assert instance._drain_checkpoint(timeout_seconds=10)["identity"]["failures"] == 0
    assert ledger == {"solana": [1, 2, 3], "robinhood": [4, 5, 6]}


def test_checkpoint_drain_does_not_reclose_a_frontier_at_the_same_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression for a RUNNING checkpoint chronology failure.

    The first downstream pass can legitimately leave an identity audit open.
    Retrying that pass must not invoke the bridge again with the fixed
    checkpoint timestamp, because its durable publication frontier is already
    closed.
    """
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.root.mkdir(parents=True)

    class Bridge:
        def __init__(self) -> None:
            self.calls = 0

        def pinned_cycle(self):
            return nullcontext(self.process_cycle)

        def process_cycle(self, *, evaluated_at_utc: str, should_yield=None) -> dict[str, int]:
            self.calls += 1
            if self.calls > 1:
                raise AssertionError("frontier was reclosed at the same boundary")
            return {}

    class Runtime:
        def process_cycle(self, *, now_utc: str, should_yield=None) -> dict[str, int]:
            return {}

    class Capture:
        def cycle(self, *, boundary_utc: str) -> dict[str, int]:
            return {}

    bridges = {chain: Bridge() for chain in ("solana", "robinhood")}
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.bridges = bridges
    instance.runtimes = {chain: Runtime() for chain in bridges}
    instance.capture_workers = {chain: FakeCaptureWorkerV1(Capture()) for chain in bridges}
    identities = iter(({"failures": 1}, {"failures": 0}))
    monkeypatch.setattr(campaign_module, "utc_now", lambda: "2026-10-24T10:00:00.000000Z")
    monkeypatch.setattr(campaign_module, "_identity_audit", lambda _, **__: next(identities))

    assert instance._drain_checkpoint(max_cycles=3, timeout_seconds=10)["cycle"] == 2
    assert all(bridge.calls == 1 for bridge in bridges.values())


def test_identity_audit_excludes_explicitly_post_t_unsafe_evidence_only(tmp_path: Path) -> None:
    """Unsafe evidence remains audited, but cannot require a decision lineage."""
    paths = _campaign_with_contract(tmp_path)
    paths.feature_root.mkdir(parents=True)
    evidence = FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3")
    safe = _snapshot(identity="safe-source", acquisition="a" * 64)
    unsafe = _snapshot(
        component="developer", identity="unsafe-source", acquisition="b" * 64,
        availability="PARTIAL", reason_codes=("POST_T_UNSAFE", "NOT_SAFE_FOR_DECISION_AT_T"),
    )
    evidence.append(safe)
    evidence.append(unsafe)
    evidence.close()
    append_kwargs = {
        "component": safe.component_name, "chain": safe.chain, "network": safe.network,
        "token_address": safe.token_address, "observed_at_utc": safe.observed_at_utc,
        "persisted_at_utc": safe.materialized_at_utc, "source_name": safe.source,
        "source_version": safe.schema_version, "source_identity": safe.snapshot_id,
        "payload": {"ok": True},
    }
    for path in (
        paths.feature_root / "source-history.sqlite3",
        paths.intake_root("solana") / "source-history.sqlite3",
    ):
        history = SignalSourceHistoryStoreV1(path)
        history.append(**append_kwargs)
        history.close()

    audit = campaign_module._identity_audit(paths)
    assert audit["feature_snapshot_to_source_history_missing"] == 0
    assert audit["failures"] == 0


def _status(state: str, live: bool = False) -> dict[str, object]:
    return {"state": state, "live": live}


def test_resume_refuses_failed_closed_live_and_classified_runs(tmp_path: Path) -> None:
    paths = CampaignPathsV1.create("campaign-1", tmp_path)
    paths.root.mkdir(parents=True)
    with pytest.raises(ValueError, match="already live"):
        campaign_module.assert_resumable_v1(paths, _status("RUNNING", live=True))
    with pytest.raises(ValueError, match="closed campaigns"):
        campaign_module.assert_resumable_v1(paths, _status("CLOSED"))
    with pytest.raises(ValueError, match="failed campaigns cannot be resumed"):
        campaign_module.assert_resumable_v1(paths, _status("FAILED"))
    # A crashed manager leaves RUNNING behind; it stays resumable until classified.
    campaign_module.assert_resumable_v1(paths, _status("RUNNING"))
    for verdict in ("INVALID", "aborted"):
        paths.classification.write_text(json.dumps({"classification": verdict}), encoding="utf-8")
        with pytest.raises(ValueError, match="cannot be resumed"):
            campaign_module.assert_resumable_v1(paths, _status("RUNNING"))
    paths.classification.write_text("{not json", encoding="utf-8")
    with pytest.raises(ValueError, match="unreadable"):
        campaign_module.assert_resumable_v1(paths, _status("RUNNING"))
    paths.classification.write_text(json.dumps({"classification": "VALID"}), encoding="utf-8")
    campaign_module.assert_resumable_v1(paths, _status("STOPPING"))


def test_solana_rpc_endpoint_is_configurable_and_never_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SOLANA_RPC_URL", raising=False)
    assert campaign_module.solana_rpc_endpoint_v1() == (None, "public_default")
    monkeypatch.setenv("SOLANA_RPC_URL", "  ")
    assert campaign_module.solana_rpc_endpoint_v1() == (None, "public_default")
    secret = "https://rpc.example.invalid/?api-key=SECRET"
    monkeypatch.setenv("SOLANA_RPC_URL", f" {secret} ")
    endpoint, kind = campaign_module.solana_rpc_endpoint_v1()
    assert endpoint == secret and kind == "custom" and "SECRET" not in kind


def _rolling_workspace(paths: CampaignPathsV1, chain: str, rows: int) -> Path:
    ledger = paths.replay_root / "rolling" / chain / "ledger/shadow-decisions.sqlite3"
    ledger.parent.mkdir(parents=True)
    connection = sqlite3.connect(ledger)
    connection.execute("CREATE TABLE shadow_decision_ledger_v1(sequence INTEGER PRIMARY KEY, entry_hash TEXT)")
    connection.executemany("INSERT INTO shadow_decision_ledger_v1 VALUES(?,?)", [(index, f"h{index}") for index in range(1, rows + 1)])
    connection.commit(); connection.close()
    return ledger.parent.parent


def test_rolling_replay_keeps_a_consistent_workspace(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    root = _rolling_workspace(paths, "solana", 3)
    state = {"chains": {"solana": {"verified_sequence": 3, "segments": 2, "head_entry_hash": "h3"}}}
    assert campaign._rolling_record(state, "solana")["verified_sequence"] == 3
    assert root.exists()


def test_rolling_replay_sets_aside_a_partial_workspace(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    root = _rolling_workspace(paths, "solana", 5)
    state = {"chains": {"solana": {"verified_sequence": 3, "segments": 2, "head_entry_hash": "h"}}}
    record = campaign._rolling_record(state, "solana")
    assert record["verified_sequence"] == 0 and record["restart_reason"] == "WORKSPACE_PREFIX_MISMATCH"
    assert not root.exists()
    assert [path.name.startswith("solana-set-aside-") for path in root.parent.iterdir()] == [True]


@pytest.mark.parametrize("duration,interval,refused", [
    (86400, 86400, True), (7200, 86400, True), (86400, 1800, False), (3600, 300, False),
])
def test_start_refuses_checkpoint_interval_not_below_duration(duration, interval, refused) -> None:
    policy = CampaignPolicyV1(duration_seconds=duration, checkpoint_interval_seconds=interval)
    error = campaign_module.rolling_replay_cadence_error_v1(policy)
    assert (error is not None) is refused
    if refused:
        assert "--checkpoint-interval" in error


def test_start_command_exits_before_creating_a_campaign(tmp_path, monkeypatch, capsys) -> None:
    created = []
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign_module, "create_campaign_v1", lambda *a, **k: created.append(a))
    code = campaign_module.main(["start", "--campaign-id", "campaign-1", "--duration-seconds", "7200"])
    assert code == 2 and created == []
    assert "CHECKPOINT_INTERVAL_NOT_BELOW_DURATION" in capsys.readouterr().err


def test_start_rejects_invalid_gmgn_budget_before_creating_a_campaign(tmp_path, monkeypatch, capsys):
    from m3m3.campaign.local_settings_v1 import LocalSettingsStoreV1

    settings = LocalSettingsStoreV1(tmp_path).settings_path
    settings.parent.mkdir(parents=True)
    settings.write_text('{"campaign":{"gmgn_max_requests_per_minute":121}}', encoding="utf-8")
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    assert campaign_module.main(["start", "--campaign-id", "invalid-budget"]) == 2
    assert json.loads(capsys.readouterr().err)["message"] == "GMGN request budget must be 1..120 per minute"
    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize("seconds", ["29.99", "10800.01", "nan", "inf"])
def test_start_rejects_out_of_range_finalization_timeout(tmp_path, monkeypatch, seconds):
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)

    with pytest.raises(ValueError, match="finalization timeout outside bounded range"):
        campaign_module.main(["start", "--finalization-timeout-seconds", seconds])

    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize("seconds", ["30", "1800.5", "10800"])
def test_finalization_timeout_cli_freezes_the_budget_on_resume(tmp_path, monkeypatch, seconds):
    monkeypatch.setattr(campaign_module, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign_module, "_git_head", lambda: HEAD)
    monkeypatch.setattr(ProspectiveCalibrationCampaignV1, "run", lambda self: 0)
    campaign_id = "frozen-close-budget"
    option = "--finalization-timeout-seconds"

    assert campaign_module.main([
        "start", "--campaign-id", campaign_id, "--foreground", option, seconds,
    ]) == 0
    paths = CampaignPathsV1.create(campaign_id, tmp_path)
    original = paths.contract.read_bytes()
    assert json.loads(original)["policy"]["finalization_timeout_seconds"] == float(seconds)
    resumed_timeouts = []

    def spawn(resumed_paths):
        manager = ProspectiveCalibrationCampaignV1(resumed_paths)
        resumed_timeouts.append(manager.policy.finalization_timeout_seconds)
        return 123

    monkeypatch.setattr(campaign_module, "_spawn_manager", spawn)
    monkeypatch.setattr(campaign_module, "_wait_for_state", lambda *_: {"state": "RUNNING"})
    for command in ("resume", "resume-close"):
        with pytest.raises(SystemExit) as exc:
            campaign_module.main([command, "--campaign-id", campaign_id, option, "60"])
        assert exc.value.code == 2
    assert resumed_timeouts == []
    assert campaign_module.main(["resume", "--campaign-id", campaign_id]) == 0
    assert resumed_timeouts == [float(seconds)]
    assert paths.contract.read_bytes() == original


def test_finalization_timeout_requires_a_number():
    with pytest.raises(SystemExit) as exc:
        campaign_module.main(["start", "--finalization-timeout-seconds", "soon"])
    assert exc.value.code == 2


def test_rolling_replay_sets_aside_a_workspace_with_another_head(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    root = _rolling_workspace(paths, "solana", 3)
    state = {"chains": {"solana": {"verified_sequence": 3, "segments": 2, "head_entry_hash": "other", "timeouts": 1}}}
    record = campaign._rolling_record(state, "solana")
    assert record["restart_reason"] == "WORKSPACE_HEAD_MISMATCH" and record["timeouts"] == 1
    assert not root.exists()


def test_rolling_replay_timeout_is_recorded_and_degrades_the_lifecycle(tmp_path: Path, monkeypatch) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    campaign.runtimes = {"solana": object()}
    campaign._last_checkpoint_reasons = []

    class Snapshot:
        triggers = ("t",)

    monkeypatch.setattr(campaign_module, "snapshot_shadow_decision_segment_for_replay_v1", lambda *a, **k: (Snapshot(), 7))

    def timeout(**_):
        raise TimeoutError("REPLAY_TIMEOUT")

    monkeypatch.setattr(campaign_module, "replay_shadow_decision_runtime_v1", timeout)
    state = campaign._rolling_replay()
    record = state["chains"]["solana"]
    assert record["last_status"] == "TIMEOUT" and record["timeouts"] == 1
    assert state["events"][-1]["code"] == "ROLLING_REPLAY_TIMEOUT"
    lifecycle = json.loads(paths.lifecycle.read_text(encoding="utf-8"))
    assert lifecycle["state"] == "DEGRADED" and "ROLLING_REPLAY_TIMEOUT" in lifecycle["reason_codes"]


@pytest.mark.parametrize("alert", [None, "REFERENCE_WORKER_FAILED", "MARKET_ORIGINALS_SYSTEMATIC_REJECTION"])
def test_main_loop_keeps_persistent_checkpoint_reasons_between_checkpoints(tmp_path: Path, monkeypatch, alert) -> None:
    now = datetime.fromisoformat(T0)

    def pipeline_cycle() -> None:
        nonlocal now
        now += timedelta(milliseconds=100)
        if alert == "REFERENCE_WORKER_FAILED":
            campaign._reference_start_error = "failed between checkpoints"
        elif alert:
            marker = paths.root / campaign_module.ORIGINALS_REJECTION_MARKER
            marker.parent.mkdir(exist_ok=True)
            marker.touch()

    monkeypatch.setattr(campaign_module, "utc_now", lambda: now.isoformat(timespec="microseconds"))
    monkeypatch.setattr(campaign_module.time, "sleep", lambda _: None)
    policy = CampaignPolicyV1(duration_seconds=1.5, cycle_interval_seconds=0.1, checkpoint_interval_seconds=1,
                              reference_scheduler="v2" if alert else "v1", capture_market_originals=bool(alert))
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD)
    campaign = ProspectiveCalibrationCampaignV1(paths, policy)
    transitions: list[tuple[str, list[str]]] = []
    real_transition = campaign_module._transition

    def record(paths_, state, **changes):
        transitions.append((state, list(changes.get("reason_codes", []))))
        return real_transition(paths_, state, **changes)

    def checkpoint(**_) -> dict:
        campaign._last_checkpoint_reasons = []
        return {"recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": "c" * 64}

    def rolling() -> dict:
        # A timed-out segment, as _rolling_replay records it.
        campaign._last_checkpoint_reasons = ["ROLLING_REPLAY_TIMEOUT"]
        return {}

    monkeypatch.setattr(campaign_module, "_transition", record)
    monkeypatch.setattr(campaign_module, "_table_count", lambda *a, **k: 5)
    for name in ("_start_market", "_wait_market_store", "_open_pipeline",
                 "_drain_checkpoint", "_stop_market", "_close_pipeline"):
        monkeypatch.setattr(campaign, name, lambda *a, **k: None)
    campaign._pipeline_cycle = pipeline_cycle
    campaign._checkpoint = checkpoint
    campaign._rolling_replay = rolling
    campaign._run_finalization = lambda reasons: {"recorded_at_utc": campaign_module.utc_now(), "checkpoint_id": "c" * 64}
    monkeypatch.setattr(campaign_module, "_finalization_transition", lambda *a, **k: None)

    assert campaign.run() == 0
    cycle_states = [row for row in transitions if row[0] in {"RUNNING", "DEGRADED"}]
    if alert:
        # Read the actual transition, before status can overlay any marker.
        assert cycle_states[0] == ("DEGRADED", [alert]), transitions
        assert ("DEGRADED", sorted([alert, "ROLLING_REPLAY_TIMEOUT"])) in cycle_states
        return
    after_timeout = cycle_states[cycle_states.index(("DEGRADED", ["ROLLING_REPLAY_TIMEOUT"])):] if ("DEGRADED", ["ROLLING_REPLAY_TIMEOUT"]) in cycle_states else []
    assert after_timeout, transitions
    assert all(row == ("DEGRADED", ["ROLLING_REPLAY_TIMEOUT"]) for row in after_timeout), after_timeout


def test_legacy_checkpoint_cycle_shares_pipeline_deadline_and_retries_unpublished_request(tmp_path, monkeypatch):
    now = datetime.fromisoformat(T0)
    wall = 100.0
    events = []
    policy = CampaignPolicyV1(duration_seconds=60, checkpoint_interval_seconds=10)
    paths = create_campaign_v1("campaign-1", policy, repository_root=tmp_path, code_head=HEAD)
    campaign = ProspectiveCalibrationCampaignV1(paths, policy)
    monkeypatch.setattr(campaign_module, "utc_now", lambda: now.isoformat())
    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: wall)
    for name in ("_start_market", "_wait_market_store", "_open_pipeline", "_stop_market"):
        monkeypatch.setattr(campaign, name, lambda: None)
    monkeypatch.setattr(campaign, "_write_heartbeat", lambda: None)
    monkeypatch.setattr(campaign, "_publish_close", lambda *_: None)
    monkeypatch.setattr(campaign, "_run_finalization", lambda _: {})
    checkpoint = {"recorded_at_utc": T0, "checkpoint_id": "c" * 64}

    class Worker:
        def hold(self, **_):
            events.append("hold")

        def resume(self, **_):
            events.append("resume")

    campaign.capture_workers = {"solana": Worker()}

    def pipeline():
        nonlocal wall, now
        wall += 40
        now += timedelta(seconds=1)
        campaign_module._atomic_json(paths.checkpoint_request, {})

    def drain(*, timeout_seconds=60):
        nonlocal wall
        events.append(("drain", timeout_seconds))
        wall += 6
        return {"status": "DEFERRED"}

    def build(**_):
        events.append("publish")
        return checkpoint

    monkeypatch.setattr(campaign, "_pipeline_cycle", pipeline)
    monkeypatch.setattr(campaign, "_drain_checkpoint", drain)
    monkeypatch.setattr(campaign, "_checkpoint", build)
    monkeypatch.setattr(campaign, "_refresh_full_evidence_report", lambda: events.append("report"))
    monkeypatch.setattr(campaign, "_rolling_replay", lambda: events.append("replay"))
    monkeypatch.setattr(campaign, "_wait_for_pipeline_cycle", lambda _: paths.stop_request.touch())

    assert campaign.run() == 0
    assert events == ["hold", "publish", "resume", ("drain", 6.0), "resume"]
    assert paths.checkpoint_request.is_file()


def test_provenance_checkpoint_has_a_fresh_46_second_slice_and_prioritizes_rolling_replay(tmp_path, monkeypatch):
    policy = CampaignPolicyV1(duration_seconds=60, checkpoint_interval_seconds=10)
    monkeypatch.setattr(campaign_module, "_git_head", lambda: HEAD)
    paths = create_campaign_v1(
        "campaign-1", policy, repository_root=tmp_path, code_head=HEAD, created_at_utc=T0,
        evidence_provenance_version=campaign_module.EVIDENCE_PROVENANCE_VERSION_V1,
    )
    instance = ProspectiveCalibrationCampaignV1(paths)
    current = 150.0  # The pipeline used 50 seconds before this checkpoint started.
    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: current)
    checkpoint = {"checkpoint_id": "c" * 64, "recorded_at_utc": T0}

    def drain(*, timeout_seconds=None):
        nonlocal current
        assert campaign_module._checkpoint_time_left() == 46.0
        assert timeout_seconds == 10.0
        current += timeout_seconds
        return {"status": "READY"}

    def replay():
        nonlocal current
        assert campaign_module._checkpoint_time_left() == 36.0
        current += 36.0

    monkeypatch.setattr(instance, "_drain_checkpoint", drain)
    monkeypatch.setattr(instance, "_checkpoint", lambda: checkpoint)
    monkeypatch.setattr(instance, "_refresh_full_evidence_report", lambda: pytest.fail("checkpoint work slice exhausted"))
    monkeypatch.setattr(instance, "_rolling_replay", replay)

    assert instance._live_checkpoint(100.0, full_audit=False) == (checkpoint, {"status": "READY"})
    assert current == 196.0
    assert campaign_module._checkpoint_time_left() is None


@pytest.mark.parametrize("elapsed", [3.0, 4.0], ids=["time-remains", "slice-spent"])
def test_pipeline_runs_optional_provenance_prefix_only_with_time_remaining(tmp_path, monkeypatch, elapsed):
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = CampaignPathsV1.create("campaign-1", tmp_path)
    instance.policy = CampaignPolicyV1(cycle_interval_seconds=4.0)
    instance.strict_evidence = True
    instance.capture_workers = {}
    instance.chains = ("solana",)
    instance.bridges = {"solana": SimpleNamespace(process_cycle=lambda **_: {})}
    instance.runtimes = {}
    instance.evidence_store = object()
    instance._fused_loader = SimpleNamespace(load=lambda: ())
    instance._write_evidence_report = lambda **_: None
    instance._write_admitted_watch_report = lambda: None
    current = 100.0

    def acquire(_):
        nonlocal current
        current += elapsed
        return ()

    instance.acquirer = SimpleNamespace(acquire=acquire)
    monkeypatch.setattr(campaign_module.time, "monotonic", lambda: current)
    monkeypatch.setattr(campaign_module, "utc_now", lambda: T0)
    prefix_calls = []
    prefix = {"status": "MATCH"}

    def audit(paths, *, work_until):
        prefix_calls.append((paths, work_until))
        return prefix

    monkeypatch.setattr(campaign_module, "_strict_identity_checkpoint", audit)
    result = instance._pipeline_cycle()
    if elapsed < 4.0:
        assert prefix_calls == [(instance.paths, 104.0)]
        assert result["evidence_prefix"] == prefix
    else:
        assert prefix_calls == []
        assert "evidence_prefix" not in result


def test_close_head_mismatch_rewrites_replay_report_as_diverged(tmp_path: Path) -> None:
    campaign, paths = _finalization_campaign(tmp_path)
    final = {
        "durable_counts": {"feature_snapshots_pending": 0},
        "temporal_audit": {"violations": 0},
        "identity_audit": {"failures": 0, "duplicate_final_snapshots": 0},
    }
    campaign._drain_pipeline = lambda **_: {}
    campaign._checkpoint = lambda **_: final
    campaign._close_pipeline = lambda **_: None
    class Snapshot:
        digest = "d" * 64

    campaign._freeze_replay_tails = lambda: ({"solana": Snapshot()}, {"solana": {"sequence": 9, "entry_hash": "source"}})

    def replay(_snapshots, **_):
        value = {"status": "MATCH", "head_sequence": 9, "head_entry_hash": "replayed"}
        campaign_module._atomic_json(paths.root / "reports/replay.json", {"status": "MATCH", "chains": {"solana": dict(value)}})
        return {"solana": value}

    campaign._replay = replay
    with pytest.raises(RuntimeError, match="REPLAY_DIVERGED"):
        campaign._run_finalization([])
    report = json.loads((paths.root / "reports/replay.json").read_text(encoding="utf-8"))
    assert report["status"] == "DIVERGED" and report["chains"]["solana"]["head_mismatch"] is True
