from __future__ import annotations

from dataclasses import replace
import json
import sqlite3
import threading
import time
from types import SimpleNamespace

import pytest

from m3m3.campaign.prospective_calibration_campaign_v1 import _sqlite_integrity
from m3m3.dashboard.read_model_v1 import _connect_read_only
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
from m3m3.events.feature_evidence_v1 import FeatureEvidenceSnapshotV1
from m3m3.storage.feature_evidence_v1 import (
    FEATURE_EVIDENCE_BUSY_TIMEOUT_MS,
    FeatureEvidenceLockErrorV1,
    FeatureEvidenceStoreV1,
    acquisition_history_parent_v1,
)


def _append_plan(store: FeatureEvidenceStoreV1, ordinal: int) -> str:
    identity = f"acquisition-{ordinal:06d}"
    return store.append_plan(
        acquisition_id=identity,
        created_at_utc=f"2026-10-31T02:10:{ordinal % 60:02d}Z",
        trigger_reason="SQLITE_CONTENTION_TEST",
        queue_ordinal=ordinal,
        policy_digest="policy-v1",
        plan={"acquisition_id": identity, "ordinal": ordinal},
    )


def _hold_read_transaction(path, ready: threading.Event, release: threading.Event) -> None:
    connection = _connect_read_only(path)
    assert connection is not None
    try:
        assert connection.execute("PRAGMA query_only").fetchone()[0] == 1
        connection.execute("BEGIN")
        connection.execute(
            "SELECT COUNT(*) FROM feature_evidence_acquisition_plan_v1"
        ).fetchone()
        ready.set()
        assert release.wait(10.0)
        connection.execute("ROLLBACK")
    finally:
        connection.close()


def test_first_history_parent_lookup_is_bounded_across_reused_finals(tmp_path):
    path = tmp_path / "feature-evidence.sqlite3"
    observed = "2026-10-31T02:10:00Z"
    first = FeatureEvidenceSnapshotV1(
        component_name="activity", chain="solana", network="mainnet", token_address="MintAbC",
        evaluated_at_utc=observed, observed_at_utc=observed, materialized_at_utc=observed, source_cutoff_utc=observed,
        source="canonical_fused_activity", provider="fixture", source_identity="final-1",
        availability="AVAILABLE", quality=1, acquisition_id="plan-1",
    )
    record = SimpleNamespace(record_id="history-1", component=first.component_name, chain=first.chain,
                             network=first.network, token_address=first.token_address,
                             observed_at_utc=first.observed_at_utc,
                             source_name=first.source, payload={})

    def append(store, final, market_id, ordinal):
        store.append_plan(acquisition_id=final.acquisition_id, created_at_utc=observed, trigger_reason="fixture",
                          queue_ordinal=ordinal, policy_digest="policy-v1",
                          plan={"candidate": {"source_identity": market_id}})
        store.append(final, history_record_id=record.record_id)

    def lookup_steps(db):
        acquisition_history_parent_v1(db, record)  # Prepare the statements before counting VM work.
        steps = 0

        def count_step():
            nonlocal steps
            steps += 1
            return 0

        db.set_progress_handler(count_step, 1)
        try:
            parent = acquisition_history_parent_v1(db, record)
        finally:
            db.set_progress_handler(None, 0)
        assert dict(parent) == {"evaluated_at_utc": first.evaluated_at_utc, "market_id": "market-1"}
        return steps

    with FeatureEvidenceStoreV1(path) as store:
        assert acquisition_history_parent_v1(store._connection, record) is None
        append(store, first, "market-1", 1)
        counts = {1: lookup_steps(store._connection)}
        for ordinal in range(2, 1025):
            final = replace(first, snapshot_id="", acquisition_id=f"plan-{ordinal}",
                            source_identity=f"final-{ordinal}", evaluated_at_utc="2026-10-31T02:11:00Z")
            append(store, final, f"market-{ordinal}", ordinal)
            if ordinal in (64, 1024):
                counts[ordinal] = lookup_steps(store._connection)
    print(f"First-parent SQLite VM instructions by binding count: {counts}")
    # Allow small differences in SQLite's instruction accounting while rejecting a growing scan.
    assert max(counts.values()) - min(counts.values()) <= 8


def test_existing_history_bindings_receive_snapshot_positions_on_open(tmp_path):
    path = tmp_path / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(path) as store, store._connection as db:
        db.execute("""CREATE TABLE feature_evidence_history_binding_v1(
            snapshot_id TEXT PRIMARY KEY, record_id TEXT NOT NULL)""")
        for snapshot in ("snapshot-z", "snapshot-a"):
            db.execute("""INSERT INTO feature_evidence_snapshot_v1 VALUES(
                ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (snapshot, "plan", "activity", "solana", "mainnet", "MintAbC", "", "", "", "", "fixture",
                 "fixture", snapshot, "AVAILABLE", 1, '{}', "v1"))
            db.execute("INSERT INTO feature_evidence_history_binding_v1 VALUES(?, 'history-1')", (snapshot,))
    for _ in range(2):
        with FeatureEvidenceStoreV1(path) as store:
            assert [tuple(row) for row in store._connection.execute(
                "SELECT snapshot_id,snapshot_position FROM feature_evidence_history_binding_v1 ORDER BY snapshot_position",
            )] == [("snapshot-z", 1), ("snapshot-a", 2)]


def test_feature_store_has_explicit_bounded_wal_contract(tmp_path) -> None:
    path = tmp_path / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(path) as store:
        assert store._connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert store._connection.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert (
            store._connection.execute("PRAGMA busy_timeout").fetchone()[0]
            == FEATURE_EVIDENCE_BUSY_TIMEOUT_MS
        )
        assert store._connection.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        assert store._connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert not path.with_name(path.name + "-wal").exists()
    assert not path.with_name(path.name + "-shm").exists()


def test_read_only_dashboard_transaction_does_not_block_append_plan(tmp_path) -> None:
    path = tmp_path / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(path) as store:
        ready = threading.Event()
        release = threading.Event()
        reader = threading.Thread(
            target=_hold_read_transaction,
            args=(path, ready, release),
            name="dashboard-read-only",
        )
        reader.start()
        assert ready.wait(5.0)
        started = time.monotonic()
        try:
            _append_plan(store, 1)
        finally:
            release.set()
            reader.join(5.0)
        assert not reader.is_alive()
        assert time.monotonic() - started < 1.0
        assert len(store.plans()) == 1


def test_one_hundred_read_contention_cycles_preserve_exact_identities(tmp_path) -> None:
    path = tmp_path / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(path) as store:
        for ordinal in range(100):
            ready = threading.Event()
            release = threading.Event()
            reader = threading.Thread(
                target=_hold_read_transaction,
                args=(path, ready, release),
                name=f"read-model-cycle-{ordinal:03d}",
            )
            reader.start()
            assert ready.wait(5.0)
            try:
                first = _append_plan(store, ordinal)
                second = _append_plan(store, ordinal)
                assert first == second
            finally:
                release.set()
                reader.join(5.0)
            assert not reader.is_alive()

        plans = store.plans()
        assert len(plans) == 100
        assert len({row["acquisition_id"] for row in plans}) == 100
        assert [row["queue_ordinal"] for row in plans] == list(range(100))
        assert store._connection.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        assert store._connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"

    assert not path.with_name(path.name + "-wal").exists()
    assert not path.with_name(path.name + "-shm").exists()


def test_real_dashboard_and_checkpoint_readers_coexist_with_writer(tmp_path) -> None:
    run_id = "sqlite-contention-smoke"
    path = (
        tmp_path / "data/shadow/feature_evidence/v6_8_13"
        / run_id / "feature-evidence.sqlite3"
    )
    stop = threading.Event()
    dashboard_ready = threading.Event()
    checkpoint_ready = threading.Event()
    errors: list[BaseException] = []
    counts = {"dashboard": 0, "checkpoint": 0}

    with FeatureEvidenceStoreV1(path) as store:
        model = DashboardReadModelV1(tmp_path, run_id)

        def dashboard_reader() -> None:
            try:
                while not stop.is_set():
                    payload = model.providers()
                    assert payload["evidence_queue"]["pending"] == 0
                    counts["dashboard"] += 1
                    dashboard_ready.set()
            except BaseException as exc:  # capture the read-side boundary
                errors.append(exc)

        def checkpoint_reader() -> None:
            try:
                while not stop.is_set():
                    rows = _sqlite_integrity((path,))
                    check = rows[path.resolve().as_posix()]
                    assert check["quick_check"] == "ok"
                    assert check["integrity_check"] == "ok"
                    counts["checkpoint"] += 1
                    checkpoint_ready.set()
            except BaseException as exc:  # capture the read-side boundary
                errors.append(exc)

        dashboard = threading.Thread(
            target=dashboard_reader, name="dashboard-read-model",
        )
        checkpoint = threading.Thread(
            target=checkpoint_reader, name="checkpoint-read-model",
        )
        dashboard.start()
        checkpoint.start()
        assert dashboard_ready.wait(5.0)
        assert checkpoint_ready.wait(5.0)
        try:
            for ordinal in range(100):
                _append_plan(store, ordinal)
        finally:
            stop.set()
            dashboard.join(5.0)
            checkpoint.join(5.0)

        assert not dashboard.is_alive()
        assert not checkpoint.is_alive()
        assert errors == []
        assert counts["dashboard"] > 0
        assert counts["checkpoint"] > 0
        assert len(store.plans()) == 100
        assert len({row["acquisition_id"] for row in store.plans()}) == 100


def test_persistent_second_writer_fails_closed_after_bounded_budget(tmp_path) -> None:
    path = tmp_path / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(path, busy_timeout_ms=100) as store:
        blocker = sqlite3.connect(path, timeout=0.1, isolation_level=None)
        try:
            blocker.execute("PRAGMA busy_timeout=100")
            blocker.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            with pytest.raises(FeatureEvidenceLockErrorV1) as raised:
                _append_plan(store, 1)
            elapsed = time.monotonic() - started
            assert 0.05 <= elapsed < 1.0
            assert raised.value.diagnostics["operation"] == "append_plan"
            assert raised.value.diagnostics["busy_timeout_ms"] == 100
            assert raised.value.diagnostics["journal_mode"] == "wal"
            assert raised.value.diagnostics["in_transaction_after_rollback"] is False
            assert store._connection.in_transaction is False
            blocker.execute("ROLLBACK")
        finally:
            if blocker.in_transaction:
                blocker.execute("ROLLBACK")
            blocker.close()

        _append_plan(store, 1)
        assert len(store.plans()) == 1


def test_writer_connection_cannot_cross_thread_boundary(tmp_path) -> None:
    path = tmp_path / "feature-evidence.sqlite3"
    with FeatureEvidenceStoreV1(path) as store:
        errors: list[BaseException] = []

        def misuse() -> None:
            try:
                _append_plan(store, 1)
            except BaseException as exc:  # deliberately capture worker boundary
                errors.append(exc)

        worker = threading.Thread(target=misuse, name="invalid-writer-owner")
        worker.start()
        worker.join(5.0)
        assert not worker.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], RuntimeError)
        assert str(errors[0]) == "feature evidence SQLite owner mismatch"
        assert store.plans() == ()


@pytest.mark.parametrize(
    ("lifecycle_state", "expected_attempts"),
    (("STOPPING", None), ("CLOSED", 1)),
)
def test_dashboard_does_not_recreate_sidecars_during_or_after_cleanup(
    tmp_path, lifecycle_state: str, expected_attempts: int | None,
) -> None:
    run_id = f"dashboard-{lifecycle_state.lower()}"
    path = (
        tmp_path / "data/shadow/feature_evidence/v6_8_13"
        / run_id / "feature-evidence.sqlite3"
    )
    with FeatureEvidenceStoreV1(path) as store:
        _append_plan(store, 1)
    assert not path.with_name(path.name + "-wal").exists()
    assert not path.with_name(path.name + "-shm").exists()

    campaign = (
        tmp_path / "data/shadow/calibration_campaign/v1" / run_id
    )
    campaign.mkdir(parents=True)
    (campaign / "lifecycle.json").write_text(
        json.dumps({"campaign_id": run_id, "state": lifecycle_state}),
        encoding="utf-8",
    )

    payload = DashboardReadModelV1(tmp_path, run_id).providers()
    assert payload["evidence_queue"]["acquisition_attempts"] == expected_attempts
    assert not path.with_name(path.name + "-wal").exists()
    assert not path.with_name(path.name + "-shm").exists()


def test_closed_robinhood_companion_uses_base_campaign_lifecycle(tmp_path) -> None:
    run_id = "dashboard-companion"
    campaign = tmp_path / "data/shadow/calibration_campaign/v1" / run_id
    campaign.mkdir(parents=True)
    (campaign / "lifecycle.json").write_text(
        json.dumps({"campaign_id": run_id, "state": "CLOSED"}),
        encoding="utf-8",
    )
    path = (
        tmp_path / "data/shadow/decision_runtime/v6_8_1"
        / f"{run_id}-robinhood/state/runtime.sqlite3"
    )
    path.parent.mkdir(parents=True)
    connection = sqlite3.connect(path)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("CREATE TABLE probe(value INTEGER NOT NULL)")
    connection.execute("INSERT INTO probe VALUES(1)")
    connection.commit()
    connection.close()
    assert not path.with_name(path.name + "-wal").exists()
    assert not path.with_name(path.name + "-shm").exists()

    model = DashboardReadModelV1(tmp_path, f"{run_id}-robinhood")
    assert model.paths.campaign == campaign
    row = model._one(path, "SELECT value FROM probe")
    assert row is not None and row["value"] == 1
    assert not path.with_name(path.name + "-wal").exists()
    assert not path.with_name(path.name + "-shm").exists()
