from __future__ import annotations

from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import logging
from pathlib import Path
import sqlite3
from threading import Event
import time

import pytest

from m3m3.decision.evidence_provenance_contract_v1 import EVIDENCE_PROVENANCE_VERSION_V1
from m3m3.fusion import materializer_v1
from m3m3.fusion.materializer_v1 import (
    DEFAULT_MAX_SOURCE_AGE_SECONDS,
    materialize_cycle,
    run_forever,
)
from m3m3.fusion.v1 import FusionPolicyV1
from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.storage.fused_v1 import (
    iter_fused_snapshot_candidates, open_fused_v1, read_fused_snapshot, summarize_fused_campaign,
)
from m3m3.normalization.fused_market_price_v1 import load_fused_market_prices
from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
STATUS_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "audit" / "shadow_v1_campaign_status.py"


def _payload(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _append_pair(connection, *, token_info_at: str = "2026-01-01T00:00:30Z") -> None:
    trench = _payload("gmgn_v1_sol_discovery.json")
    info = _payload("gmgn_v1_sol_token_info.json")
    append_shadow_observation(connection, normalize_gmgn_payload_v1(
        trench,
        chain="sol",
        captured_at_utc="2026-01-01T00:00:00Z",
        ingested_at_utc="2026-01-01T00:00:01Z",
        endpoint="GMGN:market/trenches",
    ))
    append_shadow_observation(connection, normalize_gmgn_payload_v1(
        info,
        chain="sol",
        captured_at_utc=token_info_at,
        ingested_at_utc=token_info_at,
        endpoint="GMGN:token/info",
    ))
    connection.commit()


def _status_module():
    spec = importlib.util.spec_from_file_location("shadow_v1_campaign_status", STATUS_SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _legacy_prices(connection, *, chain=None, asset_identifier=None):
    clauses, parameters = [], []
    if chain is not None:
        clauses.append("upper(chain)=?")
        parameters.append({"solana:mainnet": "SOL", "robinhood:mainnet": "ROBINHOOD"}.get(chain, ""))
    if asset_identifier is not None:
        clauses.append("address=?")
        parameters.append(asset_identifier)
    sql = "SELECT snapshot_id FROM fused_v1_snapshots"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY fused_at_utc,snapshot_id"
    return tuple(
        read_fused_snapshot(connection, row[0])
        for row in connection.execute(sql, parameters)
    )


def test_fusion_waits_for_a_short_market_writer_but_defers_on_persistent_contention(tmp_path):
    db_path = tmp_path / "market.sqlite3"
    with closing(open_shadow_v1(db_path)) as writer:
        _append_pair(writer)
    with closing(open_fused_v1(db_path, timeout=materializer_v1.FUSION_SQLITE_BUSY_SECONDS)) as fusion:
        cursor = materializer_v1.FusionCycleCursor()
        locked, release, write_attempt = Event(), Event(), Event()

        def discovery_write():
            with closing(sqlite3.connect(db_path)) as writer, writer:
                writer.execute("BEGIN IMMEDIATE")
                locked.set()
                assert release.wait(5)

        def cycle():
            return materialize_cycle(fusion, cursor=cursor, deadline=time.monotonic() + 2)

        with ThreadPoolExecutor(max_workers=1) as pool:
            writer = pool.submit(discovery_write)
            try:
                assert locked.wait(5)
                with pytest.raises(sqlite3.OperationalError) as error:
                    cycle()
                assert error.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
                assert not fusion.in_transaction
                assert fusion.execute("SELECT count(*) FROM fused_v1_snapshots").fetchone()[0] == 0

                def release_after_initial_busy_timeout():
                    assert write_attempt.wait(5)
                    time.sleep(0.2)
                    release.set()

                def signal_writer_attempt(sql):
                    if sql in ("BEGIN IMMEDIATE", "SAVEPOINT fused_v1_snapshot"):
                        write_attempt.set()

                fusion.set_trace_callback(signal_writer_attempt)
                with ThreadPoolExecutor(max_workers=1) as releaser:
                    done = releaser.submit(release_after_initial_busy_timeout)
                    try:
                        assert cycle().persisted == 1
                    finally:
                        write_attempt.set()
                    done.result(timeout=5)
            finally:
                release.set()
            writer.result(timeout=5)
        assert cycle().persisted == 0


def test_fusion_rolls_back_partial_snapshot_and_releases_market_writer(tmp_path, monkeypatch):
    db_path = tmp_path / "market.sqlite3"
    original_append = materializer_v1.append_fused_snapshot

    def fail_after_append(connection, candidate):
        assert connection.in_transaction
        original_append(connection, candidate)
        assert connection.execute("SELECT COUNT(*) FROM fused_v1_snapshots").fetchone()[0] == 1
        raise sqlite3.OperationalError("interrupted fused snapshot write")

    with closing(open_shadow_v1(db_path)) as writer:
        _append_pair(writer)
    with closing(open_fused_v1(db_path)) as fusion, closing(sqlite3.connect(db_path, timeout=0)) as writer:
        with monkeypatch.context() as patch:
            patch.setattr(materializer_v1, "append_fused_snapshot", fail_after_append)
            with pytest.raises(sqlite3.OperationalError, match="interrupted fused snapshot write"):
                materialize_cycle(fusion)

        assert not fusion.in_transaction
        for table in ("fused_v1_snapshots", "fused_v1_feature_values", "fused_v1_contributors"):
            assert fusion.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
        with writer:
            writer.execute("BEGIN IMMEDIATE")
            writer.execute("CREATE TABLE writer_lock_probe (id INTEGER PRIMARY KEY)")
            writer.execute("INSERT INTO writer_lock_probe VALUES (1)")
        assert fusion.execute("SELECT id FROM writer_lock_probe").fetchone()[0] == 1
        assert materialize_cycle(fusion).persisted == 1


def test_materializer_uses_configurable_120_second_default_and_is_idempotent(tmp_path):
    db_path = tmp_path / "campaign.sqlite"
    connection = open_shadow_v1(db_path)
    try:
        _append_pair(connection)
        source_count_before = connection.execute("SELECT COUNT(*) FROM shadow_v1_observations").fetchone()[0]
        first = materialize_cycle(connection)
        assert first.anchors_considered == first.candidates == first.persisted == 1
        assert first.already_materialized == first.errors == 0
        row = connection.execute("SELECT snapshot_id FROM fused_v1_snapshots").fetchone()
        assert row is not None
        restored = read_fused_snapshot(connection, row["snapshot_id"])
        assert restored is not None
        assert restored.snapshot.provenance.max_source_age_seconds == DEFAULT_MAX_SOURCE_AGE_SECONDS
        assert restored.snapshot.provenance.contributing_observation_ids
        assert connection.execute("SELECT COUNT(*) FROM shadow_v1_observations").fetchone()[0] == source_count_before

        second = materialize_cycle(connection)
        assert second.persisted == 0
        assert second.already_materialized == 1
        assert connection.execute("SELECT COUNT(*) FROM fused_v1_snapshots").fetchone()[0] == 1
    finally:
        connection.close()


def test_bulk_market_price_loader_is_equivalent_filtered_and_read_only(tmp_path):
    connection = open_shadow_v1(tmp_path / "campaign.sqlite")
    try:
        _append_pair(connection)
        materialize_cycle(connection)
        row = connection.execute(
            "SELECT address FROM fused_v1_snapshots LIMIT 1").fetchone()
        address = row[0]
        connection.execute("DROP TABLE fused_v1_feature_values")
        connection.commit()
        before_changes = connection.total_changes
        statements = []
        connection.set_trace_callback(statements.append)
        optimized = load_fused_market_prices(connection)
        connection.set_trace_callback(None)
        assert len([item for item in statements if item.lstrip().upper().startswith("SELECT")]) == 1
        assert optimized
        assert load_fused_market_prices(
            connection, chain="solana:mainnet", asset_identifier=address) == optimized
        assert load_fused_market_prices(connection, chain="robinhood:mainnet") == ()
        assert load_fused_market_prices(
            connection, asset_identifier="missing-asset") == ()
        assert load_fused_market_prices(connection, chain="invalid:chain") == ()
        assert connection.total_changes == before_changes
        assert not connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='fused_v1_feature_values'").fetchone()
        legacy_candidates = _legacy_prices(connection)
        bulk_candidates = tuple(iter_fused_snapshot_candidates(connection, order_by=True))
        assert bulk_candidates == legacy_candidates
        unordered_candidates = tuple(iter_fused_snapshot_candidates(
            connection, order_by=False))
        assert tuple(sorted(unordered_candidates,
                            key=lambda item: item.snapshot.identity.snapshot_id)) == \
            tuple(sorted(legacy_candidates,
                         key=lambda item: item.snapshot.identity.snapshot_id))
    finally:
        connection.close()


def test_materializer_restart_is_safe_and_preserves_deterministic_snapshot_identity(tmp_path):
    db_path = tmp_path / "campaign.sqlite"
    connection = open_shadow_v1(db_path)
    try:
        _append_pair(connection)
        materialize_cycle(connection, policy=FusionPolicyV1(max_source_age_seconds=60))
        first_id = connection.execute("SELECT snapshot_id FROM fused_v1_snapshots").fetchone()[0]
    finally:
        connection.close()

    restarted = open_shadow_v1(db_path)
    try:
        repeated = materialize_cycle(restarted, policy=FusionPolicyV1(max_source_age_seconds=60))
        assert repeated.persisted == 0
        assert repeated.already_materialized == 1
        assert restarted.execute("SELECT snapshot_id FROM fused_v1_snapshots").fetchone()[0] == first_id
    finally:
        restarted.close()


def test_materializer_applies_source_expiration_without_changing_source_rows(tmp_path):
    connection = open_shadow_v1(tmp_path / "campaign.sqlite")
    try:
        _append_pair(connection, token_info_at="2026-01-01T00:02:00Z")
        result = materialize_cycle(connection, policy=FusionPolicyV1(max_source_age_seconds=60))
        snapshot_id = connection.execute("SELECT snapshot_id FROM fused_v1_snapshots").fetchone()[0]
        snapshot = read_fused_snapshot(connection, snapshot_id)
    finally:
        connection.close()
    assert result.persisted == 1
    assert snapshot is not None
    assert snapshot.snapshot.provenance.max_source_age_seconds == 60.0
    assert len(snapshot.snapshot.provenance.contributing_observation_ids) == 1


def test_materialized_status_reports_source_fused_depth_coverage_and_recoveries(tmp_path):
    connection = open_shadow_v1(tmp_path / "campaign.sqlite")
    try:
        _append_pair(connection)
        materialize_cycle(connection)
        later_info = _payload("gmgn_v1_sol_token_info.json")
        append_shadow_observation(connection, normalize_gmgn_payload_v1(
            later_info,
            chain="sol",
            captured_at_utc="2026-01-01T00:01:00Z",
            ingested_at_utc="2026-01-01T00:01:00Z",
            endpoint="GMGN:token/info",
        ))
        connection.commit()
        materialize_cycle(connection)
        summary = summarize_fused_campaign(connection)
        report = _status_module().summarize_campaign_status(connection)
    finally:
        connection.close()
    assert summary["total_snapshots"] == 2
    assert summary["unique_tokens"] == 1
    assert summary["snapshots_per_token"]["mean"] == 2.0
    assert summary["tokens_with_at_least_snapshots"]["2"] == 1
    assert summary["temporal_depth"]["max_seconds"] == 30.0
    assert summary["coverage_by_feature"]["volume_1h_usd"]["coverage_ratio"] == 1.0
    assert report["source"]["trenches_observations"] == 1
    assert report["source"]["token_info_observations"] == 2
    assert report["fused"]["total_snapshots"] == 2


def test_materializer_honors_cooperative_stop_file_without_materializing(tmp_path):
    db_path = tmp_path / "campaign.sqlite"
    stop_file = tmp_path / "stop.signal"
    stop_file.write_text("stop\n", encoding="utf-8")
    assert run_forever(
        db_path=db_path,
        log_file=tmp_path / "fusion.log",
        stop_file=stop_file,
    ) == 0


def _append_market_series(connection, count, *, last_info=None):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    trench = _payload("gmgn_v1_sol_discovery.json")
    info = _payload("gmgn_v1_sol_token_info.json")
    for offset in range(count):
        when = (start + timedelta(seconds=offset * 10)).isoformat()
        poll = last_info if last_info is not None and offset == count - 1 else info
        for endpoint, raw in (("GMGN:market/trenches", trench), ("GMGN:token/info", poll)):
            append_shadow_observation(connection, normalize_gmgn_payload_v1(
                raw, chain="sol", captured_at_utc=when, ingested_at_utc=when, endpoint=endpoint,
            ))
    connection.commit()


def test_materializer_revisits_existing_market_series_within_cpu_budget(tmp_path, monkeypatch):
    monkeypatch.delenv("M3M3_EVIDENCE_PROVENANCE_COMPARISON", raising=False)
    connection = open_shadow_v1(tmp_path / "campaign.sqlite")
    try:
        _append_market_series(connection, 720)
        assert materialize_cycle(connection).persisted == 720
        started = time.process_time()
        revisit = materialize_cycle(connection)
        elapsed = time.process_time() - started
        assert (revisit.already_materialized, revisit.persisted, revisit.errors) == (720, 0, 0)
        assert elapsed < 3.0, f"fusion used {elapsed:.3f} CPU seconds"
    finally:
        connection.close()


@pytest.mark.parametrize("version", [None, EVIDENCE_PROVENANCE_VERSION_V1], ids=["legacy", "versioned"])
def test_materializer_resumes_pages_and_revisits_visible_backfill(tmp_path, monkeypatch, version):
    monkeypatch.delenv("M3M3_SHADOW_ONLY", raising=False)
    monkeypatch.setattr(materializer_v1, "FUSION_PAGE_ROWS", 1)
    monkeypatch.setattr(materializer_v1, "utc_now_iso", lambda: "2026-01-02T00:00:00Z")
    cursor = materializer_v1.FusionCycleCursor()
    last_info = _payload("gmgn_v1_sol_token_info.json")
    del last_info["price"]["price"]
    with (
        closing(open_shadow_v1(tmp_path / "paged.sqlite")) as paged,
        closing(open_shadow_v1(tmp_path / "reference.sqlite")) as reference,
    ):
        for connection in (paged, reference):
            _append_market_series(connection, 5, last_info=last_info)
            materializer_v1.ensure_fused_v1_schema(connection)

        def reference_cycle():
            with monkeypatch.context() as change:
                change.setattr(materializer_v1, "comparison_enabled_v1", lambda: True)
                return materialize_cycle(reference, evidence_provenance_version=version)

        def page():
            return materialize_cycle(paged, cursor=cursor, evidence_provenance_version=version)

        assert reference_cycle().persisted == 5
        for index in range(5):
            result = page()
            assert result.persisted == result.anchors_considered == 1
            assert result.pending is (index < 4)

        late_info = _payload("gmgn_v1_sol_token_info.json")
        late_info["price"]["price"] = "0.002"
        for connection in (paged, reference):
            append_shadow_observation(connection, normalize_gmgn_payload_v1(
                late_info, chain="sol", captured_at_utc="2026-01-01T00:00:35Z",
                ingested_at_utc="2026-01-01T00:00:35Z", endpoint="GMGN:token/info",
            ))
            connection.commit()

        assert reference_cycle().persisted == 2
        assert page().pending
        assert not page().pending
        assert page().anchors_considered == 0
        sql = """SELECT snapshot_id, snapshot_json, quality_json, contributing_observation_ids_json
                 FROM fused_v1_snapshots ORDER BY rowid"""
        assert [tuple(row) for row in paged.execute(sql)] == [tuple(row) for row in reference.execute(sql)]


def test_materializer_resumes_a_capped_cut_after_deadline(tmp_path, monkeypatch):
    monkeypatch.delenv("M3M3_EVIDENCE_PROVENANCE_COMPARISON", raising=False)
    monkeypatch.setattr(materializer_v1, "FUSION_PAGE_ROWS", 1)
    monkeypatch.setattr(materializer_v1, "utc_now_iso", lambda: "2026-01-02T00:00:00Z")
    cursor = materializer_v1.FusionCycleCursor()
    with (
        closing(open_shadow_v1(tmp_path / "campaign.sqlite")) as connection,
        closing(open_shadow_v1(tmp_path / "direct.sqlite")) as direct,
    ):
        _append_market_series(connection, 5)
        materializer_v1.ensure_fused_v1_schema(connection)
        connection.backup(direct)

        def page(**kwargs):
            return materialize_cycle(connection, cursor=cursor, max_anchors_per_chain=2, **kwargs)

        expired = page(deadline=time.monotonic())
        assert expired.pending and expired.anchors_considered == 0
        first = page()
        assert first.pending and first.persisted == 1
        second = page()
        assert not second.pending and second.persisted == 1
        assert page().anchors_considered == 0
        assert materialize_cycle(direct, max_anchors_per_chain=2).persisted == 2
        sql = "SELECT snapshot_json FROM fused_v1_snapshots ORDER BY rowid"
        assert [tuple(row) for row in connection.execute(sql)] == [tuple(row) for row in direct.execute(sql)]


def test_legacy_worker_resumes_historical_page_and_publishes_fresh_anchor_first(tmp_path, monkeypatch):
    monkeypatch.delenv("M3M3_EVIDENCE_PROVENANCE_COMPARISON", raising=False)
    monkeypatch.setattr(materializer_v1, "FUSION_PAGE_ROWS", 1)
    db_path = tmp_path / "campaign.sqlite"
    stop = tmp_path / "stop"
    visited = []
    original = materializer_v1.fuse_observations

    def visit(*args, **kwargs):
        visited.append(kwargs["fused_at_utc"])
        return original(*args, **kwargs)

    monkeypatch.setattr(materializer_v1, "fuse_observations", visit)

    def worker_cycle():
        stop.unlink(missing_ok=True)
        assert run_forever(
            db_path=db_path, stop_file=stop, sleep=lambda _: stop.touch(),
            logger=logging.getLogger(__name__),
        ) == 0

    with closing(open_shadow_v1(db_path)) as connection:
        _append_market_series(connection, 4)
    worker_cycle()
    assert len(visited) == 1
    with closing(open_fused_v1(db_path)) as connection, connection:
        original_row = tuple(connection.execute("SELECT snapshot_id,snapshot_json FROM fused_v1_snapshots").fetchone())
        # A newly ingested anchor with an older event time must still go first.
        append_shadow_observation(connection, normalize_gmgn_payload_v1(
            _payload("gmgn_v1_sol_token_info.json"), chain="sol", endpoint="GMGN:token/info",
            captured_at_utc="2026-01-01T00:00:05Z", ingested_at_utc="2026-01-01T00:01:00Z",
        ))
    visited.clear()
    worker_cycle()
    assert [datetime.fromisoformat(ts).second for ts in visited] == [5, 20]
    with closing(open_fused_v1(db_path)) as connection:
        rows = [tuple(row) for row in connection.execute(
            "SELECT snapshot_id,snapshot_json FROM fused_v1_snapshots ORDER BY rowid",
        )]
    assert len(rows) == 3
    assert rows[0] == original_row


@pytest.mark.parametrize("version", [None, EVIDENCE_PROVENANCE_VERSION_V1], ids=["legacy", "versioned"])
def test_materializer_stops_during_a_cycle(tmp_path, monkeypatch, version):
    db_path = tmp_path / "campaign.sqlite"
    stop_file = tmp_path / "stop.signal"
    with closing(open_shadow_v1(db_path)) as connection:
        _append_market_series(connection, 10)
    fuse = materializer_v1.fuse_observations
    visited = []

    def signal_stop(*args, **kwargs):
        visited.append(kwargs["fused_at_utc"])
        stop_file.touch()
        return fuse(*args, **kwargs)

    monkeypatch.setattr(materializer_v1, "fuse_observations", signal_stop)
    started = time.monotonic()
    assert run_forever(
        db_path=db_path, log_file=tmp_path / "fusion.log", stop_file=stop_file,
        evidence_provenance_version=version,
    ) == 0
    assert time.monotonic() - started < 5.0
    assert len(visited) == 1
    with closing(open_fused_v1(db_path)) as connection:
        assert connection.execute("SELECT count(*) FROM fused_v1_snapshots").fetchone()[0] == 0
