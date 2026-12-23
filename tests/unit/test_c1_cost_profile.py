"""Focused checks for the sealed-copy C1 profiler."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from time import perf_counter

import pytest

from scripts.analysis import c1_cost_profile as c1


FIXTURE = Path(os.environ.get("M3M3_SEALED_FIXTURE", "sealed-fixture-not-configured"))
CAMPAIGN_ID = os.environ.get("M3M3_SEALED_FIXTURE_CAMPAIGN", "sample-campaign")
requires_sealed_fixture = pytest.mark.skipif(
    not any(path.is_file() for path in FIXTURE.rglob("*.sqlite3")),
    reason="local sealed 30-minute fixture with SQLite stores required",
)


def test_refuses_live_root_and_output(tmp_path):
    with pytest.raises(ValueError, match="refusing live root"):
        c1.profile(c1.LIVE_ROOT / "data" / "shadow", CAMPAIGN_ID, tmp_path)
    with pytest.raises(ValueError, match="refusing live root"):
        c1.profile(tmp_path, CAMPAIGN_ID, c1.LIVE_ROOT / "reports")
    with pytest.raises(ValueError, match="contains the live root"):
        c1.profile(c1.LIVE_ROOT.parent, CAMPAIGN_ID, tmp_path)


def test_refuses_any_wal_before_opening_stores(tmp_path):
    data = tmp_path / "copy"
    data.mkdir()
    (data / "unrelated.sqlite3-wal").touch()
    out = tmp_path / "results"
    with pytest.raises(ValueError, match="refusing SQLite WAL"):
        c1.profile(data, CAMPAIGN_ID, out)
    assert not out.exists()


def test_refuses_output_inside_input(tmp_path):
    with pytest.raises(ValueError, match="inside the input"):
        c1.profile(tmp_path, CAMPAIGN_ID, tmp_path / "results")
    assert not (tmp_path / "results").exists()


def test_prefix_rebuild_includes_only_created_rows_and_keeps_schema(tmp_path):
    source, copy = (tmp_path / name for name in ("source.sqlite3", "copy.sqlite3"))
    with closing(sqlite3.connect(source)) as db:
        db.executescript("""
            CREATE TABLE items(id INTEGER PRIMARY KEY, created_at_utc TEXT);
            CREATE INDEX item_created ON items(created_at_utc);
            CREATE TRIGGER frozen BEFORE DELETE ON items BEGIN
                SELECT RAISE(ABORT,'append-only');
            END;
            INSERT INTO items VALUES(1,'2026-11-18T01:59:00Z'), (2,'2026-11-18T02:00:00Z');
        """)
    c1.bounded_copy(source, copy, "2026-11-18T02:00:00Z", perf_counter() + 10)
    with closing(c1.readonly(copy)) as db:
        assert db.execute("SELECT id FROM items").fetchall() == [(1,)]
        assert db.execute(
            "SELECT type,name FROM sqlite_schema WHERE type IN ('index','trigger') ORDER BY name"
        ).fetchall() == [("trigger", "frozen"), ("index", "item_created")]
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            db.execute("INSERT INTO items VALUES(3,NULL)")


def test_incremental_probes_rebuild_the_count_from_a_migrated_prefix(tmp_path):
    from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
    from scripts.analysis.c1_cost_bench import seed_feature

    path = tmp_path / "feature.sqlite3"
    seed_feature(path, 20)
    with FeatureEvidenceStoreV1(path):
        pass
    before = path.read_bytes()
    probes = c1.incremental_probes({("feature", ""): path}, tmp_path, perf_counter() + 15, 1, True)
    assert path.read_bytes() == before
    assert probes["checkpoint.pending_count"]["status"] == "ok"
    assert any("fes_acquisition_component_availability" in step
               for step in probes["checkpoint.indexed_pending_antijoin"]["plan"])


@requires_sealed_fixture
def test_profile_fixture_reports_deterministic_table_and_does_not_modify_input(tmp_path):
    def file_stats():
        return {p.relative_to(FIXTURE): (p.stat().st_size, p.stat().st_mtime_ns)
                for p in FIXTURE.rglob("*") if p.is_file()}

    before = file_stats()
    out = tmp_path / "profile"
    report = c1.profile(FIXTURE, CAMPAIGN_ID, out, repetitions=1)
    assert before == file_stats()
    assert json.loads((out / "report.json").read_text(encoding="utf-8"))["schema"] == "c1-cost-profile/v1"
    assert "| 2h | 4h | 8h | End | Full |" in (out / "report.md").read_text(encoding="utf-8")
    assert set(p.name for p in out.iterdir()) == {"report.json", "report.md"}
    assert tuple(report["prefixes"]) == c1.PREFIXES
    assert len(set(report["prefixes"].values())) == 1  # all cuts clamp to the recorded end
    _, stores = c1.locate(FIXTURE, CAMPAIGN_ID)
    expected = [(statement.id, key[0], chain) for statement, key, chain in c1.instruments(stores)]
    rows = report["statements"]
    assert len(rows) >= 300
    assert len(expected) == len(set(expected))
    assert expected == [(row["id"], row["store"], row["chain"]) for row in rows]
    assert all(tuple(row["measurements"]) == c1.PREFIXES for row in rows)
    assert all(row["measurements"]["full"]["status"] != "run_budget" for row in rows)
    pending = next(row for row in rows if row["id"] == "checkpoint.unresolved_pending")
    plan = pending["measurements"]["full"]["plan"]
    assert any("SCAN p" in step for step in plan)
    assert any("CORRELATED" in step for step in plan)
    inner = next(step for step in plan if step.startswith(("SCAN f", "SEARCH f")))
    assert "acquisition_id=?" not in inner
    incremental = report["incremental_probes"]["full"]
    assert incremental["checkpoint.pending_count"]["status"] == "ok"
    assert any("acquisition_id=?" in step for step in incremental["checkpoint.indexed_pending_antijoin"]["plan"])
    assert incremental["capture.solana.outcomes_tail"]["rows"] == 128
    for chain in c1.CHAINS:
        old = incremental[f"drain.{chain}.ledger_pending_before"]
        new = incremental[f"drain.{chain}.ledger_pending_indexed"]
        assert old["rows"] == new["rows"]
        assert "SCAN i" in old["plan"]
        assert any("SEARCH i USING INDEX sdrt_item_ledger_pending" in step for step in new["plan"])
    assert report["timeline"]["hourly"][0]["checkpoint"]["count"] == 2
