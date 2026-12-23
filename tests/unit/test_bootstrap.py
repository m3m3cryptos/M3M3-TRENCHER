"""Fresh-install contract for the canonical Trenches database."""
from __future__ import annotations

from contextlib import closing
import sqlite3
from pathlib import Path

import pytest

from m3m3.bootstrap import BootstrapError, bootstrap_database, inspect_database
from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    EvidenceCandidateV1,
    LiveFeatureEvidenceAcquirerV1,
    load_local_component_inputs_v1,
)
from m3m3.storage.schema import (
    CANONICAL_REQUIRED_COLUMNS,
    CANONICAL_SCHEMA_VERSION,
)


def test_missing_database_bootstraps_complete_canonical_schema(tmp_path):
    database = tmp_path / "new clone" / "data" / "trenches.db"
    report = bootstrap_database(database)
    assert report["status"] == "PASS"
    assert report["created"] is True
    assert report["schema_version"] == CANONICAL_SCHEMA_VERSION
    assert database.is_file()
    inspection = inspect_database(database)
    assert inspection.status == "CURRENT"
    assert inspection.quick_check == "ok"
    assert inspection.integrity_check == "ok"
    assert not Path(f"{database}-wal").exists()
    assert not Path(f"{database}-shm").exists()
    with closing(sqlite3.connect(
            database.as_uri() + "?mode=ro", uri=True)) as connection:
        for table, required in CANONICAL_REQUIRED_COLUMNS.items():
            columns = {row[1] for row in connection.execute(
                f'PRAGMA table_info("{table}")')}
            assert required <= columns


def test_bootstrap_is_idempotent_and_preserves_existing_data(tmp_path):
    database = tmp_path / "data" / "trenches.db"
    first = bootstrap_database(database)
    with closing(sqlite3.connect(database)) as connection:
        connection.execute(
            """INSERT INTO tokens(chain,address,symbol,first_seen)
               VALUES('solana','TOKEN','T','2026-01-01T00:00:00Z')""")
        metadata_before = connection.execute(
            "SELECT * FROM m3m3_schema_metadata").fetchall()
        objects_before = connection.execute(
            "SELECT type,name,sql FROM sqlite_master ORDER BY type,name").fetchall()
        connection.commit()
    second = bootstrap_database(database)
    third = bootstrap_database(database)
    with closing(sqlite3.connect(
            database.as_uri() + "?mode=ro", uri=True)) as connection:
        assert connection.execute(
            "SELECT count(*) FROM tokens WHERE address='TOKEN'").fetchone()[0] == 1
        assert connection.execute(
            "SELECT * FROM m3m3_schema_metadata").fetchall() == metadata_before
        assert connection.execute(
            "SELECT type,name,sql FROM sqlite_master ORDER BY type,name").fetchall() == objects_before
    assert first["created"] is True
    assert second["created"] is third["created"] is False
    assert second["migrated"] is third["migrated"] is False


def test_existing_incompatible_database_fails_without_overwrite(tmp_path):
    database = tmp_path / "data" / "trenches.db"
    database.parent.mkdir(parents=True)
    with closing(sqlite3.connect(database)) as connection:
        connection.execute("CREATE TABLE user_evidence(value TEXT)")
        connection.execute("INSERT INTO user_evidence VALUES('preserve-me')")
        connection.commit()
    before = database.read_bytes()
    with pytest.raises(BootstrapError, match="refusing to overwrite"):
        bootstrap_database(database)
    assert database.read_bytes() == before


def test_supported_legacy_schema_requires_explicit_migration(tmp_path):
    database = tmp_path / "data" / "trenches.db"
    bootstrap_database(database)
    with closing(sqlite3.connect(database)) as connection:
        connection.execute("ALTER TABLE wallet_relations RENAME TO canonical_relations")
        connection.execute(
            """CREATE TABLE wallet_relations(
               id INTEGER PRIMARY KEY, chain TEXT NOT NULL,
               source_address TEXT NOT NULL, target_address TEXT NOT NULL,
               token_id INTEGER NOT NULL, relation_type TEXT NOT NULL,
               observed_at TEXT NOT NULL, evidence_tags TEXT)""")
        connection.commit()
    with pytest.raises(BootstrapError, match="explicit --migrate-legacy"):
        bootstrap_database(database)
    assert inspect_database(database).status == "LEGACY_SUPPORTED"


def test_explicit_legacy_migration_preserves_and_maps_evidence(tmp_path):
    database = tmp_path / "data" / "trenches.db"
    bootstrap_database(database)
    with closing(sqlite3.connect(database)) as connection:
        connection.execute(
            """INSERT INTO tokens(chain,address,first_seen)
               VALUES('solana','TOKEN','2026-01-01T00:00:00Z')""")
        token_id = connection.execute(
            "SELECT id FROM tokens WHERE address='TOKEN'").fetchone()[0]
        connection.execute("DROP TABLE wallet_relations")
        connection.execute(
            """CREATE TABLE wallet_relations(
               id INTEGER PRIMARY KEY, chain TEXT NOT NULL,
               source_address TEXT NOT NULL, target_address TEXT NOT NULL,
               token_id INTEGER NOT NULL, relation_type TEXT NOT NULL,
               observed_at TEXT NOT NULL, evidence_tags TEXT)""")
        connection.execute(
            """INSERT INTO wallet_relations
               VALUES(1,'solana','SOURCE','TARGET',?,'funding',
                      '2026-01-02T00:00:00Z','[\"seed\"]')""",
            (token_id,),
        )
        connection.commit()
    report = bootstrap_database(database, migrate_legacy=True)
    assert report["migrated"] is True
    assert report["migration_backup"] is not None
    assert Path(report["migration_backup"]).is_file()
    with closing(sqlite3.connect(
            database.as_uri() + "?mode=ro", uri=True)) as connection:
        assert connection.execute(
            """SELECT source_wallet,target_wallet,token,source
               FROM wallet_relations""").fetchone() == (
                   "SOURCE", "TARGET", "TOKEN", "legacy_wallet_relations")
        assert connection.execute(
            "SELECT count(*) FROM wallet_relations_legacy_v1").fetchone()[0] == 1


def test_empty_database_has_missing_not_positive_evidence_semantics(tmp_path):
    database = tmp_path / "data" / "trenches.db"
    bootstrap_database(database)
    candidate = EvidenceCandidateV1(
        "solana", "mainnet", "TOKEN", "2026-01-01T00:00:00.000000Z",
        "fresh-install", "0" * 64, {},
    )
    local = load_local_component_inputs_v1(
        database, candidate, evaluated_at_utc=candidate.observed_at_utc)
    assert local == {}
    subject = object.__new__(LiveFeatureEvidenceAcquirerV1)
    subject.intelligence_db = database
    history, provenance = subject._developer_history(
        candidate, {"address": "DEV", "creator_identity_type": "wallet"},
        cutoff=candidate.observed_at_utc,
    )
    assert provenance is not None and not provenance.inputs
    assert history["token_count"] == 0
    assert history["labeled_count"] == 0
    assert history["rug_rate"] is None
    assert history["failure_rate"] is None
    assert history["success_rate"] is None
    activity = subject._activity(candidate)
    assert activity.availability == "MISSING"
    assert activity.normalized_values == {}


def test_windows_style_path_with_spaces_is_supported(tmp_path):
    database = tmp_path / "Windows Install With Spaces" / "data" / "trenches.db"
    report = bootstrap_database(database)
    assert report["status"] == "PASS"
    assert Path(report["path"]) == database.resolve()
    assert bootstrap_database(database)["created"] is False
