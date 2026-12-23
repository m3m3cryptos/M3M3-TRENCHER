"""Checkpoint/delta persistence tests for Wallet RPC shadow snapshots."""
import hashlib
import json
import sqlite3

import pytest

from m3m3.ingestion.evm.wallet_v1 import canonical_json
from m3m3.storage.wallet_rpc_snapshot_delta_v1 import (
    SNAPSHOT_DELTA_SCHEMA,
    SnapshotChainIntegrityError,
    SnapshotCrashInjection,
    WalletRpcSnapshotDeltaStoreV1,
)


NOW = "2026-10-13T10:00:00.000000Z"
KEYS = {"entities": ("id",), "metadata": ("name",)}


def payload(*values, marker="base"):
    entities = (
        [{"id": index, "value": f"fixed-{index}",
          "stable": "s" * 2048} for index in range(8)] +
        [{"id": 100 + index, "value": value, "stable": "dynamic"}
         for index, value in enumerate(values)]
    )
    return {
        "entities": sorted(
            entities, key=lambda item: canonical_json(item)),
        "metadata": [{"name": "marker", "value": marker}],
    }


def digest(value):
    return hashlib.sha256(canonical_json(value)).hexdigest()


def connection(path):
    result = sqlite3.connect(path)
    result.row_factory = sqlite3.Row
    result.execute("PRAGMA foreign_keys=ON")
    result.execute("""
        CREATE TABLE IF NOT EXISTS shadow_evidence_work_snapshot_v1(
            snapshot_digest TEXT PRIMARY KEY,
            payload_json TEXT NOT NULL,
            captured_at_utc TEXT NOT NULL
        )
    """)
    result.commit()
    return result


def store(path, *, count=64, byte_limit=16 * 1024 * 1024):
    database = connection(path)
    return database, WalletRpcSnapshotDeltaStoreV1(
        database, checkpoint_delta_count=count,
        checkpoint_delta_bytes=byte_limit)


def reopen(path, **kwargs):
    database, subject = store(path, **kwargs)
    return database, subject


def test_full_checkpoint_roundtrip(tmp_path):
    database, subject = store(tmp_path / "snapshot.sqlite3")
    expected = payload("a", "b")
    try:
        assert subject.capture(
            expected, primary_keys=KEYS, captured_at_utc=NOW) == digest(expected)
        assert subject.load_latest_snapshot() == expected
        stats = subject.stats()
        assert stats["snapshot_full_checkpoints"] == 1
        assert stats["snapshot_deltas"] == 0
        assert stats["snapshot_logical_bytes"] == stats["snapshot_physical_bytes"]
    finally:
        database.close()


def test_checkpoint_plus_delta_roundtrip(tmp_path):
    database, subject = store(tmp_path / "snapshot.sqlite3")
    try:
        subject.capture(payload("a", "b"), primary_keys=KEYS,
                        captured_at_utc=NOW)
        expected = payload("a", "changed")
        subject.capture(expected, primary_keys=KEYS,
                        captured_at_utc="2026-10-13T10:00:01.000000Z")
        assert subject.load_latest_snapshot() == expected
        assert subject.stats()["snapshot_deltas"] == 1
    finally:
        database.close()


def test_multiple_deltas_reconstruct_exact_state_after_restart(tmp_path):
    path = tmp_path / "snapshot.sqlite3"
    database, subject = store(path)
    expected = None
    try:
        for number in range(12):
            expected = payload("stable", str(number), marker=str(number % 3))
            subject.capture(
                expected, primary_keys=KEYS,
                captured_at_utc=f"2026-10-13T10:00:{number:02d}.000000Z")
    finally:
        database.close()
    database, restarted = reopen(path)
    try:
        assert restarted.load_latest_snapshot() == expected
        assert restarted.stats()["snapshot_deltas"] == 11
    finally:
        database.close()


def _three_entry_chain(path):
    database, subject = store(path)
    subject.capture(payload("0"), primary_keys=KEYS, captured_at_utc=NOW)
    subject.capture(payload("1"), primary_keys=KEYS,
                    captured_at_utc="2026-10-13T10:00:01.000000Z")
    subject.capture(payload("2"), primary_keys=KEYS,
                    captured_at_utc="2026-10-13T10:00:02.000000Z")
    database.close()


def test_hash_mismatch_fails_closed(tmp_path):
    path = tmp_path / "snapshot.sqlite3"
    _three_entry_chain(path)
    with sqlite3.connect(path) as raw:
        raw.execute("""
            UPDATE shadow_evidence_work_delta_v1
               SET delta_json='{"tables":{}}' WHERE sequence=3
        """)
    database, subject = reopen(path)
    try:
        with pytest.raises(SnapshotChainIntegrityError, match="hash mismatch"):
            subject.load_latest_snapshot()
    finally:
        database.close()


def test_missing_delta_fails_closed(tmp_path):
    path = tmp_path / "snapshot.sqlite3"
    _three_entry_chain(path)
    with sqlite3.connect(path) as raw:
        raw.execute("DELETE FROM shadow_evidence_work_delta_v1 WHERE sequence=2")
    database, subject = reopen(path)
    try:
        with pytest.raises(SnapshotChainIntegrityError, match="sequence gap"):
            subject.load_latest_snapshot()
    finally:
        database.close()


def test_wrong_base_fails_closed(tmp_path):
    path = tmp_path / "snapshot.sqlite3"
    _three_entry_chain(path)
    raw = sqlite3.connect(path)
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        raw.execute("""
            UPDATE shadow_evidence_work_delta_v1
               SET base_checkpoint_hash=? WHERE sequence=2
        """, ("f" * 64,))
        raw.commit()
    finally:
        raw.close()
    database, subject = reopen(path)
    try:
        with pytest.raises(SnapshotChainIntegrityError, match="unknown base"):
            subject.load_latest_snapshot()
    finally:
        database.close()


def test_sequence_gap_fails_closed(tmp_path):
    path = tmp_path / "snapshot.sqlite3"
    _three_entry_chain(path)
    with sqlite3.connect(path) as raw:
        raw.execute("UPDATE shadow_evidence_work_delta_v1 SET sequence=9 WHERE sequence=2")
    database, subject = reopen(path)
    try:
        with pytest.raises(SnapshotChainIntegrityError, match="sequence gap"):
            subject.load_latest_snapshot()
    finally:
        database.close()


@pytest.mark.parametrize("failpoint", (
    "BEFORE_HEAD_UPDATE", "AFTER_HEAD_UPDATE",
))
def test_crash_during_atomic_append_preserves_prior_head(tmp_path, failpoint):
    path = tmp_path / "snapshot.sqlite3"
    database, subject = store(path)
    original = payload("before")
    try:
        subject.capture(original, primary_keys=KEYS, captured_at_utc=NOW)
        with pytest.raises(SnapshotCrashInjection, match=failpoint):
            subject.capture(
                payload("after"), primary_keys=KEYS,
                captured_at_utc="2026-10-13T10:00:01.000000Z",
                failpoint=failpoint)
    finally:
        database.close()
    database, restarted = reopen(path)
    try:
        assert restarted.load_latest_snapshot() == original
        assert restarted.stats()["work_snapshots"] == 1
    finally:
        database.close()


def test_legacy_full_snapshot_remains_readable(tmp_path):
    path = tmp_path / "snapshot.sqlite3"
    expected = payload("legacy")
    database = connection(path)
    try:
        database.execute("""
            INSERT INTO shadow_evidence_work_snapshot_v1 VALUES(?,?,?)
        """, (digest(expected), canonical_json(expected).decode("utf-8"), NOW))
        database.commit()
    finally:
        database.close()
    database, subject = reopen(path)
    try:
        assert subject.load_latest_snapshot() == expected
        assert subject.stats()["snapshot_full_checkpoints"] == 0
        assert subject.stats()["work_snapshots"] == 1
    finally:
        database.close()


def test_legacy_archive_starts_new_chain_without_rewrite(tmp_path):
    path = tmp_path / "snapshot.sqlite3"
    legacy = payload("legacy")
    database = connection(path)
    database.execute(
        "INSERT INTO shadow_evidence_work_snapshot_v1 VALUES(?,?,?)",
        (digest(legacy), canonical_json(legacy).decode("utf-8"), NOW))
    database.commit()
    database.close()
    database, subject = reopen(path)
    expected = payload("new")
    try:
        subject.capture(
            expected, primary_keys=KEYS,
            captured_at_utc="2026-10-13T10:00:01.000000Z")
        assert subject.load_latest_snapshot() == expected
        assert subject.stats()["snapshot_full_checkpoints"] == 1
        assert database.execute(
            "SELECT COUNT(*) FROM shadow_evidence_work_snapshot_v1"
        ).fetchone()[0] == 1
    finally:
        database.close()


def test_checkpoint_policy_bounds_delta_chain(tmp_path):
    database, subject = store(tmp_path / "snapshot.sqlite3", count=3)
    try:
        for number in range(9):
            subject.capture(
                payload(str(number)), primary_keys=KEYS,
                captured_at_utc=f"2026-10-13T10:00:{number:02d}.000000Z")
        stats = subject.stats()
        assert stats["snapshot_full_checkpoints"] == 3
        assert stats["snapshot_deltas"] == 6
        assert stats["max_delta_chain_length"] == 3
    finally:
        database.close()


def test_offline_compaction_preserves_digest_and_marks_old_chain(
        tmp_path, monkeypatch):
    database, subject = store(tmp_path / "snapshot.sqlite3")
    expected = None
    try:
        for number in range(5):
            expected = payload(str(number))
            subject.capture(
                expected, primary_keys=KEYS,
                captured_at_utc=f"2026-10-13T10:00:{number:02d}.000000Z")
        before = digest(expected)
        verified_heads = []
        verify_chain = subject._verify_chain

        def verify_persisted_chain(head):
            verified_heads.append(head["entry_hash"])
            return verify_chain(head)

        monkeypatch.setattr(subject, "_verify_chain", verify_persisted_chain)
        result = subject.compact_offline(
            marked_at_utc="2026-10-13T11:00:00.000000Z")
        assert result["state_digest"] == before
        assert result["reclaimable_entries"] == 5
        assert verified_heads == [result["checkpoint_hash"]]
        assert subject.load_latest_snapshot() == expected
        assert database.execute("""
            SELECT COUNT(*) FROM shadow_evidence_work_snapshot_retention_v1
        """).fetchone()[0] == 5
    finally:
        database.close()


def test_metrics_report_physical_savings(tmp_path):
    database, subject = store(tmp_path / "snapshot.sqlite3", count=64)
    stable = "x" * 64_000
    try:
        for number in range(20):
            value = {
                "entities": [
                    {"id": 1, "value": stable},
                    {"id": 2, "value": number},
                ],
                "metadata": [{"name": "marker", "value": number}],
            }
            subject.capture(
                value, primary_keys=KEYS,
                captured_at_utc=f"2026-10-13T10:00:{number:02d}.000000Z")
        stats = subject.stats()
        assert stats["snapshot_deltas"] == 19
        assert stats["snapshot_dedup_saved_bytes"] > 1_000_000
        assert stats["snapshot_amplification_ratio"] < 2
        assert stats["average_delta_bytes"] < 1_000
        assert stats["verify_ms"] >= 0
        assert stats["reconstruct_ms"] >= 0
    finally:
        database.close()


def test_schema_identifier_is_explicit():
    assert SNAPSHOT_DELTA_SCHEMA == "m3m3-wallet-rpc-snapshot-delta/v1"
