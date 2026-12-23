from __future__ import annotations

import json
import random
import sqlite3

import pytest

import m3m3.campaign.live_feature_evidence_acquisition_v1 as module
from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    FusedCandidateCursorRegressionErrorV1, IncrementalFusedCandidateLoaderV1,
    load_fused_candidates_v1,
)
from m3m3.storage.fused_v1 import open_fused_v1

CHAINS = ("solana", "robinhood")


def _insert(path, snapshot_id, chain, token, fused_at, volume=1.0):
    value = {
        "identity": {"chain": chain, "address": token},
        "time": {"fused_at_utc": fused_at},
        "features": {"volume_1h_usd": {"availability": "VALUE", "value": volume}},
    }
    connection = sqlite3.connect(path)
    try:
        connection.execute(
            "INSERT INTO fused_v1_snapshots VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (snapshot_id, chain, token, fused_at, "v", "p", "h", 1.0, "c", "OK",
             1.0, 1.0, 1.0, "{}", "[]", json.dumps(value, sort_keys=True), "s"),
        )
        connection.commit()
    finally:
        connection.close()


def _db(tmp_path):
    path = tmp_path / "fused.sqlite3"
    open_fused_v1(path).close()
    return path


def test_incremental_equals_full_pass_after_every_batch(tmp_path):
    rng = random.Random(20261113)
    path = _db(tmp_path)
    loader = IncrementalFusedCandidateLoaderV1(path)
    assert loader.load() == load_fused_candidates_v1(path) == ()
    counter = 0
    for _ in range(40):
        for _ in range(rng.randint(0, 12)):
            counter += 1
            # few tokens and few timestamps force duplicates and fused_at ties
            # whose order is decided by snapshot_id; ids are not insertion ordered.
            _insert(
                path, f"snap-{rng.randint(0, 10**6):07d}-{counter}",
                rng.choice(("solana", "SOLANA", "robinhood")), f"tok{rng.randint(0, 5)}",
                f"2026-11-13T10:00:{rng.randint(0, 9):02d}.000000Z", volume=rng.random(),
            )
        assert loader.load() == load_fused_candidates_v1(path)
    assert loader.load() == load_fused_candidates_v1(path)


def test_late_older_fused_at_row_does_not_replace_newer_candidate(tmp_path):
    path = _db(tmp_path)
    loader = IncrementalFusedCandidateLoaderV1(path)
    _insert(path, "b", "solana", "T", "2026-11-13T10:00:09.000000Z")
    assert [c.source_identity for c in loader.load()] == ["b"]
    _insert(path, "a", "solana", "T", "2026-11-13T10:00:01.000000Z")  # later rowid, older time
    assert [c.source_identity for c in loader.load()] == ["b"]
    _insert(path, "c", "solana", "T", "2026-11-13T10:00:09.000000Z")  # tie, greater id wins
    assert [c.source_identity for c in loader.load()] == ["c"] == [c.source_identity for c in load_fused_candidates_v1(path)]


def test_rows_decoded_per_call_are_only_the_new_rows(tmp_path, monkeypatch):
    path = _db(tmp_path)
    for index in range(50):
        _insert(path, f"s{index:03d}", "solana", f"t{index % 7}", f"2026-11-13T10:00:{index % 60:02d}.000000Z")
    decoded = []
    real = json.loads
    monkeypatch.setattr(module.json, "loads", lambda text, *a, **k: (decoded.append(1), real(text, *a, **k))[1])
    loader = IncrementalFusedCandidateLoaderV1(path)
    loader.load()
    assert len(decoded) == 50
    decoded.clear()
    loader.load()
    assert decoded == []
    for index in range(3):
        _insert(path, f"n{index}", "solana", "t0", "2026-11-13T11:00:00.000000Z")
    loader.load()
    assert len(decoded) == 3


def test_decreasing_max_rowid_fails_closed_and_keeps_state(tmp_path):
    path = _db(tmp_path)
    for index in range(3):
        _insert(path, f"s{index}", "solana", f"t{index}", "2026-11-13T10:00:00.000000Z")
    loader = IncrementalFusedCandidateLoaderV1(path)
    first = loader.load()
    connection = sqlite3.connect(path)
    connection.execute("DELETE FROM fused_v1_snapshots WHERE snapshot_id='s2'")
    connection.commit()
    connection.close()
    with pytest.raises(FusedCandidateCursorRegressionErrorV1):
        loader.load()
    assert loader.cursor == 3
    connection = sqlite3.connect(path)
    connection.execute("DELETE FROM fused_v1_snapshots")
    connection.commit()
    connection.close()
    with pytest.raises(FusedCandidateCursorRegressionErrorV1):
        loader.load()
    assert first and loader.cursor == 3


def test_decode_failure_leaves_cursor_and_state_untouched(tmp_path):
    path = _db(tmp_path)
    _insert(path, "ok", "solana", "t", "2026-11-13T10:00:00.000000Z")
    loader = IncrementalFusedCandidateLoaderV1(path)
    before = loader.load()
    connection = sqlite3.connect(path)
    connection.execute("UPDATE fused_v1_snapshots SET snapshot_json='{}'")
    connection.execute(
        "INSERT INTO fused_v1_snapshots SELECT 'bad',chain,address,fused_at_utc,fusion_version,fusion_policy_version,"
        "fusion_policy_hash,max_source_age_seconds,feature_contract_hash,quality_state,feature_coverage_ratio,"
        "core_feature_coverage_ratio,optional_feature_coverage_ratio,quality_json,contributing_observation_ids_json,"
        "'not json',schema_version FROM fused_v1_snapshots")
    connection.commit()
    connection.close()
    with pytest.raises(Exception):
        loader.load()
    assert loader.cursor == 1
    assert loader._best and tuple(c for _, c in (loader._best[k] for k in sorted(loader._best))) == before
