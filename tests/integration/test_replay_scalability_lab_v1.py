from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time

import pytest

import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1,
    ProspectiveCalibrationCampaignV1,
    create_campaign_v1,
)


@dataclass(frozen=True)
class _SyntheticSnapshot:
    triggers: tuple[int, ...]


@pytest.mark.parametrize(
    ("counts", "expected_workers"),
    (((8000,), 1), ((8000, 8000), 2), ((15000, 15000), 2)),
)
def test_replay_scheduler_scales_with_bounded_thread_owned_sqlite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    counts: tuple[int, ...], expected_workers: int,
) -> None:
    """Exercise 8k/16k/30k scheduling without weakening semantic unit coverage.

    The production semantic pipeline is covered by exact replay tests and by
    the fixed endurance corpus.  This lab isolates orchestration, deterministic
    chunk progress, worker bounds, and SQLite thread ownership at larger scale.
    """
    paths = create_campaign_v1(
        "replay-scale", CampaignPolicyV1(duration_seconds=60),
        repository_root=tmp_path, code_head="a" * 40,
        created_at_utc="2026-10-27T00:00:00Z",
    )
    campaign = object.__new__(ProspectiveCalibrationCampaignV1)
    campaign.paths = paths
    campaign.policy = CampaignPolicyV1(duration_seconds=60)
    lock = threading.Lock()
    active = 0
    peak_active = 0
    owners: dict[str, int] = {}
    sqlite_paths: list[Path] = []

    def fake_replay(*, replay_root: Path, snapshot: _SyntheticSnapshot,
                    progress_callback, **_kwargs):
        nonlocal active, peak_active
        chain = replay_root.name
        with lock:
            active += 1
            peak_active = max(peak_active, active)
            owners[chain] = threading.get_ident()
        replay_root.mkdir(parents=True, exist_ok=False)
        database = replay_root / "synthetic-replay.sqlite3"
        sqlite_paths.append(database)
        started = time.perf_counter()
        previous = "0" * 64
        try:
            connection = sqlite3.connect(database)
            try:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.execute("PRAGMA synchronous=NORMAL")
                connection.execute(
                    "CREATE TABLE replay(sequence INTEGER PRIMARY KEY,digest TEXT NOT NULL)"
                )
                progress_callback({
                    "replay_started_at": "2026-10-27T00:00:00Z",
                    "replay_total_entries": len(snapshot.triggers),
                    "replay_processed_entries": 0,
                    "replay_remaining_entries": len(snapshot.triggers),
                    "replay_last_sequence": None, "replay_last_entry_id": None,
                    "replay_last_progress_at": None,
                    "replay_rate_entries_per_sec": 0.0,
                    "replay_no_progress_seconds": 0.0, "replay_status": "RUNNING",
                })
                for offset in range(0, len(snapshot.triggers), 1000):
                    chunk = snapshot.triggers[offset:offset + 1000]
                    rows = []
                    for sequence in chunk:
                        previous = hashlib.sha256(
                            f"{chain}:{sequence}:{previous}".encode("ascii")
                        ).hexdigest()
                        rows.append((sequence + 1, previous))
                    connection.executemany("INSERT INTO replay VALUES(?,?)", rows)
                    connection.commit()
                    processed = offset + len(chunk)
                    elapsed = time.perf_counter() - started
                    progress_callback({
                        "replay_started_at": "2026-10-27T00:00:00Z",
                        "replay_total_entries": len(snapshot.triggers),
                        "replay_processed_entries": processed,
                        "replay_remaining_entries": len(snapshot.triggers) - processed,
                        "replay_last_sequence": processed,
                        "replay_last_entry_id": previous,
                        "replay_last_progress_at": "2026-10-27T00:00:01Z",
                        "replay_rate_entries_per_sec": processed / max(elapsed, 1e-9),
                        "replay_no_progress_seconds": 0.0,
                        "replay_status": (
                            "COMPLETE" if processed == len(snapshot.triggers) else "RUNNING"
                        ),
                    })
            finally:
                connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                connection.execute("PRAGMA journal_mode=DELETE")
                connection.close()
        finally:
            with lock:
                active -= 1
        elapsed = time.perf_counter() - started
        return {
            "status": "MATCH", "expected_count": len(snapshot.triggers),
            "actual_count": len(snapshot.triggers),
            "performance": {
                "elapsed_seconds": elapsed,
                "evaluations_per_second": len(snapshot.triggers) / max(elapsed, 1e-9),
            },
        }

    monkeypatch.setattr(campaign_module, "replay_shadow_decision_runtime_v1", fake_replay)
    chains = ("solana", "robinhood")[:len(counts)]
    snapshots = {
        chain: _SyntheticSnapshot(tuple(range(count)))
        for chain, count in zip(chains, counts, strict=True)
    }
    threads_before = threading.active_count()
    result = campaign._replay(snapshots, timeout_seconds=300)

    assert all(row["status"] == "MATCH" for row in result.values())
    assert sum(row["actual_count"] for row in result.values()) == sum(counts)
    assert peak_active == expected_workers
    assert len(set(owners.values())) == expected_workers
    assert threading.active_count() == threads_before
    progress = json.loads((paths.root / "reports/replay-progress.json").read_text())
    assert progress["replay_processed_entries"] == sum(counts)
    assert progress["replay_remaining_entries"] == 0
    for database in sqlite_paths:
        with sqlite3.connect(f"file:{database.as_posix()}?mode=ro", uri=True) as connection:
            assert connection.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        assert not Path(f"{database}-wal").exists()
        assert not Path(f"{database}-shm").exists()
