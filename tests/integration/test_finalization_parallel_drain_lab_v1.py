from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from tests.fakes_capture_worker_v1 import FakeCaptureWorkerV1
import m3m3.campaign.prospective_calibration_campaign_v1 as campaign_module
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1, ProspectiveCalibrationCampaignV1, create_campaign_v1,
)


CHAINS = ("solana", "robinhood")
BACKLOG_PER_CHAIN = 2_000


class _Bridge:
    def freeze_existing_publication_frontier(
        self, *, evaluated_at_utc: str,
    ) -> dict:
        return {"before_count": 0, "after_count": 0, "source_admissions": 0}


class _Capture:
    def cycle(self, *, boundary_utc: str, force_dataset: bool = False) -> dict:
        return {}


class _MainRuntime:
    def close(self) -> None:
        return None


def _queue(
    path: Path, *, already_done: int = 0,
    backlog_per_chain: int = BACKLOG_PER_CHAIN,
) -> tuple[str, ...]:
    path.parent.mkdir(parents=True, exist_ok=True)
    identities = tuple(f"task-{index:05d}" for index in range(backlog_per_chain))
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE task(identity TEXT PRIMARY KEY,state TEXT NOT NULL)")
        connection.executemany(
            "INSERT INTO task VALUES(?,?)",
            ((identity, "DONE" if index < already_done else "PENDING")
             for index, identity in enumerate(identities)),
        )
    return identities


def _intake(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE decision_intake_trigger_v1(id TEXT PRIMARY KEY)")


def _lab_campaign(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                  *, already_done: int = 0, fail_chain: str | None = None,
                  backlog_per_chain: int = BACKLOG_PER_CHAIN):
    policy = CampaignPolicyV1()
    paths = create_campaign_v1("drain-lab", policy, repository_root=tmp_path, code_head="a" * 40)
    queues: dict[str, Path] = {}
    expected: dict[str, tuple[str, ...]] = {}
    for chain in CHAINS:
        _intake(paths.intake_root(chain) / "bridge-state.sqlite3")
        queues[chain] = paths.runtime_root(chain) / "lab-queue.sqlite3"
        expected[chain] = _queue(
            queues[chain], already_done=already_done,
            backlog_per_chain=backlog_per_chain,
        )
    campaign = object.__new__(ProspectiveCalibrationCampaignV1)
    campaign.paths = paths
    campaign.policy = policy
    campaign.bridges = {chain: _Bridge() for chain in CHAINS}
    campaign.runtimes = {chain: _MainRuntime() for chain in CHAINS}
    campaign.history_readers = {}
    campaign.capture_workers = {
        chain: FakeCaptureWorkerV1(_Capture()) for chain in CHAINS}
    campaign._reopen_main_thread_runtimes_after_parallel_drain = lambda: None
    owner_threads: list[int] = []
    opened = 0
    closed = 0
    lock = threading.Lock()

    def worker_session(chain: str, *, boundary: str, commands, results) -> None:
        nonlocal opened, closed
        if chain == fail_chain:
            error = RuntimeError(f"INJECTED_WORKER_FAILURE:{chain}")
            results.put({
                "kind": "session_error", "chain": chain, "iteration": 0,
                "error": error, "exception_type": type(error).__name__,
                "message": str(error), "owner_thread": threading.get_ident(),
            })
            raise error
        thread_id = threading.get_ident()
        connection = sqlite3.connect(queues[chain])
        with lock:
            opened += 1
            owner_threads.append(thread_id)
        class Runtime:
            def process_cycle(self, *, now_utc: str, record_telemetry: bool,
                              ingest_source: bool,
                              canonical_drain: bool) -> dict:
                before = connection.execute(
                    "SELECT COUNT(*) FROM task WHERE state='PENDING'"
                ).fetchone()[0]
                rows = connection.execute(
                    "SELECT identity FROM task WHERE state='PENDING' ORDER BY identity LIMIT 100"
                ).fetchall()
                connection.executemany(
                    "UPDATE task SET state='DONE' WHERE identity=?", rows,
                )
                connection.commit()
                pending = connection.execute(
                    "SELECT COUNT(*) FROM task WHERE state='PENDING'"
                ).fetchone()[0]
                return {
                    "pending": pending, "failed": 0, "ledger_pending": 0,
                    "oldest_pending_age_seconds": float(pending),
                    "blocking_before": before, "attempted": len(rows),
                    "terminalized": before - pending,
                }
        try:
            campaign._serve_runtime_drain_session(
                chain, Runtime(), boundary=boundary,
                commands=commands, results=results,
            )
        finally:
            connection.close()
            with lock:
                closed += 1

    campaign._worker_owned_runtime_session = worker_session
    monkeypatch.setattr(campaign_module, "_identity_audit", lambda _: {"failures": 0})
    return campaign, paths, queues, expected, owner_threads, lambda: (opened, closed)


def test_parallel_drain_lab_twenty_consecutive_large_backlogs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    baseline_drain_threads = {
        thread.ident for thread in threading.enumerate()
        if thread.name.startswith("m3m3-final-drain")
    }
    reports = []
    for run in range(20):
        campaign, paths, queues, expected, owners, counts = _lab_campaign(
            tmp_path / f"run-{run:02d}", monkeypatch,
            already_done=500 if run == 10 else 0,
        )
        started = time.perf_counter()
        result = campaign._drain_pipeline(max_cycles=64, timeout_seconds=20)
        elapsed = time.perf_counter() - started
        progress = [json.loads(line) for line in (
            paths.root / "reports/drain-progress.jsonl"
        ).read_text(encoding="utf-8").splitlines()]
        assert progress[-1]["blocking_total"] == 0
        assert all(row["admitted_delta"] == 0 for row in progress)
        assert [row["blocking_total"] for row in progress] == sorted(
            (row["blocking_total"] for row in progress), reverse=True,
        )
        assert counts()[0] == counts()[1]
        assert owners and all(owner != threading.get_ident() for owner in owners)
        replay = {}
        for chain in CHAINS:
            with sqlite3.connect(queues[chain]) as connection:
                actual = tuple(row[0] for row in connection.execute(
                    "SELECT identity FROM task ORDER BY identity"
                ))
                pending = connection.execute(
                    "SELECT COUNT(*) FROM task WHERE state='PENDING'"
                ).fetchone()[0]
            assert actual == expected[chain]
            assert pending == 0
            replay[chain] = hashlib.sha256("\n".join(actual).encode()).hexdigest()
            assert not Path(f"{queues[chain]}-wal").exists()
            assert not Path(f"{queues[chain]}-shm").exists()
        reports.append({"run": run + 1, "initial_blocking_total": (
            3_000 if run == 10 else 4_000), "iterations": len(progress),
            "elapsed_seconds": round(elapsed, 6),
            "throughput_items_per_second": round(
                (3_000 if run == 10 else 4_000) / elapsed, 3,
            ),
            "final_blocking_total": result["blocking_total"],
            "admission_delta": sum(row["admitted_delta"] for row in progress),
            "replay_status": "MATCH", "digests": replay})
    assert len(reports) == 20
    assert all(row["final_blocking_total"] == 0 for row in reports)
    assert {
        thread.ident for thread in threading.enumerate()
        if thread.name.startswith("m3m3-final-drain")
    } == baseline_drain_threads
    print(json.dumps({"status": "PASS", "runs": reports}, sort_keys=True))


def test_parallel_drain_worker_exception_fails_closed_without_leaks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    campaign, _paths, queues, _expected, _owners, counts = _lab_campaign(
        tmp_path, monkeypatch, fail_chain="robinhood",
    )
    with pytest.raises(RuntimeError, match="INJECTED_WORKER_FAILURE:robinhood"):
        campaign._drain_pipeline(max_cycles=3, timeout_seconds=10)
    assert counts()[0] == counts()[1]
    for path in queues.values():
        with sqlite3.connect(path) as connection:
            assert connection.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        assert not Path(f"{path}-wal").exists()
        assert not Path(f"{path}-shm").exists()


def _run_sized_backlog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, total: int,
) -> dict:
    assert total % len(CHAINS) == 0
    campaign, paths, queues, expected, owners, counts = _lab_campaign(
        tmp_path, monkeypatch, backlog_per_chain=total // len(CHAINS),
    )
    started = time.perf_counter()
    result = campaign._drain_pipeline(max_cycles=128, timeout_seconds=180)
    elapsed = time.perf_counter() - started
    progress = [json.loads(line) for line in (
        paths.root / "reports/drain-progress.jsonl"
    ).read_text(encoding="utf-8").splitlines()]
    blocking = [row["blocking_after"] for row in progress]
    assert progress[0]["blocking_before"] == total
    assert blocking[-1] == 0
    assert blocking == sorted(blocking, reverse=True)
    assert all(row["admission_closed"] for row in progress)
    assert all(row["admitted_delta"] == 0 for row in progress)
    assert all(row["attempted"] == row["terminalized"] for row in progress)
    assert all(row["iteration_duration_seconds"] >= 0 for row in progress)
    assert all(row["provider_activity"]["requests_started_delta"] == 0
               for row in progress)
    assert all(set(row["per_chain"]) == set(CHAINS) for row in progress)
    assert counts()[0] == counts()[1] == len(CHAINS)
    assert owners and all(owner != threading.get_ident() for owner in owners)
    digests = {}
    for chain in CHAINS:
        with sqlite3.connect(queues[chain]) as connection:
            actual = tuple(row[0] for row in connection.execute(
                "SELECT identity FROM task ORDER BY identity"
            ))
            assert connection.execute(
                "SELECT COUNT(*) FROM task WHERE state='PENDING'"
            ).fetchone()[0] == 0
        assert actual == expected[chain]
        digests[chain] = hashlib.sha256("\n".join(actual).encode()).hexdigest()
        assert not Path(f"{queues[chain]}-wal").exists()
        assert not Path(f"{queues[chain]}-shm").exists()
    assert result["blocking_total"] == 0
    return {
        "initial_blocking_total": total,
        "initial_per_chain": total // len(CHAINS),
        "iterations": len(progress),
        "elapsed_seconds": round(elapsed, 6),
        "throughput_items_per_second": round(total / elapsed, 3),
        "final_blocking_total": 0,
        "admission_delta": 0,
        "sqlite_thread_errors": 0,
        "replay_status": "MATCH",
        "digests": digests,
    }


def test_parallel_drain_5000_blockers_repeated_three_times_with_headroom(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    reports = [
        _run_sized_backlog(tmp_path / f"run-{run}", monkeypatch, total=5_000)
        for run in range(3)
    ]
    assert all(row["elapsed_seconds"] < 180 for row in reports)
    print(json.dumps({"status": "PASS", "runs": reports}, sort_keys=True))


def test_parallel_drain_10000_blockers_scales_without_collapse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    smaller = _run_sized_backlog(tmp_path / "small", monkeypatch, total=5_000)
    larger = _run_sized_backlog(tmp_path / "large", monkeypatch, total=10_000)
    assert larger["throughput_items_per_second"] \
        >= smaller["throughput_items_per_second"] * 0.5
    print(json.dumps({
        "status": "PASS", "baseline": smaller, "scaling": larger,
    }, sort_keys=True))
