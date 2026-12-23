"""Measure shadow close phases on disposable copies of a stopped campaign."""

from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from functools import partial
import json
import os
from pathlib import Path
import shutil
import sqlite3
import threading
import time
from unittest.mock import patch

from m3m3.campaign import prospective_calibration_campaign_v1 as close


CAMPAIGN = os.environ.get("M3M3_REHEARSAL_CAMPAIGN", "sample-campaign")
LAB = Path(__file__).resolve().parents[2] / ".analysis" / "close-load"
CONNECT = sqlite3.connect


def inventory(root):
    result = {}
    for path in root.rglob("*"):
        try:
            if path.is_file():
                result[path.relative_to(root).as_posix()] = path.stat().st_size
        except FileNotFoundError:
            continue  # atomic report replacement
    return result


def store_rows(root, files):
    stores = {}
    for name in sorted(files):
        path = root / name
        if path.suffix != ".sqlite3":
            continue
        with closing(CONNECT(path.as_uri() + "?mode=ro", uri=True)) as db:
            tables = db.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
            rows = {table: db.execute('SELECT count(*) FROM "' + table.replace('"', '""') + '"').fetchone()[0]
                    for (table,) in tables}
        stores[name] = {"bytes": files[name], "wal_bytes": files.get(name + "-wal", 0),
                        "shm_bytes": files.get(name + "-shm", 0), "rows": rows}
    return stores


class Measurements:
    def __init__(self, root):
        self.root = root
        self.output = root / "measurements.json"
        self.stop = threading.Event()
        self.data = {"phases": {}, "peak_copy_bytes": 0, "minimum_volume_free_bytes": None}
        self.sampler = threading.Thread(target=self.sample_until_stopped, daemon=True)

    def sample(self):
        size = 0
        for directory, _, filenames in os.walk(self.root):
            for name in filenames:
                try:
                    size += (Path(directory) / name).stat().st_size
                except FileNotFoundError:
                    continue  # atomic report replacement
        self.data["peak_copy_bytes"] = max(size, self.data["peak_copy_bytes"])
        free = shutil.disk_usage(self.root).free
        previous = self.data["minimum_volume_free_bytes"]
        self.data["minimum_volume_free_bytes"] = free if previous is None else min(free, previous)

    def sample_until_stopped(self):
        while not self.stop.wait(1):
            self.sample()

    def write(self):
        self.output.write_text(json.dumps(self.data, indent=2, sort_keys=True), encoding="utf-8")

    @contextmanager
    def phase(self, name):
        print(f"START {name}", flush=True)
        wall, cpu = time.perf_counter(), time.process_time()
        row = self.data["phases"][name] = {}
        try:
            yield row
        except BaseException as error:
            row["error"] = f"{type(error).__name__}: {error}"
            raise
        finally:
            row.update(wall=time.perf_counter() - wall, cpu=time.process_time() - cpu)
            print(f"END {name}: {row['wall']:.3f}s wall, {row['cpu']:.3f}s CPU", flush=True)
            self.write()


class FullCheckConnection(sqlite3.Connection):
    """Feed one full check to both legacy result slots without issuing quick_check."""

    def execute(self, sql, parameters=(), /):
        operation = sql.strip().upper()
        if operation == "PRAGMA QUICK_CHECK":
            self.full_result = super().execute("PRAGMA integrity_check").fetchall()
            return CheckResult(self.full_result)
        if operation == "PRAGMA INTEGRITY_CHECK" and hasattr(self, "full_result"):
            result = self.full_result
            del self.full_result
            return CheckResult(result)
        return super().execute(sql, parameters)


class CheckResult:
    def __init__(self, rows):
        self.rows = iter(rows)

    def fetchone(self):
        return next(self.rows, None)


def lab_path(name):
    root = LAB / name
    if root.parent != LAB or root.resolve() != root or not root.is_dir():
        raise ValueError(f"Expected a direct rehearsal copy under {LAB}")
    if (root / "data/trenches.db").exists() or any(p.is_symlink() or p.resolve() != p for p in root.rglob("*")):
        raise ValueError("Rehearsal copy contains a canonical database or redirected path")
    return root


class LabClose(close.ProspectiveCalibrationCampaignV1):
    def _market_supervisor_running(self):
        # This process has no market supervisor. Historical PIDs in the copy
        # belong to the forensic record and are deliberately never attached.
        return False


def relocated_manager(paths):
    contract = close._read_campaign_contract(paths.contract)
    admission = close._campaign_admission
    with patch.object(close, "_git_head", return_value=contract["code_head"]), patch.object(
        close, "_campaign_admission", partial(admission, relocated=True),
    ):
        return LabClose(paths)


def open_sealed_runtime(manager, seal):
    manager._stop_seal = seal
    manager._closing_from_seal = True
    for chain in manager.chains:
        manager.bridges[chain] = close._SealedIntakeV1(close.DurableDecisionIntakeBridgePathsV1.create(
            manager.paths.intake_root(chain), allow_test_root=True,
        ))
    manager._reopen_main_thread_runtimes_after_parallel_drain()


def rehearse(root, metrics, *, continue_after_checkpoint=False):
    paths = close.CampaignPathsV1.create(CAMPAIGN, root)
    seal = close._read_json(paths.stop_seal)
    cutoff = seal["cutoff_utc"]
    capture = close.ProspectiveEvidenceCaptureV1
    manager = relocated_manager(paths)
    metrics.data["cutoff"] = cutoff
    metrics.data["contract_code_head"] = manager.contract["code_head"]
    metrics.data["frozen_timeout_seconds"] = manager.policy.finalization_timeout_seconds
    metrics.data["replay_limit_seconds"] = manager.policy.replay_timeout_seconds
    manager._close_deadline = time.monotonic() + 10800  # measurement ceiling only
    budget = manager._require_close_time
    if continue_after_checkpoint:
        open_sealed_runtime(manager, seal)
    else:
        with metrics.phase("prepare_capture"):
            with patch.object(close, "ProspectiveEvidenceCaptureV1", partial(capture, clock=lambda: cutoff)):
                manager._open_close_retry(seal, budget)
    try:
        if not continue_after_checkpoint:
            with metrics.phase("drain_proof") as row:
                drain = manager._drain_pipeline(timeout_seconds=300)
                close._require_zero_drain_proof(drain, manager.chains)
                assert drain["admitted_delta"] == 0 and drain["blocking_total"] == 0
                assert drain["capture"] == seal["drain_proof"]["capture"]
                row.update(capture=drain["capture"], iterations=drain["iteration"], admitted_delta=drain["admitted_delta"])
            with metrics.phase("capture_stop") as row:
                progress = {}
                manager._stop_capture_workers(clean=True, progress=progress)
                row["workers"] = progress

        sweep = close._sqlite_integrity

        def measure_sweep(paths, full_check):
            assert full_check
            with metrics.phase("integrity_sweep") as row:
                with patch.object(sqlite3, "connect", partial(CONNECT, factory=FullCheckConnection)):
                    results = sweep(paths, full_check=True)
                row["stores"] = {key: {k: v for k, v in info.items() if k != "quick_check"}
                                 for key, info in results.items()}
            return results

        if continue_after_checkpoint:
            final = close._load_checkpoint(paths, paths.checkpoint_latest, strict_io=True)
        else:
            with metrics.phase("checkpoint_including_sweep"), patch.object(close, "_sqlite_integrity", measure_sweep):
                final = manager._checkpoint(full_audit=True, check_evidence_budget=budget)
        with metrics.phase("outcome_reconcile") as row:
            assert not final["sqlite_integrity_failures"], final["sqlite_integrity_failures"]
            assert final["durable_counts"]["feature_snapshots_pending"] == 0
            assert final["temporal_audit"]["violations"] == 0
            assert close.sealed_evidence_heads_v1(final["identity_audit"]) == seal["evidence_prefix_heads"]
            assert final["identity_audit"]["duplicate_final_snapshots"] == 0
            manager._verify_close_frontiers(seal["frontiers"], cutoff, budget)
            with closing(close.FeatureEvidenceStoreV1(paths.feature_root / "feature-evidence.sqlite3")) as store:
                summary = store.summary()
            row["acquisition_replay_status"] = summary["acquisition"]["status"]
            assert row["acquisition_replay_status"] == "MATCH"
            exports = close._read_json(paths.feature_root / "report.json")
            close._atomic_json(paths.feature_root / "report.json", {**exports, **summary})
            row["hashed_inputs"] = len(manager._close_input_digests(budget))
            assert manager._close_ledger_anchors(budget) == {
                chain: tuple(anchor) for chain, anchor in seal["ledger_anchors"].items()
            }
        with metrics.phase("freeze_quiesce") as row:
            snapshots, heads = manager._freeze_replay_tails(check_budget=budget)
            assert {chain: (head["sequence"], head["entry_hash"]) for chain, head in heads.items()} == {
                chain: tuple(anchor) for chain, anchor in seal["ledger_anchors"].items()
            }
            row["tail_entries"] = {chain: len(snapshot.triggers) for chain, snapshot in snapshots.items()}
            row["rolling_verified"] = {chain: data["verified_sequence"]
                                       for chain, data in manager._rolling_state()["chains"].items()}
            manager._close_pipeline(clean=True)
            row["reference_error"] = getattr(manager, "_outcome_reference_error", None)
        with metrics.phase("final_replay_tail") as row:
            with patch.object(sqlite3, "connect", partial(CONNECT, factory=FullCheckConnection)):
                replay = manager._replay(snapshots, timeout_seconds=1800, incremental=True)
            row["replay"] = {chain: {k: replay[chain][k] for k in ("status", "head_sequence", "head_entry_hash")}
                             for chain in replay}
            for chain, result in replay.items():
                assert result["status"] == "MATCH", result
                assert (result["head_sequence"], result["head_entry_hash"]) == (
                    heads[chain]["sequence"], heads[chain]["entry_hash"],
                )
                assert manager._signal_prefix(result) == manager._signal_prefix(heads[chain])
        with metrics.phase("cleanup") as row:
            with patch.object(sqlite3, "connect", partial(CONNECT, factory=FullCheckConnection)):
                cleanup = manager._final_sqlite_cleanup(final_checkpoint=final)
            row.update(stores=len(cleanup["databases"]), residual_sidecars=cleanup["residual_sidecars"],
                       open_writers=cleanup["open_writers"], orphan_processes=cleanup["orphan_processes"])
            assert cleanup["open_writers"] == 0 and cleanup["orphan_processes"] == []
    finally:
        manager._close_pipeline(clean=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("copy", help="name of a disposable copy under .analysis/close-load")
    parser.add_argument("--continue-after-checkpoint", action="store_true", help="reuse an already measured checkpoint")
    args = parser.parse_args()
    root = lab_path(args.copy)
    metrics = Measurements(root)
    if args.continue_after_checkpoint:
        metrics.data = close._read_json(metrics.output)
        if "integrity_sweep" not in metrics.data["phases"]:
            raise ValueError("The earlier rehearsal has no completed integrity measurement")
    elif metrics.output.exists():
        raise FileExistsError(metrics.output)
    metrics.sample()
    metrics.sampler.start()
    try:
        if not args.continue_after_checkpoint:
            metrics.data["input_stores"] = store_rows(root, inventory(root))
        metrics.write()
        rehearse(root, metrics, continue_after_checkpoint=args.continue_after_checkpoint)
    finally:
        metrics.stop.set()
        metrics.sampler.join()
        metrics.sample()
        metrics.write()


if __name__ == "__main__":
    main()
