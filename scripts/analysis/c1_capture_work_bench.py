"""Compare one populated capture cycle with the round-one checkout."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "src")]

from scripts.analysis.c1_cost_bench import (
    BOUNDARY, DUE_DECISIONS, LATE_DECISIONS, SCRATCH, SIZES, WARM_BOUNDARY,
    CampaignPathsV1, ProspectiveCaptureConfigV1, ProspectiveEvidenceCaptureV1,
    Stages, _snapshot, due_token, late_token, open_fused_v1, seed,
)
from scripts.analysis.c1_cost_profile import refuse_live, safe_paths


def capture_at(root):
    paths = CampaignPathsV1.create("c1-bench", root)
    config = ProspectiveCaptureConfigV1(
        paths.runtime_root("solana"), paths.market_db, "0" * 40,
        dataset_builds_enabled=False, require_source_immutability=False,
    )
    config = replace(config, capture_policy=replace(
        config.capture_policy, max_observations_per_cycle=300,
    ))
    return ProspectiveEvidenceCaptureV1(root=paths.prospective_root("solana"), config=config,
                                        allow_test_root=True, clock=lambda: WARM_BOUNDARY)


def append_evidence(capture):
    with closing(open_fused_v1(capture.config.fused_db)) as db, db:
        for i in range(50):
            _snapshot(db, due_token(i), 7200, 125)
        for i in range(13, 13 + LATE_DECISIONS):
            for seconds in (0, *capture.config.capture_policy.horizons_seconds):
                _snapshot(db, late_token(i), seconds, 100 + seconds // 60)


def timed_cycle(capture):
    """Use production phases on new code and equivalent scopes on round one."""
    phases = Stages()
    examined = Counter(dict.fromkeys(("waiting", "missing_reexamination", "ready", "reconcile", "sufficiency"), 0))
    summary_rows = Counter()
    phase = None

    def wrap(obj, method, name, *, count_in=()):
        original = getattr(obj, method)

        def measured(*args, **kwargs):
            nonlocal phase
            previous, phase = phase, name
            try:
                with phases.stage(name):
                    result = original(*args, **kwargs)
                if previous in count_in:
                    examined[previous] += len(result)
                return result
            finally:
                phase = previous
        setattr(obj, method, measured)

    for method, name in (
        ("_discover", "discovery"), ("_reconcile_committed_outcomes", "reconcile"),
        ("_refresh_waiting_states", "waiting"), ("_requeue_late_evidence", "missing_reexamination"),
        ("_process_ready", "ready"), ("_build_dataset", "dataset"),
        ("_sufficiency_report", "sufficiency"),
    ):
        wrap(capture, method, name)
    original = capture._selected_points

    def selected(*args, **kwargs):
        examined[phase] += 1
        return original(*args, **kwargs)

    capture._selected_points = selected
    wrap(capture.state, "ready_tasks", "ready_query", count_in=("ready",))
    wrap(capture.state, "tasks", "task_query", count_in=("reconcile", "sufficiency"))
    if hasattr(capture, "_phase"):
        for method in ("summary_tasks", "summary_transitions_after"):
            def count_rows(*args, _method=method, _read=getattr(capture.state, method), **kwargs):
                for row in _read(*args, **kwargs):
                    summary_rows[_method] += 1
                    yield row
            setattr(capture.state, method, count_rows)
    else:
        wrap(capture.state, "stats", "stats")
        wrap(capture.outcomes, "stats", "stats")
        wrap(capture.outcomes, "latest_for_task", "decode")
        wrap(capture.outcomes, "observations", "decode")
        wrap(capture.outcomes, "record", "record")
    started = perf_counter()
    payload = capture.cycle(boundary_utc=BOUNDARY)
    seconds = perf_counter() - started
    latency = payload.pop("cycle_latency_ms")
    phase_ms = payload.pop("phase_latency_ms", None)
    if phase_ms is None:
        phase_ms = {k: v * 1000 for k, v in phases.seconds.items()
                    if k not in ("ready_query", "task_query")}
    assert payload["state_changes_this_cycle"] == DUE_DECISIONS, payload
    assert payload["late_outcomes_requeued_this_cycle"] == LATE_DECISIONS * 4, payload
    assert payload["outcomes_recorded_this_cycle"] == 300, payload
    return {"seconds": seconds, "cycle_latency_ms": latency, "phase_ms": phase_ms,
            "tasks_examined": dict(examined), "summary_rows": dict(summary_rows), "telemetry": payload}


def durable_delta(capture):
    result = {}
    for path, tables in (
        (capture.paths.capture_state_db, (
            ("prospective_capture_task_v1", "updated_at_utc", "task_id"),
            ("prospective_capture_transition_v1", "transitioned_at_utc", "transition_sequence"),
            ("prospective_capture_warning_v1", "emitted_at_utc", "warning_sequence"),
        )),
        (capture.paths.outcome_db, (
            ("outcome_observation_v1", "recorded_at_utc", "sequence"),
            ("outcome_observation_task_v1", "updated_at_utc", "task_id"),
        )),
    ):
        with closing(sqlite3.connect(path)) as db:
            for table, timestamp, order in tables:
                rows = db.execute(f"SELECT * FROM {table} WHERE {timestamp}=? ORDER BY {order}",
                                  (BOUNDARY,)).fetchall()
                result[table] = {"rows": len(rows), "sha256": hashlib.sha256(
                    json.dumps(rows, separators=(",", ":")).encode()).hexdigest()}
    return result


def run_lane(root, cold):
    capture = capture_at(root)
    # The shared seed uses the old schema. Open the new writer once so its
    # read-only capture connection can use the migrated fused time index.
    with closing(open_fused_v1(capture.config.fused_db)):
        pass
    capture.start()
    try:
        warm = capture.cycle(boundary_utc=WARM_BOUNDARY)
        assert warm["outcomes_recorded_this_cycle"] == 0
        append_evidence(capture)
        cold_start = None
        unbuffered_copy = False
        if cold:
            capture.close(clean_shutdown=False, verify_sources=False)
            if os.name == "nt" and shutil.which("robocopy"):
                # Give the OS fresh files without priming their pages through
                # the buffered copy used for the warm lanes.
                cold_root = root.with_name(root.name + "-unbuffered")
                copy = subprocess.run(["robocopy", str(root), str(cold_root), "/E", "/J", "/R:0", "/W:0",
                                       "/NJH", "/NJS", "/NDL", "/NFL", "/NP"], capture_output=True)
                if copy.returncode >= 8:
                    raise RuntimeError(f"unbuffered copy failed: {copy.returncode}, {copy.stdout!r}")
                root = cold_root
                unbuffered_copy = True
            started = perf_counter()
            capture = capture_at(root)
            capture.start()
            cold_start = perf_counter() - started
            for store in (capture.ledger, capture.evidence, capture.state, capture.outcomes):
                store._connection.execute("PRAGMA shrink_memory")
        result = timed_cycle(capture)
        if cold:
            result.update(startup_seconds=cold_start, unbuffered_copy=unbuffered_copy)
        result["sufficiency"] = json.loads(capture.paths.sufficiency_report.read_text(encoding="utf-8"))
    finally:
        capture.close(clean_shutdown=False, verify_sources=False)
    result["changed_rows"] = durable_delta(capture)
    return result


def invoke(root, *, baseline=None, seed_size=None, cold=False):
    args = [str(Path(__file__).resolve()), "--worker", str(root)]
    if seed_size is not None:
        args.extend(("--seed-size", str(seed_size)))
    if cold:
        args.append("--worker-cold")
    # Import the selected package before the shared harness adds its own source
    # path. All capture and storage modules then come from that checkout.
    launcher = ("import m3m3, runpy, sys; sys.argv = sys.argv[1:]; "
                "runpy.run_path(sys.argv[0], run_name='__main__')")
    if baseline is None:
        command = [sys.executable, *args]
    else:
        launcher = f"import sys; sys.path.insert(0, {str(baseline / 'src')!r}); " + launcher
        command = [sys.executable, "-c", launcher, *args]
    completed = subprocess.run(command, stdout=subprocess.PIPE, text=True, check=True)
    return json.loads(completed.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-root", type=Path)
    parser.add_argument("--out", type=Path, default=SCRATCH / "round3-capture")
    parser.add_argument("--sizes", type=int, nargs="+", default=SIZES)
    parser.add_argument("--cold-size", type=int, default=200_000)
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--worker-cold", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--seed-size", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker is not None:
        root = refuse_live(args.worker)
        if args.seed_size is not None:
            result = seed(CampaignPathsV1.create("c1-bench", root), capture_at(root),
                          args.seed_size, real_work=True)
        else:
            result = run_lane(root, args.worker_cold)
        print(json.dumps(result))
        return
    if args.baseline_root is None:
        parser.error("--baseline-root is required")
    if any(size % 4 or size < (DUE_DECISIONS + 13 + LATE_DECISIONS) * 4 for size in args.sizes):
        parser.error("--sizes must be multiples of four with room for both work batches")
    baseline = refuse_live(args.baseline_root)
    out = safe_paths(None, args.out)[1]
    out.mkdir(parents=True, exist_ok=True)
    results = []
    for size in args.sizes:
        with tempfile.TemporaryDirectory(prefix=f"capture-{size}-", dir=out) as tmp:
            root = Path(tmp) / "seed"
            print(f"{size:,} tasks: seed", flush=True)
            invoke(root, baseline=baseline, seed_size=size)
            for cold in (False, True) if size == args.cold_size else (False,):
                row = {"tasks": size, "cache": "cold_sqlite" if cold else "warm"}
                for label, source in (("old", baseline), ("new", None)):
                    lane = Path(tmp) / f"{label}-{row['cache']}"
                    shutil.copytree(root, lane)
                    print(f"{size:,} tasks: {label} {row['cache']}", flush=True)
                    row[label] = invoke(lane, baseline=source, cold=cold)
                for key in ("telemetry", "sufficiency", "changed_rows"):
                    assert row["old"][key] == row["new"][key], key
                results.append(row)
                (out / "benchmark.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
