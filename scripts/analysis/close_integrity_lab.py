"""Measure both read-only SQLite sweeps on a stopped, disposable lab copy."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import statistics
import time

from m3m3.campaign.close_sqlite_integrity_v1 import run_close_integrity_v1
from m3m3.campaign.prospective_calibration_campaign_v1 import _git_head


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lab-copy", type=Path, required=True)
    parser.add_argument("--workers", type=int, choices=(1, 2, 4), required=True)
    parser.add_argument("--cut-digest", required=True, help="digest of the lab cut, including causal frontiers")
    parser.add_argument("--cache-label", required=True, help="record the cache protocol and repetition")
    parser.add_argument("--timeout-seconds", type=float, default=4200)
    args = parser.parse_args()
    root = args.lab_copy.resolve(strict=True)
    if root.name != "close-integrity-lab-copy" or not root.is_dir():
        parser.error("use a disposable copy named close-integrity-lab-copy")
    stores = sorted(root.rglob("*.sqlite3"))
    if not stores or any(path.is_symlink() or path.resolve() != path for path in stores):
        parser.error("the lab copy must contain regular SQLite stores")
    code = {"head": _git_head(), "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    started = time.monotonic()
    stop = started + args.timeout_seconds

    def remaining():
        seconds = stop - time.monotonic()
        if seconds <= 0:
            raise TimeoutError("lab integrity sweep budget exhausted")
        return seconds

    phases = {}
    for barrier in ("checkpoint", "cleanup"):
        rows, wall = run_close_integrity_v1(
            stores, workers=args.workers, code=code, cut={"barrier": barrier, "cut_digest": args.cut_digest},
            check_budget=remaining, allow_pinned_wal=False,
        )
        times = [row["elapsed_seconds"] for row in rows.values()]
        phases[barrier] = {
            "wall_seconds": wall,
            "store_p95_seconds": statistics.quantiles(times, n=20, method="inclusive")[-1] if len(times) > 1 else times[0],
            "store_max_seconds": max(times),
            "stores": {str(path.relative_to(root)): row for path, row in rows.items()},
        }
    print(json.dumps({
        "wall_seconds": time.monotonic() - started, "workers": args.workers, "code": code,
        "cache_label": args.cache_label, "phases": phases,
    }, indent=2))


if __name__ == "__main__":
    main()
