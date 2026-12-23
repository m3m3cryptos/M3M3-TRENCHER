"""Offline microbenchmark for the V6.8.1a durable intake bridge."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import statistics
import sys
import tempfile
import time

import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from m3m3.campaign.durable_decision_intake_bridge_v1 import (
    DurableDecisionIntakeBridgeV1,
)
from m3m3.decision.intake_bridge_contract_v1 import (
    DurableDecisionIntakePolicyV1, DurableDecisionIntakeSourcePathsV1,
)
from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash
from m3m3.storage.wallet_events_v1 import WalletEventStoreV1


def _timestamp(index: int) -> str:
    return (
        datetime(2026, 10, 1, tzinfo=timezone.utc)
        + timedelta(milliseconds=index)
    ).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(len(ordered) * percentile) - 1))
    return ordered[index]


def benchmark(*, rows: int, batch: int) -> dict:
    if rows < 10_000:
        raise ValueError("benchmark requires at least 10,000 source rows")
    with tempfile.TemporaryDirectory(prefix="m3m3-intake-benchmark-") as directory:
        root = Path(directory)
        source = root / "events.sqlite3"
        with WalletEventStoreV1(source) as store:
            for index in range(rows):
                token = f"BenchmarkToken{index % 1_000:04d}"
                raw = f"benchmark-{index}".encode()
                event = CanonicalWalletEventV1(
                    "sol", f"benchmark-signature-{index}", 0, f"wallet-{index % 50}",
                    token, _timestamp(index), _timestamp(index), "BUY",
                    Decimal("1"), 6, "benchmark:offline/v1", f"event-{index}",
                    evidence_hash(raw), usd_value=Decimal("1"),
                )
                store.append(event, raw)
        policy = DurableDecisionIntakePolicyV1(
            batch_per_source=batch, max_rows_per_cycle=batch,
        )
        rss_initial = psutil.Process().memory_info().rss
        rss_max = rss_initial
        cycle_per_row_ms: list[float] = []
        started = time.perf_counter()
        with DurableDecisionIntakeBridgeV1(
            root=root / "output",
            sources=DurableDecisionIntakeSourcePathsV1(canonical_events=source),
            chain="solana", network="mainnet", policy=policy,
            allow_test_root=True, code_head="OFFLINE_BENCHMARK",
        ) as bridge:
            cycles = 0
            while True:
                cycle_started = time.perf_counter()
                result = bridge.process_cycle(evaluated_at_utc="2026-10-02T00:00:00Z")
                duration_ms = (time.perf_counter() - cycle_started) * 1_000.0
                processed = max(1, result["rows_selected"])
                cycle_per_row_ms.extend([duration_ms / processed] * result["rows_selected"])
                cycles += 1
                rss_max = max(rss_max, psutil.Process().memory_info().rss)
                if result["backlog"] == 0:
                    break
            elapsed = time.perf_counter() - started
            dedup_started = time.perf_counter()
            dedup = bridge.process_cycle(evaluated_at_utc="2026-10-02T00:00:00Z")
            dedup_ms = (time.perf_counter() - dedup_started) * 1_000.0
            state_bytes = bridge.paths.state_db.stat().st_size
            trigger_count = result["triggers"]
        rss_final = psutil.Process().memory_info().rss
        return {
            "schema_version": "m3m3-durable-decision-intake-benchmark/v1",
            "rows": rows, "cycles": cycles, "triggers": trigger_count,
            "elapsed_seconds": round(elapsed, 6),
            "rows_per_second": round(rows / elapsed, 3),
            "triggers_per_second": round(trigger_count / elapsed, 3),
            "per_row_ms": {
                "average": round(statistics.fmean(cycle_per_row_ms), 6),
                "p95": round(_percentile(cycle_per_row_ms, 0.95), 6),
                "p99": round(_percentile(cycle_per_row_ms, 0.99), 6),
                "max": round(max(cycle_per_row_ms), 6),
            },
            "dedup_pass_ms": round(dedup_ms, 6),
            "dedup_new_triggers": dedup["triggers_emitted"],
            "state_db_bytes": state_bytes,
            "rss_initial_bytes": rss_initial, "rss_final_bytes": rss_final,
            "rss_max_observed_bytes": rss_max,
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="benchmark-decision-intake-bridge")
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--batch", type=int, default=1_000)
    arguments = parser.parse_args(argv)
    print(json.dumps(
        benchmark(rows=arguments.rows, batch=arguments.batch),
        sort_keys=True, indent=2,
    ))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
