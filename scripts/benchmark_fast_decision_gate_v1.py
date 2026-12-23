"""Offline V6.7.2 fast decision gate microbenchmark."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import statistics
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from m3m3.decision.fast_decision_gate_v1 import decide_fast_v1  # noqa: E402
from m3m3.decision.signal_contract_v1 import (  # noqa: E402
    SignalFusionInputV1, SignalNamespaceV1, SignalValueV1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals  # noqa: E402
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES  # noqa: E402


EVALUATED = "2026-10-14T12:00:00Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _fusion():
    signal = SignalValueV1.available(
        normalized_score=0.85, confidence=0.95, quality=1.0,
        observed_at_utc=EVALUATED, source="benchmark/v1",
    )
    namespace = SignalNamespaceV1(scores={"primary": signal})
    fusion_input = SignalFusionInputV1(
        "solana", "mainnet", TOKEN, EVALUATED, "gate-benchmark-v1", "TOKEN",
        **{name: namespace for name in COMPONENT_NAMES},
    )
    return fuse_signals(fusion_input, evaluated_at_utc=EVALUATED)


def _percentile(values: list[float], percent: int) -> float:
    rows = sorted(values)
    index = max(0, min(len(rows) - 1, (percent * len(rows) + 99) // 100 - 1))
    return rows[index]


def run(iterations: int) -> dict[str, object]:
    fusion = _fusion()
    for _ in range(250):
        decide_fast_v1(fusion, evaluated_at_utc=EVALUATED)
    measurements: list[float] = []
    digests: set[str] = set()
    decision = None
    for _ in range(iterations):
        started = time.perf_counter_ns()
        decision = decide_fast_v1(fusion, evaluated_at_utc=EVALUATED)
        measurements.append((time.perf_counter_ns() - started) / 1_000_000)
        digests.add(decision.decision_digest)
    assert decision is not None and len(digests) == 1
    return {
        "schema_version": "m3m3-fast-decision-gate-benchmark/v1",
        "iterations": iterations,
        "decision": decision.decision.value,
        "decision_digest": decision.decision_digest,
        "avg_ms": round(statistics.fmean(measurements), 6),
        "p95_ms": round(_percentile(measurements, 95), 6),
        "p99_ms": round(_percentile(measurements, 99), 6),
        "max_ms": round(max(measurements), 6),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--iterations", type=int, default=10_000)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be positive")
    print(json.dumps(run(args.iterations), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
