"""Offline benchmark for V6.8.3b provider normalization and fusion."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from time import perf_counter

import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from m3m3.data_contract import ObservationValue  # noqa: E402
from m3m3.fusion.v1 import (
    GECKO_POOL_SOURCE_IDENTIFIER,
    TOKEN_INFO_SOURCE_IDENTIFIER,
    SourceObservation,
    fuse_observations,
)  # noqa: E402


def _percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    position = min(len(ordered) - 1, max(0, int(len(ordered) * fraction) - 1))
    return ordered[position]


def _source(index: int, source: str, observed_at: str) -> SourceObservation:
    prefix = "native" if source == GECKO_POOL_SOURCE_IDENTIFIER else "gmgn"
    fields = {
        "liquidity_usd": ObservationValue.observed(
            10_000.0 + index, unit="USD", source_path=f"$.{prefix}.liquidity",
            observed_at=observed_at,
        ),
        "holder_count": ObservationValue.observed(
            100 + index % 10, unit="count", source_path=f"$.{prefix}.holders",
            observed_at=observed_at,
        ),
        "volume_24h_usd": ObservationValue.observed(
            2_000.0 + index, unit="USD", source_path=f"$.{prefix}.volume24h",
            observed_at=observed_at,
        ),
        "volume_1h_usd": ObservationValue.observed(
            200.0 + index, unit="USD", source_path=f"$.{prefix}.volume1h",
            observed_at=observed_at,
        ),
        "buy_count_24h": ObservationValue.observed(
            60, unit="count", source_path=f"$.{prefix}.buys",
            observed_at=observed_at,
        ),
        "sell_count_24h": ObservationValue.observed(
            40, unit="count", source_path=f"$.{prefix}.sells",
            observed_at=observed_at,
        ),
        "swap_count_24h": ObservationValue.observed(
            100, unit="count", source_path=f"$.{prefix}.swaps",
            observed_at=observed_at,
        ),
        "price_usd": ObservationValue.observed(
            0.001 + index / 1_000_000_000, unit="USD",
            source_path=f"$.{prefix}.price", observed_at=observed_at,
        ),
        "market_cap_usd": ObservationValue.observed(
            50_000.0 + index, unit="USD", source_path=f"$.{prefix}.marketCap",
            observed_at=observed_at,
        ),
    }
    return SourceObservation(
        observation_id=f"{prefix}-{index}",
        chain="sol",
        address=f"token-{index}",
        captured_at_utc=observed_at,
        source_identifier=source,
        features=fields,
    )


def _stats(values: list[float]) -> dict[str, float]:
    return {
        "avg_ms": round(sum(values) / len(values), 6),
        "p95_ms": round(_percentile(values, 0.95), 6),
        "p99_ms": round(_percentile(values, 0.99), 6),
        "max_ms": round(max(values), 6),
    }


def _case(mode: str, observations: int, process: psutil.Process) -> dict:
    sources_per_fusion = 2 if mode == "native_plus_gmgn" else 1
    fusions = observations // sources_per_fusion
    construction_seconds = fusion_seconds = 0.0
    end_to_end_ms: list[float] = []
    rss_max = process.memory_info().rss
    origin = datetime(2026, 10, 15, tzinfo=timezone.utc)
    for index in range(fusions):
        observed_at = (origin + timedelta(microseconds=index)).isoformat().replace(
            "+00:00", "Z",
        )
        started = perf_counter()
        if mode == "native_only":
            sources = (_source(index, GECKO_POOL_SOURCE_IDENTIFIER, observed_at),)
        elif mode == "gmgn_only":
            sources = (_source(index, TOKEN_INFO_SOURCE_IDENTIFIER, observed_at),)
        else:
            sources = (
                _source(index, GECKO_POOL_SOURCE_IDENTIFIER, observed_at),
                _source(index, TOKEN_INFO_SOURCE_IDENTIFIER, observed_at),
            )
        constructed = perf_counter()
        fuse_observations(sources, fused_at_utc=observed_at)
        finished = perf_counter()
        construction_seconds += constructed - started
        fusion_seconds += finished - constructed
        end_to_end_ms.append((finished - started) * 1000.0)
        if index % 100 == 0:
            rss_max = max(rss_max, process.memory_info().rss)
    actual_observations = fusions * sources_per_fusion
    return {
        "provider_observations": actual_observations,
        "fused_snapshots": fusions,
        "observations_per_second": round(
            actual_observations / construction_seconds, 3,
        ),
        "fusion_per_second": round(fusions / fusion_seconds, 3),
        "end_to_end": _stats(end_to_end_ms),
        "rss_max_bytes": max(rss_max, process.memory_info().rss),
    }


def run_benchmark(observations: int = 10_000) -> dict:
    if observations < 2:
        raise ValueError("observations must be at least 2")
    process = psutil.Process(os.getpid())
    initial = process.memory_info().rss
    cases = {
        mode: _case(mode, observations, process)
        for mode in ("native_only", "gmgn_only", "native_plus_gmgn")
    }
    final = process.memory_info().rss
    return {
        "schema_version": "m3m3-shadow-source-independence-benchmark/v1",
        "offline": True,
        "configured_observations_per_case": observations,
        "cases": cases,
        "rss_bytes": {
            "initial": initial,
            "final": final,
            "max": max([initial, final] + [case["rss_max_bytes"] for case in cases.values()]),
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--observations", type=int, default=10_000)
    args = parser.parse_args(argv)
    print(json.dumps(run_benchmark(args.observations), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
