"""Offline 10,000-evaluation benchmark for V6.8.2 outcome observation."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time

import psutil


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from m3m3.data_contract.observation import ObservationValue  # noqa: E402
from m3m3.decision.outcome_observation_contract_v1 import OutcomeObservationPolicyV1
from m3m3.decision.outcome_observation_v1 import (
    FusedMarketEvidenceReaderV1, observe_decision_outcome_v1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    GENESIS_HASH_V1, SHADOW_DECISION_LEDGER_SCHEMA_V1,
    ShadowDecisionLedgerContentV1, ShadowDecisionLedgerEntryV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.fusion.v1 import TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.storage.outcome_observation_v1 import OutcomeObservationStoreV1


TOKEN = "Benchmark11111111111111111111111111111111111"
T0 = datetime(2026, 10, 15, 12, tzinfo=timezone.utc)


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sha(label: str) -> str:
    return canonical_digest({"benchmark": label})


def _entry(index: int) -> ShadowDecisionLedgerEntryV1:
    evaluation_id = f"benchmark-evaluation-{index}"
    decision_digest = _sha(f"decision-{index}")
    risk_digest = _sha(f"risk-{index}")
    entry_id = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": evaluation_id,
        "identity": {"chain": "solana", "network": "mainnet", "token_address": TOKEN},
        "decision_digest": decision_digest,
        "risk_decision_digest": risk_digest,
    })
    content = ShadowDecisionLedgerContentV1(
        entry_id, "solana", "mainnet", TOKEN, evaluation_id, _utc(T0),
        _sha(f"materialization-{index}"), _sha(f"fusion-input-{index}"),
        _sha(f"fusion-{index}"), decision_digest, _sha(f"risk-input-{index}"),
        _sha("risk-policy"), risk_digest, "WATCH", "DEFER", 0.5, 0.5, 0.5,
        0.5, (), (), (), ("WATCH_POLICY",), (), (), (), "materializer/v1",
        "fusion/v1", "decision/v1", "risk/v1", {"market": "v1"},
        {"market": "v1"}, (),
    )
    return ShadowDecisionLedgerEntryV1.seal(
        content, sequence=index + 1, created_at_utc=_utc(T0),
        previous_entry_hash=GENESIS_HASH_V1,
    )


def _snapshot(connection, seconds: int, price: int) -> None:
    observed = _utc(T0 + timedelta(seconds=seconds))

    def value(item: int, path: str):
        return ObservationValue.observed(
            float(item), unit="USD", source_path=path, observed_at=observed,
        )

    source = SourceObservation(
        f"benchmark-source-{seconds}", "sol", TOKEN, observed,
        TOKEN_INFO_SOURCE_IDENTIFIER,
        {
            "price_usd": value(price, "$.price"),
            "market_cap_usd": value(price * 1000, "$.market_cap"),
            "liquidity_usd": value(price * 100, "$.liquidity"),
        },
    )
    append_fused_snapshot(
        connection, fuse_observations((source,), fused_at_utc=observed),
    )


def _percentile(values: list[float], percentile: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * percentile))
    return ordered[index]


def run_benchmark(evaluations: int = 10_000) -> dict:
    if evaluations < 1:
        raise ValueError("evaluations must be positive")
    policy = OutcomeObservationPolicyV1()
    entries = [_entry(index) for index in range((evaluations + 3) // 4)]
    process = psutil.Process(os.getpid())
    rss_initial = process.memory_info().rss
    rss_max = rss_initial
    with tempfile.TemporaryDirectory(prefix="m3m3-outcomes-") as directory:
        root = Path(directory)
        fused_path = root / "fused.sqlite3"
        outcome_path = root / "outcomes.sqlite3"
        connection = open_fused_v1(fused_path)
        for seconds, price in (
            (0, 100), (150, 105), (300, 110), (450, 115), (600, 120),
            (900, 125), (1800, 130), (2400, 135), (3600, 140),
        ):
            _snapshot(connection, seconds, price)
        connection.commit()
        connection.close()
        selection_ms: list[float] = []
        evaluation_ms: list[float] = []
        append_ms: list[float] = []
        end_to_end_ms: list[float] = []
        boundary = _utc(T0 + timedelta(seconds=4000))
        with FusedMarketEvidenceReaderV1(fused_path) as evidence, \
                OutcomeObservationStoreV1(outcome_path) as store:
            completed = 0
            started_all = time.perf_counter_ns()
            for entry in entries:
                for horizon in policy.horizons_seconds:
                    if completed >= evaluations:
                        break
                    started = time.perf_counter_ns()
                    selection_started = time.perf_counter_ns()
                    evidence.first_at_or_after(
                        chain="solana", network="mainnet", token_address=TOKEN,
                        at_utc=entry.content.evaluated_at_utc,
                        tolerance_seconds=policy.reference_tolerance_seconds,
                        available_through_utc=boundary,
                    )
                    evidence.first_at_or_after(
                        chain="solana", network="mainnet", token_address=TOKEN,
                        at_utc=_utc(T0 + timedelta(seconds=horizon)),
                        tolerance_seconds=policy.target_tolerance_seconds,
                        available_through_utc=boundary,
                    )
                    selection_ms.append(
                        (time.perf_counter_ns() - selection_started) / 1_000_000
                    )
                    evaluation_started = time.perf_counter_ns()
                    observation = observe_decision_outcome_v1(
                        entry, horizon_seconds=horizon, evidence=evidence,
                        evaluation_boundary_utc=boundary, recorded_at_utc=boundary,
                        policy=policy,
                    )
                    evaluation_ms.append(
                        (time.perf_counter_ns() - evaluation_started) / 1_000_000
                    )
                    append_started = time.perf_counter_ns()
                    task = store.schedule(
                        ledger_entry_id=entry.ledger_entry_id,
                        evaluation_id=entry.content.evaluation_id,
                        chain="solana", network="mainnet", token_address=TOKEN,
                        horizon_seconds=horizon,
                        target_at_utc=_utc(T0 + timedelta(seconds=horizon)),
                        policy=policy, now_utc=boundary,
                    )
                    store.record(task.task_id, observation)
                    append_ms.append(
                        (time.perf_counter_ns() - append_started) / 1_000_000
                    )
                    end_to_end_ms.append(
                        (time.perf_counter_ns() - started) / 1_000_000
                    )
                    completed += 1
                    rss_max = max(rss_max, process.memory_info().rss)
                if completed >= evaluations:
                    break
            elapsed = (time.perf_counter_ns() - started_all) / 1_000_000_000
        db_size = outcome_path.stat().st_size
        rss_final = process.memory_info().rss
        return {
            "schema_version": "m3m3-outcome-observation-benchmark/v1",
            "evaluations": evaluations,
            "observations_per_second": evaluations / elapsed,
            "end_to_end_ms": {
                "average": statistics.fmean(end_to_end_ms),
                "p95": _percentile(end_to_end_ms, 0.95),
                "p99": _percentile(end_to_end_ms, 0.99),
                "max": max(end_to_end_ms),
            },
            "source_selection_ms_average": statistics.fmean(selection_ms),
            "selection_plus_derivation_ms_average": statistics.fmean(evaluation_ms),
            "append_ms_average": statistics.fmean(append_ms),
            "db_size_bytes": db_size,
            "bytes_per_observation": db_size / evaluations,
            "rss_bytes": {
                "initial": rss_initial, "final": rss_final, "max": rss_max,
            },
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evaluations", type=int, default=10_000)
    parser.add_argument("--output", type=Path)
    arguments = parser.parse_args()
    report = run_benchmark(arguments.evaluations)
    serialized = json.dumps(report, sort_keys=True, indent=2) + "\n"
    if arguments.output is not None:
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
        arguments.output.write_text(serialized, encoding="utf-8")
    print(serialized, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
