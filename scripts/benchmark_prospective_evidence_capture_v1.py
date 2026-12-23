"""Offline 10,000-schedule benchmark for V6.8.3a prospective capture."""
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
from m3m3.decision.calibration_dataset_contract_v1 import (  # noqa: E402
    CalibrationDatasetBuildPolicyV1,
)
from m3m3.decision.calibration_dataset_v1 import (  # noqa: E402
    build_calibration_dataset_row_v1,
)
from m3m3.decision.outcome_observation_contract_v1 import (  # noqa: E402
    OutcomeObservationPolicyV1,
)
from m3m3.decision.outcome_observation_v1 import (  # noqa: E402
    FusedMarketEvidenceReaderV1,
    observe_decision_outcome_v1,
)
from m3m3.decision.prospective_evidence_contract_v1 import (  # noqa: E402
    ProspectiveCapturePolicyV1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (  # noqa: E402
    GENESIS_HASH_V1,
    SHADOW_DECISION_LEDGER_SCHEMA_V1,
    ShadowDecisionLedgerContentV1,
    ShadowDecisionLedgerEntryV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest  # noqa: E402
from m3m3.fusion.v1 import (  # noqa: E402
    TOKEN_INFO_SOURCE_IDENTIFIER,
    SourceObservation,
    fuse_observations,
)
from m3m3.storage.calibration_dataset_v1 import CalibrationDatasetStoreV1  # noqa: E402
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1  # noqa: E402
from m3m3.storage.outcome_observation_v1 import OutcomeObservationStoreV1  # noqa: E402
from m3m3.storage.prospective_evidence_v1 import (  # noqa: E402
    ProspectiveCaptureStateStoreV1,
)


T0 = datetime(2026, 10, 15, 12, tzinfo=timezone.utc)


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sha(label: str) -> str:
    return canonical_digest({"prospective_benchmark": label})


def _entry(index: int, token: str) -> ShadowDecisionLedgerEntryV1:
    evaluation = f"prospective-benchmark-{index}"
    decision = _sha(f"decision-{index}")
    risk = _sha(f"risk-{index}")
    entry_id = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": evaluation,
        "identity": {
            "chain": "solana", "network": "mainnet", "token_address": token,
        },
        "decision_digest": decision, "risk_decision_digest": risk,
    })
    content = ShadowDecisionLedgerContentV1(
        entry_id, "solana", "mainnet", token, evaluation, _utc(T0),
        _sha(f"materialization-{index}"), _sha(f"fusion-input-{index}"),
        _sha(f"fusion-{index}"), decision, _sha(f"risk-input-{index}"),
        _sha("risk-policy"), risk, "WATCH", "DEFER", None, 0.4, 0.5, 0.75,
        ("EXECUTION_DISABLED",), (), ("SOURCE_DECISION",), ("RISK_REASON",),
        (), ("market",), (), "materializer/v1", "fusion/v1", "decision/v1",
        "risk/v1", {"market": "v1"}, {"market": "v1"}, (),
    )
    return ShadowDecisionLedgerEntryV1.seal(
        content, sequence=index + 1, created_at_utc=_utc(T0),
        previous_entry_hash=GENESIS_HASH_V1,
    )


def _snapshot(connection, token: str, seconds: int, price: int) -> None:
    observed = _utc(T0 + timedelta(seconds=seconds))

    def value(item: int, path: str):
        return ObservationValue.observed(
            float(item), unit="USD", source_path=path, observed_at=observed,
        )

    source = SourceObservation(
        f"prospective-benchmark-{token}-{seconds}", "sol", token, observed,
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


def _percentile(values: list[float], ratio: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * ratio))]


def _latencies(values: list[float]) -> dict[str, float]:
    return {
        "average": statistics.fmean(values),
        "p95": _percentile(values, 0.95),
        "p99": _percentile(values, 0.99),
        "max": max(values),
    }


def run_benchmark(schedules: int = 10_000, tokens: int = 50) -> dict:
    if schedules < 1 or tokens < 1:
        raise ValueError("schedules and tokens must be positive")
    token_ids = tuple(
        f"BenchmarkToken{index:04d}111111111111111111111111111"
        for index in range(tokens)
    )
    entries = tuple(_entry(index, token_ids[index % tokens]) for index in range(schedules))
    capture_policy = ProspectiveCapturePolicyV1(
        horizons_seconds=(300,), max_scheduled_pending=schedules,
        max_observations_per_cycle=schedules,
        max_decisions_discovered_per_cycle=schedules,
    )
    outcome_policy = OutcomeObservationPolicyV1(horizons_seconds=(300,))
    dataset_policy = CalibrationDatasetBuildPolicyV1(included_horizons=(300,))
    frozen = {
        "policy_versions": {
            "materialization": "materializer/v1", "fusion": "fusion/v1",
            "decision": "decision/v1", "risk": "risk/v1",
        },
        "policy_digests": {
            "fusion": _sha("fusion-policy"),
            "decision": _sha("decision-policy"), "risk": _sha("risk-policy"),
        },
    }
    process = psutil.Process(os.getpid())
    rss_initial = process.memory_info().rss
    rss_max = rss_initial
    with tempfile.TemporaryDirectory(prefix="m3m3-prospective-") as directory:
        root = Path(directory)
        fused_path = root / "fused.sqlite3"
        connection = open_fused_v1(fused_path)
        for token in token_ids:
            for seconds, price in ((0, 100), (150, 105), (300, 110)):
                _snapshot(connection, token, seconds, price)
        connection.commit()
        connection.close()

        scheduler_ms: list[float] = []
        state_path = root / "capture-state.sqlite3"
        with ProspectiveCaptureStateStoreV1(
            state_path, run_id="benchmark", policy=capture_policy,
        ) as state:
            started_scheduler = time.perf_counter_ns()
            for entry in entries:
                started = time.perf_counter_ns()
                state.discover_entry(
                    entry, policy=capture_policy, now_utc=_utc(T0),
                )
                scheduler_ms.append((time.perf_counter_ns() - started) / 1_000_000)
            scheduler_seconds = (
                time.perf_counter_ns() - started_scheduler
            ) / 1_000_000_000

        outcome_path = root / "outcomes.sqlite3"
        outcomes = []
        evaluation_ms: list[float] = []
        with FusedMarketEvidenceReaderV1(fused_path) as evidence, \
                OutcomeObservationStoreV1(outcome_path) as store:
            started_evaluation = time.perf_counter_ns()
            for entry in entries:
                started = time.perf_counter_ns()
                observation = observe_decision_outcome_v1(
                    entry, horizon_seconds=300, evidence=evidence,
                    evaluation_boundary_utc=_utc(T0 + timedelta(seconds=500)),
                    recorded_at_utc=_utc(T0 + timedelta(seconds=500)),
                    policy=outcome_policy,
                )
                task = store.schedule(
                    ledger_entry_id=entry.ledger_entry_id,
                    evaluation_id=entry.content.evaluation_id,
                    chain="solana", network="mainnet",
                    token_address=entry.content.token_address,
                    horizon_seconds=300,
                    target_at_utc=_utc(T0 + timedelta(seconds=300)),
                    policy=outcome_policy,
                    now_utc=_utc(T0 + timedelta(seconds=500)),
                )
                store.record(task.task_id, observation)
                outcomes.append(observation)
                evaluation_ms.append((time.perf_counter_ns() - started) / 1_000_000)
                rss_max = max(rss_max, process.memory_info().rss)
            evaluation_seconds = (
                time.perf_counter_ns() - started_evaluation
            ) / 1_000_000_000

        dataset_path = root / "dataset.sqlite3"
        dataset_ms: list[float] = []
        with CalibrationDatasetStoreV1(
            dataset_path, build_id=_sha("build"), policy=dataset_policy,
            ledger_source_digest=_sha("ledger"),
            policy_metadata_digest=_sha("policy-metadata"),
            outcome_source_digest=_sha("outcomes"),
        ) as dataset:
            started_dataset = time.perf_counter_ns()
            for entry, observation in zip(entries, outcomes):
                started = time.perf_counter_ns()
                dataset.append(build_calibration_dataset_row_v1(
                    entry, observation, build_policy=dataset_policy,
                    frozen_policy_metadata=frozen,
                ))
                dataset_ms.append((time.perf_counter_ns() - started) / 1_000_000)
                rss_max = max(rss_max, process.memory_info().rss)
            dataset_seconds = (
                time.perf_counter_ns() - started_dataset
            ) / 1_000_000_000
        db_size = sum(
            path.stat().st_size for path in (state_path, outcome_path, dataset_path)
        )
        rss_final = process.memory_info().rss
        return {
            "schema_version": "m3m3-prospective-evidence-benchmark/v1",
            "scheduled_horizon_observations": schedules,
            "tokens": tokens,
            "scheduler_ops_per_second": schedules / scheduler_seconds,
            "outcome_evaluations_per_second": schedules / evaluation_seconds,
            "dataset_build_rows_per_second": schedules / dataset_seconds,
            "latency_ms": {
                "scheduler": _latencies(scheduler_ms),
                "outcome_evaluation_and_append": _latencies(evaluation_ms),
                "dataset_row_build_and_append": _latencies(dataset_ms),
            },
            "db_size_bytes": db_size,
            "bytes_per_schedule": db_size / schedules,
            "rss_bytes": {
                "initial": rss_initial, "final": rss_final, "max": rss_max,
            },
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schedules", type=int, default=10_000)
    parser.add_argument("--tokens", type=int, default=50)
    parser.add_argument("--output", type=Path)
    arguments = parser.parse_args()
    report = run_benchmark(arguments.schedules, arguments.tokens)
    serialized = json.dumps(report, sort_keys=True, indent=2) + "\n"
    if arguments.output is not None:
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
        arguments.output.write_text(serialized, encoding="utf-8")
    print(serialized, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
