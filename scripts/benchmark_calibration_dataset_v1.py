"""Offline 10k-row benchmark for the leakage-safe calibration dataset V1."""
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


from m3m3.decision.calibration_dataset_contract_v1 import CalibrationDatasetBuildPolicyV1
from m3m3.decision.calibration_dataset_v1 import (
    audit_calibration_dataset_v1, build_calibration_dataset_row_v1,
)
from m3m3.decision.outcome_observation_contract_v1 import (
    CANONICAL_FUSED_SOURCE_V1, OutcomeEvidencePointV1,
    OutcomeObservationPolicyV1, OutcomeObservationStatusV1, OutcomeObservationV1,
)
from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    GENESIS_HASH_V1, SHADOW_DECISION_LEDGER_SCHEMA_V1,
    ShadowDecisionLedgerContentV1, ShadowDecisionLedgerEntryV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.calibration_dataset_v1 import CalibrationDatasetStoreV1


BASE = datetime(2026, 10, 15, 12, tzinfo=timezone.utc)
HORIZONS = (300, 600, 1800, 3600)


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sha(label: str) -> str:
    return canonical_digest({"benchmark": label})


def _entry(index: int, previous: str) -> ShadowDecisionLedgerEntryV1:
    token = f"BenchmarkToken{index:08d}"
    evaluation = f"benchmark-evaluation-{index}"
    decision = _sha(f"decision-{index}")
    risk = _sha(f"risk-{index}")
    identity = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": evaluation,
        "identity": {"chain": "solana", "network": "mainnet", "token_address": token},
        "decision_digest": decision, "risk_decision_digest": risk,
    })
    content = ShadowDecisionLedgerContentV1(
        identity, "solana", "mainnet", token, evaluation,
        _utc(BASE + timedelta(seconds=index)), _sha(f"materialization-{index}"),
        _sha(f"fusion-input-{index}"), _sha(f"fusion-result-{index}"), decision,
        _sha(f"risk-input-{index}"), _sha("risk-policy"), risk,
        "WATCH", "DEFER", None, 0.4, 0.5, 0.75,
        ("EXECUTION_DISABLED",), (), ("SOURCE_DECISION_WATCH",),
        ("LOW_COVERAGE",), (), ("security",), ("developer", "migration"),
        "materializer/v1", "fusion/v1", "decision/v1", "risk/v1",
        {"source:activity:trades": "trade/v1", "source:market:snapshot": "market/v1"},
        {"adapter:activity": "adapter/v1"}, (),
    )
    return ShadowDecisionLedgerEntryV1.seal(
        content, sequence=index + 1, created_at_utc=content.evaluated_at_utc,
        previous_entry_hash=previous,
    )


def _point(entry, at: datetime, role: str, value: int) -> OutcomeEvidencePointV1:
    return OutcomeEvidencePointV1(
        f"{role}-{entry.ledger_entry_id}", CANONICAL_FUSED_SOURCE_V1,
        "canonical-fused/v1", _sha(f"{role}-{entry.ledger_entry_id}"),
        entry.content.chain, entry.content.network, entry.content.token_address,
        _utc(at), Decimal(value), Decimal(value * 100), Decimal(value * 10),
    )


def _outcome(entry, horizon: int) -> OutcomeObservationV1:
    evaluated = datetime.fromisoformat(
        entry.content.evaluated_at_utc.replace("Z", "+00:00")
    )
    target_at = evaluated + timedelta(seconds=horizon)
    reference = _point(entry, evaluated, f"reference-{horizon}", 10)
    target = _point(entry, target_at, f"target-{horizon}", 12)
    policy = OutcomeObservationPolicyV1()
    return OutcomeObservationV1(
        "", entry.ledger_entry_id, entry.content.evaluation_id,
        entry.content.chain, entry.content.network, entry.content.token_address,
        entry.content.analytical_decision, entry.content.risk_decision,
        entry.content.decision_digest, entry.content.risk_decision_digest,
        entry.entry_hash, entry.content.evaluated_at_utc, horizon, _utc(target_at),
        _utc(target_at), _utc(target_at), OutcomeObservationStatusV1.COMPLETE,
        (), reference, target, "0.2", "0.2", "0.2", "0.3", "-0.05", 3,
        policy.policy_version, policy.policy_digest, policy.source_priority,
    )


def _percentile(values: list[float], percentile: float) -> float:
    ordered = sorted(values)
    position = percentile * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def benchmark(*, rows: int, output_root: Path) -> dict:
    if rows < 1 or rows % len(HORIZONS):
        raise ValueError("rows must be positive and divisible by four")
    output_root.mkdir(parents=True, exist_ok=True)
    process = psutil.Process()
    rss_initial = process.memory_info().rss
    rss_max = rss_initial
    policy = CalibrationDatasetBuildPolicyV1()
    metadata = {
        "policy_versions": {
            "materialization": "materializer/v1", "fusion": "fusion/v1",
            "decision": "decision/v1", "risk": "risk/v1",
        },
        "policy_digests": {
            "fusion": _sha("fusion-policy"), "decision": _sha("decision-policy"),
            "risk": _sha("risk-policy"),
        },
    }
    entries = []
    previous = GENESIS_HASH_V1
    for index in range(rows // len(HORIZONS)):
        entry = _entry(index, previous)
        entries.append(entry)
        previous = entry.entry_hash
    build_ms: list[float] = []
    started = time.perf_counter_ns()
    with CalibrationDatasetStoreV1(
        output_root / "dataset.sqlite3", build_id=_sha("benchmark-build"),
        policy=policy, ledger_source_digest=_sha("benchmark-ledger"),
        policy_metadata_digest=_sha("benchmark-policies"),
        outcome_source_digest=_sha("benchmark-outcome"),
    ) as store:
        for entry in entries:
            for horizon in HORIZONS:
                row_started = time.perf_counter_ns()
                row = build_calibration_dataset_row_v1(
                    entry, _outcome(entry, horizon), build_policy=policy,
                    frozen_policy_metadata=metadata,
                )
                build_ms.append((time.perf_counter_ns() - row_started) / 1_000_000.0)
                store.append(row)
            rss_max = max(rss_max, process.memory_info().rss)
        total_seconds = (time.perf_counter_ns() - started) / 1_000_000_000.0
        dataset_rows = store.rows()
        audit_started = time.perf_counter_ns()
        audit = audit_calibration_dataset_v1(
            dataset_rows, ledger_entries=entries, build_policy=policy,
        )
        audit_ms = (time.perf_counter_ns() - audit_started) / 1_000_000.0
        export_started = time.perf_counter_ns()
        jsonl = output_root / "dataset.jsonl"
        with jsonl.open("w", encoding="utf-8", newline="\n") as stream:
            for row in dataset_rows:
                stream.write(row.to_json() + "\n")
        export_ms = (time.perf_counter_ns() - export_started) / 1_000_000.0
    rss_final = process.memory_info().rss
    rss_max = max(rss_max, rss_final)
    sqlite_bytes = (output_root / "dataset.sqlite3").stat().st_size
    jsonl_bytes = (output_root / "dataset.jsonl").stat().st_size
    return {
        "schema_version": "m3m3-calibration-dataset-benchmark/v1",
        "rows": rows,
        "build_rows_per_second": round(rows / total_seconds, 3),
        "row_build_ms": {
            "avg": round(statistics.fmean(build_ms), 6),
            "p95": round(_percentile(build_ms, 0.95), 6),
            "p99": round(_percentile(build_ms, 0.99), 6),
            "max": round(max(build_ms), 6),
        },
        "sqlite_bytes": sqlite_bytes,
        "jsonl_bytes": jsonl_bytes,
        "bytes_per_row": round((sqlite_bytes + jsonl_bytes) / rows, 3),
        "audit_ms": round(audit_ms, 6),
        "audit_status": audit["status"],
        "export_ms": round(export_ms, 6),
        "rss_initial_bytes": rss_initial,
        "rss_final_bytes": rss_final,
        "rss_max_bytes": rss_max,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--output-root", type=Path)
    args = parser.parse_args()
    if args.output_root is None:
        with tempfile.TemporaryDirectory(prefix="m3m3-calibration-benchmark-") as root:
            result = benchmark(rows=args.rows, output_root=Path(root))
    else:
        result = benchmark(rows=args.rows, output_root=args.output_root)
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
