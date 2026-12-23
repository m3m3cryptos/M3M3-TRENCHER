"""Offline 10k mixed append/idempotency benchmark for V6.7.4."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile
import time

from m3m3.decision.shadow_decision_ledger_contract_v1 import (
    SHADOW_DECISION_LEDGER_SCHEMA_V1, ShadowDecisionLedgerContentV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.shadow_decision_ledger_v1 import ShadowDecisionLedgerStoreV1


TOKEN = "So11111111111111111111111111111111111111112"
CREATED = "2026-10-14T12:00:00Z"


def _digest(label: str) -> str:
    return canonical_digest({"benchmark": label})


def _content(index: int) -> ShadowDecisionLedgerContentV1:
    evaluation = f"benchmark-evaluation-{index:06d}"
    decision = _digest(f"decision-{index}")
    risk = _digest(f"risk-{index}")
    entry_id = canonical_digest({
        "schema_version": SHADOW_DECISION_LEDGER_SCHEMA_V1,
        "evaluation_id": evaluation,
        "identity": {"chain": "solana", "network": "mainnet", "token_address": TOKEN},
        "decision_digest": decision, "risk_decision_digest": risk,
    })
    state = index % 3
    analytical = ("ENTER", "WATCH", "REJECT")[state]
    risk_state = ("ALLOW", "DEFER", "BLOCK")[state]
    return ShadowDecisionLedgerContentV1(
        entry_id, "solana", "mainnet", TOKEN, evaluation, CREATED,
        _digest(f"materialization-{index}"), _digest(f"input-{index}"),
        _digest(f"fusion-{index}"), decision, _digest(f"risk-input-{index}"),
        _digest("risk-policy"), risk, analytical, risk_state, 0.75, 0.8, 0.9,
        1.0, ("EXECUTION_DISABLED",), (), (), ("BENCHMARK_REASON",), (), (), (),
        "materialization/v1", "fusion/v1", "decision/v1", "risk/v1",
        {"source:benchmark": "v1"}, {"adapter:benchmark": "v1"}, (),
    )


def _percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * fraction))]


def run_benchmark(*, operations: int = 10_000, path: Path | None = None) -> dict:
    if operations < 2:
        raise ValueError("operations must be at least two")
    temporary = tempfile.TemporaryDirectory() if path is None else None
    database = Path(temporary.name) / "ledger.sqlite3" if temporary else path
    new_ms: list[float] = []
    idempotent_ms: list[float] = []
    with ShadowDecisionLedgerStoreV1(database) as store:
        for operation in range(operations):
            index = operation // 2
            content = _content(index)
            started = time.perf_counter_ns()
            store.append(content, created_at_utc=CREATED)
            elapsed = (time.perf_counter_ns() - started) / 1_000_000.0
            (new_ms if operation % 2 == 0 else idempotent_ms).append(elapsed)
        verification = store.verify()
        unique = store.entries_total
        store._connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    size = database.stat().st_size
    result = {
        "schema_version": "m3m3-shadow-decision-ledger-benchmark/v1",
        "operations": operations, "new_entries": unique,
        "idempotent_operations": operations - unique,
        "append_new_avg_ms": round(sum(new_ms) / len(new_ms), 6),
        "append_new_p95_ms": round(_percentile(new_ms, 0.95), 6),
        "append_new_p99_ms": round(_percentile(new_ms, 0.99), 6),
        "append_idempotent_avg_ms": round(
            sum(idempotent_ms) / len(idempotent_ms), 6,
        ),
        "verify_full_ledger_ms": verification.verify_ms,
        "verification_status": verification.status.value,
        "database_bytes": size,
        "approximate_bytes_per_entry": round(size / unique, 3),
    }
    if temporary is not None:
        temporary.cleanup()
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--operations", type=int, default=10_000)
    parser.add_argument("--path", type=Path)
    arguments = parser.parse_args()
    print(json.dumps(
        run_benchmark(operations=arguments.operations, path=arguments.path),
        sort_keys=True, indent=2,
    ))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
