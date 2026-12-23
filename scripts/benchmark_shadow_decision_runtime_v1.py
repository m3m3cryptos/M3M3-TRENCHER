"""Offline 10k full-pipeline benchmark for V6.8.1."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile
import time

import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from m3m3.campaign.shadow_decision_runtime_v1 import (  # noqa: E402
    ShadowDecisionRiskContextsV1, ShadowDecisionRuntimeConfigV1,
    ShadowDecisionRuntimeV1,
)
from m3m3.decision.materializers.signal_materialization_v1 import (  # noqa: E402
    SignalMaterializationRepositoriesV1,
)
from m3m3.decision.risk_contract_v1 import (  # noqa: E402
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskIdentityV1, SystemRiskContextV1,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (  # noqa: E402
    ShadowDecisionRuntimePolicyV1, ShadowDecisionTriggerKindV1,
    ShadowDecisionTriggerV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest  # noqa: E402
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1  # noqa: E402


TOKEN = "So11111111111111111111111111111111111111112"
EVALUATED = "2026-10-14T12:00:00Z"


def _contexts(trigger):
    identity = RiskIdentityV1(trigger.chain, trigger.network, trigger.token_address)
    return ShadowDecisionRiskContextsV1(
        SystemRiskContextV1(False, False),
        PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("0", "USD"), MoneyValueV1("0", "USD"),
            MoneyValueV1("0", "USD"),
        ),
        MarketRiskContextV1(
            identity, MoneyValueV1("100000", "USD"), EVALUATED, EVALUATED,
            EVALUATED, 25, 50, FeeKindV1.SOLANA_FEE,
            MoneyValueV1("1", "USD"), 0.001,
        ),
        PositionRiskContextV1(
            identity, MoneyValueV1("1000", "USD"), MoneyValueV1("0", "USD"), False,
        ),
    )


def _percentile(values, fraction):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * fraction))]


def run_benchmark(*, evaluations=10_000, root: Path | None = None):
    temporary = tempfile.TemporaryDirectory() if root is None else None
    target = Path(temporary.name) / "runtime" if temporary else root
    history_path = target.parent / "history.sqlite3"
    process = psutil.Process()
    rss_initial = process.memory_info().rss
    rss_max = rss_initial
    policy = ShadowDecisionRuntimePolicyV1(
        max_pending_global=evaluations, max_pending_per_token=evaluations,
        max_evaluations_per_cycle=min(1_000, evaluations),
        evaluation_latency_warning_ms=60_000,
    )
    wall_started = time.perf_counter()
    with SignalSourceHistoryStoreV1(history_path) as history:
        config = ShadowDecisionRuntimeConfigV1(
            SignalMaterializationRepositoriesV1(history=history), _contexts,
            runtime_policy=policy,
        )
        with ShadowDecisionRuntimeV1(
            root=target, config=config, allow_test_root=True,
            now=lambda: EVALUATED, code_head="benchmark",
        ) as runtime:
            for index in range(evaluations):
                identity = f"benchmark-{index:06d}"
                runtime.admit(ShadowDecisionTriggerV1.create(
                    chain="solana", network="mainnet", token_address=TOKEN,
                    trigger_kind=ShadowDecisionTriggerKindV1.SOURCE_UPDATE,
                    trigger_identity=identity, evaluated_at_utc=EVALUATED,
                    durable_order=index, source_digest=canonical_digest({"id": identity}),
                ))
            while runtime.ledger.entries_total < evaluations:
                runtime.process_cycle(now_utc=EVALUATED)
                rss_max = max(rss_max, process.memory_info().rss)
            stage = {name: tuple(values) for name, values in runtime._latencies.items()}
            verification = runtime.ledger.verify()
    elapsed = time.perf_counter() - wall_started
    ledger_bytes = sum(
        path.stat().st_size for path in target.joinpath("ledger").glob("*") if path.is_file()
    )
    state_bytes = sum(
        path.stat().st_size for path in target.joinpath("state").glob("*") if path.is_file()
    )
    end_to_end = stage["end_to_end"]
    result = {
        "schema_version": "m3m3-shadow-decision-runtime-benchmark/v1",
        "evaluations": evaluations, "elapsed_seconds": round(elapsed, 6),
        "throughput_evaluations_per_second": round(evaluations / elapsed, 3),
        "end_to_end_avg_ms": round(sum(end_to_end) / len(end_to_end), 6),
        "end_to_end_p95_ms": round(_percentile(end_to_end, 0.95), 6),
        "end_to_end_p99_ms": round(_percentile(end_to_end, 0.99), 6),
        "end_to_end_max_ms": round(max(end_to_end), 6),
        "stage_average_ms": {
            name: round(sum(values) / len(values), 6)
            for name, values in stage.items() if name != "end_to_end"
        },
        "ledger_bytes": ledger_bytes, "runtime_state_bytes": state_bytes,
        "ledger_bytes_per_entry": round(ledger_bytes / evaluations, 3),
        "rss_initial_bytes": rss_initial, "rss_final_bytes": process.memory_info().rss,
        "rss_max_bytes": rss_max, "ledger_verification": verification.status.value,
        "ledger_verify_ms": verification.verify_ms,
    }
    if temporary is not None:
        temporary.cleanup()
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--evaluations", type=int, default=10_000)
    parser.add_argument("--root", type=Path)
    arguments = parser.parse_args()
    print(json.dumps(
        run_benchmark(evaluations=arguments.evaluations, root=arguments.root),
        sort_keys=True, indent=2,
    ))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
