"""Offline V6.7.3 reflex/risk gate microbenchmark."""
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
from m3m3.decision.reflex_risk_gate_v1 import decide_risk_v1  # noqa: E402
from m3m3.decision.risk_contract_v1 import (  # noqa: E402
    FeeKindV1, MarketRiskContextV1, MoneyValueV1, PortfolioRiskContextV1,
    PositionRiskContextV1, RiskGateInputV1, RiskIdentityV1, SystemRiskContextV1,
)
from m3m3.decision.risk_policy_v1 import RiskPolicyV1  # noqa: E402
from m3m3.decision.signal_contract_v1 import (  # noqa: E402
    SignalFusionInputV1, SignalNamespaceV1, SignalValueV1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals  # noqa: E402
from m3m3.decision.signal_policy_v1 import COMPONENT_NAMES  # noqa: E402


EVALUATED = "2026-10-14T12:00:00Z"
OBSERVED = "2026-10-14T11:59:50Z"
TOKEN = "So11111111111111111111111111111111111111112"


def _input() -> RiskGateInputV1:
    signal = SignalValueV1.available(
        normalized_score=0.9, confidence=1.0, quality=1.0,
        observed_at_utc=EVALUATED, source="risk-benchmark/v1",
    )
    namespace = SignalNamespaceV1(scores={"primary": signal})
    fusion = fuse_signals(SignalFusionInputV1(
        "solana", "mainnet", TOKEN, EVALUATED, "risk-benchmark-v1", "TOKEN",
        **{name: namespace for name in COMPONENT_NAMES},
    ), evaluated_at_utc=EVALUATED)
    decision = decide_fast_v1(fusion, evaluated_at_utc=EVALUATED)
    identity = RiskIdentityV1("solana", "mainnet", TOKEN)
    return RiskGateInputV1(
        decision, EVALUATED, SystemRiskContextV1(False, False),
        PortfolioRiskContextV1(
            MoneyValueV1("100000", "USD"), MoneyValueV1("100000", "USD"),
            MoneyValueV1("10000", "USD"), MoneyValueV1("-10", "USD"),
            MoneyValueV1("-10", "USD"),
        ),
        MarketRiskContextV1(
            identity, MoneyValueV1("100000", "USD"), OBSERVED, OBSERVED,
            OBSERVED, 50, 50, FeeKindV1.SOLANA_FEE,
            MoneyValueV1("5", "USD"), 0.005,
        ),
        PositionRiskContextV1(
            identity, MoneyValueV1("1000", "USD"), MoneyValueV1("2000", "USD"),
            False,
        ),
        RiskPolicyV1().policy_version,
    )


def _percentile(values: list[float], percent: int) -> float:
    rows = sorted(values)
    index = max(0, min(len(rows) - 1, (percent * len(rows) + 99) // 100 - 1))
    return rows[index]


def run(iterations: int) -> dict[str, object]:
    value = _input()
    for _ in range(500):
        decide_risk_v1(value)
    measurements: list[float] = []
    digests: set[str] = set()
    result = None
    for _ in range(iterations):
        started = time.perf_counter_ns()
        result = decide_risk_v1(value)
        measurements.append((time.perf_counter_ns() - started) / 1_000_000)
        digests.add(result.risk_decision_digest)
    assert result is not None and len(digests) == 1
    return {
        "schema_version": "m3m3-reflex-risk-gate-benchmark/v1",
        "iterations": iterations,
        "decision": result.decision.value,
        "risk_decision_digest": result.risk_decision_digest,
        "avg_ms": round(statistics.fmean(measurements), 6),
        "p95_ms": round(_percentile(measurements, 95), 6),
        "p99_ms": round(_percentile(measurements, 99), 6),
        "max_ms": round(max(measurements), 6),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--iterations", type=int, default=100_000)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be positive")
    print(json.dumps(run(args.iterations), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
