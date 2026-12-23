"""Offline V6.7.1c materialize/bind/fuse microbenchmark."""
from __future__ import annotations

import argparse
from decimal import Decimal
import json
from pathlib import Path
import statistics
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from m3m3.data_contract.observation import ObservationValue  # noqa: E402
from m3m3.decision.adapters.common_v1 import (  # noqa: E402
    SignalEvaluationIdentityV1, SignalSourceBindingV1,
)
from m3m3.decision.materializers.common_v1 import (  # noqa: E402
    append_signal_source_snapshot_v1,
)
from m3m3.decision.materializers.signal_materialization_v1 import (  # noqa: E402
    SignalMaterializationRepositoriesV1, materialize_signal_sources_v1,
)
from m3m3.decision.signal_fusion_v1 import fuse_signals  # noqa: E402
from m3m3.decision.source_binding_v1 import bind_signal_sources_v1  # noqa: E402
from m3m3.events.canonical_trade_v1 import CanonicalAssetReferenceV1  # noqa: E402
from m3m3.events.live_downstream_lineage_v1 import LiveTokenLineageWatchV1  # noqa: E402
from m3m3.events.targeted_market_watch_v1 import TargetedMarketWatchV1  # noqa: E402
from m3m3.events.wallet_performance_profile_v1 import (  # noqa: E402
    WalletHorizonPerformanceV1, WalletPerformanceProfileV1,
)
from m3m3.events.wallet_v1 import CanonicalWalletEventV1, evidence_hash  # noqa: E402
from m3m3.fusion.v1 import (  # noqa: E402
    TOKEN_INFO_SOURCE_IDENTIFIER, SourceObservation, fuse_observations,
)
from m3m3.risk.contracts import RiskAssessment  # noqa: E402
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1  # noqa: E402


TOKEN = "So11111111111111111111111111111111111111112"
OBSERVED = "2026-10-14T11:59:00Z"
EVALUATED = "2026-10-14T12:00:00Z"
IDENTITY = SignalEvaluationIdentityV1("solana", "mainnet", TOKEN)


def _wallet():
    horizon = WalletHorizonPerformanceV1(
        300, 2, 2, 0, 2, 0, 0, 2, 10_000, 1, 0, 1, 5000,
        Decimal("25"), Decimal("100"), Decimal("-50"), 1, 1, 0, 0,
        1, 1, 0, 6000, 0, (),
    )
    return (WalletPerformanceProfileV1(
        "sol", "wallet-a", 2, 1, 1, 1, "2026-10-14T11:50:00Z",
        OBSERVED, (horizon,),
    ),)


def _lineage():
    return (LiveTokenLineageWatchV1(
        "lineage-a", "solana:mainnet", "root-a", "wallet-a",
        CanonicalAssetReferenceV1.token(TOKEN), 100, 6,
        "2026-10-14T11:50:00Z", "ACTIVE", OBSERVED,
        "2026-10-14T13:00:00Z", 4, 20, 1, 0,
    ),)


def _watch():
    return (TargetedMarketWatchV1(
        "solana:mainnet", CanonicalAssetReferenceV1.token(TOKEN),
        "DISCOVERY", "trigger-a", OBSERVED, OBSERVED,
        "2026-10-14T13:00:00Z", 60, "ACTIVE", None, None,
        "2026-10-14T12:01:00Z", 0, 0,
    ),)


def _market():
    def value(item, unit, path):
        return ObservationValue.observed(
            item, unit=unit, source_path=path, observed_at=OBSERVED,
        )

    source = SourceObservation(
        "benchmark-market", "sol", TOKEN, OBSERVED,
        TOKEN_INFO_SOURCE_IDENTIFIER,
        {
            "liquidity_usd": value(200.0, "USD", "$.liquidity"),
            "holder_count": value(25, "count", "$.holders"),
            "price_usd": value(2.0, "USD", "$.price"),
            "market_cap_usd": value(1000.0, "USD", "$.market_cap"),
            "volume_24h_usd": value(100.0, "USD", "$.volume"),
            "buy_count_24h": value(3, "count", "$.buys"),
            "sell_count_24h": value(1, "count", "$.sells"),
            "swap_count_24h": value(4, "count", "$.swaps"),
        },
    )
    return fuse_observations((source,), fused_at_utc=OBSERVED).snapshot


def _append(store, component, payload):
    source = SignalSourceBindingV1(
        "solana", "mainnet", TOKEN, OBSERVED, f"benchmark:{component}",
        "v1", f"benchmark:{component}:1", payload,
    )
    append_signal_source_snapshot_v1(
        store, component=component, source=source, persisted_at_utc=OBSERVED,
    )


def _percentile(values, percent):
    rows = sorted(values)
    index = max(0, min(len(rows) - 1, int((percent / 100) * len(rows) + 0.999999) - 1))
    return rows[index]


def _summary(values):
    return {
        "avg_ms": round(statistics.fmean(values), 6),
        "p95_ms": round(_percentile(values, 95), 6),
        "p99_ms": round(_percentile(values, 99), 6),
        "max_ms": round(max(values), 6),
    }


def run(iterations: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="m3m3-materialization-benchmark-") as root:
        with SignalSourceHistoryStoreV1(Path(root) / "history.sqlite3") as history:
            _append(history, "wallet", _wallet())
            _append(history, "lineage", _lineage())
            activity_raw = b"benchmark-activity"
            _append(history, "activity", (CanonicalWalletEventV1(
                chain="sol", tx_hash="benchmark-tx", event_index=0,
                block_timestamp_utc=OBSERVED, wallet_address="wallet-a",
                token_address=TOKEN, event_type="BUY", token_amount=Decimal("10"),
                token_decimals=6, usd_value=Decimal("25"),
                source_identifier="benchmark:activity/v1",
                source_event_id="benchmark-event",
                raw_evidence_hash=evidence_hash(activity_raw),
                observed_at_utc=OBSERVED,
            ),))
            _append(history, "market_watch", _watch())
            market = _market()
            _append(history, "market", market)
            _append(history, "liquidity", market)
            _append(history, "security", RiskAssessment(
                status="LEGACY_ASSESSMENT", hard_reject=False, risk_score=20,
                quality_score=80, confidence="HIGH", reject_reasons=(),
            ))
            _append(history, "holder", {
                "returned_holders": 20, "top5_concentration": 0.4,
                "top10_concentration": 0.6, "fresh_wallet_rate": 0.2,
                "synchronized_rate": 0.1, "synchronized_count": 2,
            })
            _append(history, "developer", {
                "chain": "sol", "address": "creator-a", "token_count": 10,
                "labeled_count": 8, "rug_rate": 0.1, "failure_rate": 0.2,
                "success_rate": 0.7, "outcomes": {"RUG": 1, "SUCCESS": 7},
            })
            repositories = SignalMaterializationRepositoriesV1(history=history)
            measurements = {"materialize": [], "bind": [], "fusion": [], "total": []}
            for index in range(iterations + 25):
                total_start = time.perf_counter_ns()
                started = time.perf_counter_ns()
                materialized = materialize_signal_sources_v1(
                    identity=IDENTITY, evaluated_at_utc=EVALUATED,
                    repositories=repositories,
                )
                materialize_ms = (time.perf_counter_ns() - started) / 1_000_000
                started = time.perf_counter_ns()
                bound = bind_signal_sources_v1(
                    identity=IDENTITY, evaluated_at_utc=EVALUATED,
                    evaluation_id="benchmark-v1", sources=materialized.sources,
                )
                bind_ms = (time.perf_counter_ns() - started) / 1_000_000
                started = time.perf_counter_ns()
                fused = fuse_signals(bound.fusion_input, evaluated_at_utc=EVALUATED)
                fusion_ms = (time.perf_counter_ns() - started) / 1_000_000
                total_ms = (time.perf_counter_ns() - total_start) / 1_000_000
                if index >= 25:
                    measurements["materialize"].append(materialize_ms)
                    measurements["bind"].append(bind_ms)
                    measurements["fusion"].append(fusion_ms)
                    measurements["total"].append(total_ms)
            return {
                "schema_version": "m3m3-signal-materialization-benchmark/v1",
                "iterations": iterations,
                "materialization_digest": materialized.materialization_digest,
                "input_digest": bound.fusion_input.input_digest,
                "result_digest": fused.provenance.result_digest,
                "stages": {name: _summary(values) for name, values in measurements.items()},
            }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--iterations", type=int, default=1000)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be positive")
    print(json.dumps(run(args.iterations), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
