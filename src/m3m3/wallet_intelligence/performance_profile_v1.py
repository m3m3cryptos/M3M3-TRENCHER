"""Read-only Wallet Performance Profile V1 evaluation.

This module is descriptive only. It measures prospective wallet trade outcomes,
coverage, sample size and return concentration. It does not create a Wallet
Quality Score and does not affect signals, risk or execution.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterable, Sequence

from m3m3.core.config import DATA_DIR
from m3m3.events.canonical_trade_v1 import CanonicalWalletTradeV1
from m3m3.events.wallet_performance_profile_v1 import (
    WalletHorizonPerformanceV1,
    WalletPerformanceProfileV1,
)
from m3m3.events.wallet_trade_outcome_v1 import (
    CanonicalMarketPriceObservationV1,
    WalletTradeMarketOutcomeV1,
)
from m3m3.events.wallet_v1 import utc_timestamp
from m3m3.normalization.fused_market_price_v1 import load_fused_market_prices
from m3m3.wallet_intelligence.trade_outcome_v1 import (
    DEFAULT_HORIZONS_SECONDS,
    evaluate_trade_market_outcome,
)


REPORT_SCHEMA_VERSION = "wallet-performance-report/v1"
DEFAULT_COHORT_DIR = DATA_DIR / "prospective" / "cohort_gmgn_v1"
DEFAULT_TRADES_DB = DEFAULT_COHORT_DIR / "trades.sqlite3"
DEFAULT_SHADOW_DB = DEFAULT_COHORT_DIR / "shadow.sqlite3"
SAMPLE_THRESHOLDS = (1, 5, 10, 25, 50, 100, 200)


def _timestamp(value: str) -> datetime:
    return datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))


def _median_decimal(values: Sequence[int]) -> Decimal | None:
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return Decimal(ordered[middle])
    return (Decimal(ordered[middle - 1]) + Decimal(ordered[middle])) / Decimal(2)


def _ratio_bps(numerator: int, denominator: int) -> int | None:
    if denominator <= 0:
        return None
    return numerator * 10_000 // denominator


def _directional_close_bps(outcome: WalletTradeMarketOutcomeV1) -> int | None:
    value = outcome.close_return_bps
    if value is None:
        return None
    return value if outcome.trade_type == "BUY" else -value


def _largest_abs_share_bps(values: Sequence[int]) -> int | None:
    absolute = [abs(value) for value in values]
    total = sum(absolute)
    if not absolute or total == 0:
        return None
    return max(absolute) * 10_000 // total


def _is_matured(
    trade: CanonicalWalletTradeV1,
    horizon_seconds: int,
    now: datetime,
) -> bool:
    return now >= (
        _timestamp(trade.block_timestamp_utc)
        + timedelta(seconds=horizon_seconds)
    )


def _build_horizon(
    trades: Sequence[CanonicalWalletTradeV1],
    observations_by_asset: dict[tuple[str, str], tuple[CanonicalMarketPriceObservationV1, ...]],
    horizon_seconds: int,
    now: datetime,
) -> WalletHorizonPerformanceV1:
    matured = [
        trade
        for trade in trades
        if _is_matured(trade, horizon_seconds, now)
    ]
    outcomes = [
        evaluate_trade_market_outcome(
            trade,
            observations_by_asset.get(
                (trade.chain, trade.target.asset.identity),
                (),
            ),
            horizon_seconds,
        )
        for trade in matured
    ]

    directional = [
        value
        for outcome in outcomes
        if (value := _directional_close_bps(outcome)) is not None
    ]
    mfe = [
        outcome.max_favorable_excursion_bps
        for outcome in outcomes
        if outcome.max_favorable_excursion_bps is not None
    ]
    mae = [
        outcome.max_adverse_excursion_bps
        for outcome in outcomes
        if outcome.max_adverse_excursion_bps is not None
    ]

    buy_evaluable = [
        outcome
        for outcome in outcomes
        if outcome.trade_type == "BUY"
        and outcome.hit_plus_20pct is not None
    ]
    sell_evaluable = [
        outcome
        for outcome in outcomes
        if outcome.trade_type == "SELL"
        and outcome.sell_followed_by_20pct_drop is not None
    ]

    reasons = Counter(
        reason
        for outcome in outcomes
        for reason in outcome.reason_codes
    )

    positive = sum(value > 0 for value in directional)
    flat = sum(value == 0 for value in directional)
    negative = sum(value < 0 for value in directional)

    return WalletHorizonPerformanceV1(
        horizon_seconds=horizon_seconds,
        trade_count=len(trades),
        matured_count=len(matured),
        pending_count=len(trades) - len(matured),
        complete_count=sum(
            outcome.coverage_status == "COMPLETE" for outcome in outcomes
        ),
        partial_count=sum(
            outcome.coverage_status == "PARTIAL" for outcome in outcomes
        ),
        insufficient_count=sum(
            outcome.coverage_status == "INSUFFICIENT" for outcome in outcomes
        ),
        close_evaluable_count=len(directional),
        close_coverage_bps=_ratio_bps(len(directional), len(matured)),
        positive_directional_close_count=positive,
        flat_directional_close_count=flat,
        negative_directional_close_count=negative,
        positive_directional_close_rate_bps=_ratio_bps(
            positive,
            len(directional),
        ),
        median_directional_close_return_bps=_median_decimal(directional),
        median_max_favorable_excursion_bps=_median_decimal(mfe),
        median_max_adverse_excursion_bps=_median_decimal(mae),
        buy_evaluable_count=len(buy_evaluable),
        buy_plus_20_hit_count=sum(
            outcome.hit_plus_20pct is True for outcome in buy_evaluable
        ),
        buy_plus_50_hit_count=sum(
            outcome.hit_plus_50pct is True for outcome in buy_evaluable
        ),
        buy_plus_100_hit_count=sum(
            outcome.hit_plus_100pct is True for outcome in buy_evaluable
        ),
        sell_evaluable_count=len(sell_evaluable),
        sell_followed_by_20_drop_count=sum(
            outcome.sell_followed_by_20pct_drop is True
            for outcome in sell_evaluable
        ),
        sell_followed_by_50_drop_count=sum(
            outcome.sell_followed_by_50pct_drop is True
            for outcome in sell_evaluable
        ),
        largest_abs_directional_return_share_bps=_largest_abs_share_bps(
            directional
        ),
        degraded_price_outcome_count=sum(
            "DEGRADED" in outcome.price_quality_statuses
            for outcome in outcomes
        ),
        reason_counts=tuple(sorted(reasons.items())),
    )


def build_wallet_performance_profiles(
    trades: Iterable[CanonicalWalletTradeV1],
    observations,
    *,
    horizons: Sequence[int] = DEFAULT_HORIZONS_SECONDS,
    now_utc: str | None = None,
) -> tuple[WalletPerformanceProfileV1, ...]:
    """Build deterministic descriptive profiles without persistence."""
    trades = tuple(trades)
    observations = tuple(observations)
    horizons = tuple(horizons)

    if not horizons or len(set(horizons)) != len(horizons):
        raise ValueError("horizons must be nonempty and unique")
    if any(type(value) is not int or value <= 0 for value in horizons):
        raise ValueError("horizons must be positive exact integer seconds")
    horizons = tuple(sorted(horizons))

    if any(not isinstance(trade, CanonicalWalletTradeV1) for trade in trades):
        raise ValueError("validated canonical wallet trades required")
    if any(
        not isinstance(item, CanonicalMarketPriceObservationV1)
        for item in observations
    ):
        raise ValueError("validated canonical market observations required")

    now_value = utc_timestamp(
        now_utc
        or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    )
    now = _timestamp(now_value)

    observation_groups: dict[
        tuple[str, str],
        list[CanonicalMarketPriceObservationV1],
    ] = defaultdict(list)
    for item in observations:
        if _timestamp(item.observed_at_utc) > now:
            continue
        observation_groups[(item.chain, item.asset.identity)].append(item)
    observations_by_asset = {
        key: tuple(
            sorted(
                values,
                key=lambda item: (
                    item.observed_at_utc,
                    item.observation_id,
                ),
            )
        )
        for key, values in observation_groups.items()
    }

    grouped: dict[tuple[str, str], list[CanonicalWalletTradeV1]] = defaultdict(list)
    for trade in trades:
        if _timestamp(trade.block_timestamp_utc) > now:
            continue
        grouped[(trade.chain, trade.wallet_address)].append(trade)

    profiles: list[WalletPerformanceProfileV1] = []
    for (chain, wallet), rows in sorted(grouped.items()):
        ordered = sorted(
            rows,
            key=lambda item: (
                item.block_timestamp_utc,
                item.event_id,
            ),
        )
        profiles.append(
            WalletPerformanceProfileV1(
                chain=chain,
                wallet_address=wallet,
                trade_count=len(ordered),
                buy_count=sum(item.trade_type == "BUY" for item in ordered),
                sell_count=sum(item.trade_type == "SELL" for item in ordered),
                unique_target_count=len(
                    {item.target.asset.identity for item in ordered}
                ),
                first_trade_at_utc=ordered[0].block_timestamp_utc,
                last_trade_at_utc=ordered[-1].block_timestamp_utc,
                horizons=tuple(
                    _build_horizon(
                        ordered,
                        observations_by_asset,
                        horizon,
                        now,
                    )
                    for horizon in horizons
                ),
            )
        )
    return tuple(profiles)


def _readonly(path: str | Path) -> sqlite3.Connection:
    target = Path(path).expanduser().resolve()
    if not target.is_file():
        raise FileNotFoundError(target)
    connection = sqlite3.connect(
        f"{target.as_uri()}?mode=ro",
        uri=True,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def _require_table(connection: sqlite3.Connection, table: str) -> None:
    if connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone() is None:
        raise ValueError(f"required table missing: {table}")


def load_canonical_trades_readonly(
    path: str | Path,
) -> tuple[CanonicalWalletTradeV1, ...]:
    with closing(_readonly(path)) as connection:
        _require_table(connection, "canonical_wallet_trade")
        rows = connection.execute(
            """SELECT payload_json
               FROM canonical_wallet_trade
               ORDER BY block_timestamp_utc,event_id"""
        ).fetchall()
    return tuple(
        CanonicalWalletTradeV1.from_dict(json.loads(row["payload_json"]))
        for row in rows
    )


def load_fused_prices_readonly(path: str | Path):
    with closing(_readonly(path)) as connection:
        _require_table(connection, "fused_v1_snapshots")
        return load_fused_market_prices(connection)


def _sample_readiness(
    profiles: Sequence[WalletPerformanceProfileV1],
    horizons: Sequence[int],
) -> dict[str, dict[str, int]]:
    horizons = sorted(set(horizons))
    report: dict[str, dict[str, int]] = {}
    for horizon_seconds in horizons:
        counts = [
            next(
                item.close_evaluable_count
                for item in profile.horizons
                if item.horizon_seconds == horizon_seconds
            )
            for profile in profiles
        ]
        report[str(horizon_seconds)] = {
            f"wallets_with_at_least_{threshold}_close_evaluable": sum(
                count >= threshold for count in counts
            )
            for threshold in SAMPLE_THRESHOLDS
        }
    return report


def build_report(
    trades: Sequence[CanonicalWalletTradeV1],
    observations,
    *,
    horizons: Sequence[int] = DEFAULT_HORIZONS_SECONDS,
    now_utc: str | None = None,
    chains: set[str] | None = None,
    wallets: set[str] | None = None,
    include_profiles: bool = True,
) -> dict[str, Any]:
    selected = [
        trade
        for trade in trades
        if (chains is None or trade.chain in chains)
        and (wallets is None or trade.wallet_address in wallets)
    ]
    profiles = build_wallet_performance_profiles(
        selected,
        observations,
        horizons=horizons,
        now_utc=now_utc,
    )

    horizon_totals: dict[str, dict[str, int]] = {}
    for horizon in sorted(set(horizons)):
        rows = [
            item
            for profile in profiles
            for item in profile.horizons
            if item.horizon_seconds == horizon
        ]
        horizon_totals[str(horizon)] = {
            "trade_count": sum(item.trade_count for item in rows),
            "matured_count": sum(item.matured_count for item in rows),
            "pending_count": sum(item.pending_count for item in rows),
            "complete_count": sum(item.complete_count for item in rows),
            "partial_count": sum(item.partial_count for item in rows),
            "insufficient_count": sum(item.insufficient_count for item in rows),
            "close_evaluable_count": sum(
                item.close_evaluable_count for item in rows
            ),
        }

    generated_at = utc_timestamp(
        now_utc
        or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    )
    result: dict[str, Any] = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "status": "OK",
        "read_only": True,
        "generated_at_utc": generated_at,
        "horizons_seconds": list(sorted(set(horizons))),
        "scope": {
            "chains": sorted(chains) if chains is not None else None,
            "wallets": sorted(wallets) if wallets is not None else None,
        },
        "summary": {
            "wallet_count": len(profiles),
            "trade_count": len(selected),
            "buy_count": sum(item.trade_type == "BUY" for item in selected),
            "sell_count": sum(item.trade_type == "SELL" for item in selected),
            "unique_target_count": len(
                {(item.chain, item.target.asset.identity) for item in selected}
            ),
            "horizons": horizon_totals,
            "sample_readiness": _sample_readiness(profiles, horizons),
        },
        "interpretation": {
            "positive_directional_close": (
                "BUY uses forward price return; SELL uses the sign-inverted "
                "forward price return. Positive means price moved in the "
                "direction implied by the observed trade."
            ),
            "not_realized_pnl": (
                "Directional returns are market outcomes after observed wallet "
                "trades. They are not realized wallet PnL or proof of execution quality."
            ),
            "coverage": (
                "close_coverage_bps uses only matured trade/horizon pairs. "
                "Pending pairs are kept separate from insufficient evidence."
            ),
            "concentration": (
                "largest_abs_directional_return_share_bps measures how much of "
                "absolute directional close-return magnitude comes from the "
                "single largest observation. It is descriptive, not a quality score."
            ),
            "quality_score": "NOT_IMPLEMENTED",
        },
    }
    if include_profiles:
        result["profiles"] = [profile.to_dict() for profile in profiles]
    return result


def evaluate_databases(
    trades_db: str | Path = DEFAULT_TRADES_DB,
    shadow_db: str | Path = DEFAULT_SHADOW_DB,
    *,
    horizons: Sequence[int] = DEFAULT_HORIZONS_SECONDS,
    now_utc: str | None = None,
    chains: set[str] | None = None,
    wallets: set[str] | None = None,
    include_profiles: bool = True,
) -> dict[str, Any]:
    trades = load_canonical_trades_readonly(trades_db)
    observations = load_fused_prices_readonly(shadow_db)
    return build_report(
        trades,
        observations,
        horizons=horizons,
        now_utc=now_utc,
        chains=chains,
        wallets=wallets,
        include_profiles=include_profiles,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades-db", type=Path, default=DEFAULT_TRADES_DB)
    parser.add_argument("--shadow-db", type=Path, default=DEFAULT_SHADOW_DB)
    parser.add_argument("--horizon", action="append", type=int)
    parser.add_argument("--chain", action="append")
    parser.add_argument("--wallet", action="append")
    parser.add_argument("--now-utc")
    parser.add_argument("--summary-only", action="store_true")
    parser.add_argument("--compact", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    horizons = (
        tuple(args.horizon)
        if args.horizon
        else DEFAULT_HORIZONS_SECONDS
    )
    try:
        report = evaluate_databases(
            args.trades_db,
            args.shadow_db,
            horizons=horizons,
            now_utc=args.now_utc,
            chains=set(args.chain) if args.chain else None,
            wallets=set(args.wallet) if args.wallet else None,
            include_profiles=not args.summary_only,
        )
    except (FileNotFoundError, ValueError, sqlite3.Error, json.JSONDecodeError) as exc:
        print(
            json.dumps(
                {
                    "schema_version": REPORT_SCHEMA_VERSION,
                    "status": "REJECTED",
                    "read_only": True,
                    "reason": str(exc),
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 2

    print(
        json.dumps(
            report,
            indent=None if args.compact else 2,
            sort_keys=True,
            separators=(",", ":") if args.compact else None,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "DEFAULT_SHADOW_DB",
    "DEFAULT_TRADES_DB",
    "REPORT_SCHEMA_VERSION",
    "build_report",
    "build_wallet_performance_profiles",
    "evaluate_databases",
    "load_canonical_trades_readonly",
    "load_fused_prices_readonly",
]
