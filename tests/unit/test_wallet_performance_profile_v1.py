"""Wallet Performance Profile V1 regression tests."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from m3m3.data_contract.observation import Availability
from m3m3.data_contract.quality import (
    DataQualityEvaluation,
    FreshnessEvaluation,
    FreshnessState,
    QualityState,
)
from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1,
    CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.fusion.v1 import (
    CanonicalFusedSnapshotV1,
    FusedFeatureValue,
    FusedIdentity,
    FusedProvenance,
    FusedSnapshotCandidate,
    FusedTime,
)
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.fused_v1 import append_fused_snapshot, open_fused_v1
from m3m3.wallet_intelligence.performance_profile_v1 import (
    build_report,
    build_wallet_performance_profiles,
    evaluate_databases,
    main,
)


BASE = datetime(2026, 9, 20, tzinfo=timezone.utc)
USDC = CanonicalAssetReferenceV1.token("usdc")


def ts(seconds: int) -> str:
    return (BASE + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def token(name: str) -> CanonicalAssetReferenceV1:
    return CanonicalAssetReferenceV1.token(name)


def trade(
    number: int,
    *,
    side: str = "BUY",
    wallet: str = "wallet-a",
    chain: str = "solana:mainnet",
    target: CanonicalAssetReferenceV1 | None = None,
    seconds: int = 100,
) -> CanonicalWalletTradeV1:
    marker = f"{number:064x}"
    target = target or token(f"token-{number}")
    return CanonicalWalletTradeV1(
        chain=chain,
        tx_hash=f"tx-{number}",
        wallet_address=wallet,
        block_timestamp_utc=ts(seconds),
        trade_type=side,
        target=CanonicalAssetAmountV1.from_raw(target, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=marker,
        source_classification_id=marker,
        source_identifier="fixture",
        raw_evidence_hash=marker,
        classification_reason_codes=(),
    )


def price(
    seconds: int,
    value: str,
    *,
    asset: CanonicalAssetReferenceV1,
    chain: str = "solana:mainnet",
    quality: str = "ACCEPT",
    source: str | None = None,
) -> CanonicalMarketPriceObservationV1:
    return CanonicalMarketPriceObservationV1(
        chain=chain,
        asset=asset,
        observed_at_utc=ts(seconds),
        price_value=Decimal(value),
        valuation_unit="USD_REFERENCE",
        source_identifier="fixture:price",
        source_observation_id=source or f"{asset.identity}:{seconds}:{value}",
        quality_status=quality,
    )


def test_profile_separates_matured_pending_and_insufficient():
    asset = token("token-a")
    row = trade(1, target=asset)

    profile = build_wallet_performance_profiles(
        [row],
        [],
        horizons=(300, 600),
        now_utc=ts(500),
    )[0]

    h300, h600 = profile.horizons
    assert h300.matured_count == 1
    assert h300.pending_count == 0
    assert h300.insufficient_count == 1
    assert h300.close_evaluable_count == 0
    assert h300.close_coverage_bps == 0
    assert h300.reason_counts == (("NO_ANCHOR_PRICE", 1),)

    assert h600.matured_count == 0
    assert h600.pending_count == 1
    assert h600.insufficient_count == 0
    assert h600.close_coverage_bps is None


def test_profile_excludes_trades_after_evaluation_cutoff():
    historical = trade(9001, wallet="wallet-cutoff", seconds=100)
    future = trade(9002, wallet="wallet-cutoff", seconds=600)
    profiles = build_wallet_performance_profiles(
        [historical, future], [], horizons=(300,), now_utc=ts(500),
    )
    assert len(profiles) == 1
    assert profiles[0].trade_count == 1
    assert profiles[0].last_trade_at_utc == ts(100).replace("Z", ".000000Z")


def test_sell_direction_is_sign_inverted_not_called_realized_pnl():
    asset = token("token-sell")
    row = trade(2, side="SELL", target=asset)
    observations = [
        price(100, "100", asset=asset),
        price(400, "80", asset=asset),
    ]

    report = build_report(
        [row],
        observations,
        horizons=(300,),
        now_utc=ts(500),
    )
    horizon = report["profiles"][0]["horizons"][0]

    assert horizon["positive_directional_close_count"] == 1
    assert horizon["positive_directional_close_rate_bps"] == 10_000
    assert horizon["median_directional_close_return_bps"] == "2000"
    assert "not realized wallet PnL" in report["interpretation"]["not_realized_pnl"]


def test_exact_even_median_and_return_concentration_are_deterministic():
    first_asset = token("token-first")
    second_asset = token("token-second")
    first = trade(3, target=first_asset)
    second = trade(4, target=second_asset)
    observations = [
        price(100, "10000", asset=first_asset),
        price(400, "11000", asset=first_asset),
        price(100, "10000", asset=second_asset),
        price(400, "12001", asset=second_asset),
    ]

    horizon = build_wallet_performance_profiles(
        [first, second],
        observations,
        horizons=(300,),
        now_utc=ts(500),
    )[0].horizons[0]

    assert horizon.median_directional_close_return_bps == Decimal("1500.5")
    assert horizon.positive_directional_close_rate_bps == 10_000
    assert horizon.largest_abs_directional_return_share_bps == 6667


def test_extreme_single_trade_dependency_is_explicit():
    first_asset = token("token-small")
    second_asset = token("token-large")
    first = trade(5, target=first_asset)
    second = trade(6, target=second_asset)
    observations = [
        price(100, "100", asset=first_asset),
        price(400, "110", asset=first_asset),
        price(100, "100", asset=second_asset),
        price(400, "190", asset=second_asset),
    ]

    horizon = build_wallet_performance_profiles(
        [first, second],
        observations,
        horizons=(300,),
        now_utc=ts(500),
    )[0].horizons[0]

    assert horizon.largest_abs_directional_return_share_bps == 9000


def test_buy_hits_sell_drops_and_degraded_price_are_descriptive():
    buy_asset = token("token-buy")
    sell_asset = token("token-exit")
    buy = trade(7, target=buy_asset)
    sell = trade(8, side="SELL", target=sell_asset)
    observations = [
        price(100, "100", asset=buy_asset, quality="DEGRADED"),
        price(200, "210", asset=buy_asset),
        price(400, "150", asset=buy_asset),
        price(100, "100", asset=sell_asset),
        price(200, "40", asset=sell_asset),
        price(400, "50", asset=sell_asset),
    ]

    horizon = build_wallet_performance_profiles(
        [buy, sell],
        observations,
        horizons=(300,),
        now_utc=ts(500),
    )[0].horizons[0]

    assert horizon.buy_evaluable_count == 1
    assert horizon.buy_plus_20_hit_count == 1
    assert horizon.buy_plus_50_hit_count == 1
    assert horizon.buy_plus_100_hit_count == 1
    assert horizon.sell_evaluable_count == 1
    assert horizon.sell_followed_by_20_drop_count == 1
    assert horizon.sell_followed_by_50_drop_count == 1
    assert horizon.degraded_price_outcome_count == 1
    assert dict(horizon.reason_counts)["DEGRADED_PRICE_SOURCE"] == 1


def test_profiles_remain_isolated_by_chain_and_wallet():
    asset_a = token("token-a")
    asset_b = token("token-b")
    rows = [
        trade(9, wallet="wallet-a", target=asset_a),
        trade(
            10,
            wallet="wallet-b",
            chain="robinhood:mainnet",
            target=asset_b,
        ),
    ]
    observations = [
        price(100, "10", asset=asset_a),
        price(400, "12", asset=asset_a),
        price(
            100,
            "20",
            asset=asset_b,
            chain="robinhood:mainnet",
        ),
        price(
            400,
            "10",
            asset=asset_b,
            chain="robinhood:mainnet",
        ),
    ]

    profiles = build_wallet_performance_profiles(
        rows,
        observations,
        horizons=(300,),
        now_utc=ts(500),
    )

    assert {
        (item.chain, item.wallet_address, item.trade_count)
        for item in profiles
    } == {
        ("solana:mainnet", "wallet-a", 1),
        ("robinhood:mainnet", "wallet-b", 1),
    }


def test_report_exposes_sample_readiness_without_quality_score():
    asset = token("token-a")
    rows = [trade(11, target=asset)]
    observations = [
        price(100, "10", asset=asset),
        price(400, "12", asset=asset),
    ]

    report = build_report(
        rows,
        observations,
        horizons=(300,),
        now_utc=ts(500),
    )

    readiness = report["summary"]["sample_readiness"]["300"]
    assert readiness["wallets_with_at_least_1_close_evaluable"] == 1
    assert readiness["wallets_with_at_least_5_close_evaluable"] == 0
    assert report["interpretation"]["quality_score"] == "NOT_IMPLEMENTED"


def fused_candidate(
    snapshot_id: str,
    *,
    asset: CanonicalAssetReferenceV1,
    fused_seconds: int,
    observed_seconds: int,
    value: str,
) -> FusedSnapshotCandidate:
    feature = FusedFeatureValue(
        int(value),
        Availability.VALUE,
        "USD",
        "GMGN:token/info",
        f"source:{snapshot_id}",
        "$.price",
        ts(observed_seconds),
        0,
        "VALUE",
    )
    snapshot = CanonicalFusedSnapshotV1(
        FusedIdentity(snapshot_id, "SOL", asset.identifier),
        FusedTime(ts(fused_seconds)),
        {"price_usd": feature},
        FusedProvenance(
            "m3m3-fusion/v1",
            "policy/v1",
            "hash",
            120,
            "contract-hash",
            (),
        ),
    )
    quality = DataQualityEvaluation(
        1,
        1,
        1,
        (),
        (),
        True,
        FreshnessEvaluation(FreshnessState.FRESH, 0, 120),
        QualityState.ACCEPT,
        (),
    )
    return FusedSnapshotCandidate(snapshot, quality, False)


def test_database_evaluator_is_read_only_and_uses_fused_prices(tmp_path):
    trades_db = tmp_path / "trades.sqlite3"
    shadow_db = tmp_path / "shadow.sqlite3"
    asset = token("token-db")
    row = trade(12, target=asset)

    with CanonicalWalletTradeStoreV1(trades_db) as store:
        store.append(row)

    connection = open_fused_v1(shadow_db)
    try:
        append_fused_snapshot(
            connection,
            fused_candidate(
                "anchor",
                asset=asset,
                fused_seconds=100,
                observed_seconds=100,
                value="10",
            ),
        )
        append_fused_snapshot(
            connection,
            fused_candidate(
                "close",
                asset=asset,
                fused_seconds=400,
                observed_seconds=400,
                value="12",
            ),
        )
        connection.commit()
    finally:
        connection.close()

    trades_before = trades_db.read_bytes()
    shadow_before = shadow_db.read_bytes()

    report = evaluate_databases(
        trades_db,
        shadow_db,
        horizons=(300,),
        now_utc=ts(500),
    )

    assert report["status"] == "OK"
    assert report["summary"]["trade_count"] == 1
    assert report["profiles"][0]["horizons"][0][
        "median_directional_close_return_bps"
    ] == "2000"
    assert trades_db.read_bytes() == trades_before
    assert shadow_db.read_bytes() == shadow_before


def test_filters_scope_report_without_cross_wallet_leakage():
    asset_a = token("token-filter-a")
    asset_b = token("token-filter-b")
    rows = [
        trade(13, wallet="wallet-a", target=asset_a),
        trade(14, wallet="wallet-b", target=asset_b),
    ]
    observations = [
        price(100, "10", asset=asset_a),
        price(400, "12", asset=asset_a),
        price(100, "10", asset=asset_b),
        price(400, "5", asset=asset_b),
    ]

    report = build_report(
        rows,
        observations,
        horizons=(300,),
        now_utc=ts(500),
        wallets={"wallet-a"},
    )

    assert report["summary"]["wallet_count"] == 1
    assert report["summary"]["trade_count"] == 1
    assert report["profiles"][0]["wallet_address"] == "wallet-a"


def test_historical_now_ignores_future_price_observations():
    asset = token("token-replay")
    row = trade(15, target=asset)
    observations = [
        price(100, "10", asset=asset),
        price(400, "12", asset=asset),
        price(900, "999", asset=asset),
    ]

    horizon = build_wallet_performance_profiles(
        [row],
        observations,
        horizons=(600,),
        now_utc=ts(500),
    )[0].horizons[0]

    assert horizon.matured_count == 0
    assert horizon.pending_count == 1
    assert horizon.close_evaluable_count == 0


def test_historical_now_does_not_use_future_anchor_or_close():
    asset = token("token-replay-close")
    row = trade(16, target=asset)
    observations = [
        price(100, "10", asset=asset),
        price(400, "12", asset=asset),
        price(700, "1000", asset=asset),
    ]

    horizon = build_wallet_performance_profiles(
        [row],
        observations,
        horizons=(300,),
        now_utc=ts(500),
    )[0].horizons[0]

    assert horizon.close_evaluable_count == 1
    assert horizon.median_directional_close_return_bps == Decimal("2000")


def test_cli_rejects_missing_databases_without_creating_them(tmp_path, capsys):
    trades = tmp_path / "missing-trades.sqlite3"
    shadow = tmp_path / "missing-shadow.sqlite3"

    result = main([
        "--trades-db",
        str(trades),
        "--shadow-db",
        str(shadow),
        "--summary-only",
    ])

    assert result == 2
    assert not trades.exists()
    assert not shadow.exists()
    payload = capsys.readouterr().out
    assert '"status":"REJECTED"' in payload
