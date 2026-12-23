"""Wallet outcome Coverage Diagnostic V1 regression tests."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import sqlite3

from m3m3.events.canonical_trade_v1 import (
    CanonicalAssetAmountV1,
    CanonicalAssetReferenceV1,
    CanonicalWalletTradeV1,
)
from m3m3.events.wallet_trade_outcome_v1 import CanonicalMarketPriceObservationV1
from m3m3.wallet_intelligence.coverage_diagnostic_v1 import (
    build_coverage_diagnostic,
    load_discovery_observations_readonly,
    load_observation_trace_readonly,
    load_watch_provenance_readonly,
    main,
)


BASE = datetime(2026, 9, 20, tzinfo=timezone.utc)
TOKEN = CanonicalAssetReferenceV1.token("token-a")
USDC = CanonicalAssetReferenceV1.token("usdc")


def ts(seconds: int) -> str:
    return (BASE + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def trade(number: int = 1, *, wallet: str = "wallet-a") -> CanonicalWalletTradeV1:
    marker = f"{number:064x}"
    return CanonicalWalletTradeV1(
        chain="solana:mainnet",
        tx_hash=f"tx-{number}",
        wallet_address=wallet,
        block_timestamp_utc=ts(100),
        trade_type="BUY",
        target=CanonicalAssetAmountV1.from_raw(TOKEN, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=marker,
        source_classification_id=marker,
        source_identifier="fixture",
        raw_evidence_hash=marker,
        classification_reason_codes=(),
    )


def price(seconds: int, value: str) -> CanonicalMarketPriceObservationV1:
    return CanonicalMarketPriceObservationV1(
        chain="solana:mainnet",
        asset=TOKEN,
        observed_at_utc=ts(seconds),
        price_value=Decimal(value),
        valuation_unit="USD_REFERENCE",
        source_identifier="fixture:price",
        source_observation_id=f"price-{seconds}-{value}",
        quality_status="ACCEPT",
    )


def attempt(
    seconds: int,
    status: str = "SUCCESS",
    *,
    due_seconds: int | None = None,
) -> dict:
    return {
        "due_at_utc": ts(seconds if due_seconds is None else due_seconds),
        "attempted_at_utc": ts(seconds),
        "status": status,
        "reason_code": None if status == "SUCCESS" else "FAIL",
        "resulting_shadow_observation_id": (
            f"obs-{seconds}" if status == "SUCCESS" else None
        ),
    }


def test_no_anchor_without_watch_is_explained():
    row = trade()

    report = build_coverage_diagnostic(
        [row],
        [],
        {},
        {},
        horizons=(300,),
        now_utc=ts(500),
        sample_limit=1,
    )

    summary = report["summary_by_horizon"]["300"]
    assert summary["matured_count"] == 1
    assert summary["insufficient_count"] == 1
    assert summary["reason_counts"]["NO_ANCHOR_PRICE"] == 1
    assert summary["insufficient_watch_linkage"][
        "without_canonical_watch_trigger"
    ] == 1

    sample = report["failure_samples"]["300"][0]
    assert sample["primary_reason"] == "NO_ANCHOR_PRICE"
    assert "NO_CANONICAL_WATCH_TRIGGER" in sample["diagnostic_flags"]
    assert "NO_VALID_PRETRADE_ANCHOR_OBSERVATION" in sample[
        "diagnostic_flags"
    ]


def test_posttrade_watch_success_does_not_masquerade_as_pretrade_anchor():
    row = trade(2)
    triggers = {
        row.event_id: {
            "watch_id": "watch-1",
            "registered_at_utc": ts(105),
        }
    }
    attempts = {
        "watch-1": (
            attempt(110),
            attempt(170),
            attempt(410),
        )
    }

    report = build_coverage_diagnostic(
        [row],
        [price(110, "10"), price(170, "11"), price(400, "12")],
        triggers,
        attempts,
        horizons=(300,),
        now_utc=ts(500),
        sample_limit=1,
    )

    summary = report["summary_by_horizon"]["300"]
    assert summary["insufficient_count"] == 1
    assert summary["reason_counts"]["NO_ANCHOR_PRICE"] == 1
    linkage = summary["insufficient_watch_linkage"]
    assert linkage["with_canonical_watch_trigger"] == 1
    assert linkage["with_any_successful_watch_attempt"] == 1
    assert linkage["without_valid_pretrade_anchor_observation"] == 1

    sample = report["failure_samples"]["300"][0]
    assert sample["watch_registration_delay_seconds"] == 5
    assert sample["watch_attempts"]["success_count"] == 3
    assert sample["watch_attempts"]["success_in_pretrade_anchor_window"] == 0
    assert sample["price_window"]["valid_forward_count"] == 3


def test_prewatch_trigger_before_trade_is_distinguished_from_canonical_watch():
    row = trade(22)
    triggers = {
        row.event_id: {
            "watch_id": "watch-pre",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "DISCOVERY",
                    "trigger_id": "discovery-1",
                    "registered_at_utc": ts(40),
                },
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": row.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        }
    }
    attempts = {
        "watch-pre": (
            attempt(90),
            attempt(110),
            attempt(400),
        )
    }

    report = build_coverage_diagnostic(
        [row],
        [price(110, "10"), price(400, "12")],
        triggers,
        attempts,
        horizons=(300,),
        now_utc=ts(500),
        sample_limit=1,
    )

    sample = report["failure_samples"]["300"][0]
    assert sample["primary_reason"] == "NO_ANCHOR_PRICE"
    assert sample["prewatch"]["linkage_known"] is True
    assert sample["prewatch"]["trigger_count_before_trade"] == 1
    assert sample["prewatch"]["latest_registration_delta_seconds"] == -60
    assert "PREWATCH_TRIGGER_BEFORE_TRADE" in sample["diagnostic_flags"]
    assert (
        "SUCCESSFUL_WATCH_ATTEMPT_IN_ANCHOR_WINDOW"
        in sample["diagnostic_flags"]
    )

    linkage = report["summary_by_horizon"]["300"][
        "insufficient_watch_linkage"
    ]
    assert linkage["with_prewatch_trigger_before_trade"] == 1
    assert linkage["without_prewatch_trigger_before_trade"] == 0
    assert linkage["unknown_prewatch_linkage"] == 0
    assert linkage["with_successful_watch_attempt_in_anchor_window"] == 1


def test_no_prewatch_trigger_before_trade_is_explicit():
    row = trade(23)
    triggers = {
        row.event_id: {
            "watch_id": "watch-post",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": row.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        }
    }

    report = build_coverage_diagnostic(
        [row],
        [price(110, "10"), price(400, "12")],
        triggers,
        {"watch-post": (attempt(110), attempt(400))},
        horizons=(300,),
        now_utc=ts(500),
        sample_limit=1,
    )

    sample = report["failure_samples"]["300"][0]
    assert sample["prewatch"]["linkage_known"] is True
    assert sample["prewatch"]["trigger_count_before_trade"] == 0
    assert sample["prewatch"]["latest_registration_delta_seconds"] is None
    assert "NO_PREWATCH_TRIGGER_BEFORE_TRADE" in sample["diagnostic_flags"]


def test_attempt_clock_does_not_masquerade_as_shadow_capture_clock():
    row = trade(24)
    triggers = {
        row.event_id: {
            "watch_id": "watch-clock",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "DISCOVERY",
                    "trigger_id": "discovery-clock",
                    "registered_at_utc": ts(40),
                },
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": row.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        }
    }
    attempts = {
        "watch-clock": (
            {
                "attempted_at_utc": ts(90),
                "status": "SUCCESS",
                "reason_code": None,
                "resulting_shadow_observation_id": "obs-clock",
            },
        )
    }
    traces = {
        "obs-clock": {
            "captured_at_utc": ts(105),
            "source_identifier": "GMGN:token/info",
            "quality_state": "ACCEPT",
            "price_availability": "VALUE",
            "price_value_present": True,
            "price_quality_status": "OBSERVED",
            "fused_contributor_count": 1,
            "fused_price_source_count": 1,
        }
    }

    report = build_coverage_diagnostic(
        [row],
        [price(105, "10")],
        triggers,
        attempts,
        observation_trace_by_id=traces,
        horizons=(300,),
        now_utc=ts(500),
        sample_limit=1,
    )

    sample = report["failure_samples"]["300"][0]
    watch = sample["watch_attempts"]
    assert watch["success_in_pretrade_anchor_window"] == 1
    assert watch["captured_in_pretrade_anchor_window"] == 0
    assert watch["first_success_delta_seconds"] == -10
    assert watch["first_capture_delta_seconds"] == 5
    assert "SUCCESSFUL_WATCH_ATTEMPT_IN_ANCHOR_WINDOW" in sample[
        "diagnostic_flags"
    ]
    assert "SHADOW_CAPTURE_IN_ANCHOR_WINDOW" not in sample[
        "diagnostic_flags"
    ]


def test_real_shadow_capture_traces_price_and_fusion_stages():
    row = trade(25)
    triggers = {
        row.event_id: {
            "watch_id": "watch-trace",
            "registered_at_utc": ts(100),
            "watch_trigger_history": (
                {
                    "trigger_type": "DISCOVERY",
                    "trigger_id": "discovery-trace",
                    "registered_at_utc": ts(40),
                },
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": row.event_id,
                    "registered_at_utc": ts(100),
                },
            ),
        }
    }
    attempts = {
        "watch-trace": (
            {
                "attempted_at_utc": ts(90),
                "status": "SUCCESS",
                "reason_code": None,
                "resulting_shadow_observation_id": "obs-trace",
            },
        )
    }
    traces = {
        "obs-trace": {
            "captured_at_utc": ts(90),
            "source_identifier": "GMGN:token/info",
            "quality_state": "ACCEPT",
            "price_availability": "VALUE",
            "price_value_present": True,
            "price_quality_status": "OBSERVED",
            "fused_contributor_count": 1,
            "fused_price_source_count": 1,
        }
    }

    report = build_coverage_diagnostic(
        [row],
        [],
        triggers,
        attempts,
        observation_trace_by_id=traces,
        horizons=(300,),
        now_utc=ts(500),
        sample_limit=1,
    )

    sample = report["failure_samples"]["300"][0]
    watch = sample["watch_attempts"]
    assert watch["captured_in_pretrade_anchor_window"] == 1
    assert watch["captured_with_price_value_in_anchor_window"] == 1
    assert watch["captured_anchor_contributor_to_fusion_count"] == 1
    assert watch["captured_anchor_selected_as_fused_price_count"] == 1
    flags = set(sample["diagnostic_flags"])
    assert "SHADOW_CAPTURE_IN_ANCHOR_WINDOW" in flags
    assert "SHADOW_PRICE_VALUE_IN_ANCHOR_WINDOW" in flags
    assert "ANCHOR_SHADOW_CONTRIBUTED_TO_FUSION" in flags
    assert "ANCHOR_SHADOW_SELECTED_AS_FUSED_PRICE" in flags

    linkage = report["summary_by_horizon"]["300"][
        "insufficient_watch_linkage"
    ]
    assert linkage["with_shadow_capture_in_anchor_window"] == 1
    assert linkage["with_shadow_price_value_in_anchor_window"] == 1
    assert linkage["with_anchor_shadow_contributor_to_fusion"] == 1
    assert linkage["with_anchor_shadow_selected_as_fused_price"] == 1


def test_coverage_by_prewatch_separates_matured_groups():
    first = trade(26, wallet="wallet-pre")
    second_marker = f"{27:064x}"
    second_asset = CanonicalAssetReferenceV1.token("token-b")
    second = CanonicalWalletTradeV1(
        chain="solana:mainnet",
        tx_hash="tx-27",
        wallet_address="wallet-no-pre",
        block_timestamp_utc=ts(100),
        trade_type="BUY",
        target=CanonicalAssetAmountV1.from_raw(second_asset, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=second_marker,
        source_classification_id=second_marker,
        source_identifier="fixture",
        raw_evidence_hash=second_marker,
        classification_reason_codes=(),
    )
    triggers = {
        first.event_id: {
            "watch_id": "watch-pre-group",
            "registered_at_utc": ts(100),
            "watch_trigger_history": (
                {
                    "trigger_type": "DISCOVERY",
                    "trigger_id": "discovery-group",
                    "registered_at_utc": ts(40),
                },
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": first.event_id,
                    "registered_at_utc": ts(100),
                },
            ),
        },
        second.event_id: {
            "watch_id": "watch-no-pre-group",
            "registered_at_utc": ts(100),
            "watch_trigger_history": (
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": second.event_id,
                    "registered_at_utc": ts(100),
                },
            ),
        },
    }

    report = build_coverage_diagnostic(
        [first, second],
        [price(90, "10"), price(400, "12")],
        triggers,
        {},
        horizons=(300,),
        now_utc=ts(500),
    )

    groups = report["summary_by_horizon"]["300"]["coverage_by_prewatch"]
    assert groups["with_prewatch_before_trade"]["matured_count"] == 1
    assert groups["with_prewatch_before_trade"]["evaluable_count"] == 1
    assert groups["with_prewatch_before_trade"]["evaluable_bps"] == 10_000
    assert groups["without_prewatch_before_trade"]["matured_count"] == 1
    assert groups["without_prewatch_before_trade"]["evaluable_count"] == 0
    assert groups["without_prewatch_before_trade"]["evaluable_bps"] == 0


def test_no_prewatch_discovery_split_distinguishes_selector_reach():
    first = trade(60, wallet="wallet-seen")
    marker = f"{61:064x}"
    second_asset = CanonicalAssetReferenceV1.token("token-b")
    second = CanonicalWalletTradeV1(
        chain="solana:mainnet",
        tx_hash="tx-61",
        wallet_address="wallet-unseen",
        block_timestamp_utc=ts(100),
        trade_type="BUY",
        target=CanonicalAssetAmountV1.from_raw(second_asset, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=marker,
        source_classification_id=marker,
        source_identifier="fixture",
        raw_evidence_hash=marker,
        classification_reason_codes=(),
    )
    triggers = {
        first.event_id: {
            "watch_id": "watch-seen",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": first.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        },
        second.event_id: {
            "watch_id": "watch-unseen",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": second.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        },
    }
    discovery = {
        ("solana:mainnet", TOKEN.identity): (
            {
                "observation_id": "discovery-seen",
                "captured_at_utc": ts(80),
                "quality_state": "ACCEPT",
            },
        )
    }

    report = build_coverage_diagnostic(
        [first, second],
        [],
        triggers,
        {},
        discovery_by_asset=discovery,
        horizons=(300,),
        now_utc=ts(500),
    )

    summary = report["summary_by_horizon"]["300"]
    reach = summary["discovery_reach"]
    assert reach["discovered_in_lookback_matured_count"] == 1
    assert reach["discovered_but_not_prewatched_count"] == 1
    assert reach["not_discovered_in_lookback_count"] == 1
    assert reach["prewatch_reach_of_discovered_bps"] == 0

    split = summary["without_prewatch_discovery_split"]
    assert split["discovery_available"]["matured_count"] == 1
    assert split["discovery_available"]["evaluable_count"] == 0
    assert split["no_discovery_available"]["matured_count"] == 1
    assert split["no_discovery_available"]["evaluable_count"] == 0


def test_discovery_loader_is_read_only_and_maps_chain(tmp_path):
    path = tmp_path / "shadow-discovery.sqlite3"
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE shadow_v1_observations (
                observation_id TEXT PRIMARY KEY,
                chain TEXT NOT NULL,
                address TEXT NOT NULL,
                captured_at_utc TEXT NOT NULL,
                source_identifier TEXT NOT NULL,
                quality_state TEXT NOT NULL
            );
            """
        )
        connection.executemany(
            "INSERT INTO shadow_v1_observations VALUES(?,?,?,?,?,?)",
            [
                (
                    "disc-1",
                    "sol",
                    "token-a",
                    ts(80),
                    "GMGN:market/trenches",
                    "ACCEPT",
                ),
                (
                    "disc-2",
                    "sol",
                    "token-a",
                    ts(90),
                    "GMGN:market/trenches",
                    "DEGRADED",
                ),
                (
                    "ignored",
                    "sol",
                    "token-a",
                    ts(95),
                    "GMGN:token/info",
                    "ACCEPT",
                ),
            ],
        )
        connection.commit()
    finally:
        connection.close()

    before = path.read_bytes()
    rows = load_discovery_observations_readonly(path)

    key = ("solana:mainnet", TOKEN.identity)
    assert [row["observation_id"] for row in rows[key]] == [
        "disc-1",
        "disc-2",
    ]
    assert path.read_bytes() == before


def test_prewatch_failure_diagnostics_separate_stale_and_in_window_registration():
    stale = trade(70, wallet="wallet-stale")
    marker = f"{71:064x}"
    fresh_asset = CanonicalAssetReferenceV1.token("token-fresh")
    fresh = CanonicalWalletTradeV1(
        chain="solana:mainnet",
        tx_hash="tx-71",
        wallet_address="wallet-fresh",
        block_timestamp_utc=ts(100),
        trade_type="BUY",
        target=CanonicalAssetAmountV1.from_raw(fresh_asset, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=marker,
        source_classification_id=marker,
        source_identifier="fixture",
        raw_evidence_hash=marker,
        classification_reason_codes=(),
    )
    triggers = {
        stale.event_id: {
            "watch_id": "watch-stale",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "DISCOVERY",
                    "trigger_id": "disc-stale",
                    "registered_at_utc": ts(-30),
                },
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": stale.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        },
        fresh.event_id: {
            "watch_id": "watch-fresh",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "DISCOVERY",
                    "trigger_id": "disc-fresh",
                    "registered_at_utc": ts(50),
                },
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": fresh.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        },
    }
    attempts = {
        "watch-stale": (attempt(110),),
        "watch-fresh": (attempt(110),),
    }

    report = build_coverage_diagnostic(
        [stale, fresh],
        [],
        triggers,
        attempts,
        horizons=(300,),
        now_utc=ts(500),
    )

    diag = report["summary_by_horizon"]["300"][
        "prewatch_failure_diagnostics"
    ]
    assert diag["prewatch_matured_count"] == 2
    assert diag["prewatch_insufficient_count"] == 2
    assert diag["latest_registration_inside_anchor_window"] == 1
    assert diag["latest_registration_older_than_anchor_window"] == 1
    assert diag["latest_registration_within_prewatch_duration"] == 2
    assert diag["latest_registration_older_than_prewatch_duration"] == 0
    assert diag["with_any_successful_watch_attempt"] == 2
    assert diag["with_any_attempt_in_anchor_window"] == 0
    assert diag["with_due_tick_in_anchor_window"] == 0
    assert diag["with_due_tick_attempted_after_trade"] == 0
    assert diag["with_successful_watch_attempt_in_anchor_window"] == 0
    assert diag["with_shadow_capture_in_anchor_window"] == 0
    assert diag["with_valid_pretrade_anchor_observation"] == 0
    assert sorted(diag["registration_delta_seconds"]) == [-130, -50]

    recent = report["summary_by_horizon"]["300"][
        "coverage_by_recent_prewatch_registration"
    ]
    assert recent["within_configured_duration"]["matured_count"] == 2
    assert recent["historical_only"]["matured_count"] == 0


def test_prewatch_due_tick_delayed_past_trade_is_visible():
    row = trade(72, wallet="wallet-due-late")
    triggers = {
        row.event_id: {
            "watch_id": "watch-due-late",
            "registered_at_utc": ts(105),
            "watch_trigger_history": (
                {
                    "trigger_type": "DISCOVERY",
                    "trigger_id": "disc-due-late",
                    "registered_at_utc": ts(50),
                },
                {
                    "trigger_type": "CANONICAL_TRADE",
                    "trigger_id": row.event_id,
                    "registered_at_utc": ts(105),
                },
            ),
        }
    }
    attempts = {
        "watch-due-late": (
            attempt(110, due_seconds=80),
        )
    }

    report = build_coverage_diagnostic(
        [row],
        [],
        triggers,
        attempts,
        horizons=(300,),
        now_utc=ts(500),
    )

    diag = report["summary_by_horizon"]["300"][
        "prewatch_failure_diagnostics"
    ]
    assert diag["prewatch_insufficient_count"] == 1
    assert diag["latest_registration_inside_anchor_window"] == 1
    assert diag["latest_registration_within_prewatch_duration"] == 1
    assert diag["with_any_attempt_in_anchor_window"] == 0
    assert diag["with_due_tick_in_anchor_window"] == 1
    assert diag["with_due_tick_attempted_after_trade"] == 1
    assert diag["with_successful_watch_attempt_in_anchor_window"] == 0
    assert diag["last_attempt_before_trade_delta_seconds"] == []
    assert diag["last_success_before_trade_delta_seconds"] == []
    assert diag["max_due_lag_seconds"] == [30]


def test_pretrade_anchor_and_horizon_close_are_evaluable():
    row = trade(3)
    triggers = {
        row.event_id: {
            "watch_id": "watch-2",
            "registered_at_utc": ts(100),
        }
    }
    attempts = {
        "watch-2": (
            attempt(90),
            attempt(400),
        )
    }

    report = build_coverage_diagnostic(
        [row],
        [price(90, "10"), price(200, "11"), price(400, "12")],
        triggers,
        attempts,
        horizons=(300,),
        now_utc=ts(500),
    )

    summary = report["summary_by_horizon"]["300"]
    assert summary["evaluable_count"] == 1
    assert summary["insufficient_count"] == 0
    assert summary["evaluable_bps"] == 10_000
    assert summary["primary_reason_counts"]["EVALUABLE"] == 1
    assert report["failure_samples"]["300"] == []


def test_future_prices_are_excluded_at_historical_cutoff():
    row = trade(4)

    report = build_coverage_diagnostic(
        [row],
        [
            price(90, "10"),
            price(550, "12"),
        ],
        {},
        {},
        horizons=(300,),
        now_utc=ts(500),
        sample_limit=1,
    )

    sample = report["failure_samples"]["300"][0]
    assert sample["price_window"]["asset_price_observation_count"] == 1
    assert sample["price_window"]["valid_anchor_window_count"] == 1
    assert sample["price_window"]["valid_forward_count"] == 0
    assert sample["primary_reason"] == "NO_FORWARD_OBSERVATIONS"


def test_scope_reports_pending_and_trade_bounds():
    first = trade(50, wallet="wallet-first")
    marker = f"{51:064x}"
    second = CanonicalWalletTradeV1(
        chain="solana:mainnet",
        tx_hash="tx-51",
        wallet_address="wallet-second",
        block_timestamp_utc=ts(450),
        trade_type="BUY",
        target=CanonicalAssetAmountV1.from_raw(TOKEN, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=marker,
        source_classification_id=marker,
        source_identifier="fixture",
        raw_evidence_hash=marker,
        classification_reason_codes=(),
    )

    report = build_coverage_diagnostic(
        [first, second],
        [],
        {},
        {},
        horizons=(300, 600),
        now_utc=ts(600),
    )

    assert report["scope"]["scoped_trade_count"] == 2
    assert report["scope"]["first_trade_at_utc"] == "2026-09-20T00:01:40.000000Z"
    assert report["scope"]["last_trade_at_utc"] == "2026-09-20T00:07:30.000000Z"

    h300 = report["summary_by_horizon"]["300"]
    assert h300["trade_count"] == 2
    assert h300["matured_count"] == 1
    assert h300["pending_count"] == 1

    h600 = report["summary_by_horizon"]["600"]
    assert h600["trade_count"] == 2
    assert h600["matured_count"] == 0
    assert h600["pending_count"] == 2


def test_trade_since_cutoff_excludes_older_trades():
    old = trade(40, wallet="wallet-old")
    new_marker = f"{41:064x}"
    new = CanonicalWalletTradeV1(
        chain="solana:mainnet",
        tx_hash="tx-41",
        wallet_address="wallet-new",
        block_timestamp_utc=ts(200),
        trade_type="BUY",
        target=CanonicalAssetAmountV1.from_raw(TOKEN, 10, 0),
        quote=CanonicalAssetAmountV1.from_raw(USDC, 20, 0),
        source_evidence_id=new_marker,
        source_classification_id=new_marker,
        source_identifier="fixture",
        raw_evidence_hash=new_marker,
        classification_reason_codes=(),
    )

    report = build_coverage_diagnostic(
        [old, new],
        [],
        {},
        {},
        horizons=(300,),
        now_utc=ts(600),
        trade_since_utc=ts(150),
    )

    summary = report["summary_by_horizon"]["300"]
    assert summary["matured_count"] == 1
    assert summary["insufficient_count"] == 1
    assert report["scope"]["trade_since_utc"] == "2026-09-20T00:02:30.000000Z"


def _watch_db(path, row):
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE targeted_market_watch_trigger (
                watch_trigger_id TEXT PRIMARY KEY,
                watch_id TEXT NOT NULL,
                trigger_type TEXT NOT NULL,
                trigger_id TEXT NOT NULL,
                registered_at_utc TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE TABLE targeted_market_watch_attempt (
                attempt_id TEXT PRIMARY KEY,
                watch_id TEXT NOT NULL,
                due_at_utc TEXT NOT NULL,
                attempted_at_utc TEXT NOT NULL,
                status TEXT NOT NULL,
                resulting_shadow_observation_id TEXT,
                reason_code TEXT,
                payload_json TEXT NOT NULL
            );
            """
        )
        connection.execute(
            """INSERT INTO targeted_market_watch_trigger
               VALUES(?,?,?,?,?,?)""",
            (
                "trigger-0",
                "watch-1",
                "DISCOVERY",
                "discovery-1",
                ts(90),
                "{}",
            ),
        )
        connection.execute(
            """INSERT INTO targeted_market_watch_trigger
               VALUES(?,?,?,?,?,?)""",
            (
                "trigger-1",
                "watch-1",
                "CANONICAL_TRADE",
                row.event_id,
                ts(101),
                "{}",
            ),
        )
        connection.execute(
            """INSERT INTO targeted_market_watch_attempt
               VALUES(?,?,?,?,?,?,?,?)""",
            (
                "attempt-1",
                "watch-1",
                ts(101),
                ts(102),
                "SUCCESS",
                "obs-1",
                None,
                "{}",
            ),
        )
        connection.commit()
    finally:
        connection.close()


def test_observation_trace_loader_is_read_only(tmp_path):
    path = tmp_path / "shadow.sqlite3"
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE shadow_v1_observations (
                observation_id TEXT PRIMARY KEY,
                captured_at_utc TEXT NOT NULL,
                source_identifier TEXT NOT NULL,
                quality_state TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_feature_values (
                observation_id TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                availability TEXT NOT NULL,
                value_json TEXT,
                quality_status TEXT
            );
            CREATE TABLE fused_v1_contributors (
                snapshot_id TEXT NOT NULL,
                source_observation_id TEXT NOT NULL
            );
            CREATE TABLE fused_v1_feature_values (
                snapshot_id TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                source_observation_id TEXT,
                availability TEXT NOT NULL
            );
            """
        )
        connection.execute(
            "INSERT INTO shadow_v1_observations VALUES(?,?,?,?)",
            ("obs-1", ts(90), "GMGN:token/info", "ACCEPT"),
        )
        connection.execute(
            "INSERT INTO shadow_v1_feature_values VALUES(?,?,?,?,?)",
            ("obs-1", "price_usd", "VALUE", "1.23", "OBSERVED"),
        )
        connection.execute(
            "INSERT INTO fused_v1_contributors VALUES(?,?)",
            ("snap-1", "obs-1"),
        )
        connection.execute(
            "INSERT INTO fused_v1_feature_values VALUES(?,?,?,?)",
            ("snap-1", "price_usd", "obs-1", "VALUE"),
        )
        connection.commit()
    finally:
        connection.close()

    before = path.read_bytes()
    traces = load_observation_trace_readonly(path)

    assert traces["obs-1"]["captured_at_utc"] == ts(90)
    assert traces["obs-1"]["price_availability"] == "VALUE"
    assert traces["obs-1"]["price_value_present"] is True
    assert traces["obs-1"]["fused_contributor_count"] == 1
    assert traces["obs-1"]["fused_price_source_count"] == 1
    assert path.read_bytes() == before


def test_watch_provenance_loader_is_read_only(tmp_path):
    row = trade(5)
    path = tmp_path / "watches.sqlite3"
    _watch_db(path, row)
    before = path.read_bytes()

    triggers, attempts = load_watch_provenance_readonly(path)

    assert triggers[row.event_id]["watch_id"] == "watch-1"
    history = triggers[row.event_id]["watch_trigger_history"]
    assert [item["trigger_type"] for item in history] == [
        "DISCOVERY",
        "CANONICAL_TRADE",
    ]
    assert attempts["watch-1"][0]["due_at_utc"] == ts(101)
    assert attempts["watch-1"][0]["status"] == "SUCCESS"
    assert path.read_bytes() == before


def test_cli_rejects_missing_sources_without_creating_files(tmp_path, capsys):
    trades = tmp_path / "missing-trades.sqlite3"
    shadow = tmp_path / "missing-shadow.sqlite3"
    watches = tmp_path / "missing-watches.sqlite3"

    result = main([
        "--trades-db",
        str(trades),
        "--shadow-db",
        str(shadow),
        "--watch-db",
        str(watches),
    ])

    assert result == 2
    assert not trades.exists()
    assert not shadow.exists()
    assert not watches.exists()
    assert '"status":"REJECTED"' in capsys.readouterr().out
