from __future__ import annotations

import sqlite3

from m3m3.evaluation.discovery_price_semantics_v1 import (
    evaluate_discovery_price_semantics,
    main,
)


def _create_db(path):
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE shadow_v1_raw_evidence (
                raw_hash TEXT PRIMARY KEY,
                canonical_raw_json TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_observations (
                observation_id TEXT PRIMARY KEY,
                raw_hash TEXT NOT NULL,
                raw_reference TEXT,
                chain TEXT NOT NULL,
                address TEXT NOT NULL,
                captured_at_utc TEXT NOT NULL,
                source_identifier TEXT NOT NULL,
                raw_schema_version TEXT NOT NULL,
                quality_state TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_feature_values (
                observation_id TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                value_json TEXT,
                availability TEXT NOT NULL,
                unit TEXT,
                observed_at TEXT,
                source_path TEXT
            );
            """
        )
        connection.executemany(
            "INSERT INTO shadow_v1_raw_evidence VALUES(?,?)",
            [
                ("raw-disc-a", '{"address":"token-a","price":"100","market_cap":"1000"}'),
                ("raw-disc-b", '{"address":"token-b","price":"50"}'),
                ("raw-info-a", '{"address":"token-a","price":{"price":"101"}}'),
                ("raw-info-b", '{"address":"token-b","price":{"price":"55"}}'),
                ("raw-rejected", '{"address":"token-c","price":"1"}'),
            ],
        )
        connection.executemany(
            "INSERT INTO shadow_v1_observations VALUES(?,?,?,?,?,?,?,?,?)",
            [
                (
                    "disc-a",
                    "raw-disc-a",
                    "gmgn://trenches",
                    "SOL",
                    "token-a",
                    "2026-01-01T12:00:00.000000Z",
                    "GMGN:market/trenches",
                    "gmgn-market-trenches/v1",
                    "ACCEPT",
                ),
                (
                    "disc-b",
                    "raw-disc-b",
                    "gmgn://trenches",
                    "SOL",
                    "token-b",
                    "2026-01-01T12:00:00.000000Z",
                    "GMGN:market/trenches",
                    "gmgn-market-trenches/v1",
                    "DEGRADED",
                ),
                (
                    "info-a",
                    "raw-info-a",
                    "gmgn://token/info",
                    "SOL",
                    "token-a",
                    "2026-01-01T12:01:00.000000Z",
                    "GMGN:token/info",
                    "gmgn-token-info-direct/v1",
                    "ACCEPT",
                ),
                (
                    "info-b-late",
                    "raw-info-b",
                    "gmgn://token/info",
                    "SOL",
                    "token-b",
                    "2026-01-01T12:06:40.000000Z",
                    "GMGN:token/info",
                    "gmgn-token-info-direct/v1",
                    "ACCEPT",
                ),
                (
                    "disc-rejected",
                    "raw-rejected",
                    "gmgn://trenches",
                    "SOL",
                    "token-c",
                    "2026-01-01T12:00:00.000000Z",
                    "GMGN:market/trenches",
                    "gmgn-market-trenches/v1",
                    "REJECT",
                ),
            ],
        )
        connection.executemany(
            "INSERT INTO shadow_v1_feature_values VALUES(?,?,?,?,?,?,?)",
            [
                (
                    "disc-a",
                    "price_usd",
                    "100",
                    "VALUE",
                    "USD",
                    "2026-01-01T12:00:00.000000Z",
                    "$.price",
                ),
                (
                    "disc-b",
                    "price_usd",
                    "50",
                    "VALUE",
                    "USD",
                    "2026-01-01T12:00:00.000000Z",
                    "$.price",
                ),
                (
                    "info-a",
                    "price_usd",
                    "101",
                    "VALUE",
                    "USD",
                    "2026-01-01T12:01:00.000000Z",
                    "$.price.price",
                ),
                (
                    "info-b-late",
                    "price_usd",
                    "55",
                    "VALUE",
                    "USD",
                    "2026-01-01T12:06:40.000000Z",
                    "$.price.price",
                ),
                (
                    "disc-rejected",
                    "price_usd",
                    "1",
                    "VALUE",
                    "USD",
                    "2026-01-01T12:00:00.000000Z",
                    "$.price",
                ),
            ],
        )
        connection.commit()
    finally:
        connection.close()


def test_discovery_price_semantics_is_read_only_and_bounded(tmp_path):
    path = tmp_path / "shadow.sqlite3"
    _create_db(path)
    before = path.read_bytes()

    report = evaluate_discovery_price_semantics(
        path,
        now_utc="2026-01-01T12:10:00Z",
        match_window_seconds=300,
        sample_limit=5,
    )

    assert report["status"] == "OK"
    assert report["read_only"] is True
    assert report["discovery_price_unique_tokens"] == 2
    assert report["token_info_price_unique_tokens"] == 2
    assert report["matched_unique_tokens"] == 1
    assert report["unique_token_match_rate_bps"] == 5000
    assert report["unique_token_match_by_chain"]["SOL"] == {
        "discovery_price_tokens": 2,
        "matched_tokens": 1,
        "match_rate_bps": 5000,
    }

    overall = report["overall"]
    assert overall["source_price_observation_count"] == 2
    assert overall["matched_observation_count"] == 1
    assert overall["unmatched_observation_count"] == 1
    assert overall["match_rate_bps"] == 5000
    assert overall["absolute_difference_bps"]["p50"] == 99
    assert overall["absolute_difference_bps"]["within_100_bps"] == 1
    assert overall["capture_delta_seconds"]["p50"] == 60

    sample = report["worst_difference_samples"][0]
    assert sample["address_display"] == "token-a"
    assert sample["discovery_price"] == "100"
    assert sample["token_info_price"] == "101"
    assert sample["discovery_source_path"] == "$.price"
    assert sample["token_info_source_path"] == "$.price.price"
    assert sample["discovery_raw_schema_version"] == "gmgn-market-trenches/v1"
    assert sample["token_info_raw_schema_version"] == "gmgn-token-info-direct/v1"
    assert sample["discovery_raw_price_context"]["top_price"] == "100"
    assert sample["token_info_raw_price_context"]["nested_price_price"] == "101"
    assert sample["token_info_raw_price_context"]["top_price"] == {
        "type": "object",
        "keys": ["price"],
    }

    cohorts = report["comparison_cohorts"]
    assert cohorts == [
        {
            "chain": "SOL",
            "token_info_raw_schema_version": "gmgn-token-info-direct/v1",
            "discovery_source_path": "$.price",
            "token_info_source_path": "$.price.price",
            "count": 1,
            "absolute_difference_bps": {
                "p50": 99,
                "p95": 99,
                "max": 99,
                "within_100_bps": 1,
                "within_500_bps": 1,
                "within_1000_bps": 1,
            },
            "capture_delta_seconds": {
                "p50": 60,
                "p95": 60,
                "max": 60,
            },
        }
    ]
    assert path.read_bytes() == before


def test_decimal_scale_hypothesis_is_reported_without_mutating_prices(tmp_path):
    path = tmp_path / "shadow.sqlite3"
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE shadow_v1_raw_evidence (
                raw_hash TEXT PRIMARY KEY,
                canonical_raw_json TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_observations (
                observation_id TEXT PRIMARY KEY,
                raw_hash TEXT NOT NULL,
                raw_reference TEXT,
                chain TEXT NOT NULL,
                address TEXT NOT NULL,
                captured_at_utc TEXT NOT NULL,
                source_identifier TEXT NOT NULL,
                raw_schema_version TEXT NOT NULL,
                quality_state TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_feature_values (
                observation_id TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                value_json TEXT,
                availability TEXT NOT NULL,
                unit TEXT,
                observed_at TEXT,
                source_path TEXT
            );
            INSERT INTO shadow_v1_raw_evidence VALUES(
                'raw-disc',
                '{"address":"token-a","price":"100","market_cap":"1000","total_supply":"10","decimals":2}'
            );
            INSERT INTO shadow_v1_raw_evidence VALUES(
                'raw-info',
                '{"address":"token-a","price":{"price":"1"},"total_supply":"10","decimals":2}'
            );
            INSERT INTO shadow_v1_observations VALUES(
                'disc','raw-disc','gmgn://trenches','sol','token-a',
                '2026-01-01T12:00:00Z','GMGN:market/trenches',
                'gmgn-discovery-flat/v1','ACCEPT'
            );
            INSERT INTO shadow_v1_observations VALUES(
                'info','raw-info','gmgn://token/info','sol','token-a',
                '2026-01-01T12:00:30Z','GMGN:token/info',
                'gmgn-token-info-direct/v1','ACCEPT'
            );
            INSERT INTO shadow_v1_feature_values VALUES(
                'disc','price_usd','100','VALUE','USD',
                '2026-01-01T12:00:00Z','$.price'
            );
            INSERT INTO shadow_v1_feature_values VALUES(
                'info','price_usd','1','VALUE','USD',
                '2026-01-01T12:00:30Z','$.price.price'
            );
            """
        )
        connection.commit()
    finally:
        connection.close()

    report = evaluate_discovery_price_semantics(
        path,
        now_utc="2026-01-01T12:10:00Z",
        match_window_seconds=300,
    )

    hypothesis = report["decimal_scale_hypothesis"]["sol"]
    assert hypothesis["eligible_pair_count"] == 1
    assert hypothesis["raw_absolute_difference_bps"]["p50"] == 990000
    assert hypothesis["decimal_scaled_absolute_difference_bps"]["p50"] == 0
    assert hypothesis["decimal_scaled_absolute_difference_bps"][
        "within_100_bps"
    ] == 1
    assert hypothesis["discovery_price_vs_market_cap_implied_bps"] == {
        "count": 1,
        "p50": 0,
        "p95": 0,
        "max": 0,
    }

    sample = report["worst_difference_samples"][0]
    assert sample["token_decimals"] == 2
    assert sample["token_info_price"] == "1"
    assert sample["token_info_price_times_10_pow_decimals"] == "100"
    assert sample["absolute_difference_bps_if_decimal_scaled"] == 0
    assert sample["discovery_market_cap_implied_price"] == "100"
    assert sample["discovery_price_vs_market_cap_implied_bps"] == 0

    conditional = report["conditional_decimal_scale"]["sol"]
    assert conditional["eligible_pair_count"] == 1
    assert conditional["raw_better_or_equal_count"] == 0
    assert conditional["scaled_better_count"] == 1
    assert conditional["scaled_better_rate_bps"] == 10000
    assert conditional["scaled_rescue_within_1000_bps"] == 1
    assert conditional["by_decimals"]["2"] == {
        "count": 1,
        "raw_within_1000_bps": 0,
        "scaled_within_1000_bps": 1,
        "scaled_better": 1,
        "scaled_rescue_within_1000_bps": 1,
    }


def test_zero_or_non_value_prices_are_excluded(tmp_path):
    path = tmp_path / "shadow.sqlite3"
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE shadow_v1_raw_evidence (
                raw_hash TEXT PRIMARY KEY,
                canonical_raw_json TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_observations (
                observation_id TEXT PRIMARY KEY,
                raw_hash TEXT NOT NULL,
                raw_reference TEXT,
                chain TEXT NOT NULL,
                address TEXT NOT NULL,
                captured_at_utc TEXT NOT NULL,
                source_identifier TEXT NOT NULL,
                raw_schema_version TEXT NOT NULL,
                quality_state TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_feature_values (
                observation_id TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                value_json TEXT,
                availability TEXT NOT NULL,
                unit TEXT,
                observed_at TEXT,
                source_path TEXT
            );
            INSERT INTO shadow_v1_raw_evidence VALUES(
                'raw-disc','{"address":"token-a","price":"0"}'
            );
            INSERT INTO shadow_v1_observations VALUES(
                'disc','raw-disc','gmgn://trenches','SOL','token-a',
                '2026-01-01T12:00:00Z','GMGN:market/trenches',
                'gmgn-market-trenches/v1','ACCEPT'
            );
            INSERT INTO shadow_v1_feature_values VALUES(
                'disc','price_usd','0','VALUE','USD',
                '2026-01-01T12:00:00Z','$.price'
            );
            """
        )
        connection.commit()
    finally:
        connection.close()

    report = evaluate_discovery_price_semantics(
        path,
        now_utc="2026-01-01T12:10:00Z",
    )
    assert report["overall"]["source_price_observation_count"] == 0
    assert report["overall"]["matched_observation_count"] == 0
    assert report["overall"]["match_rate_bps"] is None


def test_cli_rejects_missing_database_without_creating_it(tmp_path, capsys):
    path = tmp_path / "missing.sqlite3"

    result = main(["--shadow-db", str(path)])

    assert result == 2
    assert not path.exists()
    assert '"status":"REJECTED"' in capsys.readouterr().out
