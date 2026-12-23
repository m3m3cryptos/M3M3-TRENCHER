"""Offline regression tests for GMGN vs Gecko Comparison V1."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

import pytest

from m3m3.evaluation.source_comparison_v1 import compare_sources, main


def _create_gmgn(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            CREATE TABLE shadow_v1_observations (
                observation_id TEXT PRIMARY KEY,
                chain TEXT NOT NULL,
                address TEXT NOT NULL,
                captured_at_utc TEXT NOT NULL,
                source_provider TEXT NOT NULL,
                source_identifier TEXT NOT NULL,
                normalized_json TEXT NOT NULL
            );
            CREATE TABLE shadow_v1_feature_values (
                observation_id TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                value_json TEXT,
                availability TEXT NOT NULL
            );
            """
        )

        def observation(
            oid,
            chain,
            address,
            timestamp,
            source,
            symbol,
            **features,
        ):
            connection.execute(
                """INSERT INTO shadow_v1_observations(
                       observation_id,chain,address,captured_at_utc,
                       source_provider,source_identifier,normalized_json
                   ) VALUES(?,?,?,?,?,?,?)""",
                (
                    oid,
                    chain,
                    address,
                    timestamp,
                    "GMGN",
                    source,
                    json.dumps({"identity": {"symbol": symbol}}),
                ),
            )
            for name, value in features.items():
                connection.execute(
                    """INSERT INTO shadow_v1_feature_values(
                           observation_id,canonical_name,value_json,availability
                       ) VALUES(?,?,?,?)""",
                    (
                        oid,
                        name,
                        None if value is None else json.dumps(value),
                        "UNKNOWN" if value is None else "VALUE",
                    ),
                )

        # Establish a GMGN span that begins before Gecko.
        observation(
            "g-old",
            "sol",
            "OldToken1111",
            "2026-09-20T00:00:00Z",
            "GMGN:market/trenches",
            "OLD",
        )
        observation(
            "g-a-discovery",
            "sol",
            "TokenA1111",
            "2026-09-20T00:03:00Z",
            "GMGN:market/trenches",
            "AAA",
            price_usd=1.05,
            liquidity_usd=105.0,
            volume_1h_usd=950.0,
            volume_24h_usd=9800.0,
            market_cap_usd=5000.0,
        )
        observation(
            "g-a-info",
            "sol",
            "TokenA1111",
            "2026-09-20T00:04:10Z",
            "GMGN:token/info",
            "AAA",
            price_usd=1.0,
            liquidity_usd=100.0,
            volume_1h_usd=1000.0,
            volume_24h_usd=10000.0,
            market_cap_usd=5000.0,
        )
        observation(
            "g-b-discovery",
            "sol",
            "TokenB1111",
            "2026-09-20T00:06:00Z",
            "GMGN:market/trenches",
            "BBB",
        )
        observation(
            "g-b-info",
            "sol",
            "TokenB1111",
            "2026-09-20T00:06:10Z",
            "GMGN:token/info",
            "BBB",
            price_usd=2.0,
            liquidity_usd=200.0,
            volume_1h_usd=2000.0,
            volume_24h_usd=20000.0,
            market_cap_usd=10000.0,
        )
        observation(
            "g-c",
            "sol",
            "TokenC1111",
            "2026-09-20T00:07:00Z",
            "GMGN:market/trenches",
            "CCC",
        )
        observation(
            "g-rh",
            "robinhood",
            "0xABCDEF0000000000000000000000000000001111",
            "2026-09-20T00:08:00Z",
            "GMGN:market/trenches",
            "RHX",
        )
        observation(
            "g-tail",
            "sol",
            "TailToken1111",
            "2026-09-20T00:10:00Z",
            "GMGN:market/trenches",
            "TAIL",
        )


def _create_gecko(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            CREATE TABLE gecko_shadow_v1_observations (
                observation_id TEXT PRIMARY KEY,
                chain TEXT NOT NULL,
                view TEXT NOT NULL,
                pool_address TEXT NOT NULL,
                base_token_address TEXT,
                base_token_symbol TEXT,
                observed_at_utc TEXT NOT NULL,
                base_token_price_usd REAL,
                reserve_usd REAL,
                market_cap_usd REAL,
                volume_h1_usd REAL,
                volume_h24_usd REAL,
                freshness TEXT NOT NULL
            );
            """
        )

        def observation(
            oid,
            chain,
            view,
            pool,
            token,
            symbol,
            timestamp,
            *,
            price=None,
            reserve=None,
            market_cap=None,
            volume_h1=None,
            volume_h24=None,
            freshness="FRESH",
        ):
            connection.execute(
                """INSERT INTO gecko_shadow_v1_observations(
                       observation_id,chain,view,pool_address,
                       base_token_address,base_token_symbol,observed_at_utc,
                       base_token_price_usd,reserve_usd,market_cap_usd,
                       volume_h1_usd,volume_h24_usd,freshness
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    oid,
                    chain,
                    view,
                    pool,
                    token,
                    symbol,
                    timestamp,
                    price,
                    reserve,
                    market_cap,
                    volume_h1,
                    volume_h24,
                    freshness,
                ),
            )

        # Establish Gecko's later start.
        observation(
            "k-old",
            "sol",
            "top_pools",
            "PoolOld1111",
            "OldToken1111",
            "OLD",
            "2026-09-20T00:02:00Z",
            price=0.5,
            reserve=50.0,
        )
        # Same token, two pools. The deeper one must be used for comparison.
        observation(
            "k-a-deep",
            "sol",
            "new_pools",
            "PoolDeep1111",
            "TokenA1111",
            "AAA",
            "2026-09-20T00:04:00Z",
            price=1.1,
            reserve=110.0,
            market_cap=None,
            volume_h1=900.0,
            volume_h24=10500.0,
        )
        observation(
            "k-a-shallow",
            "sol",
            "top_pools",
            "PoolShallow1111",
            "TokenA1111",
            "AAA",
            "2026-09-20T00:04:05Z",
            price=2.0,
            reserve=10.0,
            market_cap=5000.0,
            volume_h1=100.0,
            volume_h24=1000.0,
        )
        observation(
            "k-b",
            "sol",
            "trending_pools",
            "PoolB1111",
            "TokenB1111",
            "BBB",
            "2026-09-20T00:05:00Z",
            price=2.2,
            reserve=220.0,
            market_cap=10000.0,
            volume_h1=1800.0,
            volume_h24=21000.0,
        )
        observation(
            "k-d",
            "sol",
            "new_pools",
            "PoolD1111",
            "TokenD1111",
            "DDD",
            "2026-09-20T00:08:00Z",
            price=3.0,
            reserve=300.0,
        )
        # EVM address case must normalize to the same token identity.
        observation(
            "k-rh",
            "robinhood",
            "trending_pools",
            "0x0000000000000000000000000000000000002222",
            "0xabcdef0000000000000000000000000000001111",
            "RHX",
            "2026-09-20T00:08:30Z",
            price=0.01,
            reserve=1000.0,
        )
        observation(
            "k-stale",
            "sol",
            "new_pools",
            "PoolStale1111",
            "StaleToken1111",
            "STL",
            "2026-09-20T00:09:00Z",
            price=99.0,
            reserve=99.0,
            freshness="STALE",
        )
        observation(
            "k-tail",
            "sol",
            "top_pools",
            "PoolTail1111",
            "GeckoTail1111",
            "KTAIL",
            "2026-09-20T00:12:00Z",
            price=4.0,
            reserve=400.0,
        )


@pytest.fixture
def source_dbs(tmp_path):
    gmgn = tmp_path / "gmgn.sqlite"
    gecko = tmp_path / "gecko.sqlite"
    _create_gmgn(gmgn)
    _create_gecko(gecko)
    return gmgn, gecko


def test_comparison_uses_common_window_and_prospective_first_seen_cohort(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko)

    assert report["status"] == "OK"
    assert report["read_only"] is True
    assert report["common_window"]["start"] == "2026-09-20T00:02:00Z"
    assert report["common_window"]["end"] == "2026-09-20T00:10:00Z"

    all_time = report["inventory"]["all_time"]
    assert all_time == {
        "gmgn_tokens": 6,
        "gecko_tokens": 6,
        "overlap_tokens": 4,
    }

    window = report["inventory"]["common_window"]
    assert window["gmgn_tokens"] == 5
    assert window["gecko_tokens"] == 5
    assert window["overlap_tokens"] == 3
    assert window["gmgn_only_tokens"] == 2
    assert window["gecko_only_tokens"] == 2

    lead = report["prospective_lead"]
    assert lead["eligible_overlap_tokens"] == 3
    assert lead["gmgn_first"] == 2
    assert lead["gecko_first"] == 1
    assert lead["ties_within_1s"] == 0
    assert lead["median_gecko_minus_gmgn_seconds"] == pytest.approx(30.0)


def test_evm_address_case_is_normalized_for_overlap(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko)

    assert report["inventory"]["common_window"]["overlap_tokens"] == 3
    samples = report["prospective_lead"]["samples"]
    assert any(
        item["chain"] == "robinhood" and item["token"].startswith("RHX ")
        for item in samples
    )


def test_stale_gecko_rows_are_excluded_from_comparison(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko)

    gecko_only = report["inventory"]["common_window"]["gecko_only_sample"]
    assert all("Stale" not in item["token"] for item in gecko_only)


def test_liquidity_is_retained_as_diagnostic_but_not_source_conclusion(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko)
    liquidity = report["market_agreement"]["metrics"]["liquidity_usd"]

    assert liquidity["comparison_status"] == "SEMANTICS_UNVERIFIED"
    assert liquidity["usable_for_source_conclusions"] is False
    assert report["source_semantics"]["liquidity_usd"]["status"] == "SEMANTICS_UNVERIFIED"
    assert report["source_semantics"]["gmgn_feature_paths"]["liquidity_usd"] == {
        "<UNAVAILABLE_IN_SCHEMA>": 3
    }


def test_price_is_comparable_with_caveats_when_pairs_exist(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko)
    price = report["market_agreement"]["metrics"]["price_usd"]

    assert price["comparison_status"] == "COMPARABLE_WITH_CAVEATS"
    assert price["usable_for_source_conclusions"] is True


def test_market_agreement_prefers_gmgn_token_info_and_deepest_gecko_pool(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko, max_pair_skew_seconds=180)
    price = report["market_agreement"]["metrics"]["price_usd"]

    assert price["paired_tokens"] == 2
    a = next(
        item for item in price["largest_disagreements"]
        if item["token"].startswith("AAA ")
    )
    assert a["gmgn"] == pytest.approx(1.0)
    assert a["gecko"] == pytest.approx(1.1)
    assert a["gmgn_source"] == "GMGN:token/info"
    assert a["gecko_pool"] == "Pool...1111"
    assert a["symmetric_pct_delta"] == pytest.approx(9.5238095238)


def test_trenches_only_market_agreement_excludes_token_info(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko, max_pair_skew_seconds=180)
    price = report["trenches_vs_gecko_market_agreement"]["metrics"][
        "price_usd"
    ]

    assert price["comparison_status"] == "COMPARABLE_WITH_CAVEATS"
    assert price["paired_tokens"] == 1
    sample = price["largest_disagreements"][0]
    assert sample["token"].startswith("AAA ")
    assert sample["gmgn"] == pytest.approx(1.05)
    assert sample["gecko"] == pytest.approx(1.1)
    assert sample["gmgn_source"] == "GMGN:market/trenches"
    assert sample["symmetric_pct_delta"] == pytest.approx(
        4.6511627907
    )


def test_trenches_only_market_agreement_is_split_by_chain(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko, max_pair_skew_seconds=180)
    by_chain = report["trenches_vs_gecko_market_agreement"]["by_chain"]

    assert set(by_chain) == {"robinhood", "sol"}

    sol_price = by_chain["sol"]["metrics"]["price_usd"]
    assert sol_price["paired_tokens"] == 1
    assert sol_price["median_abs_symmetric_pct_delta"] == pytest.approx(
        4.6511627907
    )

    robinhood_price = by_chain["robinhood"]["metrics"]["price_usd"]
    assert robinhood_price["paired_tokens"] == 0
    assert robinhood_price["comparison_status"] == "INSUFFICIENT"


def test_missing_market_cap_is_not_converted_to_zero(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko)
    market_cap = report["market_agreement"]["metrics"]["market_cap_usd"]

    # AAA's deepest pool has no market cap. Only BBB can be paired.
    assert market_cap["paired_tokens"] == 1
    assert market_cap["largest_disagreements"][0]["token"].startswith("BBB ")


def test_gecko_view_report_is_scoped_to_common_window(source_dbs):
    gmgn, gecko = source_dbs

    report = compare_sources(gmgn, gecko)

    assert report["gecko_views"]["new_pools"]["tokens"] == 2
    assert report["gecko_views"]["trending_pools"]["tokens"] == 2
    assert report["gecko_views"]["top_pools"]["tokens"] == 2


def test_comparison_does_not_modify_source_database_bytes(source_dbs):
    gmgn, gecko = source_dbs
    gmgn_before = gmgn.read_bytes()
    gecko_before = gecko.read_bytes()

    compare_sources(gmgn, gecko)

    assert gmgn.read_bytes() == gmgn_before
    assert gecko.read_bytes() == gecko_before


def test_non_overlapping_source_windows_are_insufficient(tmp_path):
    gmgn = tmp_path / "gmgn.sqlite"
    gecko = tmp_path / "gecko.sqlite"
    _create_gmgn(gmgn)
    _create_gecko(gecko)

    with sqlite3.connect(gecko) as connection:
        connection.execute(
            """UPDATE gecko_shadow_v1_observations
               SET observed_at_utc='2026-09-21T00:00:00Z'"""
        )

    report = compare_sources(gmgn, gecko)

    assert report["status"] == "INSUFFICIENT"
    assert report["reason"] == "source observation windows do not overlap"


def test_cli_rejects_missing_database(tmp_path, capsys):
    missing = tmp_path / "missing.sqlite"
    gecko = tmp_path / "gecko.sqlite"
    _create_gecko(gecko)

    assert main(["--gmgn-db", str(missing), "--gecko-db", str(gecko)]) == 2
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "REJECTED"
