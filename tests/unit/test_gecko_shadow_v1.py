"""Gecko Shadow V1 offline regression tests."""
from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path
from threading import Event
import time

import pytest

from m3m3.ingestion.gecko import shadow_v1 as collector
from m3m3.ingestion.gecko.client import (
    GeckoClient,
    GeckoFetch,
    PUBLIC_REQUESTS_PER_MINUTE,
    gecko_network,
)
from m3m3.ingestion.gecko.normalizer import normalize_pool_payload
from m3m3.ingestion.gecko.shadow_v1 import (
    DEFAULT_CHAINS,
    DEFAULT_INTERVAL_SECONDS,
    DEFAULT_REQUEST_DELAY_SECONDS,
    _sleep_with_stop_check,
    _stop_requested,
    continuous_pairs,
    run_cycle,
    run_forever,
    status,
)
from m3m3.providers import ProviderUnavailable
from m3m3.storage.gecko_shadow_v1 import (
    append_gecko_observation,
    open_gecko_shadow_v1,
    summarize_gecko_shadow_v1,
)


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "gecko_v1" / "pools.json"


def payload():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


class FakeResponse:
    def __init__(self, value):
        self.value = value

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def read(self):
        return json.dumps(self.value).encode("utf-8")


class RecordingOpener:
    def __init__(self, value):
        self.value = value
        self.calls = []

    def __call__(self, request, timeout):
        self.calls.append((request, timeout))
        return FakeResponse(self.value)


def test_gecko_cooperative_stop_file_short_circuits_wait(tmp_path):
    stop_file = tmp_path / "gecko.stop"
    stop_file.write_text("stop\n", encoding="utf-8")
    sleeps = []

    assert _stop_requested(stop_file) is True
    assert _sleep_with_stop_check(
        30,
        stop_file=stop_file,
        sleep=sleeps.append,
    ) is True
    assert sleeps == []


def test_default_spacing_can_fit_six_standard_reads_under_local_five_per_minute_budget():
    standard_reads = len(DEFAULT_CHAINS) * 3
    assert PUBLIC_REQUESTS_PER_MINUTE == 5
    assert standard_reads == 6
    assert DEFAULT_REQUEST_DELAY_SECONDS >= 12.0
    assert (standard_reads - 1) * DEFAULT_REQUEST_DELAY_SECONDS >= 60.0


def test_continuous_schedule_prioritizes_new_and_rotates_context_views():
    first = continuous_pairs(0)
    second = continuous_pairs(1)

    assert first == (
        ("sol", "new_pools"),
        ("robinhood", "new_pools"),
        ("sol", "trending_pools"),
        ("robinhood", "trending_pools"),
    )
    assert second == (
        ("sol", "new_pools"),
        ("robinhood", "new_pools"),
        ("sol", "top_pools"),
        ("robinhood", "top_pools"),
    )

    # Four requests span 37.5s at the default spacing. With the 30s
    # post-cycle wait, each chain's NEW lane is revisited every 67.5s.
    assert DEFAULT_INTERVAL_SECONDS == 30
    assert 3 * DEFAULT_REQUEST_DELAY_SECONDS + DEFAULT_INTERVAL_SECONDS == pytest.approx(67.5)


def test_continuous_schedule_rejects_invalid_cycle_index():
    with pytest.raises(ValueError):
        continuous_pairs(-1)
    with pytest.raises(ValueError):
        continuous_pairs(True)


def test_gecko_chain_mapping_covers_m3m3_sol_and_robinhood():
    assert gecko_network("sol") == "solana"
    assert gecko_network("Solana") == "solana"
    assert gecko_network("robinhood") == "robinhood"
    with pytest.raises(ValueError):
        gecko_network("ethereum")


def test_pool_normalizer_preserves_missing_market_cap_and_extracts_evidence():
    observations = normalize_pool_payload(
        payload(),
        chain="sol",
        network="solana",
        view="new_pools",
        observed_at_utc="2026-09-20T13:00:00Z",
        raw_reference="https://example.test/new_pools",
    )

    assert len(observations) == 1
    item = observations[0]
    assert item.chain == "sol"
    assert item.pool_address.startswith("POOL")
    assert item.base_token_address.startswith("BASE")
    assert item.base_token_symbol == "TEST"
    assert item.quote_token_symbol == "SOL"
    assert item.dex_id == "raydium"
    assert item.base_token_price_usd == pytest.approx(0.00125)
    assert item.reserve_usd == pytest.approx(12500.50)
    assert item.market_cap_usd is None
    assert item.volume_h1_usd == pytest.approx(1500.25)
    assert item.volume_h24_usd == pytest.approx(25000.0)
    assert item.buys_m5 == 5
    assert item.sells_h24 == 700


def test_pool_observation_identity_is_deterministic_and_time_scoped():
    first = normalize_pool_payload(
        payload(),
        chain="sol",
        network="solana",
        view="new_pools",
        observed_at_utc="2026-09-20T13:00:00Z",
        raw_reference="https://example.test/new_pools",
    )[0]
    again = normalize_pool_payload(
        payload(),
        chain="sol",
        network="solana",
        view="new_pools",
        observed_at_utc="2026-09-20T13:00:00Z",
        raw_reference="https://example.test/new_pools",
    )[0]
    later = normalize_pool_payload(
        payload(),
        chain="sol",
        network="solana",
        view="new_pools",
        observed_at_utc="2026-09-20T13:01:00Z",
        raw_reference="https://example.test/new_pools",
    )[0]

    assert first.raw_hash == again.raw_hash == later.raw_hash
    assert first.observation_id == again.observation_id
    assert first.observation_id != later.observation_id


def test_client_builds_versioned_public_api_request_and_caches_fresh_result():
    opener = RecordingOpener(payload())
    client = GeckoClient(opener=opener, timeout_seconds=7)

    first = client.fetch_pools("sol", "new_pools")
    second = client.fetch_pools("sol", "new_pools")

    assert first.network == "solana"
    assert first.view == "new_pools"
    assert first.provider_source == "LIVE"
    assert second.provider_source == "CACHE_FRESH"
    assert len(opener.calls) == 1
    request, timeout = opener.calls[0]
    assert timeout == 7
    assert "/networks/solana/new_pools?" in request.full_url
    assert "include=base_token%2Cquote_token%2Cdex" in request.full_url
    assert request.get_header("Accept") == "application/json;version=20230203"
    assert request.get_header("User-agent") == "M3M3-Trencher-Gecko-Shadow-V1"


def test_client_rejects_payload_without_data_array():
    opener = RecordingOpener({"data": {"not": "a list"}})
    client = GeckoClient(opener=opener)
    with pytest.raises(Exception) as exc:
        client.fetch_pools("robinhood", "top_pools")
    assert getattr(exc.value, "kind", None) == "BAD_RESPONSE"


def test_storage_is_append_only_and_missing_is_not_zero(tmp_path):
    raw = payload()
    observation = normalize_pool_payload(
        raw,
        chain="sol",
        network="solana",
        view="new_pools",
        observed_at_utc="2026-09-20T13:00:00Z",
        raw_reference="https://example.test/new_pools",
    )[0]
    connection = open_gecko_shadow_v1(tmp_path / "gecko.sqlite")
    try:
        assert append_gecko_observation(
            connection,
            observation,
            raw_payload=raw,
            provider_source="LIVE",
            freshness="FRESH",
            cache_age_seconds=0.0,
        )
        connection.commit()
        row = connection.execute(
            """SELECT market_cap_usd,reserve_usd,provider_source,freshness
               FROM gecko_shadow_v1_observations"""
        ).fetchone()
        assert row["market_cap_usd"] is None
        assert row["reserve_usd"] == pytest.approx(12500.50)
        assert row["provider_source"] == "LIVE"
        assert row["freshness"] == "FRESH"
        assert not append_gecko_observation(
            connection,
            observation,
            raw_payload=raw,
            provider_source="LIVE",
            freshness="FRESH",
            cache_age_seconds=0.0,
        )
        with pytest.raises(Exception, match="contradictory Gecko observation"):
            append_gecko_observation(
                connection,
                observation,
                raw_payload=raw,
                provider_source="CACHE_STALE",
                freshness="STALE",
                cache_age_seconds=3600.0,
            )
    finally:
        connection.close()


def test_storage_summary_reports_views_tokens_and_coverage(tmp_path):
    raw = payload()
    connection = open_gecko_shadow_v1(tmp_path / "gecko.sqlite")
    try:
        for index, view in enumerate(("new_pools", "trending_pools", "top_pools"), start=1):
            observation = normalize_pool_payload(
                raw,
                chain="sol",
                network="solana",
                view=view,
                observed_at_utc=f"2026-09-20T13:0{index}:00Z",
                raw_reference=f"https://example.test/{view}",
            )[0]
            append_gecko_observation(
                connection,
                observation,
                raw_payload=raw,
                provider_source="LIVE",
                freshness="FRESH",
                cache_age_seconds=0.0,
            )
        connection.commit()
        summary = summarize_gecko_shadow_v1(connection)
    finally:
        connection.close()

    assert summary["total_observations"] == 3
    assert summary["unique_pools"] == 1
    assert summary["unique_base_tokens"] == 1
    assert summary["by_chain"]["sol"] == 3
    assert summary["by_chain_view"]["sol"] == {
        "new_pools": 1,
        "top_pools": 1,
        "trending_pools": 1,
    }
    assert summary["coverage"]["reserve_usd"]["coverage_ratio"] == 1.0
    assert summary["coverage"]["market_cap_usd"]["coverage_ratio"] == 0.0


class FakeClient:
    def __init__(self, *, fail=None):
        self.fail = fail
        self.calls = []

    def fetch_pools(self, chain, view, page=1):
        self.calls.append((chain, view, page))
        if self.fail == (chain, view):
            raise ProviderUnavailable("fixture unavailable")
        network = "solana" if chain == "sol" else "robinhood"
        return GeckoFetch(
            chain=chain,
            network=network,
            view=view,
            page=page,
            url=f"https://example.test/{network}/{view}",
            payload=payload(),
            provider_source="LIVE",
            freshness="FRESH",
            cache_age_seconds=0.0,
        )


def test_stop_during_request_spacing_keeps_only_the_completed_view(tmp_path):
    stop = tmp_path / "shadow.stop"
    client = FakeClient()
    sleeps = []

    def request_stop(seconds):
        sleeps.append(seconds)
        stop.touch()

    db_path = tmp_path / "gecko.sqlite"
    assert run_forever(
        db_path=db_path, log_path=tmp_path / "log", client=client, stop_file=stop,
        canonical_output=True, request_delay_seconds=12.5, sleep=request_stop,
    ) == 0
    assert client.calls == [("sol", "new_pools", 1)]
    assert 0 < max(sleeps) <= 1
    assert status(db_path)["total_observations"] == 1


def test_stop_during_blocked_fetch_discards_the_late_response(tmp_path):
    stop = tmp_path / "shadow.stop"
    release = Event()
    returned = Event()
    exhausted = Event()

    class BlockedClient(FakeClient):
        def fetch_pools(self, chain, view, page=1):
            response = super().fetch_pools(chain, view, page)
            if len(self.calls) == 1:
                stop.touch()
                if not release.wait(3):
                    exhausted.set()
                returned.set()
            return response

    client = BlockedClient()
    db_path = tmp_path / "gecko.sqlite"
    try:
        assert run_forever(
            db_path=db_path, log_path=tmp_path / "log", client=client,
            stop_file=stop, canonical_output=True, request_delay_seconds=0,
        ) == 0
    finally:
        release.set()
    assert returned.wait(3)
    assert not exhausted.is_set()
    assert client.calls == [("sol", "new_pools", 1)]
    assert status(db_path)["total_observations"] == 0


def test_stop_while_waiting_for_sqlite_writer(tmp_path, monkeypatch):
    stop = tmp_path / "shadow.stop"
    db_path = tmp_path / "gecko.sqlite"

    def stop_at_write(statement):
        if statement == "BEGIN IMMEDIATE":
            stop.touch()

    with closing(open_gecko_shadow_v1(db_path)) as locker:
        collector.ensure_shadow_v1_schema(locker)
        writer = open_gecko_shadow_v1(db_path)
        writer.execute("PRAGMA busy_timeout = 5000")
        writer.set_trace_callback(stop_at_write)
        monkeypatch.setattr(collector, "open_gecko_shadow_v1", lambda path: writer)
        locker.execute("BEGIN IMMEDIATE")
        start = time.monotonic()
        assert run_forever(
            db_path=db_path, log_path=tmp_path / "log", client=FakeClient(),
            stop_file=stop, canonical_output=True, request_delay_seconds=0, once=True,
        ) == 0
        assert stop.exists()
        assert time.monotonic() - start < 4
        assert locker.execute("SELECT COUNT(*) FROM gecko_shadow_v1_observations").fetchone()[0] == 0


def test_stop_interrupts_the_full_history_summary(tmp_path, monkeypatch):
    stop = tmp_path / "shadow.stop"
    completed = []

    def slow_summary(connection):
        stop.touch()
        connection.execute(
            "WITH RECURSIVE rows(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM rows WHERE n<500000) "
            "SELECT sum(n) FROM rows"
        ).fetchone()
        completed.append(True)
        return {}

    monkeypatch.setattr(collector, "summarize_gecko_shadow_v1", slow_summary)
    assert run_forever(
        db_path=tmp_path / "gecko.sqlite", log_path=tmp_path / "log", client=FakeClient(),
        stop_file=stop, once=True, request_delay_seconds=0,
    ) == 0
    assert stop.exists() and not completed


def test_stop_before_view_commit_rolls_back_both_stores(tmp_path, monkeypatch):
    stop = tmp_path / "shadow.stop"
    db_path = tmp_path / "gecko.sqlite"
    append = collector.append_shadow_observation_idempotent

    def stop_during_second_view(connection, candidate):
        inserted = append(connection, candidate)
        if candidate.observation.identity.chain == "robinhood":
            stop.touch()
        return inserted

    monkeypatch.setattr(collector, "append_shadow_observation_idempotent", stop_during_second_view)
    assert run_forever(
        db_path=db_path, log_path=tmp_path / "log", client=FakeClient(),
        stop_file=stop, canonical_output=True, request_delay_seconds=0,
    ) == 0
    assert stop.exists()
    with closing(open_gecko_shadow_v1(db_path)) as connection:
        assert {row[0] for row in connection.execute("SELECT chain FROM gecko_shadow_v1_observations")} == {"sol"}
        assert {row[0] for row in connection.execute("SELECT chain FROM shadow_v1_observations")} == {"sol"}


def test_cycle_collects_views_without_touching_gmgn_storage(tmp_path):
    client = FakeClient()
    path = tmp_path / "gecko.sqlite"
    connection = open_gecko_shadow_v1(path)
    try:
        result = run_cycle(
            connection,
            client=client,
            chains=("sol", "robinhood"),
            views=("new_pools", "trending_pools", "top_pools"),
            request_delay_seconds=0,
        )
        summary = summarize_gecko_shadow_v1(connection)
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
    finally:
        connection.close()

    assert result.fetches == 6
    assert result.persisted == 6
    assert result.errors == 0
    assert summary["by_chain"] == {"robinhood": 3, "sol": 3}
    assert all(not table.startswith("shadow_v1_") for table in tables)
    assert all(not table.startswith("fused_v1_") for table in tables)


def test_shared_client_preserves_capture_and_first_intake(tmp_path, monkeypatch):
    from m3m3.ingestion.gecko import shadow_v1

    captured = "2026-09-20T13:00:00Z"
    clock = ["2026-09-20T13:00:01Z"]
    opener = RecordingOpener(payload())
    client = GeckoClient(opener=opener, wall_clock=lambda: captured)
    monkeypatch.setattr(shadow_v1, "utc_now_iso", lambda: clock[0])
    with closing(open_gecko_shadow_v1(tmp_path / "gecko.sqlite")) as connection:
        kwargs = dict(client=client, chains=("sol",), views=("new_pools",),
                      request_delay_seconds=0, canonical_output=True)
        first = run_cycle(connection, **kwargs)
        clock[0] = "2026-09-20T13:00:15Z"
        second = run_cycle(connection, **kwargs)
        rows = connection.execute("SELECT captured_at_utc,ingested_at_utc FROM shadow_v1_observations").fetchall()
        assert [tuple(row) for row in rows] == [("2026-09-20T13:00:00.000000Z", "2026-09-20T13:00:01.000000Z")]
        assert (first.canonical_persisted, second.canonical_persisted, second.duplicates, second.errors) == (1, 0, 1, 0)
        assert len(opener.calls) == 1


def test_cycle_accepts_explicit_pairs_for_continuous_scheduler(tmp_path):
    client = FakeClient()
    connection = open_gecko_shadow_v1(tmp_path / "gecko.sqlite")
    try:
        result = run_cycle(
            connection,
            client=client,
            pairs=continuous_pairs(0),
            request_delay_seconds=0,
        )
    finally:
        connection.close()

    assert result.fetches == 4
    assert result.persisted == 4
    assert client.calls == [
        ("sol", "new_pools", 1),
        ("robinhood", "new_pools", 1),
        ("sol", "trending_pools", 1),
        ("robinhood", "trending_pools", 1),
    ]


def test_one_gecko_source_failure_does_not_block_other_sources(tmp_path):
    client = FakeClient(fail=("sol", "trending_pools"))
    connection = open_gecko_shadow_v1(tmp_path / "gecko.sqlite")
    try:
        result = run_cycle(
            connection,
            client=client,
            chains=("sol",),
            views=("new_pools", "trending_pools", "top_pools"),
            request_delay_seconds=0,
        )
        summary = summarize_gecko_shadow_v1(connection)
    finally:
        connection.close()

    assert result.fetches == 2
    assert result.persisted == 2
    assert result.errors == 1
    assert result.failure_kinds == {"UNAVAILABLE": 1}
    assert summary["total_observations"] == 2


def test_status_reads_isolated_database(tmp_path):
    path = tmp_path / "gecko.sqlite"
    connection = open_gecko_shadow_v1(path)
    connection.close()

    report = status(path)

    assert report["schema_version"] == "gecko-shadow-storage/v1"
    assert report["total_observations"] == 0
    assert report["coverage"]["reserve_usd"]["coverage_ratio"] == 0.0
