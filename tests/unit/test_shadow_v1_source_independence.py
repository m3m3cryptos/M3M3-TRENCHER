"""Offline V6.8.3b source-independence regressions."""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path

import pytest

import m3m3.ingestion.gecko.shadow_v1 as gecko_shadow
from m3m3.data_contract import Availability
from m3m3.fusion.materializer_v1 import materialize_cycle
from m3m3.ingestion.gecko.shadow_v1 import run_cycle as run_gecko_cycle
from m3m3.ingestion.gmgn.shadow_runner_v1 import run_shadow_cycle
from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.storage.fused_v1 import read_fused_snapshot
from m3m3.storage.gecko_shadow_v1 import open_gecko_shadow_v1
from m3m3.storage.shadow_v1 import (
    append_shadow_observation,
    ensure_shadow_v1_schema,
    record_market_provider_cycle_v1,
    summarize_market_providers_v1,
)


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
GECKO_FIXTURE = FIXTURES / "gecko_v1" / "pools.json"
OBSERVED = "2026-10-15T12:00:00Z"


def _payload(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


class NativeFixtureClient:
    def __init__(self, *, unavailable: bool = False, fixture_payload=None):
        self.unavailable = unavailable
        self.fixture_payload = fixture_payload

    def fetch_pools(self, chain, view, page=1):
        if self.unavailable:
            from m3m3.providers import ProviderUnavailable
            raise ProviderUnavailable("offline fixture unavailable")
        return gecko_shadow.GeckoFetch(
            chain=chain,
            network="solana" if chain == "sol" else "robinhood",
            view=view,
            page=page,
            url=f"fixture://{chain}/{view}",
            payload=deepcopy(self.fixture_payload or _payload(GECKO_FIXTURE)),
            provider_source="FIXTURE",
            freshness="FRESH",
            cache_age_seconds=0.0,
        )


class FailedGmgnClient:
    def __init__(self, message: str):
        self.message = message

    def run(self, _args):
        return type("Response", (), {
            "returncode": 1,
            "stderr": self.message,
            "stdout": "",
            "payload": {},
        })()


def _open(path: Path):
    connection = open_gecko_shadow_v1(path)
    ensure_shadow_v1_schema(connection)
    return connection


def _run_native(
    connection, monkeypatch, *, chain="sol", unavailable=False,
    fixture_payload=None, pairs=None,
):
    monkeypatch.setattr(gecko_shadow, "utc_now_iso", lambda: OBSERVED)
    return run_gecko_cycle(
        connection,
        client=NativeFixtureClient(
            unavailable=unavailable, fixture_payload=fixture_payload,
        ),
        pairs=pairs or ((chain, "new_pools"),),
        request_delay_seconds=0,
        canonical_output=True,
    )


@pytest.mark.parametrize("chain", ("sol", "robinhood"))
def test_native_fixture_discovers_normalizes_and_fuses_without_gmgn(
    tmp_path, monkeypatch, chain,
):
    monkeypatch.delenv("GMGN_API_KEY", raising=False)
    connection = _open(tmp_path / f"{chain}.sqlite")
    try:
        cycle = _run_native(connection, monkeypatch, chain=chain)
        fusion = materialize_cycle(connection)
        row = connection.execute(
            "SELECT snapshot_id FROM fused_v1_snapshots",
        ).fetchone()
        candidate = read_fused_snapshot(connection, row[0]) if row else None
        provider = summarize_market_providers_v1(connection)["providers"]["gecko_dex"]
    finally:
        connection.close()

    assert cycle.canonical_persisted == 1
    assert provider["status"] == "AVAILABLE"
    assert provider["attempts"] == provider["successes"] == 1
    assert provider["failures"] == provider["consecutive_failures"] == 0
    assert provider["last_success_at_utc"] == OBSERVED
    assert fusion.persisted == 1
    assert candidate is not None
    assert candidate.snapshot.identity.chain == chain
    assert candidate.snapshot.features["price_usd"].source_identifier == "GECKO:pool"
    assert candidate.snapshot.features["market_cap_usd"].availability is Availability.UNKNOWN
    assert candidate.snapshot.features["market_cap_usd"].value is None


def _mark_gmgn_disabled(connection):
    record_market_provider_cycle_v1(
        connection,
        provider_name="gmgn_discovery",
        provider_version="fixture/v1",
        status="DISABLED",
        attempts=0,
        successes=0,
        failures=0,
        auth_failures=0,
        rate_limits=0,
        observations=0,
        recorded_at_utc=OBSERVED,
    )
    connection.commit()


def test_all_native_reads_unavailable_is_typed_no_progress(tmp_path, monkeypatch):
    connection = _open(tmp_path / "unavailable.sqlite")
    try:
        cycle = _run_native(connection, monkeypatch, unavailable=True)
        fusion = materialize_cycle(connection)
        health = summarize_market_providers_v1(connection)
    finally:
        connection.close()

    assert cycle.fetches == cycle.canonical_persisted == 0
    assert cycle.errors == 1
    assert fusion.persisted == 0
    assert health["providers"]["gecko_dex"]["status"] == "UNAVAILABLE"
    assert health["providers"]["gecko_dex"]["attempts"] == 1
    assert health["providers"]["gecko_dex"]["successes"] == 0
    assert health["providers"]["gecko_dex"]["failures"] == 1
    assert health["providers"]["gecko_dex"]["consecutive_failures"] == 1
    assert health["providers"]["gecko_dex"]["last_failure_at_utc"] == OBSERVED
    assert [item["code"] for item in health["warnings"]] == [
        "NATIVE_DISCOVERY_FAILED",
    ]


@pytest.mark.parametrize(
    ("message", "warning"),
    (("HTTP 401 unauthorized", "GMGN_AUTH_FAILED"),
     ("HTTP 429 rate limit", "GMGN_RATE_LIMITED"),
     ("HTTP 503 temporary outage", "GMGN_PROVIDER_DEGRADED")),
)
def test_optional_gmgn_failure_does_not_block_native_fusion(
    tmp_path, monkeypatch, message, warning,
):
    connection = _open(tmp_path / "degraded.sqlite")
    try:
        gmgn = run_shadow_cycle(
            connection, client=FailedGmgnClient(message), chains=("sol",),
            request_delay_seconds=0,
        )
        native = _run_native(connection, monkeypatch)
        fusion = materialize_cycle(connection)
        health = summarize_market_providers_v1(connection)
    finally:
        connection.close()

    assert gmgn.errors == 1
    assert native.canonical_persisted == 1
    assert fusion.persisted == 1
    assert health["providers"]["gmgn_discovery"]["status"] == "UNAVAILABLE"
    assert warning in {item["code"] for item in health["warnings"]}
    provider = health["providers"]["gmgn_discovery"]
    assert provider["attempts"] == provider["failures"] == 1
    assert provider["consecutive_failures"] == 1
    assert provider["auth_failures"] == int(warning == "GMGN_AUTH_FAILED")
    assert provider["rate_limits"] == int(warning == "GMGN_RATE_LIMITED")


def _populate_both_sources(connection, monkeypatch, *, native_first: bool) -> str:
    monkeypatch.setattr("m3m3.fusion.materializer_v1.utc_now_iso", lambda: OBSERVED)
    gmgn_payload = _payload(FIXTURES / "gmgn_v1_sol_token_info.json")
    gmgn_payload["address"] = "BASE111111111111111111111111111111111111111"
    # Keep one source-specific gap so field-level provenance demonstrates that
    # fusion uses both providers instead of merely retaining both contributors.
    gmgn_payload["liquidity"] = None
    gmgn = normalize_gmgn_payload_v1(
        gmgn_payload,
        chain="sol",
        captured_at_utc=OBSERVED,
        ingested_at_utc=OBSERVED,
        endpoint="GMGN:token/info",
    )

    if native_first:
        _run_native(connection, monkeypatch)
        append_shadow_observation(connection, gmgn)
    else:
        append_shadow_observation(connection, gmgn)
        _run_native(connection, monkeypatch)
    connection.commit()
    result = materialize_cycle(connection)
    assert result.anchors_considered == 2
    assert result.persisted == 1
    assert result.already_materialized == 1
    row = connection.execute(
        "SELECT snapshot_json FROM fused_v1_snapshots",
    ).fetchone()
    assert row is not None
    return str(row[0])


def test_same_token_from_both_sources_is_deduplicated_with_stable_provenance(
    tmp_path, monkeypatch,
):
    first = _open(tmp_path / "native-first.sqlite")
    second = _open(tmp_path / "gmgn-first.sqlite")
    try:
        first_json = _populate_both_sources(first, monkeypatch, native_first=True)
        second_json = _populate_both_sources(second, monkeypatch, native_first=False)
    finally:
        first.close()
        second.close()

    assert first_json == second_json
    payload = json.loads(first_json)
    assert len(payload["provenance"]["contributing_observation_ids"]) == 2
    sources = {
        value["source_identifier"]
        for value in payload["features"].values()
        if value["source_identifier"]
    }
    assert "GECKO:pool" in sources
    assert "GMGN:token/info" in sources
    assert payload["features"]["price_usd"]["source_identifier"] == "GECKO:pool"


def test_native_exact_replay_after_restart_is_idempotent(tmp_path, monkeypatch):
    path = tmp_path / "restart.sqlite"
    connection = _open(path)
    try:
        first = _run_native(connection, monkeypatch)
        materialize_cycle(connection)
    finally:
        connection.close()

    restarted = _open(path)
    try:
        second = _run_native(restarted, monkeypatch)
        fusion = materialize_cycle(restarted)
        counts = tuple(restarted.execute(
            "SELECT (SELECT COUNT(*) FROM gecko_shadow_v1_observations),"
            "       (SELECT COUNT(*) FROM shadow_v1_observations),"
            "       (SELECT COUNT(*) FROM fused_v1_snapshots)",
        ).fetchone())
    finally:
        restarted.close()

    assert first.persisted == first.canonical_persisted == 1
    assert second.persisted == second.canonical_persisted == 0
    assert second.duplicates == 1
    assert fusion.persisted == 0
    assert fusion.already_materialized == 1
    assert counts == (1, 1, 1)


def test_provider_warning_cooldown_is_durable(tmp_path, monkeypatch):
    connection = _open(tmp_path / "warnings.sqlite")
    try:
        for cycle in (0, 1, 5):
            monkeypatch.setattr(gecko_shadow, "utc_now_iso", lambda: OBSERVED)
            run_gecko_cycle(
                connection,
                client=NativeFixtureClient(unavailable=True),
                pairs=(("sol", "new_pools"),),
                request_delay_seconds=0,
                canonical_output=True,
                cycle_index=cycle,
            )
        warnings = summarize_market_providers_v1(connection)["warnings"]
    finally:
        connection.close()
    assert [item["cycle"] for item in warnings] == [0, 5]


def test_provider_health_consumes_available_and_degraded_states(tmp_path, monkeypatch):
    class PartialClient(NativeFixtureClient):
        def fetch_pools(self, chain, view, page=1):
            if view == "trending_pools":
                from m3m3.providers import ProviderUnavailable
                raise ProviderUnavailable("offline partial failure")
            return super().fetch_pools(chain, view, page)

    connection = _open(tmp_path / "health.sqlite")
    monkeypatch.setattr(gecko_shadow, "utc_now_iso", lambda: OBSERVED)
    try:
        result = run_gecko_cycle(
            connection,
            client=PartialClient(),
            pairs=(("sol", "new_pools"), ("sol", "trending_pools")),
            request_delay_seconds=0,
            canonical_output=True,
        )
        provider = summarize_market_providers_v1(connection)["providers"]["gecko_dex"]
    finally:
        connection.close()
    assert result.canonical_persisted == 1
    assert provider["status"] == "DEGRADED"
    assert provider["attempts"] == 2
    assert provider["successes"] == 1
    assert provider["failures"] == provider["consecutive_failures"] == 1
    assert provider["last_success_at_utc"] == OBSERVED
    assert provider["last_failure_at_utc"] == OBSERVED


def test_invalid_provider_evidence_is_fail_closed_and_warned(tmp_path, monkeypatch):
    invalid = _payload(GECKO_FIXTURE)
    invalid["data"][0]["relationships"]["base_token"]["data"] = None
    connection = _open(tmp_path / "invalid.sqlite")
    try:
        result = _run_native(
            connection, monkeypatch, fixture_payload=invalid,
        )
        health = summarize_market_providers_v1(connection)
        observations = connection.execute(
            "SELECT COUNT(*) FROM shadow_v1_observations",
        ).fetchone()[0]
    finally:
        connection.close()
    assert result.invalid_observations == result.provenance_missing == 1
    assert observations == 0
    assert health["providers"]["gecko_dex"]["status"] == "INVALID"
    assert "SOURCE_PROVENANCE_MISSING" in {
        item["code"] for item in health["warnings"]
    }


def test_all_providers_down_is_explicit_without_fake_observations(tmp_path, monkeypatch):
    connection = _open(tmp_path / "all-down.sqlite")
    try:
        _mark_gmgn_disabled(connection)
        result = _run_native(connection, monkeypatch, unavailable=True)
        health = summarize_market_providers_v1(connection)
        source_count = connection.execute(
            "SELECT COUNT(*) FROM shadow_v1_observations",
        ).fetchone()[0]
    finally:
        connection.close()
    assert result.canonical_persisted == source_count == 0
    assert health["providers"]["gmgn_discovery"]["status"] == "DISABLED"
    assert health["providers"]["gecko_dex"]["status"] == "UNAVAILABLE"
    assert "ALL_DISCOVERY_PROVIDERS_UNAVAILABLE" in {
        item["code"] for item in health["warnings"]
    }


def test_insufficient_fusion_input_is_explicit_and_never_fabricates_values(
    tmp_path, monkeypatch,
):
    empty_market = _payload(GECKO_FIXTURE)
    attributes = empty_market["data"][0]["attributes"]
    for name in ("base_token_price_usd", "reserve_in_usd", "market_cap_usd"):
        attributes[name] = None
    attributes["volume_usd"] = {}
    attributes["transactions"] = {}
    connection = _open(tmp_path / "insufficient.sqlite")
    try:
        native = _run_native(
            connection, monkeypatch, fixture_payload=empty_market,
        )
        fusion = materialize_cycle(connection)
        health = summarize_market_providers_v1(connection)
        fused_count = connection.execute(
            "SELECT COUNT(*) FROM fused_v1_snapshots",
        ).fetchone()[0]
    finally:
        connection.close()
    assert native.canonical_persisted == 1
    assert fusion.insufficient_inputs == 1
    assert fused_count == 0
    assert "FUSION_INPUT_INSUFFICIENT" in {
        item["code"] for item in health["warnings"]
    }
