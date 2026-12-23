from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
from pathlib import Path
import threading
from time import monotonic

import pytest

from m3m3.dashboard.fixture_v1 import FixtureReadModelV1
from m3m3.dashboard.read_model_v1 import (
    DashboardReadModelV1, SCHEMA, abbreviate_address,
    component_panels_v1, validate_dashboard_payload_v1,
)
from m3m3.dashboard.server import API_ROUTES, STATIC_ROOT, create_handler
from m3m3.providers.singleflight import SingleFlight


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture()
def fixture_model() -> FixtureReadModelV1:
    return FixtureReadModelV1()


@pytest.fixture()
def server(fixture_model: FixtureReadModelV1):
    from http.server import ThreadingHTTPServer
    instance = ThreadingHTTPServer(("127.0.0.1", 0), create_handler(fixture_model))
    thread = threading.Thread(target=instance.serve_forever, daemon=True); thread.start()
    try:
        yield instance
    finally:
        instance.shutdown(); instance.server_close(); thread.join(timeout=2)


def _request(server, method: str, path: str):
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
    connection.request(method, path); response = connection.getresponse(); body = response.read(); headers = dict(response.getheaders()); connection.close()
    return response.status, headers, body


def test_fixture_mode_is_deterministic(fixture_model):
    first = json.dumps(fixture_model.status(), sort_keys=True)
    assert json.dumps(FixtureReadModelV1().status(), sort_keys=True) == first


@pytest.mark.parametrize("endpoint", sorted(API_ROUTES.values()))
def test_fixture_api_schemas(endpoint, fixture_model):
    payload = getattr(fixture_model, endpoint)()
    validate_dashboard_payload_v1(endpoint, payload)


def test_schema_validation_rejects_missing_field(fixture_model):
    payload = dict(fixture_model.status()); payload.pop("counts")
    with pytest.raises(ValueError, match="counts"):
        validate_dashboard_payload_v1("status", payload)


def test_unavailable_stores_fail_softly(tmp_path):
    model = DashboardReadModelV1(tmp_path, "missing-run")
    assert model.status()["system_status"] == "UNAVAILABLE"
    assert model.tokens()["status"] == "UNAVAILABLE"
    assert model.readiness()["verdict"] == "UNAVAILABLE"


def test_provider_degraded_when_store_missing(tmp_path):
    assert DashboardReadModelV1(tmp_path, "missing").providers()["status"] == "DEGRADED"


def test_readiness_fixture_is_not_ready(fixture_model):
    value = fixture_model.readiness()
    assert value["verdict"] == "NOT_READY"
    assert value["blocker_count"] == len(value["blockers"])


def test_address_abbreviation():
    assert abbreviate_address("solana", "So11111111111111111111111111111111111111112") == "So11…1112"
    assert abbreviate_address("base", "0x1234567890abcdef1234567890abcdef1234abcd") == "0x123456…abcd"
    assert abbreviate_address("solana", "") == "N/A"


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_no_write_endpoints(server, method):
    status, _, body = _request(server, method, "/api/v1/status")
    assert status == 405
    assert json.loads(body) == {"error": "READ_ONLY_API"}


@pytest.mark.parametrize("path", sorted(API_ROUTES))
def test_get_endpoints_return_json(server, path):
    status, headers, body = _request(server, "GET", path)
    assert status == 200
    assert headers["Content-Type"].startswith("application/json")
    assert json.loads(body)["schema_version"] == SCHEMA
    assert headers["Content-Security-Policy"].startswith("default-src 'self'")


def test_token_detail_endpoint(server, fixture_model):
    token_id = fixture_model.tokens()["tokens"][0]["id"]
    status, _, body = _request(server, "GET", "/api/v1/tokens/" + token_id)
    assert status == 200
    assert json.loads(body)["aggregate_score"] is None


def test_every_fixture_feed_token_has_detail(fixture_model):
    assert all(fixture_model.token(item["id"]) is not None for item in fixture_model.tokens()["tokens"])


def test_concurrent_token_refreshes_share_one_server_read(monkeypatch, fixture_model):
    from http.server import ThreadingHTTPServer
    from m3m3.dashboard import server as dashboard_server

    flight = SingleFlight()
    monkeypatch.setattr(dashboard_server, "SingleFlight", lambda: flight)
    started = threading.Event()
    release = threading.Event()
    calls = []
    original = FixtureReadModelV1.tokens

    def slow_tokens(model, **kwargs):
        calls.append(model.run_id)
        started.set()
        assert release.wait(3)
        return original(model, **kwargs)

    monkeypatch.setattr(FixtureReadModelV1, "tokens", slow_tokens)
    with ThreadingHTTPServer(("127.0.0.1", 0), create_handler(fixture_model)) as instance:
        thread = threading.Thread(target=instance.serve_forever, daemon=True)
        thread.start()
        try:
            with ThreadPoolExecutor(max_workers=2) as requests:
                first = requests.submit(_request, instance, "GET", "/api/v1/tokens?limit=50")
                assert started.wait(2)
                second = requests.submit(_request, instance, "GET", "/api/v1/tokens?limit=50")
                deadline = monotonic() + 2
                try:
                    while flight.coalesced == 0 and monotonic() < deadline:
                        release.wait(0.01)
                    assert flight.coalesced == 1
                finally:
                    release.set()
                assert first.result()[::2] == second.result()[::2]
                assert calls == [fixture_model.run_id]
        finally:
            instance.shutdown()
            thread.join(timeout=2)


def test_unknown_token_is_404(server):
    status, _, body = _request(server, "GET", "/api/v1/tokens/not-a-token")
    assert status == 404 and json.loads(body)["error"] == "TOKEN_NOT_FOUND"


def test_invalid_limit_is_400(server):
    status, _, body = _request(server, "GET", "/api/v1/tokens?limit=nope")
    assert status == 400 and json.loads(body)["error"] == "INVALID_LIMIT"


@pytest.mark.parametrize(("query", "error"), [
    ("sort=unknown", "INVALID_SORT"),
    ("sort=", "INVALID_SORT"),
    ("sort=fdv&sort=score", "INVALID_SORT"),
    ("sort=fdv&direction=up", "INVALID_SORT_DIRECTION"),
    ("sort=fdv&direction=", "INVALID_SORT_DIRECTION"),
    ("sort=fdv&direction=asc&direction=desc", "INVALID_SORT_DIRECTION"),
    ("direction=asc", "INVALID_SORT_DIRECTION"),
    ("q=one&q=two", "INVALID_SEARCH"),
    ("q=" + "a" * 257, "INVALID_SEARCH"),
])
def test_invalid_token_sort_params_are_400(server, query, error):
    status, _, body = _request(server, "GET", "/api/v1/tokens?" + query)
    assert status == 400
    assert json.loads(body) == {"error": error}


def test_dashboard_static_build_has_required_assets(server):
    for path in ("/", "/styles.css", "/app.js"):
        status, _, body = _request(server, "GET", path)
        assert status == 200 and body
    html = (STATIC_ROOT / "index.html").read_text(encoding="utf-8")
    assert "Token feed" in html and "Read-only boundary" in html


def test_missing_fields_remain_null(fixture_model):
    degraded = fixture_model.tokens()["tokens"][1]
    assert degraded["aggregate_score"] is None
    assert degraded["market"]["liquidity_usd"] is None


def test_outcomes_explicitly_are_not_pnl(fixture_model):
    assert fixture_model.outcomes()["not_pnl"] is True
    assert set(fixture_model.outcomes()["horizons"]) == {"300", "600", "1800", "3600"}


def test_no_source_mutations_during_requests(server):
    fixture = Path(__file__).parents[2] / "src/m3m3/dashboard/fixture_v1.json"
    before = (_digest(fixture), fixture.stat().st_mtime_ns)
    for path in API_ROUTES:
        assert _request(server, "GET", path)[0] == 200
    assert (_digest(fixture), fixture.stat().st_mtime_ns) == before


def test_api_has_only_declared_get_routes():
    assert set(API_ROUTES) == {
        "/api/v1/runs", "/api/v1/status", "/api/v1/tokens",
        "/api/v1/decisions", "/api/v1/providers", "/api/v1/readiness",
        "/api/v1/outcomes", "/api/v1/activity", "/api/v1/analytics",
        "/api/v1/engines", "/api/v1/coverage",
    }


def test_feature_component_panels_use_durable_contract_without_frontend_logic():
    panels = component_panels_v1({
        "activity": {
            "score": None, "status": "PARTIAL", "coverage": 0.8,
            "freshness": "FRESH", "reason_codes": ["REAL_ACTIVITY"],
            "source": ["canonical_fused_activity_metrics"],
        },
    })
    assert set(panels) == {
        "wallet", "holder", "developer", "lineage", "migration", "activity", "security",
    }
    assert panels["activity"] == {
        "score": None, "status": "PARTIAL", "coverage": 0.8,
        "freshness": "FRESH", "why": ["REAL_ACTIVITY"],
        "provider": ["canonical_fused_activity_metrics"],
    }
    assert panels["security"]["status"] == "MISSING"
