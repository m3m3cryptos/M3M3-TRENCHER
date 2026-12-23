from __future__ import annotations

import http.client
import json
from pathlib import Path
import threading

import pytest

from m3m3.campaign.local_settings_v1 import (
    GIB, LocalSettingsErrorV1, LocalSettingsStoreV1, SECRET_FIELDS,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPolicyV1, _parser
from m3m3.dashboard.fixture_v1 import FixtureReadModelV1
from m3m3.dashboard.logs_v1 import log_services_v1, logs_payload_v1, redact_line
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
from m3m3.dashboard.server import SETTINGS_TOKEN_HEADER, create_handler

SECRET = "sk-test-0123456789abcdef"


@pytest.fixture(autouse=True)
def _clean_secret_environment(monkeypatch):
    for name in SECRET_FIELDS:
        monkeypatch.delenv(name, raising=False)


def _serve(model, store, token):
    from http.server import ThreadingHTTPServer
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_handler(model, settings_store=store, settings_token=token))
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    return server, thread


def _call(server, method, path, body=None, headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
    payload = None if body is None else json.dumps(body).encode()
    connection.request(method, path, body=payload, headers={"Content-Type": "application/json", **(headers or {})})
    response = connection.getresponse(); data = response.read(); connection.close()
    return response.status, json.loads(data)


@pytest.fixture()
def settings_server(tmp_path):
    store = LocalSettingsStoreV1(tmp_path)
    server, thread = _serve(FixtureReadModelV1(), store, "token-123")
    try:
        yield server, store, tmp_path
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)


def test_campaign_settings_validate_persist_and_seed_the_next_policy(tmp_path):
    store = LocalSettingsStoreV1(tmp_path)
    assert store.campaign_policy_overrides() == {}
    store.update_campaign({"cycle_interval_seconds": 30, "max_disk_bytes": 300, "gmgn_mode": "enabled"})
    overrides = store.campaign_policy_overrides()
    assert overrides == {"cycle_interval_seconds": 30.0, "gmgn_mode": "enabled", "max_disk_bytes": 300 * GIB}
    assert CampaignPolicyV1(duration_seconds=7200, **overrides).max_disk_bytes == 300 * GIB
    payload = store.payload()
    disk = next(item for item in payload["campaign"] if item["name"] == "max_disk_bytes")
    assert disk["value"] == 300 and disk["source"] == "local_settings" and disk["default"] == 150
    assert payload["recent_changes"][0]["fields"] == ["cycle_interval_seconds", "gmgn_mode", "max_disk_bytes"]
    store.update_campaign({"cycle_interval_seconds": None})
    assert "cycle_interval_seconds" not in store.campaign_policy_overrides()


@pytest.mark.parametrize("changes", [
    {"cycle_interval_seconds": 1}, {"max_concurrency": 2.5}, {"gmgn_mode": "always"},
    {"unknown": 1}, {"max_candidates_per_cycle": True}, {},
    {"max_observations_per_cycle": 0}, {"max_observations_per_cycle": 301},
    {"max_observations_per_cycle": True}, {"max_observations_per_cycle": 2.5},
    {"max_scheduled_pending": 3}, {"max_scheduled_pending": 10_001},
    {"max_scheduled_pending": False}, {"max_scheduled_pending": "4.0000000000000000001"},
])
def test_invalid_campaign_settings_are_rejected_without_writing(tmp_path, changes):
    store = LocalSettingsStoreV1(tmp_path)
    with pytest.raises(LocalSettingsErrorV1):
        store.update_campaign(changes)
    assert not store.settings_path.exists()


def test_campaign_start_flags_default_to_local_settings():
    args = _parser().parse_args(["start", "--duration-seconds", "7200"])
    assert args.cycle_interval is None and args.checkpoint_interval is None and args.gmgn_mode is None
    assert args.max_observations_per_cycle is None and args.max_scheduled_pending is None


def test_capture_settings_expose_defaults_and_accept_both_endpoints(tmp_path):
    store = LocalSettingsStoreV1(tmp_path)
    bounds = {
        "max_observations_per_cycle": (1, 300, 100),
        "max_scheduled_pending": (4, 10_000, 10_000),
    }
    fields = {item["name"]: item for item in store.payload()["campaign"]}
    for name, expected in bounds.items():
        field = fields[name]
        assert (field["minimum"], field["maximum"], field["default"]) == expected
        assert field["source"] == "built_in_default"
    for endpoint in (0, 1):
        chosen = {name: limits[endpoint] for name, limits in bounds.items()}
        store.update_campaign({name: str(value) for name, value in chosen.items()})
        assert store.campaign_policy_overrides() == chosen
    store.update_campaign(dict.fromkeys(bounds))
    assert store.campaign_policy_overrides() == {}


def test_secrets_are_write_only_and_keep_other_env_lines(tmp_path):
    store = LocalSettingsStoreV1(tmp_path)
    store.env_path.write_text("# keep me\nTRACKING_HOURS=24\nGMGN_API_KEY=old-value-123\n", encoding="utf-8")
    store.update_secrets({"GMGN_API_KEY": SECRET, "SOLANA_RPC_URL": "https://rpc.example/api"})
    text = store.env_path.read_text(encoding="utf-8")
    assert "# keep me" in text and "TRACKING_HOURS=24" in text
    assert f"GMGN_API_KEY={SECRET}" in text and "old-value-123" not in text
    payload = json.dumps(store.payload())
    assert SECRET not in payload and "rpc.example" not in payload
    gmgn = next(item for item in store.payload()["secrets"] if item["name"] == "GMGN_API_KEY")
    assert gmgn["configured"] and gmgn["source"] == "env_file"
    store.update_secrets({"GMGN_API_KEY": None})
    assert "GMGN_API_KEY" not in store.env_path.read_text(encoding="utf-8")
    assert all(SECRET not in line for line in store.audit_path.read_text(encoding="utf-8").splitlines())


@pytest.mark.parametrize("name,value", [
    ("SOLANA_RPC_URL", "http://insecure.example"), ("GMGN_API_KEY", "has space inside"),
    ("GMGN_API_KEY", "line\nbreak-value"), ("UNKNOWN_SECRET", "abcdefghij"),
])
def test_invalid_secrets_are_rejected(tmp_path, name, value):
    with pytest.raises(LocalSettingsErrorV1):
        LocalSettingsStoreV1(tmp_path).update_secrets({name: value})


def test_process_environment_override_is_reported(tmp_path, monkeypatch):
    store = LocalSettingsStoreV1(tmp_path)
    store.update_secrets({"GMGN_API_KEY": SECRET})
    monkeypatch.setenv("GMGN_API_KEY", "process-value-999")
    gmgn = next(item for item in store.payload()["secrets"] if item["name"] == "GMGN_API_KEY")
    assert gmgn["source"] == "process_environment" and gmgn["env_file_overridden"]


def test_settings_post_requires_the_process_token(settings_server):
    server, store, _ = settings_server
    status, payload = _call(server, "GET", "/api/v1/settings")
    assert status == 200 and payload["write_enabled"] and payload["write_token"] == "token-123"
    body = {"campaign": {"max_concurrency": 3}}
    assert _call(server, "POST", "/api/v1/settings", body)[0] == 403
    assert _call(server, "POST", "/api/v1/settings", body, {SETTINGS_TOKEN_HEADER: "wrong"})[0] == 403
    assert _call(server, "POST", "/api/v1/settings", body, {
        SETTINGS_TOKEN_HEADER: "token-123", "Origin": "https://evil.example",
    })[0] == 403
    status, payload = _call(server, "POST", "/api/v1/settings", body, {
        SETTINGS_TOKEN_HEADER: "token-123", "Origin": f"http://127.0.0.1:{server.server_port}",
    })
    assert status == 200 and store.campaign_policy_overrides() == {"max_concurrency": 3}
    status, payload = _call(server, "POST", "/api/v1/settings", {"campaign": {"max_concurrency": 99}}, {SETTINGS_TOKEN_HEADER: "token-123"})
    assert status == 422 and "between" in payload["message"]
    assert _call(server, "POST", "/api/v1/status", {}, {SETTINGS_TOKEN_HEADER: "token-123"})[0] == 405


@pytest.mark.parametrize("field", ["GMGN_API_KEY", "COINGECKO_DEMO_API_KEY"])
def test_settings_post_secret_never_echoes_value(settings_server, field):
    server, store, _ = settings_server
    headers = {SETTINGS_TOKEN_HEADER: "token-123"}
    status, payload = _call(server, "POST", "/api/v1/settings", {"secrets": {field: SECRET}}, headers)
    assert status == 200 and SECRET not in json.dumps(payload)
    saved = next(item for item in payload["secrets"] if item["name"] == field)
    assert saved["configured"] and saved["source"] == "env_file"
    assert f"{field}={SECRET}" in store.env_path.read_text(encoding="utf-8")
    status, payload = _call(server, "GET", "/api/v1/settings")
    assert status == 200 and SECRET not in json.dumps(payload)
    status, payload = _call(server, "POST", "/api/v1/settings", {"secrets": {field: None}}, headers)
    assert status == 200 and not next(item for item in payload["secrets"] if item["name"] == field)["configured"]
    assert SECRET not in store.env_path.read_text(encoding="utf-8")
    assert SECRET not in store.audit_path.read_text(encoding="utf-8")


def test_settings_are_read_only_without_a_token(tmp_path):
    server, thread = _serve(FixtureReadModelV1(), LocalSettingsStoreV1(tmp_path), None)
    try:
        status, payload = _call(server, "GET", "/api/v1/settings")
        assert status == 200 and not payload["write_enabled"] and payload["write_token"] is None
        assert _call(server, "POST", "/api/v1/settings", {"campaign": {"max_concurrency": 3}}, {SETTINGS_TOKEN_HEADER: ""})[0] == 403
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)


def _campaign_logs(root: Path, run_id: str) -> tuple[Path, Path]:
    campaign = root / "data/shadow/calibration_campaign/v1" / run_id
    market = root / "data/shadow/v6_8_3b" / run_id
    (campaign / "logs").mkdir(parents=True); market.mkdir(parents=True)
    (campaign / "logs/manager.log").write_text("INFO start\n", encoding="utf-8")
    (market / "m3m3_shadow_v1.log").write_text("INFO market up\n", encoding="utf-8")
    runtime = root / "data/shadow/decision_runtime/v6_8_1" / run_id / "telemetry"
    runtime.mkdir(parents=True)
    (runtime / "warnings.jsonl").write_text('{"code":"DECISION_QUEUE_GROWING"}\n', encoding="utf-8")
    outside = root.parent / f"{root.name}-outside.log"
    outside.write_text("secret\n", encoding="utf-8")
    (campaign / "contract.json").write_text(json.dumps({"roots": {
        "decision_runtime": {"solana": str(runtime.parent)},
        "intake": {"solana": str(outside.parent)},
    }}), encoding="utf-8")
    return campaign, market


def test_log_services_are_discovered_inside_the_repository_only(tmp_path):
    root = tmp_path / "repo"
    campaign, market = _campaign_logs(root, "run-1")
    services = log_services_v1(root, "run-1", campaign, market)
    assert set(services) == {"manager", "market", "runtime-solana"}


def test_logs_tail_incrementally_and_redact_secrets(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    campaign, market = _campaign_logs(root, "run-1")
    monkeypatch.setenv("GMGN_API_KEY", SECRET)
    first = logs_payload_v1(root, "run-1", campaign, market, service="manager", cursor=None)
    assert first["lines"] == ["INFO start"]
    log = campaign / "logs/manager.log"
    with log.open("a", encoding="utf-8") as stream:
        stream.write(f"INFO key {SECRET} url https://u:p@rpc.example/?api-key=abc token=xyz\nINFO partial")
    second = logs_payload_v1(root, "run-1", campaign, market, service="manager", cursor=first["cursor"])
    assert len(second["lines"]) == 1
    line = second["lines"][0]
    assert SECRET not in line and "u:p@" not in line and "api-key=abc" not in line and "token=xyz" not in line
    with log.open("a", encoding="utf-8") as stream:
        stream.write(" done\n")
    third = logs_payload_v1(root, "run-1", campaign, market, service="manager", cursor=second["cursor"])
    assert third["lines"] == ["INFO partial done"]
    with pytest.raises(KeyError):
        logs_payload_v1(root, "run-1", campaign, market, service="../../etc", cursor=None)


def test_logs_redact_both_coingecko_demo_secret_sources(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    campaign, market = _campaign_logs(root, "run-1")
    stored = "CG-file-fixture-3123456789"
    process = "CG-process-fixture-1234567"
    LocalSettingsStoreV1(root).update_secrets({"COINGECKO_DEMO_API_KEY": stored})
    monkeypatch.setenv("COINGECKO_DEMO_API_KEY", process)
    (campaign / "logs/manager.log").write_text(
        f"provider header {stored} fallback {process}\n", encoding="utf-8",
    )
    result = logs_payload_v1(root, "run-1", campaign, market, service="manager", cursor=None)
    assert result["lines"] == ["provider header [REDACTED] fallback [REDACTED]"]


def test_logs_reset_when_a_file_shrinks(tmp_path):
    root = tmp_path / "repo"
    campaign, market = _campaign_logs(root, "run-1")
    payload = logs_payload_v1(root, "run-1", campaign, market, service="manager", cursor=10_000)
    assert payload["reset"] and payload["lines"] == ["INFO start"]


def test_redaction_covers_assignments():
    assert redact_line('"api_key": "abc123def"', []) == '"api_key": "[REDACTED]"'
    assert redact_line("Authorization=Bearer-xyz", []) == "Authorization=[REDACTED]"


def test_logs_endpoint_serves_the_selected_run(tmp_path):
    root = tmp_path / "repo"
    _campaign_logs(root, "run-1")
    model = DashboardReadModelV1(root, "run-1")
    server, thread = _serve(model, None, None)
    try:
        status, listing = _call(server, "GET", "/api/v1/logs")
        assert status == 200 and {item["name"] for item in listing["services"]} >= {"manager", "market"}
        status, chunk = _call(server, "GET", "/api/v1/logs?service=manager")
        assert status == 200 and chunk["lines"] == ["INFO start"]
        assert _call(server, "GET", "/api/v1/logs?service=nope")[0] == 404
        assert _call(server, "GET", "/api/v1/logs?service=manager&cursor=x")[0] == 400
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)


def _raw(server, method, path, host, body=None, headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
    connection.putrequest(method, path, skip_host=True)
    connection.putheader("Host", host)
    payload = None if body is None else json.dumps(body).encode()
    for name, value in {**(headers or {}), **({"Content-Type": "application/json", "Content-Length": str(len(payload))} if payload else {})}.items():
        connection.putheader(name, value)
    connection.endheaders(payload)
    response = connection.getresponse(); data = response.read(); connection.close()
    return response.status, json.loads(data)


def test_loopback_dashboard_rejects_foreign_host_headers(settings_server):
    server, store, _ = settings_server
    port = server.server_port
    assert _raw(server, "GET", "/api/v1/status", f"127.0.0.1:{port}")[0] == 200
    assert _raw(server, "GET", "/api/v1/status", f"localhost:{port}")[0] == 200
    status, payload = _raw(server, "GET", "/api/v1/settings", f"rebind.example:{port}")
    assert status == 421 and payload == {"error": "HOST_REJECTED"}
    status, _ = _raw(server, "POST", "/api/v1/settings", "rebind.example", {"campaign": {"max_concurrency": 3}}, {SETTINGS_TOKEN_HEADER: "token-123"})
    assert status == 421 and store.campaign_policy_overrides() == {}


def test_lan_bind_does_not_pin_the_host_header(tmp_path):
    from http.server import ThreadingHTTPServer
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_handler(FixtureReadModelV1(), loopback_host_only=False))
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try:
        assert _raw(server, "GET", "/api/v1/status", "dashboard.lan:8765")[0] == 200
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)
