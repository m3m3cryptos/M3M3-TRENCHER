from __future__ import annotations

import http.client
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time

import pytest

from m3m3.campaign import prospective_calibration_campaign_v1 as campaign_module
from m3m3.dashboard.fixture_v1 import FixtureReadModelV1
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
from m3m3.decision.evidence_provenance_contract_v1 import (
    EVIDENCE_PROVENANCE_KEY, EVIDENCE_PROVENANCE_VERSION_V1,
)
from m3m3.mobile_api import auth as auth_module
from m3m3.mobile_api import cli
from m3m3.mobile_api import server as server_module
from m3m3.mobile_api.auth import AuthError, AuthService, StateError, state_dir_for
from m3m3.mobile_api.ratelimit import SlidingWindowLimiter
from m3m3.mobile_api.sanitize import PathSanitizer
from m3m3.mobile_api.server import make_server

PASSWORD = "correct horse battery"
REPO_ROOT = Path(__file__).resolve().parents[2]


class Clock:
    def __init__(self) -> None:
        self.now = 1_800_000_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class LeakyModel(FixtureReadModelV1):
    """Fixture model whose payloads carry local filesystem paths."""

    LEAKS = [
        r"C:\Users\tester\m3m3\data\trenches.db", "D:/runs/x/ledger.sqlite3",
        r"\\fileserver\share\campaign\state.json", "/home/tester/m3m3/data/x.db",
        "/Users/tester/secret", "/root/.ssh/id_rsa", "/tmp/claude/work/file.json",
    ]

    def select_run(self, run_id=None):
        selected = super().select_run(run_id)
        return LeakyModel(self.fixture_path, run_id=selected.run_id)

    def status(self):
        value = super().status()
        value["debug_path"] = self.LEAKS[0]
        value["nested"] = {"items": [f"opened {p} failed" for p in self.LEAKS], self.LEAKS[3]: 1}
        return value


class Api:
    def __init__(self, tmp_path: Path, model=None, auth_kwargs=None, **server_kwargs) -> None:
        self.clock = Clock()
        self.root = tmp_path
        self.auth = AuthService(state_dir_for(tmp_path), clock=self.clock, scrypt_n=2 ** 10, **(auth_kwargs or {}))
        self.auth.add_user("Tester", PASSWORD)
        self.server = make_server(
            model or FixtureReadModelV1(), self.auth, "127.0.0.1", 0,
            sanitizer=PathSanitizer([tmp_path]), **server_kwargs,
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_port
        self.state = state_dir_for(tmp_path)

    def request(self, method, path, body=None, headers=None, token=None, raw=None, conn=None):
        connection = conn or http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        hdrs = dict(headers or {})
        if token:
            hdrs["Authorization"] = f"Bearer {token}"
        payload = raw
        if body is not None:
            payload = json.dumps(body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        connection.request(method, path, body=payload, headers=hdrs)
        response = connection.getresponse()
        data = response.read()
        try:
            parsed = json.loads(data)
        except ValueError:
            parsed = data
        result = (response.status, parsed, response)
        connection.close()
        return result

    def login(self, password=PASSWORD, username="tester"):
        return self.request("POST", "/api/v1/auth/login", {"username": username, "password": password})

    def tokens(self):
        status, body, _ = self.login()
        assert status == 200, body
        return body

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture()
def api(tmp_path):
    instance = Api(tmp_path)
    yield instance
    instance.close()


def test_capabilities_public_without_run_data(api):
    status, body, response = api.request("GET", "/api/v1/capabilities")
    assert status == 200
    assert body["server"] == "M3M3 Trencher" and body["api_version"] == "v1"
    assert body["tls"] is False and body["auth"] == {"type": "password"}
    assert body["instance_id"].startswith("m3m3-") and len(body["instance_id"]) == 21
    caps = body["capabilities"]
    assert all(caps[k] == "READ_ONLY" for k in ("runs", "status", "readiness", "providers", "activity", "tokens"))
    assert all(caps[k] == "UNAVAILABLE" for k in ("watchlist", "alerts", "token_lab"))
    assert caps["execution"] == "DISABLED"
    text = json.dumps(body)
    assert "fixture" not in text and "run_id" not in text
    assert response.getheader("Cache-Control") == "no-store"
    assert response.getheader("X-Content-Type-Options") == "nosniff"
    assert response.getheader("Referrer-Policy") == "no-referrer"
    assert not [h for h, _ in response.getheaders() if h.lower().startswith("access-control")]
    assert "Python" not in (response.getheader("Server") or "")


@pytest.mark.parametrize("path", [
    "/", "/index.html", "/app.js", "/api/v1/logs", "/api/v1/settings", "/api/v1/boards",
    "/api/v1/analytics", "/api/v1/engines", "/api/v1/coverage", "/api/v1/decisions",
    "/api/v1/outcomes", "/api/v2/runs", "/api/v1/runs/", "/../etc/passwd",
])
def test_routes_outside_allowlist_are_404(api, path):
    token = api.tokens()["access_token"]
    for t in (None, token):
        status, body, _ = api.request("GET", path, token=t)
        assert status == 404 and body == {"error": "NOT_FOUND"}


@pytest.mark.parametrize("method", ["PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"])
def test_unsupported_methods_405(api, method):
    status, _, response = api.request(method, "/api/v1/runs")
    assert status == 405
    assert response.getheader("Allow")


def test_wrong_method_on_known_route_405(api):
    assert api.request("POST", "/api/v1/runs", {"a": 1})[0] == 405
    assert api.request("GET", "/api/v1/auth/login")[0] == 405
    assert api.request("GET", "/api/v1/auth/logout")[0] == 405
    assert api.request("POST", "/api/v1/capabilities", {})[0] == 405


def test_data_routes_require_valid_bearer(api):
    for path in ("/api/v1/runs", "/api/v1/status", "/api/v1/readiness", "/api/v1/providers",
                 "/api/v1/activity", "/api/v1/tokens", "/api/v1/tokens/x"):
        status, body, response = api.request("GET", path)
        assert status == 401 and body == {"error": "UNAUTHORIZED"}
        assert response.getheader("WWW-Authenticate") == "Bearer"
    assert api.request("GET", "/api/v1/runs", token="garbage")[0] == 401
    assert api.request("GET", "/api/v1/runs", token="a" * 43)[0] == 401
    assert api.request("GET", "/api/v1/runs", headers={"Authorization": "Basic abc"})[0] == 401


def test_login_ok_and_data_flow(api):
    tokens = api.tokens()
    assert set(tokens) == {"access_token", "access_expires_in", "refresh_token", "refresh_expires_in", "token_type"}
    assert tokens["access_expires_in"] == 900 and tokens["refresh_expires_in"] == 2_592_000
    assert tokens["token_type"] == "Bearer"
    for path in ("/api/v1/runs", "/api/v1/status", "/api/v1/readiness", "/api/v1/providers",
                 "/api/v1/activity", "/api/v1/tokens"):
        status, body, _ = api.request("GET", path, token=tokens["access_token"])
        assert status == 200, path
        assert body["schema_version"]
    status, body, _ = api.request("GET", "/api/v1/tokens", token=tokens["access_token"])
    token_id = body["tokens"][0]["id"]
    assert api.request("GET", f"/api/v1/tokens/{token_id}", token=tokens["access_token"])[0] == 200
    assert api.request("GET", "/api/v1/tokens/nope", token=tokens["access_token"])[0] == 404


def test_mobile_lists_and_opens_provenance_v1_run(tmp_path):
    run_id = "provenance-campaign"
    paths = campaign_module.CampaignPathsV1(run_id, tmp_path)
    paths.root.mkdir(parents=True)
    paths.contract.write_text(json.dumps({
        EVIDENCE_PROVENANCE_KEY: EVIDENCE_PROVENANCE_VERSION_V1,
        "chains": ["solana"],
    }), encoding="utf-8")
    paths.lifecycle.write_text('{"state":"CLOSED"}', encoding="utf-8")
    api = Api(tmp_path, model=DashboardReadModelV1(tmp_path))
    try:
        token = api.tokens()["access_token"]
        status, payload, _ = api.request("GET", "/api/v1/runs", token=token)
        assert status == 200 and [row["run_id"] for row in payload["runs"]] == [run_id]
        status, payload, _ = api.request("GET", f"/api/v1/status?run_id={run_id}", token=token)
        assert status == 200 and payload["campaign_lifecycle"]["state"] == "CLOSED"
    finally:
        api.close()


def test_username_is_case_insensitive_and_bad_input_400(api):
    assert api.login(username="TESTER")[0] == 200
    assert api.request("POST", "/api/v1/auth/login", {"username": 1, "password": "x"})[0] == 400
    assert api.request("POST", "/api/v1/auth/login", {"username": "a"})[0] == 400
    assert api.request("POST", "/api/v1/auth/login", raw=b"[1]", headers={"Content-Type": "application/json"})[0] == 400


def test_bad_password_and_unknown_user_are_indistinguishable(api):
    bad = api.login(password="wrong password here")
    unknown = api.login(username="nobody", password=PASSWORD)
    assert bad[0] == unknown[0] == 401
    assert bad[1] == unknown[1] == {"error": "INVALID_CREDENTIALS"}


def test_lockout_after_five_failures_even_with_correct_password(api):
    for _ in range(5):
        assert api.login(password="wrong password here")[0] == 401
    status, body, response = api.login()
    assert status == 429 and body == {"error": "LOGIN_LOCKED"}
    assert int(response.getheader("Retry-After")) > 0
    api.clock.advance(500)
    assert api.login()[0] == 429
    # unknown users are throttled identically (no existence hint)
    for _ in range(5):
        api.login(username="ghost", password="wrong password here")
    assert api.login(username="ghost")[0] == 429
    api.clock.advance(1000)
    assert api.login()[0] == 200
    events = [json.loads(l)["event"] for l in (api.state / "audit.jsonl").read_text().splitlines()]
    assert "login_locked" in events and "login_fail" in events and "login_ok" in events


def test_failures_expire_outside_window(api):
    for _ in range(4):
        api.login(password="wrong password here")
    api.clock.advance(901)
    assert api.login(password="wrong password here")[0] == 401
    assert api.login()[0] == 200


def test_access_token_expiry(api):
    token = api.tokens()["access_token"]
    assert api.request("GET", "/api/v1/runs", token=token)[0] == 200
    api.clock.advance(899)
    assert api.request("GET", "/api/v1/runs", token=token)[0] == 200
    api.clock.advance(2)
    assert api.request("GET", "/api/v1/runs", token=token)[0] == 401


def test_refresh_rotation_and_reuse_detection(api):
    first = api.tokens()
    status, second, _ = api.request("POST", "/api/v1/auth/refresh", {"refresh_token": first["refresh_token"]})
    assert status == 200
    assert second["refresh_token"] != first["refresh_token"]
    assert second["access_token"] != first["access_token"]
    assert api.request("GET", "/api/v1/runs", token=second["access_token"])[0] == 200
    # reuse of the rotated token revokes the whole session
    status, body, _ = api.request("POST", "/api/v1/auth/refresh", {"refresh_token": first["refresh_token"]})
    assert status == 401 and body == {"error": "INVALID_REFRESH_TOKEN"}
    assert api.request("GET", "/api/v1/runs", token=second["access_token"])[0] == 401
    assert api.request("POST", "/api/v1/auth/refresh", {"refresh_token": second["refresh_token"]})[0] == 401
    events = [json.loads(l)["event"] for l in (api.state / "audit.jsonl").read_text().splitlines()]
    assert "refresh" in events and "refresh_reuse" in events and "revoke" in events


@pytest.mark.parametrize("consumer", ["dashboard", "mobile"])
def test_campaign_blockers_override_older_ready_reassessment(tmp_path, consumer):
    run = "campaign-1"
    readiness_root = tmp_path / "data/shadow/calibration_readiness"
    for version, filename, payload in (
        ("v6_8_12", "readiness-report.json",
         {"generated_at_utc": "2026-11-01T00:00:00Z", "readiness": {"verdict": "READY", "blockers": []}}),
        ("v6_8_13", "campaign-readiness.json",
         {"generated_at_utc": "2026-11-02T00:00:00Z", "verdict": "NOT_READY", "blockers": ["SQLITE_INTEGRITY_FAILED"]}),
    ):
        path = readiness_root / version / run / filename
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(payload), encoding="utf-8")
    model = DashboardReadModelV1(tmp_path, run)
    if consumer == "dashboard":
        body = model.readiness()
    else:
        api = Api(tmp_path, model=model)
        try:
            status, body, _ = api.request("GET", "/api/v1/readiness", token=api.tokens()["access_token"])
            assert status == 200
        finally:
            api.close()
    assert body["verdict"] == "NOT_READY"
    assert body["blockers"] == ["SQLITE_INTEGRITY_FAILED"]
    assert body["blocker_count"] == 1


@pytest.mark.parametrize("consumer", ["dashboard", "mobile"])
def test_campaign_blockers_override_cached_run_list(tmp_path, consumer):
    run = "campaign-1"
    readiness_root = tmp_path / "data/shadow/calibration_readiness"
    reassessment = readiness_root / "v6_8_12" / run / "readiness-report.json"
    reassessment.parent.mkdir(parents=True)
    reassessment.write_text(json.dumps({
        "generated_at_utc": "2026-11-01T00:00:00Z", "readiness": {"verdict": "READY", "blockers": []},
    }), encoding="utf-8")
    model = DashboardReadModelV1(tmp_path, run)
    api = Api(tmp_path, model=model) if consumer == "mobile" else None
    try:
        if api:
            token = api.tokens()["access_token"]

        def verdict():
            if api:
                response, payload, _ = api.request("GET", "/api/v1/runs", token=token)
                assert response == 200
            else:
                payload = model.runs()
            return next(row["readiness_verdict"] for row in payload["runs"] if row["run_id"] == run)

        assert verdict() == "READY"
        model._run_index_cache_deadline = float("inf")
        campaign = readiness_root / "v6_8_13" / run / "campaign-readiness.json"
        campaign.parent.mkdir(parents=True)
        campaign.write_text(json.dumps({"verdict": "NOT_READY", "blockers": ["SQLITE_INTEGRITY_FAILED"]}),
                            encoding="utf-8")
        assert verdict() == "NOT_READY"
        assert model._run_index_cache["runs"][0]["readiness_verdict"] == "READY"
    finally:
        if api:
            api.close()


@pytest.mark.parametrize("consumer", ["dashboard", "mobile"])
@pytest.mark.parametrize("evidence", ["readiness_blocker", "unknown_pending"])
def test_verified_checkpoint_blocks_readiness_without_sidecar(tmp_path, consumer, evidence):
    run = "campaign-1"
    reassessment = tmp_path / "data/shadow/calibration_readiness/v6_8_12" / run / "readiness-report.json"
    reassessment.parent.mkdir(parents=True)
    reassessment.write_text(json.dumps({"readiness": {"verdict": "READY", "blockers": []}}), encoding="utf-8")
    model = DashboardReadModelV1(tmp_path, run)
    api = Api(tmp_path, model=model) if consumer == "mobile" else None
    try:
        token = api.tokens()["access_token"] if api else None

        def payload(endpoint, local):
            if api:
                status, data, _ = api.request("GET", endpoint, token=token)
                assert status == 200
                return data
            return local()

        assert payload("/api/v1/runs", model.runs)["runs"][0]["readiness_verdict"] == "READY"
        model._run_index_cache_deadline = float("inf")
        paths = campaign_module.CampaignPathsV1.create(run, tmp_path)
        checkpoint = {
            "schema_version": campaign_module.CHECKPOINT_SCHEMA, "campaign_id": run,
            "checkpoint_id": "verified", "recorded_at_utc": "2026-11-02T00:00:00Z",
        }
        reason = "SQLITE_INTEGRITY_FAILED" if evidence == "readiness_blocker" else "PENDING_EVIDENCE_UNMEASURABLE"
        if evidence == "readiness_blocker":
            checkpoint["readiness"] = {"blockers": [reason]}
        else:
            checkpoint["durable_counts"] = {"feature_snapshots_pending": "UNKNOWN"}
        checkpoint["checkpoint_digest"] = campaign_module.canonical_digest(checkpoint)
        campaign_module._atomic_json(paths.checkpoint_latest, checkpoint)

        assert payload("/api/v1/runs", model.runs)["runs"][0]["readiness_verdict"] == "NOT_READY"
        detail = payload("/api/v1/readiness", model.readiness)
        assert detail["verdict"] == "NOT_READY" and detail["blockers"] == [reason]
    finally:
        if api:
            api.close()


def test_refresh_expiry_and_garbage(api):
    tokens = api.tokens()
    assert api.request("POST", "/api/v1/auth/refresh", {"refresh_token": "nonsense"})[0] == 401
    assert api.request("POST", "/api/v1/auth/refresh", {"x": 1})[0] == 400
    api.clock.advance(2_592_001)
    assert api.request("POST", "/api/v1/auth/refresh", {"refresh_token": tokens["refresh_token"]})[0] == 401


def test_logout_invalidates_session(api):
    tokens = api.tokens()
    status, body, _ = api.request("POST", "/api/v1/auth/logout", token=tokens["access_token"], raw=b"")
    assert status == 200
    assert api.request("GET", "/api/v1/runs", token=tokens["access_token"])[0] == 401
    assert api.request("POST", "/api/v1/auth/refresh", {"refresh_token": tokens["refresh_token"]})[0] == 401
    assert api.request("POST", "/api/v1/auth/logout", token=tokens["access_token"], raw=b"")[0] == 401


def test_admin_revoke_kills_token(api):
    tokens = api.tokens()
    sid = api.auth.list_sessions()[0]["session_id"]
    assert api.auth.revoke_sessions(sid[:6]) == 1
    assert api.request("GET", "/api/v1/runs", token=tokens["access_token"])[0] == 401


def test_run_id_handling(api):
    token = api.tokens()["access_token"]
    for query in ("run_id=", "run_id=a&run_id=b", "run_id=..%2Fx", "run_id=a%5Cb", "run_id=%2Fetc"):
        status, body, _ = api.request("GET", f"/api/v1/status?{query}", token=token)
        assert (status, body) == (400, {"error": "INVALID_RUN_ID"}), query
    assert api.request("GET", "/api/v1/status?run_id=does-not-exist", token=token)[:2] == (404, {"error": "RUN_NOT_FOUND"})
    status, body, _ = api.request("GET", "/api/v1/status?run_id=fixture-dashboard-v1", token=token)
    assert status == 200 and body["run_id"] == "fixture-dashboard-v1"


def test_limits_bounded(api):
    token = api.tokens()["access_token"]
    ok = [("/api/v1/activity", 1), ("/api/v1/activity", 500), ("/api/v1/tokens", 1), ("/api/v1/tokens", 200)]
    for path, value in ok:
        assert api.request("GET", f"{path}?limit={value}", token=token)[0] == 200
    bad = ["0", "-1", "501", "abc", "", "1.5", "99999", "1&limit=2"]
    for value in bad:
        assert api.request("GET", f"/api/v1/activity?limit={value}", token=token)[:2] == (400, {"error": "INVALID_LIMIT"}), value
    for value in ("201", "0", "x"):
        assert api.request("GET", f"/api/v1/tokens?limit={value}", token=token)[0] == 400
    assert api.request("GET", "/api/v1/activity?limit=300", token=token)[0] == 200
    assert api.request("GET", "/api/v1/tokens?limit=300", token=token)[0] == 400


def test_body_limits_and_content_type(api):
    big = json.dumps({"username": "tester", "password": "x" * 5000}).encode()
    status, body, _ = api.request("POST", "/api/v1/auth/login", raw=big, headers={"Content-Type": "application/json"})
    assert status == 413
    status, _, _ = api.request("POST", "/api/v1/auth/login", raw=b'{"a":1}', headers={"Content-Type": "text/plain"})
    assert status == 415
    status, _, _ = api.request("POST", "/api/v1/auth/login", raw=b"{nope", headers={"Content-Type": "application/json"})
    assert status == 400
    status, _, _ = api.request("POST", "/api/v1/auth/login", raw=None)
    assert status in (411, 415, 400)
    assert api.request("POST", "/api/v1/auth/login", raw=b'{"username":"tester","password":"%s"}' % PASSWORD.encode(),
                       headers={"Content-Type": "application/json; charset=utf-8"})[0] == 200


def test_per_session_rate_limit(api):
    token = api.tokens()["access_token"]
    codes = [api.request("GET", "/api/v1/runs", token=token)[0] for _ in range(121)]
    assert codes[:120] == [200] * 120 and codes[120] == 429
    api.clock.advance(61)
    status = api.request("GET", "/api/v1/runs", token=token)[0]
    assert status == 200


def test_per_ip_rate_limit_for_unauthenticated(api):
    codes = [api.request("GET", "/api/v1/capabilities")[0] for _ in range(61)]
    assert codes[-1] == 429 and codes[0] == 200


def test_path_sanitizer_unit(tmp_path):
    sanitizer = PathSanitizer([tmp_path])
    payload = {
        "a": [rf"C:\Users\x\y.db", "ok", f"in {tmp_path}/data/z", r"\\host\share\f", "/home/u/.env"],
        "b": {"c": "see /Users/me/file now", "d": 1.5, "e": float("nan"), "https://gmgn.ai/home/x": "https://gmgn.ai/sol/token/abc"},
        "rel": "data/shadow/run-1", "f": "~/secrets", "g": "12:30:00Z",
    }
    text = json.dumps(sanitizer.clean(payload))
    for needle in ("Users", "C:", "host", "share", "/home/u", str(tmp_path), "~/secrets", "/Users/me"):
        assert needle not in text.replace("gmgn.ai/home", ""), needle
    cleaned = sanitizer.clean(payload)
    assert cleaned["rel"] == "data/shadow/run-1" and cleaned["g"] == "12:30:00Z"
    assert cleaned["b"]["e"] is None
    assert cleaned["b"]["https://gmgn.ai/home/x"] == "https://gmgn.ai/sol/token/abc"


def test_http_responses_never_contain_paths(tmp_path):
    api = Api(tmp_path, model=LeakyModel())
    try:
        token = api.tokens()["access_token"]
        status, body, _ = api.request("GET", "/api/v1/status", token=token)
        assert status == 200
        raw = json.dumps(body)
        for fragment in ("tester", "fileserver", "trenches.db", "id_rsa", "C:\\\\", "D:/", "/tmp/claude", "/root"):
            assert fragment not in raw, fragment
        assert "[redacted-path]" in raw
    finally:
        api.close()


def test_audit_and_state_files_hold_no_secrets(api):
    tokens = api.tokens()
    api.login(password="definitely wrong password")
    api.request("POST", "/api/v1/auth/refresh", {"refresh_token": tokens["refresh_token"]})
    api.request("GET", "/api/v1/runs", token="garbage-token-value-1234567890")
    secrets_ = [PASSWORD, "definitely wrong password", tokens["access_token"], tokens["refresh_token"],
                "garbage-token-value-1234567890", "Bearer"]
    for name in ("audit.jsonl", "users.json", "sessions.json", "instance.json"):
        text = (api.state / name).read_text()
        for secret in secrets_:
            assert secret not in text, (name, secret)
    audit = [json.loads(l) for l in (api.state / "audit.jsonl").read_text().splitlines()]
    assert {"login_ok", "login_fail", "refresh", "auth_rejected"} <= {e["event"] for e in audit}
    for entry in audit:
        assert entry["ts"].endswith("Z") and "ip" in entry
        assert len(entry.get("session", "")) <= 8
    users = json.loads((api.state / "users.json").read_text())["users"]["tester"]
    assert users["salt"] and users["hash"] and users["scrypt"]["n"] == 2 ** 10
    assert "password" not in users


def test_disabled_user_cannot_login_and_sessions_die(api):
    tokens = api.tokens()
    api.auth.set_disabled("tester", True)
    assert api.request("GET", "/api/v1/runs", token=tokens["access_token"])[0] == 401
    assert api.request("POST", "/api/v1/auth/refresh", {"refresh_token": tokens["refresh_token"]})[0] == 401
    assert api.login()[:2] == (401, {"error": "INVALID_CREDENTIALS"})
    api.auth.set_disabled("tester", False)
    assert api.login()[0] == 200


def test_password_change_revokes_sessions(api):
    tokens = api.tokens()
    api.auth.set_password("tester", "another long password")
    assert api.request("GET", "/api/v1/runs", token=tokens["access_token"])[0] == 401
    assert api.login()[0] == 401
    assert api.login(password="another long password")[0] == 200


def test_password_policy_and_duplicates(api):
    with pytest.raises(StateError):
        api.auth.add_user("bob", "short")
    with pytest.raises(StateError):
        api.auth.add_user("tester", PASSWORD)
    with pytest.raises(StateError):
        api.auth.add_user("bad name!", PASSWORD)


def test_instance_id_is_stable_across_restarts(tmp_path):
    first = AuthService(state_dir_for(tmp_path)).instance_id()
    second = AuthService(state_dir_for(tmp_path)).instance_id()
    assert first == second and first.startswith("m3m3-")


def test_state_stays_under_config_local_and_is_gitignored(api):
    api.tokens()
    assert api.state == api.root.resolve() / "config" / "local" / "mobile_api"
    assert sorted(p.name for p in api.state.iterdir()) == ["audit.jsonl", "instance.json", "sessions.json", "sessions.lock", "users.json"]
    ignore = (REPO_ROOT / ".gitignore").read_text().splitlines()
    assert "config/local/" in ignore


def test_session_cap_per_user(tmp_path):
    api = Api(tmp_path, auth_kwargs={"ip_login_rate": (1000, 60.0)})
    try:
        for _ in range(12):
            api.tokens()
        active = [s for s in api.auth.list_sessions() if s["state"] == "active"]
        assert len(active) == 10
    finally:
        api.close()


def test_cli_user_and_session_management(tmp_path, monkeypatch, capsys):
    answers = iter(["a long enough password", "a long enough password"])
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": next(answers))
    root = ["--repository-root", str(tmp_path)]
    assert cli.main(["user", "add", "Carol", *root]) == 0
    assert cli.main(["user", "list", *root]) == 0
    assert "carol\tactive" in capsys.readouterr().out
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.login("carol", "a long enough password", "127.0.0.1")
    assert cli.main(["sessions", "list", *root]) == 0
    out = capsys.readouterr().out
    assert "carol" in out and "active" in out and "access_token" not in out
    assert cli.main(["sessions", "revoke", *root]) == 1
    assert cli.main(["sessions", "revoke", "--all", *root]) == 0
    assert cli.main(["user", "disable", "carol", *root]) == 0
    assert "carol\tdisabled" in (cli.main(["user", "list", *root]), capsys.readouterr().out)[1]
    mismatch = iter(["a long enough password", "different password!!"])
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": next(mismatch))
    assert cli.main(["user", "add", "dave", *root]) == 1
    short = iter(["short", "short"])
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": next(short))
    assert cli.main(["user", "add", "dave", *root]) == 1


def test_cli_state_dir_keeps_users_apart_from_the_served_root(tmp_path, monkeypatch, capsys):
    """--state-dir: the API serves the dashboard's campaign root and keeps its own state elsewhere."""
    answers = iter(["a long enough password", "a long enough password"])
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": next(answers))
    campaigns, state = tmp_path / "campaigns", tmp_path / "state"
    campaigns.mkdir()
    args = ["--repository-root", str(campaigns), "--state-dir", str(state)]
    assert cli.main(["user", "add", "carol", *args]) == 0
    assert (state / "users.json").exists() or any(state.iterdir())
    assert not (campaigns / "config").exists()  # nothing written into the served root
    assert cli.main(["user", "list", *args]) == 0
    assert "carol\tactive" in capsys.readouterr().out
    # the same state is found from any served root
    assert cli.main(["user", "list", "--repository-root", str(tmp_path / "elsewhere"), "--state-dir", str(state)]) == 0
    assert "carol" in capsys.readouterr().out
    # without --state-dir nothing changes: <root>/config/local/mobile_api
    assert cli.resolve_state_dir(campaigns, None) == state_dir_for(campaigns)


@pytest.mark.parametrize("inside", ["data", "data/shadow/x"])
def test_cli_state_dir_never_inside_campaign_data(tmp_path, capsys, inside):
    args = ["--repository-root", str(tmp_path), "--state-dir", str(tmp_path / inside)]
    assert cli.main(["user", "list", *args]) == 1
    assert "data/" in capsys.readouterr().err
    assert not (tmp_path / inside).exists()


def test_cli_serve_sanitizes_the_state_dir_too(tmp_path, monkeypatch):
    seen = {}

    class Stub:
        server_port = 4242
        def serve_forever(self): pass
        def server_close(self): pass

    def fake(model, auth, host, port, **kwargs):
        seen["sanitizer"] = kwargs["sanitizer"]
        return Stub()
    monkeypatch.setattr(cli, "make_server", fake)
    state = tmp_path / "state-somewhere"
    assert cli.main(["serve", "--mode", "fixture", "--repository-root", str(tmp_path / "root"),
                     "--state-dir", str(state), "--port", "0"]) == 0
    assert seen["sanitizer"].clean({"p": str(state / "updates" / "x.apk")}) != {"p": str(state / "updates" / "x.apk")}


def test_cli_serve_fixture_prints_instance(tmp_path, monkeypatch, capsys):
    served = {}

    class Stub:
        server_port = 4242
        def serve_forever(self): served["ran"] = True
        def server_close(self): served["closed"] = True

    monkeypatch.setattr(cli, "make_server", lambda *a, **k: Stub())
    assert cli.main(["serve", "--mode", "fixture", "--repository-root", str(tmp_path), "--port", "0"]) == 0
    out = capsys.readouterr().out
    assert "instance_id=m3m3-" in out and "tls=off" in out and "url=http://127.0.0.1:" in out
    assert served == {"ran": True, "closed": True}


def test_default_bind_is_loopback_8766():
    parser = cli._parser()
    args = parser.parse_args(["serve"])
    assert (args.host, args.port) == ("127.0.0.1", 8766)


def _self_signed(tmp_path: Path):
    if shutil.which("openssl") is None:
        pytest.skip("openssl not available")
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    result = subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out", str(cert),
         "-days", "1", "-subj", "/CN=localhost"], capture_output=True,
    )
    if result.returncode != 0:
        pytest.skip("openssl could not create a certificate")
    return cert, key


def test_tls_optional_serving(tmp_path):
    (tmp_path / "certs").mkdir()
    cert, key = _self_signed(tmp_path / "certs")
    api = Api(tmp_path, tls_cert=cert, tls_key=key)
    try:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        connection = http.client.HTTPSConnection("127.0.0.1", api.port, context=context, timeout=5)
        status, body, _ = api.request("GET", "/api/v1/capabilities", conn=connection)
        assert status == 200 and body["tls"] is True
        # plain HTTP to a TLS socket must not yield data
        plain = http.client.HTTPConnection("127.0.0.1", api.port, timeout=3)
        with pytest.raises(Exception):
            plain.request("GET", "/api/v1/capabilities"); plain.getresponse().read()
    finally:
        api.close()


def test_tls_requires_both_files(tmp_path):
    with pytest.raises(ValueError):
        make_server(FixtureReadModelV1(), AuthService(state_dir_for(tmp_path)), "127.0.0.1", 0, tls_cert="x")


# ---------------------------------------------------------------- audit fixes

def _raw(port: int, payload: bytes, timeout: float = 5.0) -> bytes:
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(payload)
        chunks = []
        try:
            while True:
                data = sock.recv(4096)
                if not data:
                    break
                chunks.append(data)
        except (ConnectionError, socket.timeout):
            # A refused connection surfaces as a reset on Linux and as
            # ConnectionAbortedError (WinError 10053) on Windows.
            pass
        return b"".join(chunks)


def test_parallel_wrong_logins_cannot_exceed_attempt_budget(tmp_path, monkeypatch):
    """Finding 1: attempts are reserved before hashing, so parallelism cannot bypass the lockout."""
    clock = Clock()
    auth = AuthService(state_dir_for(tmp_path), clock=clock, scrypt_n=2 ** 10, login_rate=(1000, 60.0),
                       ip_login_rate=(1000, 60.0))
    auth.add_user("tester", PASSWORD)
    hashes: list[int] = []
    real = auth_module._scrypt

    def slow(*args, **kwargs):
        hashes.append(1)
        time.sleep(0.05)
        return real(*args, **kwargs)

    monkeypatch.setattr(auth_module, "_scrypt", slow)
    outcomes: list[str] = []
    start = threading.Barrier(40)

    def attempt():
        start.wait()
        try:
            auth.login("tester", "wrong password here", "10.0.0.1")
            outcomes.append("OK")
        except AuthError as error:
            outcomes.append(error.code)

    threads = [threading.Thread(target=attempt) for _ in range(40)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(hashes) <= 5, len(hashes)
    assert outcomes.count("INVALID_CREDENTIALS") == 5 and outcomes.count("LOGIN_LOCKED") == 35
    with pytest.raises(AuthError) as locked:
        auth.login("tester", PASSWORD, "10.0.0.1")
    assert (locked.value.status, locked.value.code) == (429, "LOGIN_LOCKED")
    assert len(hashes) <= 5


def test_production_scrypt_params():
    assert auth_module.SCRYPT_PARAMS["n"] == 2 ** 15
    assert AuthService.__init__.__kwdefaults__["scrypt_slots"] == 3
    assert auth_module.LOGIN_IP_RATE == (10, 60.0) and auth_module.LOGIN_GLOBAL_RATE == (30, 60.0)
    assert server_module.MAX_CONNECTIONS == 32 and server_module.MAX_CONNECTIONS_PER_IP == 6


def test_scrypt_concurrency_is_bounded_at_production_cost(tmp_path, monkeypatch):
    """Finding 2: at most 3 scrypt evaluations (32 MB each) run at once."""
    auth = AuthService(state_dir_for(tmp_path))  # production parameters
    assert auth.params["n"] == 2 ** 15
    real = auth_module._scrypt
    guard = threading.Lock()
    state = {"now": 0, "peak": 0, "total": 0}

    def measured(*args, **kwargs):
        with guard:
            state["now"] += 1
            state["total"] += 1
            state["peak"] = max(state["peak"], state["now"])
        try:
            return real(*args, **kwargs)
        finally:
            with guard:
                state["now"] -= 1

    monkeypatch.setattr(auth_module, "_scrypt", measured)
    monkeypatch.setattr(auth_module, "SCRYPT_WAIT", 30.0)
    codes: list[str] = []

    def attempt(index: int):
        try:
            auth.login(f"ghost{index}", "some wrong password", f"10.0.1.{index}")
        except AuthError as error:
            codes.append(error.code)

    threads = [threading.Thread(target=attempt, args=(i,)) for i in range(12)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert state["total"] == 12 and codes == ["INVALID_CREDENTIALS"] * 12
    assert 1 <= state["peak"] <= 3


def test_busy_when_scrypt_slots_exhausted_does_not_count_as_failure(api, monkeypatch):
    monkeypatch.setattr(auth_module, "SCRYPT_WAIT", 0.05)
    slots = api.auth._scrypt_slots
    for _ in range(3):
        assert slots.acquire(blocking=False)
    try:
        for _ in range(6):
            status, body, response = api.login(password="wrong password here")
            assert (status, body) == (503, {"error": "BUSY"})
            assert response.getheader("Retry-After")
    finally:
        for _ in range(3):
            slots.release()
    assert api.login()[0] == 200  # busy refusals were not counted toward the lockout


def test_global_login_rate_limit(tmp_path):
    api = Api(tmp_path, auth_kwargs={"login_rate": (3, 60.0)})
    try:
        codes = [api.login(username=f"u{i}")[0] for i in range(5)]
        assert codes == [401, 401, 401, 429, 429]
        api.clock.advance(61)
        assert api.login()[0] == 200
    finally:
        api.close()


def test_connection_cap_refuses_extra_connections(tmp_path):
    api = Api(tmp_path, max_connections=2)
    held = []
    try:
        for _ in range(2):
            held.append(socket.create_connection(("127.0.0.1", api.port), timeout=5))
        time.sleep(0.3)  # let the server threads claim both slots
        started = time.monotonic()
        answer = _raw(api.port, b"GET /api/v1/capabilities HTTP/1.0\r\n\r\n")
        assert answer == b"" and time.monotonic() - started < 2
        [h.close() for h in held]
        held.clear()
        deadline = time.monotonic() + 5
        status = None
        while time.monotonic() < deadline:
            try:
                status = api.request("GET", "/api/v1/capabilities")[0]
            except (http.client.HTTPException, OSError):
                status = None
            if status == 200:
                break
            time.sleep(0.1)
        assert status == 200
    finally:
        [h.close() for h in held]
        api.close()


def test_slow_body_is_cut_at_request_deadline(tmp_path, monkeypatch):
    """Finding 4: Content-Length larger than the bytes sent must not hold a thread."""
    monkeypatch.setattr(server_module, "REQUEST_DEADLINE", 1.0)
    api = Api(tmp_path)
    try:
        started = time.monotonic()
        answer = _raw(
            api.port,
            b"POST /api/v1/auth/login HTTP/1.0\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{",
            timeout=8,
        )
        elapsed = time.monotonic() - started
        assert elapsed < 4, elapsed
        assert answer == b"" or answer.startswith(b"HTTP/1.0 408")
        # a header-only slow-loris is cut as well
        started = time.monotonic()
        _raw(api.port, b"GET /api/v1/capabilities HTTP/1.0\r\nX-Slow: 1\r\n", timeout=8)
        assert time.monotonic() - started < 4
        assert api.request("GET", "/api/v1/capabilities")[0] == 200
    finally:
        api.close()


@pytest.mark.parametrize("size", [5 * 1024, 100 * 1024, 2 * 1024 * 1024])
def test_oversize_body_still_yields_413_without_reset(tmp_path, size):
    """Early rejection must close gracefully: unread body data must not RST away the 413."""
    api = Api(tmp_path)
    try:
        for _ in range(3):
            head = (b"POST /api/v1/auth/login HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
                    b"Content-Length: %d\r\n\r\n" % size)
            with socket.create_connection(("127.0.0.1", api.port), timeout=10) as sock:
                def push() -> None:
                    try:
                        sock.sendall(head + b"x" * size)
                    except OSError:
                        pass
                sender = threading.Thread(target=push, daemon=True)
                sender.start()
                sender.join(10)
                time.sleep(0.3)  # let any RST from an unclean close reach us before we read
                chunks = []
                while True:  # no exception swallowing: a reset here is the bug
                    data = sock.recv(4096)
                    if not data:
                        break
                    chunks.append(data)
            assert b"".join(chunks).startswith(b"HTTP/1.0 413") or b"".join(chunks).startswith(b"HTTP/1.1 413")
    finally:
        api.close()


def test_cli_revoke_all_never_loses_to_concurrent_refresh(tmp_path, monkeypatch):
    """Finding 3: separate-process CLI revoke vs a refresh loop on the live server."""
    monkeypatch.setattr(server_module, "IP_RATE", (10 ** 6, 60.0))
    monkeypatch.setattr(server_module, "SESSION_RATE", (10 ** 6, 60.0))
    api = Api(tmp_path)
    env = {**os.environ, "PYTHONPATH": str(REPO_ROOT / "src")}
    try:
        for _trial in range(3):
            first = api.tokens()
            issued = [first]
            current = {"tokens": first}
            stop = threading.Event()

            def loop():
                while not stop.is_set():
                    status, body, _ = api.request(
                        "POST", "/api/v1/auth/refresh", {"refresh_token": current["tokens"]["refresh_token"]})
                    if status != 200:
                        return
                    issued.append(body)
                    current["tokens"] = body

            worker = threading.Thread(target=loop)
            worker.start()
            time.sleep(0.3)
            result = subprocess.run(
                [sys.executable, "-m", "m3m3.mobile_api", "sessions", "revoke", "--all",
                 "--repository-root", str(tmp_path)],
                capture_output=True, text=True, env=env, cwd=str(tmp_path), timeout=60,
            )
            assert result.returncode == 0, result.stderr
            worker.join(timeout=30)
            stop.set()
            assert not worker.is_alive() and len(issued) >= 2
            for tokens in issued:
                assert api.request("GET", "/api/v1/runs", token=tokens["access_token"])[0] == 401
                assert api.request("POST", "/api/v1/auth/refresh", {"refresh_token": tokens["refresh_token"]})[0] == 401
            stored = json.loads((api.state / "sessions.json").read_text())["sessions"]
            assert all(s["revoked_at"] is not None for s in stored.values())
    finally:
        api.close()


def test_revoke_matches_by_session_id(tmp_path):
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    a = auth.login("tester", PASSWORD, "1.1.1.1")
    b = auth.login("tester", PASSWORD, "1.1.1.1")
    first = auth.list_sessions()[0]["session_id"]
    assert auth.revoke_sessions(first[:8]) == 1
    states = {row["session_id"]: row["state"] for row in auth.list_sessions()}
    assert sorted(states.values()) == ["active", "revoked"]
    assert auth.revoke_sessions(first[:8]) == 0
    assert (auth.authenticate(a["access_token"]) is None) != (auth.authenticate(b["access_token"]) is None)


def test_file_lock_times_out_and_fails_closed(tmp_path):
    from m3m3.mobile_api.filelock import InterProcessLock, LockTimeout
    held = InterProcessLock(tmp_path / "x.lock", timeout=1)
    held.acquire()
    try:
        with pytest.raises(LockTimeout):
            InterProcessLock(tmp_path / "x.lock", timeout=0.1).acquire()
        auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10, lock_timeout=0.1)
        # simulate another process holding the state lock
        other = InterProcessLock(auth.state_dir / "sessions.lock", timeout=1)
        other.acquire()
        try:
            with pytest.raises(StateError):
                auth.add_user("tester", PASSWORD)
            with pytest.raises(StateError):
                auth.revoke_sessions(everything=True)
        finally:
            other.release()
        auth.add_user("tester", PASSWORD)
    finally:
        held.release()


def test_rate_limiter_never_evicts_limited_keys_and_rejects_when_full():
    now = {"t": 1000.0}
    limiter = SlidingWindowLimiter(2, 60.0, lambda: now["t"], max_keys=3)
    assert limiter.allow("a")[0] and limiter.allow("a")[0]
    assert limiter.allow("a")[0] is False
    assert limiter.allow("b")[0] and limiter.allow("c")[0]
    assert limiter.allow("d")[0] is False  # full of live keys: new key is limited
    assert limiter.allow("a")[0] is False  # 'a' was not evicted to make room
    assert limiter.allow("b")[0] and limiter.allow("b")[0] is False
    now["t"] += 61
    assert limiter.allow("d")[0] is True  # expired keys pruned


def test_failure_map_is_bounded(tmp_path):
    clock = Clock()
    auth = AuthService(state_dir_for(tmp_path), clock=clock, scrypt_n=2 ** 10,
                       max_failure_keys=3, login_rate=(1000, 60.0))
    auth.add_user("tester", PASSWORD)
    for index in range(3):
        with pytest.raises(AuthError):
            auth.login("tester", "wrong password here", f"10.0.0.{index}")
    with pytest.raises(AuthError) as refused:
        auth.login("tester", PASSWORD, "10.0.0.99")
    assert (refused.value.status, refused.value.code) == (429, "LOGIN_LOCKED")
    assert len(auth._failures) == 3
    clock.advance(901)
    assert auth.login("tester", PASSWORD, "10.0.0.99")["token_type"] == "Bearer"


def test_audit_log_rotates_and_keeps_five(tmp_path):
    auth = AuthService(state_dir_for(tmp_path), audit_max_bytes=2000)
    for index in range(600):
        auth.audit("login_fail", username="tester", ip=f"10.0.{index // 250}.{index % 250}")
    names = sorted(p.name for p in auth.state_dir.iterdir() if p.name.startswith("audit"))
    assert names == ["audit.jsonl", "audit.jsonl.1", "audit.jsonl.2", "audit.jsonl.3", "audit.jsonl.4", "audit.jsonl.5"]
    assert (auth.state_dir / "audit.jsonl").stat().st_size < 2000 + 200
    for name in names:
        for line in (auth.state_dir / name).read_text().splitlines():
            json.loads(line)


def test_failed_write_keeps_memory_and_disk_consistent(tmp_path, monkeypatch):
    """Finding 8: a failed sessions.json replace must not leave a half-applied rotation."""
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    first = auth.login("tester", PASSWORD, "1.1.1.1")
    real_replace = os.replace
    calls = {"failed": 0}

    def flaky(src, dst):
        if Path(dst).name == "sessions.json" and calls["failed"] == 0:
            calls["failed"] += 1
            raise OSError("disk full")
        return real_replace(src, dst)

    monkeypatch.setattr(auth_module.os, "replace", flaky)
    with pytest.raises(OSError):
        auth.refresh(first["refresh_token"], "1.1.1.1")
    monkeypatch.setattr(auth_module.os, "replace", real_replace)
    assert not [p for p in auth.state_dir.iterdir() if p.name.endswith(".tmp")]
    assert auth.authenticate(first["access_token"]) is not None  # nothing was half-applied
    assert [s["state"] for s in auth.list_sessions()] == ["active"]
    second = auth.refresh(first["refresh_token"], "1.1.1.1")  # old refresh token still works once
    assert auth.authenticate(first["access_token"]) is None
    assert auth.authenticate(second["access_token"]) is not None
    events = [json.loads(l)["event"] for l in (auth.state_dir / "audit.jsonl").read_text().splitlines()]
    assert "refresh_reuse" not in events


def test_read_returns_copies(tmp_path):
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    auth.login("tester", PASSWORD, "1.1.1.1")
    snapshot = auth._sessions()
    snapshot["sessions"].clear()
    assert len(auth._sessions()["sessions"]) == 1


@pytest.mark.parametrize("raw", [
    r"C:\Program Files\My App\data.db",
    r'opened "C:\Users\Test Er\My Docs\x.db" failed',
    "file:///home/tester/x.db", "FILE:/C:/Users/x", "smb://nas/share/x", "sftp:/srv/x", "ftp:/srv/x",
    "//nas/share/dir/file", r"\\nas\my share\dir file.txt", "/srv/data/run-1/ledger.sqlite3",
    "/data/shadow/x", "/a/b", "error reading /var/lib/m3m3/x.db now", "  /Users/me/my docs/a b",
    "see ~/m3m3/.env", "/home",
])
def test_sanitizer_redacts_path_forms(raw):
    cleaned = PathSanitizer().clean_text(raw)
    assert "[redacted-path]" in cleaned
    for fragment in ("Program Files", "Test Er", "My Docs", "tester", "nas", "srv", "/var", "shadow", "my docs",
                     "m3m3/.env", "data.db", "dir file", "ledger"):
        assert fragment not in cleaned, (raw, cleaned)


def test_sanitizer_keeps_urls_timestamps_and_plain_text():
    keep = [
        "https://gmgn.ai/defi/images/abc/def.png", "https://assets.geckoterminal.com/a/b/c.png",
        "https://coin-images.coingecko.com/coins/images/1/large/x.png?1696", "http://example.com/home/user/x",
        "2026-11-12T10:00:00.000000Z", "2026/11/12", "BTC/USD", "fixture-live-v1", "data/shadow/run-1",
        "12:30:00", "NOT_READY", "Top 10 holders: 31% / fresh 12%",
    ]
    sanitizer = PathSanitizer()
    for text in keep:
        assert sanitizer.clean_text(text) == text, text
    payload = {"image": keep[0], "ts": keep[4], "nested": [{"u": keep[2]}]}
    assert sanitizer.clean(payload) == payload


def test_sanitizer_fails_closed_on_key_collisions():
    cleaned = PathSanitizer().clean({"/home/a/b": 1, "/home/c/d": 2, "ok": 3})
    assert cleaned == {"ok": 3, "_redacted_keys": 2}
    assert PathSanitizer().clean({"/home/a/b": 1, "k": 2}) == {"[redacted-path]": 1, "k": 2}


def test_head_and_options_405_have_no_body(api):
    for method in ("HEAD", "OPTIONS"):
        answer = _raw(api.port, f"{method} /api/v1/runs HTTP/1.0\r\n\r\n".encode())
        head, _, body = answer.partition(b"\r\n\r\n")
        assert b" 405 " in head.split(b"\r\n")[0] and body == b""
        assert b"Content-Length: 0" in head and b"Allow:" in head


def test_cli_serve_reports_tls_problems_without_traceback(tmp_path, capsys):
    root = ["--repository-root", str(tmp_path), "--mode", "fixture", "--port", "0"]
    junk = tmp_path / "junk.pem"
    junk.write_text("not a certificate")
    cases = [
        ["serve", *root, "--tls-cert", str(junk)],
        ["serve", *root, "--tls-key", str(junk)],
        ["serve", *root, "--tls-cert", str(tmp_path / "missing.pem"), "--tls-key", str(tmp_path / "missing.key")],
        ["serve", *root, "--tls-cert", str(junk), "--tls-key", str(junk)],
    ]
    for argv in cases:
        assert cli.main(argv) == 1
        err = capsys.readouterr().err
        assert err.startswith("error:") and "Traceback" not in err


# ---------------------------------------------------------------- second audit round

def test_per_ip_connection_cap_does_not_lock_out_other_clients(tmp_path):
    """N1: one IP holding many idle sockets cannot exhaust the global connection budget."""
    api = Api(tmp_path)
    held = []
    try:
        try:
            probe = socket.socket()
            probe.bind(("127.0.0.2", 0))
            probe.close()
        except OSError:
            pytest.skip("127.0.0.2 not usable on this platform")
        for _ in range(10):
            held.append(socket.create_connection(("127.0.0.1", api.port), timeout=5))
        time.sleep(0.3)
        # the same IP is now refused...
        assert _raw(api.port, b"GET /api/v1/capabilities HTTP/1.0\r\n\r\n") == b""
        # ...while a different client IP is served
        other = http.client.HTTPConnection("127.0.0.1", api.port, timeout=5, source_address=("127.0.0.2", 0))
        status, body, _ = api.request("GET", "/api/v1/capabilities", conn=other)
        assert status == 200 and body["server"] == "M3M3 Trencher"
        # closing the idle sockets frees that IP again
        [h.close() for h in held]
        held.clear()
        deadline = time.monotonic() + 5
        status = None
        while time.monotonic() < deadline and status != 200:
            try:
                status = api.request("GET", "/api/v1/capabilities")[0]
            except (http.client.HTTPException, OSError):
                time.sleep(0.1)
        assert status == 200
    finally:
        [h.close() for h in held]
        api.close()


def _sharing_violation(code: int = 32) -> PermissionError:
    error = PermissionError(13, "sharing violation")
    error.winerror = code
    return error


def test_write_uses_retrying_replace_and_survives_transient_windows_errors(tmp_path, monkeypatch):
    """N2: os.replace failures with WinError 32/5 are retried while the lock is held."""
    real = os.replace
    failures = {"left": 2}

    def flaky(src, dst):
        if Path(dst).name == "users.json" and failures["left"]:
            failures["left"] -= 1
            raise _sharing_violation(32 if failures["left"] else 5)
        return real(src, dst)

    monkeypatch.setattr(os, "replace", flaky)
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    assert failures["left"] == 0
    assert [u["username"] for u in auth.list_users()] == ["tester"]


def test_cli_reports_persistent_write_failure_cleanly(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(auth_module, "REPLACE_SECONDS", 0.2)
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    tokens = auth.login("tester", PASSWORD, "1.1.1.1")
    real = os.replace

    def always(src, dst):
        if Path(dst).name == "sessions.json":
            raise _sharing_violation(32)
        return real(src, dst)

    monkeypatch.setattr(os, "replace", always)
    code = cli.main(["sessions", "revoke", "--all", "--repository-root", str(tmp_path)])
    captured = capsys.readouterr()
    assert code == 1
    assert captured.err.startswith("error:") and "Traceback" not in captured.err
    assert str(tmp_path) not in captured.err and "sessions.json" not in captured.err
    monkeypatch.setattr(os, "replace", real)
    audit = (auth.state_dir / "audit.jsonl").read_text()
    assert '"event": "revoke"' not in audit
    assert auth.authenticate(tokens["access_token"]) is not None  # revoke was not applied
    assert not [p for p in auth.state_dir.iterdir() if p.name.endswith(".tmp")]


def test_cli_list_commands_take_the_state_lock_and_fail_cleanly(tmp_path, capsys):
    from m3m3.mobile_api.filelock import InterProcessLock
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    holder = InterProcessLock(auth.state_dir / "sessions.lock", timeout=1)
    holder.acquire()
    try:
        auth.lock_timeout = 0.1
        with pytest.raises(StateError):
            auth.list_users()
        with pytest.raises(StateError):
            auth.list_sessions()
    finally:
        holder.release()
    assert auth.list_users()


def test_server_read_errors_are_503_busy_never_500(api, monkeypatch):
    token = api.tokens()["access_token"]
    real_stat = Path.stat
    state = {"fail": 2}

    def flaky(self, *args, **kwargs):
        if self.name == "sessions.json" and state["fail"]:
            state["fail"] -= 1
            raise PermissionError(13, "denied")
        return real_stat(self, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", flaky)
    assert api.request("GET", "/api/v1/runs", token=token)[0] == 200  # transient: retried briefly
    state["fail"] = 10 ** 6
    status, body, response = api.request("GET", "/api/v1/runs", token=token)
    assert (status, body) == (503, {"error": "BUSY"}) and response.getheader("Retry-After")
    monkeypatch.setattr(Path, "stat", real_stat)
    assert api.request("GET", "/api/v1/runs", token=token)[0] == 200


@pytest.mark.parametrize("raw, expected_kept, forbidden", [
    ("url=https://api.geckoterminal.com/x,cache=C:\\Users\\tester\\cache.db", "https://api.geckoterminal.com/x", "tester"),
    ("https://api.x.com/a;/home/tester/m3m3/data/trenches.db", "https://api.x.com/a", "trenches"),
    ("fetch https://x/y(/var/lib/m3m3/x.db)", "https://x/y", "/var/lib"),
    ("[https://x/y]/srv/data/db", "https://x/y", "/srv"),
])
def test_sanitizer_stops_urls_before_glued_paths(raw, expected_kept, forbidden):
    cleaned = PathSanitizer().clean_text(raw)
    assert expected_kept in cleaned and forbidden not in cleaned and "[redacted-path]" in cleaned


def test_sanitizer_strips_url_credentials():
    cleaned = PathSanitizer().clean_text("see https://user:pw@host.example/path?q=1 now")
    assert cleaned == "see https://host.example/path?q=1 now"
    assert PathSanitizer().clean_text("https://tok@host/x") == "https://host/x"


def test_sanitizer_is_iterative_on_pathological_strings():
    text = "'/a/b " * 5000
    cleaned = PathSanitizer().clean_text(text)
    assert isinstance(cleaned, str) and "/a/b" not in cleaned and "[redacted-path]" in cleaned
    assert PathSanitizer().clean_text('"/x/y ' * 5000).count("/x/y") == 0


def test_per_ip_login_budget_leaves_global_budget_for_others(tmp_path):
    """N5: one IP is limited to 10 logins/min, a second IP still works."""
    auth = AuthService(state_dir_for(tmp_path), clock=Clock(), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    codes = []
    for index in range(11):
        try:
            auth.login(f"nobody{index}", "wrong password here", "10.0.0.1")
        except AuthError as error:
            codes.append(error.status)
    assert codes == [401] * 10 + [429]
    assert auth.login("tester", PASSWORD, "10.0.0.2")["token_type"] == "Bearer"


def test_scrypt_runs_on_fixed_worker_pool(tmp_path):
    auth = AuthService(state_dir_for(tmp_path), scrypt_n=2 ** 10)
    auth.add_user("tester", PASSWORD)
    names = set()
    real = auth_module._scrypt

    def spy(*args, **kwargs):
        names.add(threading.current_thread().name)
        return real(*args, **kwargs)

    auth_module._scrypt, saved = spy, auth_module._scrypt
    try:
        for index in range(6):
            auth.login("tester", PASSWORD, f"10.0.2.{index}")
    finally:
        auth_module._scrypt = saved
    assert names and all(n.startswith("m3m3-scrypt") for n in names) and len(names) <= 3


class NullCountsModel(FixtureReadModelV1):
    """Status whose market/fused sources are unavailable (null, not 0)."""

    def select_run(self, run_id=None):
        selected = super().select_run(run_id)
        return NullCountsModel(self.fixture_path, run_id=selected.run_id)

    def status(self):
        value = super().status()
        value["counts"] = {**value["counts"], "market_observations": None, "fused_snapshots": None, "pending": 0}
        value["counts_availability"] = {
            "market_observations": "UNAVAILABLE", "fused_snapshots": "UNAVAILABLE",
            "decisions": "AVAILABLE", "failed": "AVAILABLE", "pending": "AVAILABLE",
        }
        return value


def test_null_counts_pass_through_unchanged(tmp_path):
    instance = Api(tmp_path, model=NullCountsModel())
    try:
        token = instance.tokens()["access_token"]
        status, body, _ = instance.request("GET", "/api/v1/status", token=token)
    finally:
        instance.close()
    assert status == 200
    assert body["counts"]["market_observations"] is None
    assert body["counts"]["fused_snapshots"] is None
    assert body["counts"]["pending"] == 0
    assert body["counts_availability"]["market_observations"] == "UNAVAILABLE"
    assert body["counts_availability"]["pending"] == "AVAILABLE"


def test_state_dir_aliases_of_data_are_refused(tmp_path):
    """PR #77 second review: a junction/symlink alias of data/ and the default path are checked too."""
    root = tmp_path / "root"
    (root / "data").mkdir(parents=True)
    alias = tmp_path / "alias"
    try:
        alias.symlink_to(root / "data", target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")
    with pytest.raises(cli.StateError):
        cli.resolve_state_dir(root, alias / "state")
    # the default <root>/config/local/mobile_api linked into data/ is refused as well
    (root / "config" / "local").mkdir(parents=True)
    (root / "config" / "local" / "mobile_api").symlink_to(root / "data", target_is_directory=True)
    with pytest.raises(cli.StateError):
        cli.resolve_state_dir(root, None)


def test_state_dir_with_spaces_is_allowed_and_redacted(tmp_path):
    state = tmp_path / "My State"
    assert cli.resolve_state_dir(tmp_path / "root", state) == state.resolve()
    from m3m3.mobile_api.sanitize import PathSanitizer
    cleaned = PathSanitizer([state]).clean({"p": str(state / "updates" / "Private Build" / "x.apk")})
    assert "Build" not in cleaned["p"] and "x.apk" not in cleaned["p"]


def test_state_dir_inside_a_linked_data_subfolder_is_refused(tmp_path):
    """Independent audit: data/shadow linked to another disk is campaign data too."""
    root = tmp_path / "root"
    (root / "data").mkdir(parents=True)
    elsewhere = tmp_path / "other-disk-shadow"
    elsewhere.mkdir()
    try:
        (root / "data" / "shadow").symlink_to(elsewhere, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")
    with pytest.raises(cli.StateError):
        cli.resolve_state_dir(root, elsewhere / "state")
    assert cli.resolve_state_dir(root, tmp_path / "state") == (tmp_path / "state").resolve()


def test_state_dir_inside_a_deeper_linked_data_folder_or_with_a_loop(tmp_path):
    """Second audit: links deeper in data/ count; a link loop never crashes the CLI."""
    root = tmp_path / "root"
    (root / "data" / "shadow").mkdir(parents=True)
    elsewhere = tmp_path / "other-disk-campaign"
    elsewhere.mkdir()
    try:
        (root / "data" / "shadow" / "calibration_campaign").symlink_to(elsewhere, target_is_directory=True)
        (root / "data" / "loop").symlink_to(root / "data" / "loop")
    except OSError:
        pytest.skip("symlinks unavailable")
    with pytest.raises(cli.StateError):
        cli.resolve_state_dir(root, elsewhere / "state")
    assert cli.resolve_state_dir(root, tmp_path / "state") == (tmp_path / "state").resolve()
