from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import http.client
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import threading

import pytest

from m3m3.campaign.local_settings_v1 import LocalSettingsStoreV1
from m3m3.dashboard import admission_profiles_v1 as profiles
from m3m3.dashboard.fixture_v1 import FixtureReadModelV1
from m3m3.dashboard.server import ADMISSION_PROFILES_PATH as PATH
from m3m3.dashboard.server import MAX_SETTINGS_BODY, SETTINGS_TOKEN_HEADER, create_handler


CONSERVATIVE = "6c747e1588ca4035a20f6834dc90bec7ef22a893f6cc4d9eb246209fd5a1c3c4"
ACTIVE = "76ea1584864ba0dcde8f6d95ae711bfa01fdaccc357ff2213860ea594c51d393"
TOKEN = "profiles-test-token"


@pytest.fixture
def serve(tmp_path):
    servers = []

    def start(*, writable=True):
        settings = LocalSettingsStoreV1(tmp_path)
        handler = create_handler(FixtureReadModelV1(), settings_store=settings,
                                 settings_token=TOKEN if writable else None, loopback_host_only=writable)
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        servers.append((server, thread))
        return server.server_port

    yield start
    for server, thread in servers:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def request(port, path=PATH, *, body=None, method=None, token=TOKEN, headers=None, raw=None):
    if body is not None:
        raw = json.dumps(body).encode("utf-8")
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=8)
    try:
        connection.request(method or ("POST" if raw is not None else "GET"), path, body=raw,
                           headers={"Content-Type": "application/json", SETTINGS_TOKEN_HEADER: token, **(headers or {})})
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), json.loads(response.read())
    finally:
        connection.close()


def post(port, operation, **fields):
    status, _, payload = request(port, body={"operation": operation, **fields})
    return status, payload


def test_named_examples_are_exact_analyzer_versions(serve, tmp_path):
    port = serve(writable=False)
    status, _, listing = request(port)
    assert status == 200
    assert listing["applies_to"] == "OFFLINE_ANALYSIS"
    assert listing["selections"] == {"solana": None, "robinhood": None}
    assert not listing["write_enabled"]
    assert not profiles.AdmissionProfileStoreV1(tmp_path).path.exists()
    assert {row["name"]: row["versions"][0]["digest"] for row in listing["profiles"]} == {
        "conservative": CONSERVATIVE, "active-discovery": ACTIVE,
    }
    fixture = Path(profiles.__file__).with_name("admission_profile_examples_v0.json")
    for expected, digest in zip(json.loads(fixture.read_text(encoding="utf-8"))["profiles"], (CONSERVATIVE, ACTIVE)):
        status, headers, exported = request(port, f"{PATH}?export={digest}")
        assert status == 200 and headers["Content-Disposition"] == 'attachment; filename="admission-profile-v1.json"'
        assert exported == expected and list(exported) == list(expected)
        assert profiles.profile_digest(exported) == digest
        assert request(port, f"{PATH}?digest={digest}")[2] == {
            "profile": exported, "digest": digest, "created_at_utc": None,
        }
    assert request(port, f"{PATH}?digest={CONSERVATIVE}")[2]["profile"]["chains"]["robinhood"]["filters"] == []


def test_edit_clone_and_selections_survive_restart_without_changing_settings(serve, tmp_path):
    port = serve()
    settings = LocalSettingsStoreV1(tmp_path)
    settings.update_campaign({"max_concurrency": 3})
    settings.update_secrets({"GMGN_API_KEY": "secret-test-value"})
    settings_bytes = settings.settings_path.read_bytes()
    audit_bytes = settings.audit_path.read_bytes()
    settings_before = request(port, "/api/v1/settings")[2]
    history_before = request(port, "/api/v1/runs")[2]

    assert post(port, "select", chain="solana", digest=CONSERVATIVE, expected_revision=0)[0] == 200
    assert post(port, "select", chain="robinhood", digest=ACTIVE, expected_revision=0)[0] == 200
    original = request(port, f"{PATH}?export={CONSERVATIVE}")[2]
    chains = deepcopy(original["chains"])
    chains["solana"]["filters"][0]["min"] = 24000
    status, result = post(port, "edit", base_digest=CONSERVATIVE, chains=chains)
    assert status == 200
    v2 = result["saved"]
    assert v2["profile"] == {**original, "parent_digest": CONSERVATIVE, "version": 2, "chains": chains}
    assert v2["digest"] == profiles.profile_digest(v2["profile"])
    assert result["selections"]["solana"]["digest"] == CONSERVATIVE
    assert result["selections"]["robinhood"]["digest"] == ACTIVE
    assert post(port, "edit", base_digest=CONSERVATIVE)[0] == 409

    earlier_chains = deepcopy(original["chains"])
    earlier_chains["solana"]["filters"][1]["enabled"] = False
    status, result = post(port, "clone", name="  Revisión de Tester  ", base_digest=CONSERVATIVE, chains=earlier_chains)
    clone = result["saved"]
    assert status == 200
    assert clone["profile"] == {**original, "name": "Revisión de Tester", "parent_digest": CONSERVATIVE,
                                "chains": earlier_chains}
    assert post(port, "clone", name=" REVISIÓN DE TESTER ", base_digest=ACTIVE)[0] == 409
    assert post(port, "clone", name=" CONSERVATIVE ", base_digest=CONSERVATIVE)[0] == 409
    assert post(port, "select", chain="solana", digest=clone["digest"], expected_revision=0)[0] == 409
    assert post(port, "select", chain="solana", digest=clone["digest"], expected_revision=1)[0] == 200

    restarted = serve(writable=False)
    status, _, listing = request(restarted)
    assert status == 200
    saved = {row["name"]: row["versions"] for row in listing["profiles"]}
    assert [row["digest"] for row in saved["conservative"]] == [v2["digest"], CONSERVATIVE]
    assert saved["Revisión de Tester"][0]["digest"] == clone["digest"]
    assert listing["selections"] == {
        "solana": {"digest": clone["digest"], "name": "Revisión de Tester", "version": 1, "revision": 2},
        "robinhood": {"digest": ACTIVE, "name": "active-discovery", "version": 1, "revision": 1},
    }
    assert [row["kind"] for row in listing["recent_changes"]] == [
        "admission_selection", "admission_profile", "admission_profile", "admission_selection", "admission_selection",
    ]
    assert request(restarted, f"{PATH}?export={CONSERVATIVE}")[2] == original
    exported = request(restarted, f"{PATH}?export={clone['digest']}")[2]
    assert exported == clone["profile"]
    assert "secret-test-value" not in json.dumps(exported)
    assert TOKEN not in json.dumps(exported)
    assert settings.settings_path.read_bytes() == settings_bytes
    assert settings.audit_path.read_bytes() == audit_bytes
    assert settings.campaign_policy_overrides() == {"max_concurrency": 3}
    assert request(port, "/api/v1/settings")[2] == settings_before
    assert request(port, "/api/v1/runs")[2] == history_before


def test_new_without_rules_and_exact_sample_numbers_on_clone_and_edit(serve):
    port = serve()
    status, result = post(port, "new", name="Neutral")
    assert status == 200
    neutral = result["saved"]["profile"]
    assert neutral["created_by"] == "manual" and neutral["parent_digest"] is None
    assert all(chain["filters"] == [] for chain in neutral["chains"].values())
    assert result["selections"] == {"solana": None, "robinhood": None}

    sample = {"rate": 1.0, "near_limit_band_pct": 5.0, "seed": "prueba Ω"}
    status, result = post(port, "new", name="Sampling test", sample=sample)
    assert status == 200
    source = result["saved"]
    for operation, kwargs in (("edit", {}), ("clone", {"name": "Sampling clone"})):
        status, result = post(port, operation, base_digest=source["digest"], **kwargs)
        assert status == 200
        digest = result["saved"]["digest"]
        exported = request(port, f"{PATH}?export={digest}")[2]
        assert json.dumps(exported["sample"]) == json.dumps(sample)


def test_solana_launch_curve_policy_is_stored_and_validated(serve):
    port = serve()
    chains = deepcopy(request(port, f"{PATH}?export={CONSERVATIVE}")[2]["chains"])
    for invalid in (None, True, "allow"):
        chains["solana"]["launch_curve_policy"] = invalid
        assert post(port, "clone", name="Curve", base_digest=CONSERVATIVE, chains=chains)[0] == 422
    chains["solana"]["launch_curve_policy"] = "include"
    chains["robinhood"]["launch_curve_policy"] = "exclude"
    assert post(port, "clone", name="Curve", base_digest=CONSERVATIVE, chains=chains)[0] == 422
    del chains["robinhood"]["launch_curve_policy"]
    status, result = post(port, "clone", name="Curve", base_digest=CONSERVATIVE, chains=chains)
    assert status == 200
    saved = result["saved"]
    restarted = serve(writable=False)
    assert request(restarted, f"{PATH}?export={saved['digest']}")[2]["chains"] == chains


def test_stored_cohort_a_profiles_keep_golden_digests(tmp_path):
    fixtures = Path(__file__).parents[1] / "fixtures"
    versions = {}
    for filename, digest in (
        ("cohort_a_profile_v1.json", "c545ad4d7520bce5669844076cac91fbc91a030458c1728b223e766b3ed4044e"),
        ("cohort_a_launch_curve_profile_v2.json", "f607d73b7fabf81c9b1dcb6ed7bcb6c6113d94a9b4bba017ed456930d2727355"),
    ):
        profile = json.loads((fixtures / filename).read_text(encoding="utf-8"))
        versions[digest] = {"profile": profile, "digest": digest, "created_at_utc": None}
    store = profiles.AdmissionProfileStoreV1(tmp_path)
    store.path.parent.mkdir(parents=True)
    store.path.write_text(json.dumps({
        "schema_version": profiles.STORE_SCHEMA, "versions": versions,
        "selections": dict.fromkeys(profiles.CHAINS), "audit": [],
    }), encoding="utf-8")

    for digest, expected in versions.items():
        stored = store.version(digest)
        assert stored == expected
        assert "state_rules" not in stored["profile"]["chains"]["solana"]
        assert profiles.profile_digest(stored["profile"]) == digest


def test_solana_market_state_rules_are_validated_and_round_trip(serve):
    port = serve()
    fixture = Path(__file__).parents[1] / "fixtures" / "solana_broad_pilot_profile_v1.json"
    chains = json.loads(fixture.read_text(encoding="utf-8"))["chains"]
    for invalidate in (
        lambda invalid: invalid["solana"].pop("launch_curve_policy"),
        lambda invalid: invalid["solana"]["state_rules"].pop("dex"),
        lambda invalid: invalid["solana"]["state_rules"].update(unknown=[]),
        lambda invalid: invalid["solana"]["filters"].extend(chains["solana"]["state_rules"]["dex"]),
        lambda invalid: invalid["solana"]["state_rules"]["dex"].extend(chains["solana"]["state_rules"]["dex"]),
        lambda invalid: invalid["solana"]["state_rules"]["dex"][0].update(field="market_cap_usd"),
        lambda invalid: invalid["solana"]["state_rules"]["dex"][1].pop("pending_ttl_seconds"),
        lambda invalid: invalid["robinhood"].update(state_rules=chains["solana"]["state_rules"]),
    ):
        invalid = deepcopy(chains)
        invalidate(invalid)
        assert post(port, "new", name="Pilot", chains=invalid)[0] == 422

    status, result = post(port, "new", name="Pilot", chains=chains)
    assert status == 200
    digest = result["saved"]["digest"]
    assert request(serve(writable=False), f"{PATH}?export={digest}")[2]["chains"] == chains
    chains["solana"]["stale_max_age_seconds"] = 121
    status, clone = post(port, "clone", name="Pilot clone", base_digest=digest, chains=chains)
    assert status == 200
    assert clone["saved"]["profile"]["chains"] == chains


def test_simultaneous_servers_detect_write_conflicts_without_losing_other_revisions(serve):
    ports = [serve(), serve()]

    def edits(port):
        return post(port, "edit", base_digest=ACTIVE)[0]

    def picks(index):
        chain = profiles.CHAINS[index]
        return post(ports[index], "select", chain=chain, digest=ACTIVE, expected_revision=0)[0]

    def duplicate(port):
        return post(port, "clone", base_digest=ACTIVE, name="Concurrent clone")[0]

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(edits, ports)) == [200, 409]
        assert list(pool.map(picks, (0, 1))) == [200, 200]
        assert sorted(pool.map(duplicate, ports)) == [200, 409]
        assert sorted(pool.map(
            lambda port: post(port, "select", chain="solana", digest=CONSERVATIVE, expected_revision=1)[0], ports,
        )) == [200, 409]
    listing = request(ports[0])[2]
    assert listing["selections"]["solana"]["digest"] == CONSERVATIVE
    assert listing["selections"]["robinhood"]["digest"] == ACTIVE
    assert {row["name"]: len(row["versions"]) for row in listing["profiles"]} == {
        "active-discovery": 2, "conservative": 1, "Concurrent clone": 1,
    }
    assert len(listing["recent_changes"]) == 5


@pytest.mark.parametrize("changes", [
    {"min": True}, {"min": "123"}, {"min": float("inf")}, {"min": -0.01}, {"min": 200, "max": 100},
    {"enabled": 1}, {"field": []}, {"field": "invented"}, {"missing_policy": {}},
    {"missing_policy": "pending", "pending_ttl_seconds": 0},
    {"pending_ttl_seconds": None}, {"pending_ttl_seconds": 1.5}, {"pending_ttl_seconds": False}, {"other": 1},
])
def test_invalid_rule_types_and_bounds_do_not_write(tmp_path, changes):
    store = profiles.AdmissionProfileStoreV1(tmp_path)
    chains = store.version(ACTIVE)["profile"]["chains"]
    chains["solana"]["filters"][0].update(changes)
    with pytest.raises(profiles.AdmissionProfileError):
        store.update({"operation": "edit", "base_digest": ACTIVE, "chains": chains})
    assert not store.path.exists()


def test_invalid_profile_shapes_and_revisions_do_not_write(serve, tmp_path):
    port = serve()
    chains = request(port, f"{PATH}?export={ACTIVE}")[2]["chains"]
    chains["robinhood"]["filters"].append(chains["robinhood"]["filters"][0])
    for body in [
        {"operation": "edit", "base_digest": ACTIVE, "chains": chains},
        {"operation": "edit", "base_digest": ACTIVE, "name": "Surprise rename"},
        {"operation": "edit", "base_digest": ACTIVE, "chains": {**chains, "solana": {"filters": [], "stale_max_age_seconds": False}}},
        {"operation": "new", "name": "Bad sample", "sample": {"rate": 1.1, "near_limit_band_pct": 3, "seed": ""}},
        {"operation": "new", "name": "Bad sample", "sample": {"rate": 0, "near_limit_band_pct": 101, "seed": ""}},
        {"operation": "new", "name": "Bad sample", "sample": {"rate": 0, "near_limit_band_pct": 0, "seed": False}},
        {"operation": "new", "name": "Bad sample", "sample": {"rate": 0, "near_limit_band_pct": 0, "seed": "\ud800"}},
        {"operation": "new", "name": "Mixed", "campaign": {}},
        {"operation": "clone", "base_digest": ACTIVE, "name": []},
        {"operation": "new", "name": "../escape"},
        {"operation": "new", "name": " "},
        {"operation": "new", "name": "<script>"},
        {"operation": "new", "name": "x" * 65},
        {"operation": "new", "name": "embedded\nnewline"},
        {"operation": "select", "chain": [], "expected_revision": 0, "digest": ACTIVE},
        {"operation": "select", "chain": "solana", "expected_revision": False, "digest": ACTIVE},
    ]:
        assert request(port, body=body)[0] == 422
    assert post(port, "select", chain="solana", digest="0" * 64, expected_revision=0)[0] == 404
    assert request(port, f"{PATH}?export={ACTIVE}&digest={ACTIVE}")[0] == 400
    assert request(port, f"{PATH}?digest={ACTIVE}&digest={ACTIVE}")[0] == 400
    assert request(port, f"{PATH}?digest=..%2Fsecret")[0] == 422
    assert not profiles.AdmissionProfileStoreV1(tmp_path).path.exists()


def test_forbidden_or_malformed_http_requests_leave_profiles_untouched(serve, tmp_path):
    port = serve()
    body = {"operation": "new", "name": "Attempt"}
    assert request(port, body=body, token="")[0] == 403
    assert request(port, body=body, token="wrong")[0] == 403
    assert request(port, body=body, token="é")[0] == 403
    assert request(port, body=body, headers={"Origin": "https://example.invalid"})[0] == 403
    assert request(port, body=body, headers={"Origin": "http://["})[0] == 403
    assert request(port, body=body, headers={"Host": "example.invalid"})[0] == 421
    assert request(port, body=body, headers={"Content-Type": "text/plain"})[0] == 415
    assert request(port, body=body, method="DELETE")[0] == 405
    assert request(port, f"{PATH}?digest={ACTIVE}", body=body)[0] == 400
    assert request(port, "/api/v1/settings", body={"campaign": {}, "admission_profiles": body})[0] == 400
    assert request(serve(writable=False), body=body)[0] == 403
    for raw in (b'{"operation":"new","name":"A","name":"B"}', b"null", b"[]", b"NaN", b"[", b"[" * 3000):
        assert request(port, raw=raw)[0] == 400
    assert request(port, raw=b"", headers={"Content-Length": str(MAX_SETTINGS_BODY + 1)})[0] == 413
    assert not profiles.AdmissionProfileStoreV1(tmp_path).path.exists()


def test_failed_atomic_publish_preserves_version_selection_and_audit(tmp_path, monkeypatch):
    store = profiles.AdmissionProfileStoreV1(tmp_path)
    store.update({"operation": "select", "chain": "solana", "digest": ACTIVE, "expected_revision": 0})
    before = store.path.read_bytes()

    def unavailable(*_):
        raise OSError("test disk failure")

    monkeypatch.setattr(profiles, "_atomic_write", unavailable)
    with pytest.raises(profiles.AdmissionProfileStoreUnavailable):
        store.update({"operation": "edit", "base_digest": ACTIVE})
    with pytest.raises(profiles.AdmissionProfileStoreUnavailable):
        store.update({"operation": "select", "chain": "solana", "digest": CONSERVATIVE, "expected_revision": 1})
    assert store.path.read_bytes() == before
