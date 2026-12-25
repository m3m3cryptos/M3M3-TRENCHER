"""Mobile API: read-only V1 provenance routes (admissions, register, reference coverage, profile)."""
from __future__ import annotations

import json
import os

import pytest

from m3m3.dashboard.admission_profiles_v1 import profile_digest
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
from m3m3.mobile_api.sanitize import PathSanitizer
from test_dashboard_provenance_v1 import END, RUN, provenance, set_state, write_json  # noqa: F401
from test_mobile_api_v1 import Api
from test_close_certification_v1 import proofs, unknown_coverage  # noqa: F401

V1_ROUTES = (
    "admissions", "candidate-register", "outcome-reference", "cycle-profile",
    "admission-profile", "reference-coverage", "replay-evidence",
)
PROFILE = {
    "schema_version": "m3m3-admission-profile/v0", "name": "synthetic", "version": 2, "created_by": "test",
    "parent_digest": None,
    "chains": {"solana": {"filters": [
        {"field": "liquidity_usd", "enabled": True, "min": 1000, "max": None, "missing_policy": "pending",
         "pending_ttl_seconds": 60}], "stale_max_age_seconds": 90}},
}


@pytest.fixture()
def v1(provenance, tmp_path):
    contract = json.loads(provenance.contract.read_text(encoding="utf-8"))
    contract["admission_profiles"] = {"solana": {
        "chain": "solana", "digest": profile_digest(PROFILE), "profile": PROFILE}}
    write_json(provenance.contract, contract)
    model = DashboardReadModelV1(provenance.repository_root)
    api = Api(tmp_path / "mobile", model)
    api.provenance = provenance
    token = api.tokens()["access_token"]
    api.get = lambda path, **kw: api.request("GET", path, token=token, **kw)
    yield api
    api.close()


def _legacy_api(tmp_path):
    api = Api(tmp_path)
    token = api.tokens()["access_token"]
    api.get = lambda path, **kw: api.request("GET", path, token=token, **kw)
    return api


@pytest.mark.parametrize("route", V1_ROUTES)
def test_v1_routes_require_auth(v1, route):
    status, body, _ = v1.request("GET", f"/api/v1/{route}")
    assert (status, body["error"]) == (401, "UNAUTHORIZED")
    assert v1.request("GET", f"/api/v1/{route}", token="x" * 43)[0] == 401


@pytest.mark.parametrize("route", V1_ROUTES)
def test_v1_routes_are_get_only(v1, route):
    for method in ("POST", "PUT", "PATCH", "DELETE"):
        status, _, _ = v1.request(method, f"/api/v1/{route}", body={} if method == "POST" else None,
                                  token=v1.tokens()["access_token"])
        assert status in (405, 404) and status == 405
    assert v1.request("HEAD", f"/api/v1/{route}", token=v1.tokens()["access_token"])[0] == 405
    assert v1.request("OPTIONS", f"/api/v1/{route}")[0] == 405


def test_unknown_routes_still_404_and_no_write_routes(v1):
    for path in ("/api/v1/admissions/1", "/api/v1/outcomes", "/api/v1/settings", "/api/v1/boards",
                 "/api/v1/admission-profiles", "/api/v1/logs", "/api/v1/candidate_register"):
        assert v1.get(path)[0:2] == (404, {"error": "NOT_FOUND"}), path


@pytest.mark.parametrize("route", V1_ROUTES)
def test_run_id_validation(v1, route):
    assert v1.get(f"/api/v1/{route}?run_id=")[0] == 400
    assert v1.get(f"/api/v1/{route}?run_id=a&run_id=b")[0] == 400
    assert v1.get(f"/api/v1/{route}?run_id=../etc")[0] == 400
    assert v1.get(f"/api/v1/{route}?run_id=no-such-run")[1] == {"error": "RUN_NOT_FOUND"}
    assert v1.get(f"/api/v1/{route}?run_id={RUN}")[0] == 200


@pytest.mark.parametrize("route", V1_ROUTES)
def test_legacy_runs_answer_v1_only(tmp_path, route):
    api = _legacy_api(tmp_path)
    try:
        status, body, _ = api.get(f"/api/v1/{route}")
        assert (status, body) == (404, {"error": "V1_ONLY"})
        caps = api.request("GET", "/api/v1/capabilities")[1]["capabilities"]
        assert caps["admissions"] == "READ_ONLY" and caps["reference_coverage"] == "READ_ONLY"
    finally:
        api.close()


@pytest.mark.parametrize("query,code", [
    ("limit=0", "INVALID_LIMIT"), ("limit=101", "INVALID_LIMIT"), ("limit=abc", "INVALID_LIMIT"),
    ("limit=-1", "INVALID_LIMIT"), ("limit=5&limit=6", "INVALID_LIMIT"), ("limit=", "INVALID_LIMIT"),
    ("offset=-1", "INVALID_OFFSET"), ("offset=10001", "INVALID_OFFSET"), ("offset=x", "INVALID_OFFSET"),
    ("offset=1&offset=2", "INVALID_OFFSET"), ("state=bogus", "INVALID_STATE"),
    ("state=dex&state=unknown", "INVALID_STATE"),
])
def test_admissions_parameter_bounds(v1, query, code):
    status, body, _ = v1.get(f"/api/v1/admissions?{query}")
    assert (status, body) == (400, {"error": code})


def test_admissions_solana_scope_pagination_and_state(v1):
    status, page, _ = v1.get("/api/v1/admissions?limit=1")
    assert status == 200 and page["chain_scope"] == ["solana"]
    assert page["has_more"] is True and len(page["admissions"]) == 1
    assert set(page["chains"]) == {"solana"}  # robinhood is in the campaign but never exposed
    everything = v1.get("/api/v1/admissions?limit=100")[1]["admissions"]
    assert everything and {row["chain"] for row in everything} == {"solana"}
    assert "robinhood" not in json.dumps(v1.get("/api/v1/admissions")[1])
    assert v1.get("/api/v1/admissions?state=curve")[1]["admissions"][0]["market_state"] == "launch_curve"
    assert v1.get("/api/v1/admissions?state=dex")[1]["admissions"] == []
    assert v1.get("/api/v1/admissions?offset=1&limit=1")[1]["has_more"] is False
    assert v1.get("/api/v1/admissions?chain=robinhood")[1]["chains"] == {"solana": "AVAILABLE"}


def test_register_is_solana_only_and_bounded(v1):
    body = v1.get("/api/v1/candidate-register")[1]
    assert set(body["chains"]) == {"solana"} and body["chain_scope"] == ["solana"]
    assert all(set(row) == {"solana"} for row in body["hours"].values())
    assert body["hours_truncated"] is False
    assert "robinhood" not in json.dumps(body)


def test_outcome_reference_and_cycle_profile_pass_through(v1):
    reference = v1.get("/api/v1/outcome-reference")[1]
    assert reference["chains"] == ["solana"]
    assert reference["horizons"]["300"]["admitted"]["missing_by_cause"] == {
        "ENTRY_NO_POOL_AT_T": 1, "EXIT_HTTP_ERROR": 1}
    profile = v1.get("/api/v1/cycle-profile")[1]
    assert profile["cycle"]["seq"] == 7 and profile["checkpoint"]["seq"] == 8


def test_admission_profile_verifies_digest(v1):
    body = v1.get("/api/v1/admission-profile")[1]
    assert body["status"] == "AVAILABLE" and body["profile"]["digest_verified"] is True
    assert body["profile"]["digest"] == profile_digest(PROFILE)
    assert (body["profile"]["name"], body["profile"]["version"]) == ("synthetic", 2)
    assert body["profile"]["filters"][0]["field"] == "liquidity_usd"
    contract = json.loads(v1.provenance.contract.read_text(encoding="utf-8"))
    contract["admission_profiles"]["solana"]["digest"] = "0" * 64
    write_json(v1.provenance.contract, contract)
    body = v1.get("/api/v1/admission-profile")[1]
    assert body["status"] == "DIGEST_MISMATCH" and body["profile"]["digest_verified"] is False


def test_admission_profile_unavailable_without_contract_record(provenance, tmp_path):
    api = Api(tmp_path / "m", DashboardReadModelV1(provenance.repository_root))
    try:
        token = api.tokens()["access_token"]
        body = api.request("GET", "/api/v1/admission-profile", token=token)[1]
        assert body["status"] == "UNAVAILABLE" and body["profile"] is None
    finally:
        api.close()


def _coverage_row(chain, covered=3, matured=4):
    metric = {"covered": covered, "unknown": matured - covered, "fraction": covered / matured}
    return {"chain": chain, "cohort": "admitted", "horizon_minutes": 5, "origins": 5, "matured": matured,
            "not_matured": 1, "known_outcome_coverage": metric, "price_coverage": {**metric, "covered": 2, "unknown": 2, "fraction": 0.5},
            "economic_coverage": {**metric, "covered": 1, "unknown": 3, "fraction": 0.25},
            "known_risk_outcomes": 1, "known_non_loss_outcomes": 0, "measured_return_pairs": 1,
            "exit_reason_counts": {"PRICE_CAPTURED": 2}, "entry_reason_counts": {}, "economic_reason_counts": {}}


def test_reference_coverage_three_metrics_solana_only_and_unavailable_states(v1):
    path = v1.provenance.root / "reports/reference-coverage.json"
    assert v1.get("/api/v1/reference-coverage")[1]["status"] == "UNAVAILABLE"
    write_json(path, {"status": "INCOMPLETE", "reason": "REFERENCE_WORKER_INCOMPLETE"})
    body = v1.get("/api/v1/reference-coverage")[1]
    assert (body["status"], body["reason"], body["rows"]) == ("INCOMPLETE", "REFERENCE_WORKER_INCOMPLETE", [])
    write_json(path, {"status": "COMPLETE", "cutoff_utc": END,
                      "rows": [_coverage_row("solana"), _coverage_row("robinhood")]})
    body = v1.get("/api/v1/reference-coverage")[1]
    assert body["status"] == "COMPLETE" and len(body["rows"]) == 1
    row = body["rows"][0]
    assert row["matured"] == 4
    assert [row[k]["covered"] for k in ("known_outcome_coverage", "price_coverage", "economic_coverage")] == [3, 2, 1]
    assert "robinhood" not in json.dumps(body)
    path.write_text("{not json", encoding="utf-8")
    assert v1.get("/api/v1/reference-coverage")[1]["status"] == "UNAVAILABLE"


def test_sanitizer_applies_to_v1_payloads(v1):
    leak = r"C:\Users\tester\m3m3\data\run.db"
    write_json(v1.provenance.root / "reports/reference-coverage.json",
               {"status": "INCOMPLETE", "reason": f"failed {leak} /home/tester/x/y"})
    text = json.dumps(v1.get("/api/v1/reference-coverage")[1])
    assert "tester" not in text and "[redacted-path]" in text
    contract = json.loads(v1.provenance.contract.read_text(encoding="utf-8"))
    profile = {**PROFILE, "name": "/home/tester/secret/profile"}
    contract["admission_profiles"]["solana"] = {"chain": "solana", "digest": profile_digest(profile), "profile": profile}
    write_json(v1.provenance.contract, contract)
    assert "tester" not in json.dumps(v1.get("/api/v1/admission-profile")[1])


def test_symlinked_report_is_not_followed(v1, tmp_path):
    outside = tmp_path / "outside.json"
    outside.write_text(json.dumps({"status": "COMPLETE", "rows": [_coverage_row("solana")]}), encoding="utf-8")
    link = v1.provenance.root / "reports/reference-coverage.json"
    link.parent.mkdir(parents=True, exist_ok=True)
    try:
        link.symlink_to(outside)
    except OSError:
        pytest.skip("symlinks unavailable")
    assert v1.get("/api/v1/reference-coverage")[1]["status"] == "UNAVAILABLE"


def test_a_linked_reports_directory_is_not_followed(v1, tmp_path):
    """Codex #5: a linked reports/ directory (another run's) is not served either."""
    other = tmp_path / "other-run-reports"
    other.mkdir()
    (other / "reference-coverage.json").write_text(
        json.dumps({"status": "COMPLETE", "rows": [_coverage_row("solana")]}), encoding="utf-8")
    reports = v1.provenance.root / "reports"
    if reports.exists():
        import shutil
        shutil.rmtree(reports)
    try:
        reports.symlink_to(other, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")
    assert v1.get("/api/v1/reference-coverage")[1]["status"] == "UNAVAILABLE"


# ---- reference coverage consistency (rows built from individual tokens; invalid rows are marked) ----

def _generator():
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[2] / "scripts/mobile/generate_v1_fixtures.py"
    spec = importlib.util.spec_from_file_location("generate_v1_fixtures", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_reason_codes_match_the_campaign_producer():
    from m3m3.campaign import liquidity_loss_v1
    from m3m3.mobile_api import v1_views
    assert v1_views.LOSS_VERIFIED == liquidity_loss_v1.VERIFIED == _generator().LOSS
    assert v1_views.ALTERNATIVE_FOUND == liquidity_loss_v1.ALTERNATIVE == _generator().ALTERNATIVE


def test_generated_coverage_rows_are_consistent_and_zero_matured_is_empty(v1):
    report = _generator()._coverage()
    write_json(v1.provenance.root / "reports/reference-coverage.json", report)
    body = v1.get("/api/v1/reference-coverage")[1]
    assert body["status"] == "COMPLETE" and body["invalid_rows"] == 0
    assert [row["consistency"] for row in body["rows"]] == ["VALID"] * 3
    empty = next(row for row in body["rows"] if row["matured"] == 0)
    assert empty["entry_reason_counts"] == {} and empty["exit_reason_counts"] == {}
    assert all(empty[key]["fraction"] is None for key in ("known_outcome_coverage", "price_coverage", "economic_coverage"))
    five = body["rows"][0]
    # an exit price without entry counts for price, not for economic; an alternative is never economic
    assert five["price_coverage"]["covered"] == 36 and five["economic_coverage"]["covered"] == 34
    assert five["measured_return_pairs"] == 33 and five["known_risk_outcomes"] == 1


def test_negative_and_inconsistent_rows_are_invalid_not_zeroed(v1):
    write_json(v1.provenance.root / "reports/reference-coverage.json", _generator()._invalid_coverage())
    body = v1.get("/api/v1/reference-coverage")[1]
    assert body["status"] == "COMPLETE" and body["invalid_rows"] == 2
    valid, negative, mismatch = body["rows"]
    assert valid["consistency"] == "VALID"
    assert negative["consistency"] == "INVALID" and negative["entry_reason_counts"] is None
    assert "entry_reason_counts:NOT_A_COUNT" in negative["invalid_reasons"]
    assert "-1" not in json.dumps(negative)
    assert mismatch["consistency"] == "INVALID"
    assert {"price_coverage:SUM_MISMATCH", "exit_reason_counts:SUM_MISMATCH",
            "known_outcome_coverage:BREAKDOWN_MISMATCH"} <= set(mismatch["invalid_reasons"])
    assert mismatch["price_coverage"]["covered"] == 36  # shown as published, flagged, not corrected


@pytest.mark.parametrize("change, reason", [
    (lambda r: r.update(origins=r["origins"] + 1), "origins:SUM_MISMATCH"),
    (lambda r: r.update(matured=-1), "matured:NOT_A_COUNT"),
    (lambda r: r.pop("not_matured"), "not_matured:MISSING"),
    (lambda r: r["economic_coverage"].update(fraction=0.99), "economic_coverage:FRACTION_MISMATCH"),
    (lambda r: r["economic_reason_counts"].update(PRICE_PAIR_CAPTURED=1), "measured_return_pairs:BREAKDOWN_MISMATCH"),
    (lambda r: r.update(known_risk_outcomes=True), "known_risk_outcomes:NOT_A_COUNT"),
])
def test_each_identity_is_checked(v1, change, reason):
    report = _generator()._coverage()
    change(report["rows"][0])
    write_json(v1.provenance.root / "reports/reference-coverage.json", report)
    row = v1.get("/api/v1/reference-coverage")[1]["rows"][0]
    assert row["consistency"] == "INVALID" and reason in row["invalid_reasons"]


def test_replay_evidence_separates_close_offline_and_certification(v1):
    path = v1.provenance.root / "reports/replay.json"
    body = v1.get("/api/v1/replay-evidence")[1]
    assert body["close_replay"] == {"status": "UNAVAILABLE", "reason": "NOT_PUBLISHED", "chains": []}
    write_json(path, {"campaign_id": RUN, "status": "ERROR", "chains": {"solana": {"status": "MATCH"}}})
    body = v1.get("/api/v1/replay-evidence")[1]
    assert body["close_replay"]["status"] == "ERROR"
    assert body["close_replay"]["chains"] == [{"chain": "solana", "status": "MATCH"}]
    assert "certification" not in body and "offline_replay" not in body  # single source: /api/v1/status
    assert "PASS" not in json.dumps(body)
    write_json(path, {"campaign_id": "other-run", "status": "MATCH", "chains": {"solana": {"status": "MATCH"}}})
    assert v1.get("/api/v1/replay-evidence")[1]["close_replay"]["reason"] == "CAMPAIGN_ID_MISMATCH"


# ---- close certification (B07): the mobile API passes the shared read model's verdict through ----

def _certification_flag(v1, enabled=True):
    contract = json.loads(v1.provenance.contract.read_text(encoding="utf-8"))
    contract.setdefault("policy", {})["close_certification"] = enabled
    write_json(v1.provenance.contract, contract)


def _verdicts(v1):
    body = v1.get(f"/api/v1/status?run_id={RUN}")[1]
    return body.get("certification_verdict"), body["campaign_lifecycle"].get("certification_verdict")


def test_status_has_no_certification_without_the_contract_flag(v1):
    assert _verdicts(v1) == (None, None)


def test_running_campaign_with_the_flag_is_pending(v1):
    _certification_flag(v1)
    set_state(v1.provenance, "RUNNING")
    assert _verdicts(v1) == ("PENDING", "PENDING")


def test_closed_campaign_without_receipts_fails_with_the_real_verifier(v1):
    _certification_flag(v1)
    assert _verdicts(v1) == ("FAIL", "FAIL")


def test_malformed_certification_policy_fails_closed(v1):
    contract = json.loads(v1.provenance.contract.read_text(encoding="utf-8"))
    contract.setdefault("policy", {})["close_certification"] = "yes"
    write_json(v1.provenance.contract, contract)
    assert _verdicts(v1) == ("FAIL", "FAIL")


def test_verified_close_is_passed_through_as_pass(v1, monkeypatch):
    from m3m3.campaign import close_certification_v1
    _certification_flag(v1)
    monkeypatch.setattr(close_certification_v1, "verification_error", lambda *args, **kwargs: None)
    monkeypatch.setattr(close_certification_v1, "replay_result", lambda *args: ("MATCH", None))
    assert _verdicts(v1) == ("PASS", "PASS")
    body = v1.get(f"/api/v1/status?run_id={RUN}")[1]
    assert body["independent_replay"] == "MATCH"
    assert body["certification_summary"] == "verified at close; independent replay: MATCH"


def test_real_receipt_passes_and_an_altered_copy_does_not(proofs):
    """The verdict the app shows comes from status_fields; a tampered receipt never keeps PASS."""
    from m3m3.campaign import close_certification_v1 as cert
    paths, contract = proofs
    lifecycle = json.loads(paths.lifecycle.read_text(encoding="utf-8"))
    fields = cert.status_fields(paths.root, contract, lifecycle, ("solana",))
    assert fields["certification_verdict"] == "PASS" and "independent_replay" in fields
    altered = json.loads(json.dumps(lifecycle))
    altered["certification"]["verdict"] = "PASS "
    assert cert.status_fields(paths.root, contract, altered, ("solana",))["certification_verdict"] == "FAIL"
    final = paths.root / "reports/final-report.json"
    report = json.loads(final.read_text(encoding="utf-8"))
    report["certification"]["proofs"] = {}
    final.write_text(json.dumps(report), encoding="utf-8")
    failed = cert.status_fields(paths.root, contract, lifecycle, ("solana",))
    assert failed["certification_verdict"] == "FAIL" and failed["certification_cause"]


def test_real_adjudicated_coverage_passes_the_mobile_consistency_checks(unknown_coverage):
    """Coverage produced by the campaign code with liquidity adjudication on (B07) is all VALID."""
    from m3m3.mobile_api import v1_views
    assert unknown_coverage["status"] == "COMPLETE" and unknown_coverage["rows"]
    assert "liquidity_adjudication" in unknown_coverage
    rows = [v1_views._coverage_row(row, adjudicated=True) for row in unknown_coverage["rows"]]
    assert all(row["consistency"] == "VALID" for row in rows), [r["invalid_reasons"] for r in rows]
    exits = {reason for row in unknown_coverage["rows"] for reason in row["exit_reason_counts"]}
    assert "MIGRATION_OR_POOL_DISCOVERY_UNCERTAIN" in exits  # the adjudicated path was exercised
    damaged = json.loads(json.dumps(unknown_coverage["rows"][0]))
    damaged["original_exit_reason_counts"] = {"PRICE_CAPTURED": 1}
    assert "original_exit_reason_counts:SUM_MISMATCH" in v1_views._coverage_row(damaged)["invalid_reasons"]
    # Codex #12: in an adjudicated report, a row that lost its pre-adjudication counts is INVALID
    for broken in (None, "dropped"):
        row = json.loads(json.dumps(unknown_coverage["rows"][0]))
        if broken is None:
            row["original_exit_reason_counts"] = None
        else:
            row.pop("original_exit_reason_counts")
        assert "original_exit_reason_counts:MISSING" in v1_views._coverage_row(row, adjudicated=True)["invalid_reasons"]


def _matured_row(**changes):
    """One matured origin: entry and exit price captured, a measured pair (all identities hold)."""
    one = {"covered": 1, "unknown": 0, "fraction": 1.0}
    row = {"chain": "solana", "cohort": "admitted", "horizon_minutes": 5, "origins": 1, "matured": 1,
           "not_matured": 0, "known_outcome_coverage": dict(one), "price_coverage": dict(one),
           "economic_coverage": dict(one), "known_risk_outcomes": 0, "known_non_loss_outcomes": 0,
           "measured_return_pairs": 1, "exit_reason_counts": {"PRICE_CAPTURED": 1},
           "entry_reason_counts": {"PRICE_CAPTURED": 1}, "economic_reason_counts": {"PRICE_PAIR_CAPTURED": 1}}
    row.update(changes)
    return row


def test_a_measured_pair_without_captured_prices_is_invalid():
    """Codex #11: one HTTP_ERROR exit cannot carry a price pair, even when every sum and fraction agrees."""
    from m3m3.mobile_api import v1_views
    assert v1_views._coverage_row(_matured_row())["consistency"] == "VALID"
    zero = {"covered": 0, "unknown": 1, "fraction": 0.0}
    impossible = _matured_row(
        entry_reason_counts={"NO_POOL_AT_T": 1}, exit_reason_counts={"HTTP_ERROR": 1},
        known_outcome_coverage=dict(zero), price_coverage=dict(zero))
    result = v1_views._coverage_row(impossible)
    assert result["consistency"] == "INVALID"
    assert "measured_return_pairs:EXCEEDS_CAPTURED_EXITS" in result["invalid_reasons"]
    assert "economic_coverage:EXCEEDS_CAPTURED_ENTRIES" in result["invalid_reasons"]
    loss = _matured_row(measured_return_pairs=0, economic_reason_counts={"LIQUIDITY_LOSS_VERIFIED": 1})
    assert "economic_coverage:LOSS_EXCEEDS_VERIFIED_EXITS" in v1_views._coverage_row(loss)["invalid_reasons"]


@pytest.mark.parametrize("bad", [False, "bad"])
def test_zero_matured_needs_a_real_null_fraction(bad):
    """Codex #12: false or a string where the contract requires null is damage, not "no data"."""
    from m3m3.mobile_api import v1_views
    none = {"covered": 0, "unknown": 0, "fraction": None}
    row = _matured_row(origins=1, matured=0, not_matured=1, known_outcome_coverage=dict(none),
                       price_coverage=dict(none), economic_coverage={**none, "fraction": bad},
                       measured_return_pairs=0, exit_reason_counts={}, entry_reason_counts={},
                       economic_reason_counts={})
    assert v1_views._coverage_row({**row, "economic_coverage": dict(none)})["consistency"] == "VALID"
    assert "economic_coverage.fraction:NOT_A_NUMBER" in v1_views._coverage_row(row)["invalid_reasons"]


def test_zero_counts_in_reason_maps_are_invalid():
    """Codex #12: the producer only emits reasons that occurred; {"HTTP_ERROR": 0} is not its output."""
    from m3m3.mobile_api import v1_views
    row = _matured_row(exit_reason_counts={"PRICE_CAPTURED": 1, "HTTP_ERROR": 0})
    assert "exit_reason_counts:NOT_A_COUNT" in v1_views._coverage_row(row)["invalid_reasons"]


# ---- wallet view (not run-scoped; last collector snapshot only) ----

def test_wallet_route_needs_a_session_and_serves_the_snapshot(v1):
    from m3m3.wallet_view import collector_v1 as wv
    assert v1.request("GET", "/api/v1/wallet")[0] == 401
    status, body = v1.get("/api/v1/wallet")[:2]
    assert status == 200 and body == {"status": "UNAVAILABLE", "reason": "NOT_COLLECTED", "read_only": True, "watchlist": []}
    out = wv.default_output_dir(v1.provenance.repository_root)
    snapshot = {"schema": wv.SCHEMA, "collected_at_utc": "2026-12-17T08:00:00Z", "status": "COMPLETE",
                "sources": {"gmgn": "gmgn-cli, API key only (no private key)", "rpc_host": "rpc.example"},
                "calls": {"gmgn": 9, "rpc": 3}, "errors": [],
                "wallets": [{"address": "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU", "chain": "sol",
                             "source": "gmgn_key",
                             "total_value_usd": 85.92, "positions": [], "activity": [], "errors": []},
                            {"address": ADDR, "chain": "sol", "source": "watchlist",
                             "total_value_usd": 1.0, "positions": [], "activity": [], "errors": []}]}
    out.mkdir(parents=True)
    wv.write_snapshot(out, snapshot)
    status, body = v1.get("/api/v1/wallet")[:2]
    assert status == 200 and body["status"] == "AVAILABLE" and body["read_only"] is True
    # the key's wallet only: the watched one belongs to an account that has not added it
    assert [w["address"] for w in body["wallets"]] == ["7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"]
    assert body["history"] == {"7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU": [["2026-12-17T08:00:00Z", 85.92]]}
    # Adding an address does not reveal a snapshot (or history) collected before this account added it.
    assert _watch(v1, {"action": "add", "address": ADDR})[0] == 200
    body = v1.get("/api/v1/wallet")[1]
    assert [w["address"] for w in body["wallets"]] == ["7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"]
    assert ADDR not in body["history"]
    assert v1.request("POST", "/api/v1/wallet", token=None)[0] in (401, 405)


def test_wallet_route_ignores_run_selection(v1):
    assert v1.get("/api/v1/wallet")[0] == 200
    assert v1.get("/api/v1/wallet?run_id=whatever")[0] == 200


# ---- wallet watchlist (the only non-auth write: public addresses for the Wallet tab) ----

ADDR = "USxhdMQhkMoYC52vEK6giwuQeu2F5SWuXeqS3EeyidB"


def _watch(v1, body, token="session", **kw):
    token = v1.tokens()["access_token"] if token == "session" else token
    return v1.request("POST", "/api/v1/wallet/watchlist", body, token=token, **kw)


def test_watchlist_add_remove_and_get(v1):
    status, body = _watch(v1, {"action": "add", "address": ADDR})[:2]
    assert status == 200 and body == {"status": "OK", "watchlist": [ADDR]}
    assert _watch(v1, {"action": "add", "address": ADDR})[1]["watchlist"] == [ADDR]  # idempotent
    assert v1.get("/api/v1/wallet")[1]["watchlist"] == [ADDR]
    assert _watch(v1, {"action": "remove", "address": ADDR})[1]["watchlist"] == []


def test_watchlist_needs_a_session(v1):
    assert _watch(v1, {"action": "add", "address": ADDR}, token=None)[0] == 401
    assert _watch(v1, {"action": "add", "address": ADDR}, token="not-a-token")[0] == 401
    assert v1.get("/api/v1/wallet")[1]["watchlist"] == []


def _audit_events(v1):
    path = v1.state / "audit.jsonl"
    return [json.loads(line)["event"] for line in path.read_text().splitlines()] if path.exists() else []


@pytest.mark.parametrize("raw, headers, expected", [
    (b"{not json", {"Content-Type": "application/json"}, 401),
    (b"action=add", {"Content-Type": "text/plain"}, 401),
    (b"x" * 5000, {"Content-Type": "application/json"}, 401),
])
def test_body_problems_are_reported_only_after_authentication(v1, raw, headers, expected):
    """Codex #8: an unauthenticated body error goes through the IP limiter and the audit like any request."""
    before = _audit_events(v1).count("auth_rejected")
    assert v1.request("POST", "/api/v1/wallet/watchlist", raw=raw, headers=headers)[0] == expected
    assert _audit_events(v1).count("auth_rejected") == before + 1


def test_unauthenticated_body_errors_hit_the_ip_limiter(v1):
    statuses = [v1.request("POST", "/api/v1/wallet/watchlist", raw=b"{bad",
                           headers={"Content-Type": "application/json"})[0] for _ in range(80)]
    assert 429 in statuses and 400 not in statuses


def test_an_authenticated_body_error_is_audited(v1):
    token = v1.tokens()["access_token"]
    assert v1.request("POST", "/api/v1/wallet/watchlist", raw=b"{bad", token=token,
                      headers={"Content-Type": "application/json"})[0] == 400
    assert "wallet_watchlist_rejected" in _audit_events(v1)


def test_no_change_without_an_audit_record(v1, monkeypatch):
    """Codex #8: when the audit log cannot be written, the list is unchanged (no committed write + 503)."""
    token = v1.tokens()["access_token"]
    real = v1.auth.audit

    def failing(event, **kw):
        if event.startswith("wallet_watchlist_"):
            raise OSError("audit disk full")
        return real(event, **kw)
    monkeypatch.setattr(v1.auth, "audit", failing)
    assert _watch(v1, {"action": "add", "address": ADDR}, token=token)[0] == 503
    monkeypatch.setattr(v1.auth, "audit", real)
    assert v1.get("/api/v1/wallet")[1]["watchlist"] == []
    assert _watch(v1, {"action": "add", "address": ADDR}, token=token)[0] == 200
    events = _audit_events(v1)
    assert events.index("wallet_watchlist_add_requested") < events.index("wallet_watchlist_add")


def test_accounts_cannot_change_each_others_watchlist(v1):
    """Codex #3: a second account neither sees nor removes the first account's addresses."""
    from test_mobile_api_v1 import PASSWORD
    v1.auth.add_user("bob", PASSWORD)
    bob = v1.login(username="bob")[1]["access_token"]
    assert _watch(v1, {"action": "add", "address": ADDR})[1]["watchlist"] == [ADDR]
    assert v1.request("GET", "/api/v1/wallet", token=bob)[1]["watchlist"] == []
    assert _watch(v1, {"action": "remove", "address": ADDR}, token=bob)[1]["watchlist"] == []
    assert v1.get("/api/v1/wallet")[1]["watchlist"] == [ADDR]


@pytest.mark.parametrize("body, code", [
    ({"action": "add", "address": "0x" + "a" * 40}, "INVALID_ADDRESS"),
    ({"action": "add", "address": "5" * 88}, "INVALID_ADDRESS"),  # a 64-byte private key is never accepted
    ({"action": "add", "address": "word " * 12}, "INVALID_ADDRESS"),  # nor a seed phrase
    ({"action": "add", "address": 123}, "INVALID_ADDRESS"),
    ({"action": "swap", "address": ADDR}, "INVALID_ACTION"),
    ({"address": ADDR}, "INVALID_ACTION"),
])
def test_watchlist_rejects_anything_but_a_public_address(v1, body, code):
    status, response = _watch(v1, body)[:2]
    assert status == 400 and response["error"] == code
    assert v1.get("/api/v1/wallet")[1]["watchlist"] == []


def test_watchlist_is_bounded_and_needs_json(v1):
    from m3m3.events.solana_transaction_v1 import BASE58_ALPHABET
    from m3m3.wallet_view.watchlist_v1 import MAX_WATCHED

    def b58(raw):
        number, out = int.from_bytes(raw, "big"), ""
        while number:
            number, rest = divmod(number, 58)
            out = BASE58_ALPHABET[rest] + out
        return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + out
    for i in range(MAX_WATCHED):
        assert _watch(v1, {"action": "add", "address": b58(bytes([i + 1]) * 32)})[0] == 200
    status, body = _watch(v1, {"action": "add", "address": ADDR})[:2]
    assert status == 400 and body["error"] == "WATCHLIST_FULL"
    token = v1.tokens()["access_token"]
    assert v1.request("POST", "/api/v1/wallet/watchlist", raw=b"action=add", token=token,
                      headers={"Content-Type": "text/plain"})[0] == 415
    assert v1.request("POST", "/api/v1/wallet/watchlist", raw=b"x" * 5000, token=token,
                      headers={"Content-Type": "application/json"})[0] == 413
    assert v1.request("GET", "/api/v1/wallet/watchlist", token=token)[0] == 405


# ---- re-review (Codex, 2026-12-24) ------------------------------------------------------------------------

def test_deeply_nested_json_is_a_400_after_authentication(v1):
    """Re-review #8: nested JSON within 4 KiB is INVALID_JSON, never a 500 before auth."""
    raw = b"[" * 1500 + b"]" * 1500
    headers = {"Content-Type": "application/json"}
    assert v1.request("POST", "/api/v1/wallet/watchlist", raw=raw, headers=headers)[0] == 401
    token = v1.tokens()["access_token"]
    response = v1.request("POST", "/api/v1/wallet/watchlist", raw=raw, token=token, headers=headers)
    assert response[0] == 400 and response[1]["error"] == "INVALID_JSON"


def test_a_verified_loss_without_a_captured_entry_is_invalid():
    """Re-review #11: pairs plus economic verified losses must fit the captured entries."""
    from m3m3.mobile_api import v1_views
    row = _matured_row(entry_reason_counts={"NO_POOL_AT_T": 1}, exit_reason_counts={"LIQUIDITY_LOSS_VERIFIED": 1},
                       measured_return_pairs=0, economic_reason_counts={"LIQUIDITY_LOSS_VERIFIED": 1})
    assert "economic_coverage:EXCEEDS_CAPTURED_ENTRIES" in v1_views._coverage_row(row)["invalid_reasons"]


def test_a_missing_fraction_key_is_invalid():
    """Re-review #12: omission is not the producer's null."""
    from m3m3.mobile_api import v1_views
    none = {"covered": 0, "unknown": 0, "fraction": None}
    row = _matured_row(origins=1, matured=0, not_matured=1, known_outcome_coverage=dict(none),
                       price_coverage=dict(none), economic_coverage={"covered": 0, "unknown": 0},
                       measured_return_pairs=0, exit_reason_counts={}, entry_reason_counts={},
                       economic_reason_counts={})
    assert "economic_coverage.fraction:MISSING" in v1_views._coverage_row(row)["invalid_reasons"]


def test_a_row_with_adjudication_detail_needs_its_original_counts():
    """Re-review #12: removing the report-level adjudication list does not lift the requirement."""
    from m3m3.mobile_api import v1_views
    row = _matured_row(liquidity_by_universe={"admitted": {}})
    assert "original_exit_reason_counts:MISSING" in v1_views._coverage_row(row)["invalid_reasons"]


# ---- third review (Codex, 2026-12-24) ---------------------------------------------------------------------

@pytest.mark.parametrize("marker", ["independent_verification", "uncertain_with_valid_entry_total_loss_scenario"])
def test_any_adjudication_only_field_requires_the_original_counts(marker):
    """Third review #12: a row keeping any adjudication-only field must keep its original counts."""
    from m3m3.mobile_api import v1_views
    row = _matured_row(**{marker: "x"})
    assert "original_exit_reason_counts:MISSING" in v1_views._coverage_row(row)["invalid_reasons"]


def test_a_hard_linked_report_is_not_served(v1, tmp_path):
    """Third review #5: another campaign's report hard-linked in is read as absent."""
    other = tmp_path / "other-coverage.json"
    other.write_text(json.dumps({"status": "COMPLETE", "rows": [_coverage_row("solana")]}), encoding="utf-8")
    reports = v1.provenance.root / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    target = reports / "reference-coverage.json"
    if target.exists():
        target.unlink()
    try:
        os.link(other, target)
    except OSError:
        pytest.skip("hard links unavailable")
    assert v1.get("/api/v1/reference-coverage")[1]["status"] == "UNAVAILABLE"
