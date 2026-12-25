"""Regenerate the Android app's API fixtures (apps/mobile/__tests__/fixtures/{v1,legacy}).

Builds synthetic V1 provenance campaigns in a temporary directory with the test builders
(tests/unit/test_dashboard_provenance_v1.py), serves them through the real mobile API server
(auth, run_id validation, limits, path sanitizer) and saves each route's response body.
Nothing outside the temporary directory is read or written, and no operational data is used.

    python scripts/mobile/generate_v1_fixtures.py [--out apps/mobile/__tests__/fixtures]

Hand-crafted pieces (not produced by a builder) are listed in each case's `_meta.json`
under `synthetic_parts`.
"""
from __future__ import annotations

import argparse
import contextlib
import copy
from collections import Counter
from datetime import datetime, timezone
import http.client
import os
import sqlite3
import json
from pathlib import Path
import sys
import tempfile
import threading
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests/unit")]

from m3m3.campaign import close_certification_v1  # noqa: E402
from m3m3.dashboard.admission_profiles_v1 import profile_digest  # noqa: E402
from m3m3.dashboard.fixture_v1 import FixtureReadModelV1  # noqa: E402
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1  # noqa: E402
from m3m3.mobile_api.auth import AuthService, state_dir_for  # noqa: E402
from m3m3.mobile_api.sanitize import PathSanitizer  # noqa: E402
from m3m3.mobile_api.server import make_server  # noqa: E402
import test_dashboard_provenance_v1 as builders  # noqa: E402

PASSWORD = "fixture-password-123"
ROUTES = {
    "capabilities": "/api/v1/capabilities", "runs": "/api/v1/runs", "status": "/api/v1/status",
    "readiness": "/api/v1/readiness", "providers": "/api/v1/providers", "activity": "/api/v1/activity",
    "tokens": "/api/v1/tokens", "admissions": "/api/v1/admissions",
    "admissions-curve": "/api/v1/admissions?state=curve&limit=5",
    "candidate-register": "/api/v1/candidate-register", "outcome-reference": "/api/v1/outcome-reference",
    "cycle-profile": "/api/v1/cycle-profile", "admission-profile": "/api/v1/admission-profile",
    "reference-coverage": "/api/v1/reference-coverage", "replay-evidence": "/api/v1/replay-evidence",
    "wallet": "/api/v1/wallet",
}


def _fixture(function):
    return getattr(function, "__wrapped__", None) or function._get_wrapped_function()


def _write(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def _profile() -> dict:
    filters = [
        {"field": "liquidity_usd", "enabled": True, "min": 3000, "max": None, "missing_policy": "pending",
         "pending_ttl_seconds": 600},
        {"field": "pool_age_seconds", "enabled": True, "min": 60, "max": 86400, "missing_policy": "reject"},
    ]
    return {
        "schema_version": "m3m3-admission-profile/v0", "name": "synthetic-solana", "version": 3,
        "created_by": "fixture", "parent_digest": None,
        "chains": {"solana": {"filters": filters, "stale_max_age_seconds": 120, "launch_curve_policy": "include"}},
    }


# Reason codes of campaign/reference_coverage_v1.py and campaign/liquidity_loss_v1.py.
LOSS = "LIQUIDITY_LOSS_VERIFIED"
ALTERNATIVE = "ZERO_LIQUIDITY_ALTERNATIVE_POOL_FOUND"


def coverage_row(chain: str, cohort: str, horizon: int, cases: list[tuple], not_matured: int) -> dict:
    """One reference-coverage row aggregated from individual matured tokens, as the campaign does.

    Each case is (entry_reason, entry_price, exit_reason, exit_price) for one matured origin. The
    counting mirrors campaign/reference_coverage_v1.py:coverage_metrics, so every identity holds
    (one entry, one exit and one economic reason per matured origin; nothing is subtracted).
    """
    exits, entries, economics = Counter(), Counter(), Counter()
    for entry, entry_price, exit_reason, exit_price in cases:
        entries[entry] += 1
        exits[exit_reason] += 1
        verified_exit = exit_price is not None or exit_reason == LOSS
        if exit_reason == ALTERNATIVE or not verified_exit:
            economics[exit_reason] += 1
        elif entry_price is None:
            economics[f"ENTRY_{entry}"] += 1
        else:
            economics["PRICE_PAIR_CAPTURED" if exit_price is not None else LOSS] += 1
    matured = len(cases)

    def metric(count):
        return {"covered": count, "unknown": matured - count, "fraction": count / matured if matured else None}

    return {
        "chain": chain, "cohort": cohort, "horizon_minutes": horizon, "origins": matured + not_matured,
        "matured": matured, "not_matured": not_matured,
        "known_outcome_coverage": metric(exits["PRICE_CAPTURED"] + exits[LOSS] + exits[ALTERNATIVE]),
        "known_risk_outcomes": exits[LOSS], "known_non_loss_outcomes": exits[ALTERNATIVE],
        "price_coverage": metric(exits["PRICE_CAPTURED"]),
        "economic_coverage": metric(economics["PRICE_PAIR_CAPTURED"] + economics[LOSS]),
        "measured_return_pairs": economics["PRICE_PAIR_CAPTURED"],
        "exit_reason_counts": dict(exits), "entry_reason_counts": dict(entries),
        "economic_reason_counts": dict(economics),
    }


PAIR = ("PRICE_CAPTURED", 1.0, "PRICE_CAPTURED", 1.2)        # entry and exit price: a measured return pair
EXIT_ONLY = ("NO_POOL_AT_T", None, "PRICE_CAPTURED", 0.8)  # exit price without entry: price, not economic
LOSS_WITH_ENTRY = ("PRICE_CAPTURED", 1.0, LOSS, None)          # verified loss with entry: known and economic
ALT = ("PRICE_CAPTURED", 1.0, ALTERNATIVE, None)               # funded alternative pool: known, never economic
UNKNOWN = ("PRICE_CAPTURED", 1.0, "HTTP_ERROR", None)          # nothing captured at the exit


def _coverage() -> dict:
    rows = [
        coverage_row("solana", "admitted", 5, [PAIR] * 33 + [EXIT_ONLY] * 3 + [LOSS_WITH_ENTRY] + [ALT] * 1 + [UNKNOWN] * 2, 1),
        coverage_row("solana", "admitted", 60, [PAIR] * 14 + [EXIT_ONLY] * 3 + [LOSS_WITH_ENTRY] + [ALT] * 2 + [UNKNOWN] * 10, 1),
        # nothing matured yet: empty breakdowns and null fractions, never negative counts
        coverage_row("solana", "sampled_non_admitted", 5, [], 1),
        coverage_row("robinhood", "admitted", 5, [("POINT_NOT_REGISTERED", None, "POINT_NOT_REGISTERED", None)] * 3, 0),
    ]
    return {"status": "COMPLETE", "cutoff_utc": builders.END, "rows": rows}


def _invalid_coverage() -> dict:
    """Deliberately broken rows, to prove they are marked INVALID (values null, never zeroed)."""
    report = _coverage()
    negative = copy.deepcopy(report["rows"][2])
    negative["cohort"] = "invalid_negative"
    negative["entry_reason_counts"] = {"PRICE_CAPTURED": -1, "NO_POOL_AT_T": 1}
    mismatch = copy.deepcopy(report["rows"][0])
    mismatch["cohort"] = "invalid_sum"
    mismatch["price_coverage"]["unknown"] += 1
    mismatch["exit_reason_counts"] = {"PRICE_CAPTURED": 36}
    report["rows"] = [report["rows"][0], negative, mismatch]
    return report


def _age_files(root: Path) -> None:
    """Make every file as old as the campaign end, so closed runs are classified CLOSED, not recent."""
    moment = datetime.strptime(builders.END, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp()
    for path in sorted(root.rglob("*"), reverse=True):
        os.utime(path, (moment, moment))


def _richer_register(paths) -> list[str]:
    """Add tokens to the candidate register so unique-token funnels and primary reasons are populated."""
    rows = [("d1", "discovery", "TokenA", "FORWARDED", None), ("d2", "discovery", "TokenB", "FORWARDED", None),
            ("d3", "discovery", "TokenC", "DISCARDED", "CANDIDATE_CAP"),
            ("a1", "acquisition", "TokenA", "SELECTED", None), ("a2", "acquisition", "TokenB", "SELECTED", None),
            ("m1", "admission", "TokenA", "ADMITTED", "RULES_SATISFIED"),
            ("m2", "admission", "TokenB", "FILTERED", "LIQUIDITY_BELOW_MIN"),
            ("m3", "admission", "TokenB", "FILTERED", "POOL_AGE_BELOW_MIN")]
    with sqlite3.connect(paths.root / builders.REGISTER_FILENAME) as db:
        db.executemany("""INSERT INTO candidate_events
            (event_id,stage,cycle,chain,token,source,recorded_at,decision,reason,payload_json)
            VALUES (?,?,'cycle','solana',?,'source',?,?,?,'{}')""",
                       [(e, stage, token, builders.T0, decision, reason) for e, stage, token, decision, reason in rows])
    return ["candidate-register: 8 extra token events (FILTERED reasons LIQUIDITY_BELOW_MIN, POOL_AGE_BELOW_MIN)"]


def build_case(root: Path, name: str):
    paths = _fixture(builders.provenance)(root)
    contract = json.loads(paths.contract.read_text(encoding="utf-8"))
    parts: list[str] = []
    profile = _profile()
    contract["chains"] = ["solana"]
    contract["admission_profiles"] = {"solana": {"chain": "solana", "digest": profile_digest(profile), "profile": profile}}
    parts.append("contract.admission_profiles")
    builders.write_json(paths.contract, contract)
    parts += _richer_register(paths)
    if name.startswith("v1-cert-"):
        contract.setdefault("policy", {})["close_certification"] = True
        builders.write_json(paths.contract, contract)
        parts.append("contract.policy.close_certification=true")
    if name in ("v1-running", "v1-cert-pending"):
        builders.set_state(paths, "RUNNING")
        parts.append("lifecycle=RUNNING")
        return paths, parts
    builders.write_json(paths.root / "reports/finalization.json", {
        "finalization_status": "COMPLETE", "admission_closed": True,
    })
    parts.append("reports/finalization.json")
    if name == "v1-closed-replay-error":
        builders.write_json(paths.root / "reports/replay.json", {
            "campaign_id": builders.RUN, "status": "ERROR", "chains": {"solana": {"status": "MATCH"}},
        })
        parts.append("reports/replay.json global=ERROR solana=MATCH")
        builders.write_json(paths.root / "reports/reference-coverage.json", {"status": "INCOMPLETE", "reason": "REFERENCE_WORKER_INCOMPLETE"})
    else:
        builders.write_json(paths.root / "reports/replay.json", {
            "campaign_id": builders.RUN, "status": "MATCH", "chains": {"solana": {"status": "MATCH"}},
        })
        parts.append("reports/replay.json MATCH")
        if name == "v1-coverage-invalid":
            builders.write_json(paths.root / "reports/reference-coverage.json", _invalid_coverage())
            parts.append("reports/reference-coverage.json (deliberately invalid rows: negative count, sum mismatch)")
        else:
            builders.write_json(paths.root / "reports/reference-coverage.json", _coverage())
            parts.append("reports/reference-coverage.json (aggregated from individual synthetic tokens)")
    _age_files(root)
    return paths, parts


class Api:
    def __init__(self, directory: Path, model) -> None:
        self.auth = AuthService(state_dir_for(directory), scrypt_n=2 ** 10)
        self.auth.add_user("fixture", PASSWORD)
        self.server = make_server(model, self.auth, "127.0.0.1", 0, sanitizer=PathSanitizer([directory]))
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.token = self.request("POST", "/api/v1/auth/login", {"username": "fixture", "password": PASSWORD})[1]["access_token"]

    def request(self, method, path, body=None, auth=True):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=10)
        headers = {"Authorization": f"Bearer {self.token}"} if auth and getattr(self, "token", None) else {}
        raw = None
        if body is not None:
            raw = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        connection.request(method, path, body=raw, headers=headers)
        response = connection.getresponse()
        data = json.loads(response.read())
        connection.close()
        return response.status, data

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def dump(api: Api, out: Path, meta: dict, run_id: str | None = None) -> dict:
    statuses = {}
    suffix = f"{'&' if '?' in '{}' else '?'}run_id={run_id}" if run_id else ""
    for key, route in ROUTES.items():
        path = route + (("&" if "?" in route else "?") + f"run_id={run_id}" if run_id and key != "capabilities" and key != "runs" else "")
        status, body = api.request("GET", path, auth=key != "capabilities")
        statuses[key] = status
        _write(out / f"{key}.json", body)
        if key == "tokens" and status == 200 and body.get("tokens"):
            token_id = body["tokens"][0]["id"]
            detail_path = f"/api/v1/tokens/{token_id}" + (f"?run_id={run_id}" if run_id else "")
            code, detail = api.request("GET", detail_path)
            statuses["token-detail"] = code
            _write(out / "token-detail.json", detail)
    _write(out / "_meta.json", {**meta, "http_status": statuses})
    return statuses


def edge_case(source: Path, out: Path) -> None:
    """Derive unknown extra fields and nulls from the closed V1 case (hand-crafted, synthetic)."""
    for file in source.glob("*.json"):
        if file.name == "_meta.json":
            continue
        value = json.loads(file.read_text(encoding="utf-8"))
        if isinstance(value, dict):
            value["x_future_field"] = {"added_by": "future server", "list": [1, 2, 3]}
            for key in ("admissions", "tokens", "providers", "events"):
                for row in value.get(key) or []:
                    if isinstance(row, dict):
                        row["x_future_field"] = "ignored"
            if file.name == "admissions.json":
                for index, row in enumerate(value.get("admissions") or []):
                    if index == 0:
                        for key in ("fdv_usd", "market_cap_usd", "main_pool_liquidity_usd", "pool_age_seconds",
                                    "fdv_basis", "market_cap_basis", "pool_address", "source_observed_at"):
                            row[key] = None
            if file.name == "status.json":
                value["components"] = (value.get("components") or []) + [
                    {"name": "future_component", "status": "RUNNING", "display_status": "RUNNING", "failures": None, "lag": None}]
                value["counts"] = {key: None for key in (value.get("counts") or {})}
                value["counts_availability"] = {key: "UNAVAILABLE" for key in value["counts"]}
            if file.name == "token-detail.json":
                value.setdefault("component_panels", {})["future_signal"] = {
                    "status": "AVAILABLE", "score": 0.5, "coverage": None, "freshness": None, "provider": None}
        _write(out / file.name, value)
    _write(out / "_meta.json", {
        "synthetic": True, "derived_from": source.name,
        "synthetic_parts": ["x_future_field on payloads and rows", "null market values on the first admission",
                            "all status counts null (UNAVAILABLE)", "extra component future_component and panel future_signal"],
    })


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(ROOT / "apps/mobile/__tests__/fixtures"))
    out = Path(parser.parse_args().out)
    cases = ("v1-closed-replay-error", "v1-closed-replay-match", "v1-running", "v1-coverage-invalid",
             "v1-cert-pending", "v1-cert-fail", "v1-cert-pass")
    for case in cases:
        with tempfile.TemporaryDirectory() as directory, contextlib.ExitStack() as stack:
            root = Path(directory)
            paths, parts = build_case(root / "repo", case)
            if case == "v1-cert-pass":
                # A real PASS needs a full certified close (see tests/unit/test_close_certification_v1.py and
                # test_mobile_api_v1_provenance.py, which use the real verifier). Here only the display is needed.
                stack.enter_context(mock.patch.object(close_certification_v1, "verification_error",
                                                      lambda *args, **kwargs: None))
                stack.enter_context(mock.patch.object(close_certification_v1, "replay_result",
                                                      lambda *args: ("MATCH", None)))
                parts.append("close_certification_v1 verification forced to pass and independent replay to MATCH "
                             "while serving (display fixture only)")
            elif case == "v1-cert-fail":
                parts.append("closed without certification receipts: the real verifier returns FAIL")
            api = Api(root / "mobile", DashboardReadModelV1(paths.repository_root))
            try:
                dump(api, out / "v1" / case, {
                    "synthetic": True, "builder": "tests/unit/test_dashboard_provenance_v1.py::provenance",
                    "run_id": builders.RUN, "synthetic_parts": parts,
                }, run_id=builders.RUN)
            finally:
                api.close()
    edge_case(out / "v1" / "v1-closed-replay-error", out / "v1" / "v1-edge-unknown-and-nulls")
    wallet_cases(out / "wallet")
    with tempfile.TemporaryDirectory() as directory:
        api = Api(Path(directory), FixtureReadModelV1())
        try:
            dump(api, out / "legacy" / "fixture-v1", {
                "synthetic": True, "source": "src/m3m3/dashboard/fixture_v1.json via FixtureReadModelV1",
                "synthetic_parts": ["entire legacy fixture"],
            })
        finally:
            api.close()


def wallet_cases(out: Path) -> None:
    """The wallet route over snapshots written by the real collector with fake GMGN/RPC (synthetic)."""
    import test_wallet_view_v1 as wallet_tests
    from m3m3.wallet_view import collector_v1 as wv
    from types import SimpleNamespace

    def limited(args):
        return SimpleNamespace(payload={}, stdout="", stderr="HTTP 429 Too Many Requests", returncode=1)

    cases = {
        "complete": (wallet_tests.FakeGMGN(), [(wallet_tests.MINT, "27000")], 3),
        "partial": (wallet_tests.FakeGMGN({"portfolio stats": limited}),
                    [(wallet_tests.MINT, "27000"), (wallet_tests.MINT2, "1")], 1),
    }
    for name, (gmgn, accounts, runs) in cases.items():
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for _ in range(runs):
                rpc = wv.SolanaRpcReader("https://rpc.example", opener=wallet_tests.rpc_opener(accounts))
                wv.collect(root, wv.default_output_dir(root), gmgn_client=gmgn, rpc=rpc,
                           run_index=wallet_tests.IDLE, sleep=lambda s: None)
            api = Api(root / "mobile", DashboardReadModelV1(root))
            try:
                status, body = api.request("GET", "/api/v1/wallet")
            finally:
                api.close()
            _write(out / f"{name}.json", body)
    _write(out / "_meta.json", {
        "synthetic": True, "source": "wallet_view.collector_v1 with tests/unit/test_wallet_view_v1.py fakes",
        "synthetic_parts": ["GMGN and RPC responses", "partial: GMGN rate limit on portfolio stats, one unpriced token"],
    })


if __name__ == "__main__":
    main()
