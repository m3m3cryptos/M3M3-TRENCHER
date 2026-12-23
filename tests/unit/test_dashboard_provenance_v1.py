from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
import json
import os
import sqlite3
from threading import Thread
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from m3m3.campaign.admission_market_v1 import BASES
from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME, SCHEMA as REGISTER_SCHEMA
from m3m3.campaign.curve_supply_v1 import VALUATION_BASIS
from m3m3.campaign import discard_sample_v1 as sample
from m3m3.campaign.outcome_reference_v1 import SAMPLE_SCHEMA, SCHEMA as REFERENCE_SCHEMA
from m3m3.dashboard import read_model_v1 as dashboard
from m3m3.dashboard.server import create_handler
from m3m3.decision.evidence_provenance_contract_v1 import (
    EVIDENCE_PROVENANCE_KEY, EVIDENCE_PROVENANCE_VERSION_V1,
)
from m3m3.storage.decision_intake_admission_v1 import SCHEMA as BRIDGE_SCHEMA
from m3m3.storage.evidence_provenance_v1 import _SCHEMA as JOURNAL_SCHEMA
from m3m3.storage.evidence_provenance_comparison_v1 import evidence_journal_path_v1
from m3m3.storage.shadow_decision_runtime_state_v1 import SCHEMA_SQL as RUNTIME_SCHEMA
from test_dashboard_campaign_feed_v1 import (
    EVIDENCE_SCHEMA, FUSED_SCHEMA_SQL, GECKO_SCHEMA_SQL, LEDGER_SCHEMA, OUTCOME_SCHEMA, RUN,
    SHADOW_SCHEMA_SQL, T0, campaign, insert_ledger, ledger, store,
)


SOLANA_ADDRESS = "Abcd111111111111111111111111111111Wxyz"
ROBINHOOD_ADDRESS = "0x1234567890123456789012345678901234567890"
END = "2026-11-24T12:06:00.000000Z"
LATER = "2026-11-24T13:00:00.000000Z"


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def set_state(paths, state):
    write_json(paths.lifecycle, {"state": state, "updated_at_utc": END})


def insert_admission(db, sequence, token, at, facts, state="ADMITTED", **venue):
    payload = {"network": "mainnet", "market_snapshot_id": f"snapshot-{sequence}",
               "verdict": {"state": state, "reason": "RULES_SATISFIED", "market_facts": facts, **venue}}
    db.execute("INSERT INTO decision_intake_admission_v1 VALUES (?,'FUSED_SNAPSHOTS',?,?,?,?,?,?)",
               (sequence, f"source-{sequence}", sequence, token, at, at, json.dumps(payload)))


@pytest.fixture
def provenance(tmp_path):
    paths = campaign(tmp_path)
    contract = json.loads(paths.contract.read_text(encoding="utf-8"))
    write_json(paths.contract, {
        **contract, EVIDENCE_PROVENANCE_KEY: EVIDENCE_PROVENANCE_VERSION_V1,
        "roots": {"intake": {"solana": "X:/original-repository/intake"}},
        "created_at_utc": T0, "planned_duration_seconds": 7200,
    })
    set_state(paths, "CLOSED")
    write_json(paths.root / "reports/stop-seal.json", {"cutoff_utc": END})
    write_json(paths.root / "reports/final-report.json", {"candidate_register": {
        "status": "COMPLETE", "sync_complete": True, "dropped_writes": 0, "receipt_errors": [],
    }})
    profile = paths.root / "reports/cycle-profile.jsonl"
    profile.write_text('{"kind":"cycle","seq":7,"stages":{"acquire":0.5}}\n'
                       '{"kind":"checkpoint","seq":8,"outcome":"ok"}\n', encoding="utf-8")
    warning = paths.intake_root("robinhood") / "telemetry/warnings.jsonl"
    warning.parent.mkdir(parents=True)
    warning.write_text('{"reason":"sample","api_key":"example-secret"}\n', encoding="utf-8")

    feature = paths.feature_root / "feature-evidence.sqlite3"
    with store(feature, EVIDENCE_SCHEMA):
        pass
    with store(paths.market_db, FUSED_SCHEMA_SQL + GECKO_SCHEMA_SQL + SHADOW_SCHEMA_SQL) as db:
        db.execute("""INSERT INTO market_provider_health_v1 VALUES
                   ('gecko_dex','v1','AVAILABLE',0,0,0,0,0,0,0,NULL,NULL,?)""", (T0,))
    for chain, token in (("solana", SOLANA_ADDRESS), ("robinhood", ROBINHOOD_ADDRESS)):
        with store(ledger(paths, chain), LEDGER_SCHEMA) as db:
            insert_ledger(db, chain, [(1, token, T0, "WATCH")])
        with store(paths.runtime_root(chain) / "state/runtime.sqlite3", RUNTIME_SCHEMA):
            pass
        outcome = paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3"
        with store(outcome, OUTCOME_SCHEMA) as db:
            db.execute("""INSERT INTO outcome_observation_task_v1 VALUES
                ('task','l','e',?,'mainnet',?,300,?,'policy','RECORDED',1,'current',NULL,?,?,'v1')""",
                       (chain, token, T0, T0, T0))
            db.execute("""INSERT INTO outcome_observation_v1 VALUES
                (1,'current','l','e',?,'mainnet',?,300,'WATCH','ALLOW','PARTIAL',NULL,NULL,?,?,
                 'hash','{}','m3m3-outcome-observation/v1')""", (chain, token, T0, T0))
        with store(paths.intake_root(chain) / "bridge-state.sqlite3", BRIDGE_SCHEMA) as db:
            facts = {} if chain == "robinhood" else {
                name: {"value": value, "basis": BASES[name], "pool_address": "MainPool",
                       "source_observed_at": T0}
                for name, value in (("liquidity_usd", 3000), ("market_cap_usd", 7500),
                                    ("fdv_usd", 9000), ("pool_age_seconds", 120))
            }
            insert_admission(db, 1, token, T0, facts)
            if chain == "solana":
                insert_admission(db, 2, "filtered", T0, facts, "FILTERED")
                insert_admission(db, 3, "pending", T0, facts, "PENDING")
                insert_admission(db, 4, "AdmittedWithoutDecision", END, facts)
            insert_admission(db, 5, token, END, {**facts, "fdv_usd": {"value": 9500}},
                             launch_curve_policy="include", venue_class="launch_curve", venue="pump-fun",
                             venue_observation_id="curve-observation")

    for owner in (paths.market_db, feature, *(paths.intake_root(chain) / "bridge-state.sqlite3"
                                              for chain in ("solana", "robinhood"))):
        with store(evidence_journal_path_v1(owner, strict=True), ";".join(JOURNAL_SCHEMA) + ";") as db:
            db.execute("INSERT INTO ep_v1_entry VALUES (1,'history','entry',NULL,NULL,'{}','prev','head')")

    with store(paths.root / REGISTER_FILENAME, REGISTER_SCHEMA) as db:
        db.executemany("""INSERT INTO candidate_events
            (event_id,stage,cycle,chain,source,recorded_at,decision,reason,payload_json)
            VALUES (? ,?,'cycle',?,'source',?,?,?,'{}')""", [
            ("one", "discovery", "sol", T0, "FORWARDED", None),
            ("two", "discovery", "sol", T0, "DISCARDED", "CANDIDATE_CAP"),
            ("three", "acquisition", "solana", T0, "SELECTED", None),
            ("four", "admission", "solana", T0, "ADMITTED", "RULES_SATISFIED"),
            ("five", "admission", "solana", T0, "PENDING", "PENDING"),
            ("six", "admission", "robinhood", LATER, "FILTERED", "BELOW_MIN"),
        ])

    with store(paths.root / "outcome-reference.sqlite3", REFERENCE_SCHEMA) as db:
        for token in ("pair", "no_exit", "no_entry", "not_elapsed"):
            db.executemany("INSERT INTO points VALUES ('admitted',?,?,?,?)", [
                (token, "entry", T0, T0), (token, "exit_300", LATER if token == "not_elapsed" else END, LATER),
            ])
        db.executemany("INSERT INTO marks VALUES ('admitted',?,?,?,NULL,?,NULL,NULL,?)", [
            ("pair", "entry", "AVAILABLE", 1, T0), ("pair", "exit_300", "AVAILABLE", 2, END),
            ("no_exit", "entry", "AVAILABLE", 1, T0),
            ("no_exit", "exit_300", "HTTP_ERROR", None, END),
            ("no_entry", "entry", "NO_POOL_AT_T", None, T0),
        ])
    return paths


def test_v1_dashboard_views(provenance):
    model = dashboard.DashboardReadModelV1(provenance.repository_root)
    assert [row["run_id"] for row in model.runs()["runs"]] == [RUN]
    run = model.select_run(RUN)
    assert run.status()["campaign_lifecycle"]["state"] == "CLOSED"
    assert run.status()["counts"]["decisions"] == 2
    assert run.status()["counts"]["pending"] == 0
    assert run.status()["evidence_provenance"]["journal_heads"]["bridge_robinhood"] == {
        "sequence": 1, "digest": "head",
    }
    assert run.decisions()["reason_sample_size"] == 2
    assert run.providers()["providers"][0]["provider_name"] == "gecko_dex"
    assert run.outcomes()["horizons"]["300"]["counts"] == {"PARTIAL": 2}
    assert run.tokens()["count"] == 2
    assert run.token(f"solana:mainnet:{SOLANA_ADDRESS}")["admission_market"]["fdv_usd"] == 9000
    assert run.token(f"robinhood:mainnet:{ROBINHOOD_ADDRESS}")["admission_market"]["main_pool_liquidity_usd"] is None

    with ThreadingHTTPServer(("127.0.0.1", 0), create_handler(model)) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()

        def get(endpoint):
            with urlopen(f"http://127.0.0.1:{server.server_port}/api/v1/{endpoint}", timeout=5) as response:
                payload = json.load(response)
                assert response.status == 200 and payload["run_id"] == RUN
                return payload

        try:
            page = get("admissions?limit=1&chain=solana")
            assert page["has_more"]
            token, = page["admissions"]
            assert token["token"] == dashboard.abbreviate_address("solana", SOLANA_ADDRESS)
            assert (token["launch_curve_policy"], token["venue_class"], token["venue"], token["venue_observation_id"]) == (
                "include", "launch_curve", "pump-fun", "curve-observation",
            )
            assert token["fdv_usd"] == 9500
            assert token["market_state"] == "launch_curve"
            assert token["fdv_supply_observed_at_utc"] is None
            assert token["market_cap_usd"] == 7500
            assert token["market_cap_basis"] == BASES["market_cap_usd"]
            assert token["pool_age_seconds"] == 120
            assert token["main_pool_liquidity_usd"] == 3000
            assert (token["pool_address"], token["source_observed_at"]) == ("MainPool", T0)
            page = get("admissions?limit=1&offset=1&chain=solana")
            assert not page["has_more"] and page["admissions"][0]["address"] == "AdmittedWithoutDecision"
            page = get("admissions?limit=1&chain=solana&state=unknown")
            assert not page["has_more"] and page["admissions"][0]["address"] == "AdmittedWithoutDecision"
            assert not get("admissions?chain=solana&state=dex")["admissions"]
            with pytest.raises(HTTPError) as invalid:
                get("admissions?state=invalid")
            assert invalid.value.code == 400
            assert json.load(invalid.value)["error"] == "INVALID_STATE"

            register = get("candidate-register")
            assert (register["status"], register["dropped_writes"]) == ("COMPLETE", 0)
            assert set(register["chains"]) == {"solana", "robinhood"}
            assert register["chains"]["solana"] == {
                "discovered": 2, "candidates": 1, "admitted": 1, "discarded_by_reason": {"CANDIDATE_CAP": 1},
                "unique_tokens": {"discovered": 0, "candidates": 0, "admitted": 0,
                                  "admitted_by_state": {}, "discarded_by_primary_reason": {}},
            }
            assert register["hours"]["2026-11-24T13:00:00Z"]["robinhood"]["discarded_by_reason"] == {"BELOW_MIN": 1}
            receipt = provenance.root / "candidate-register.drops/123-fixture.json"
            write_json(receipt, {"dropped_writes": 2})
            register = get("candidate-register")
            assert (register["status"], register["dropped_writes"]) == ("INCOMPLETE", 2)

            coverage = get("outcome-reference")
            assert coverage["as_of_utc"] == END
            assert coverage["horizons"]["300"]["admitted"] == {
                "eligible": 3, "evaluable": 1,
                "missing_by_cause": {"ENTRY_NO_POOL_AT_T": 1, "EXIT_HTTP_ERROR": 1},
            }
            assert coverage["horizons"]["300"]["decided"]["eligible"] == 0
            assert coverage["horizons"]["600"]["admitted"]["eligible"] == 0
            assert "sampled_non_admitted" not in coverage["horizons"]["300"]
            assert "discard_sample" not in coverage
            profile = get("cycle-profile")
            assert [profile[kind]["seq"] for kind in ("cycle", "checkpoint")] == [7, 8]
            assert "intake-robinhood" in {row["name"] for row in get("logs")["services"]}
            assert "[REDACTED]" in get("logs?service=intake-robinhood")["lines"][0]
        finally:
            server.shutdown()
            thread.join()


def test_admission_valuation_and_first_solana_admission_hours(provenance, monkeypatch):
    bridge = provenance.intake_root("solana") / "bridge-state.sqlite3"
    supply = {"observed_at_utc": T0, "available_at_utc": END}
    gmgn_basis = "GMGN launch curve price × reported total supply"
    with closing(sqlite3.connect(bridge)) as db, db:
        db.execute("DELETE FROM decision_intake_admission_v1")
        insert_admission(db, 1, SOLANA_ADDRESS, T0, {"fdv_usd": {
            "value": 9500, "basis": VALUATION_BASIS, "supply": supply,
        }}, market_state="launch_curve", venue="pump-fun")
        insert_admission(db, 2, "GMGNCurve", END, {"fdv_usd": {
            "value": 10000, "basis": gmgn_basis,
        }}, market_state="launch_curve", venue="pump-fun")
        provider = {"fdv_usd": {"value": 21000, "basis": BASES["fdv_usd"]},
                    "liquidity_usd": {"venue": "raydium"}}
        insert_admission(db, 3, SOLANA_ADDRESS, LATER, provider)
        insert_admission(db, 4, "DexAtBoundary", LATER, provider)
        insert_admission(db, 5, "AdmittedInDrain", "2026-11-24T14:00:00.000000Z", provider)

    run = dashboard.DashboardReadModelV1(provenance.repository_root, RUN)
    dex = run.admissions(chain="solana", state="dex")
    assert {row["address"] for row in dex["admissions"]} == {SOLANA_ADDRESS, "DexAtBoundary", "AdmittedInDrain"}
    assert all(row["venue"] == "raydium" and row["fdv_basis"] == BASES["fdv_usd"] for row in dex["admissions"])
    curve, = run.admissions(chain="solana", state="launch_curve")["admissions"]
    assert (curve["address"], curve["fdv_basis"], curve["fdv_supply_observed_at_utc"]) == ("GMGNCurve", gmgn_basis, None)
    # Show the original curve receipt with supply while it is the latest
    # admitted receipt for its mint.
    with closing(sqlite3.connect(bridge)) as db, db:
        db.execute("DELETE FROM decision_intake_admission_v1 WHERE sequence=3")
    rows = {r["address"]: r for r in run.admissions(chain="solana", state="launch_curve")["admissions"]}
    assert (rows[SOLANA_ADDRESS]["fdv_usd"], rows[SOLANA_ADDRESS]["fdv_basis"],
            rows[SOLANA_ADDRESS]["fdv_supply_observed_at_utc"]) == (9500, VALUATION_BASIS, T0)
    with closing(sqlite3.connect(bridge)) as db, db:
        insert_admission(db, 3, SOLANA_ADDRESS, LATER, provider)

    stop_seal = provenance.root / "reports/stop-seal.json"
    write_json(stop_seal, {"cutoff_utc": "2026-11-24T13:06:00.000000Z"})
    quiet_at = datetime.now(timezone.utc) + timedelta(days=1)
    monkeypatch.setattr(dashboard, "_utc_now", lambda: quiet_at)
    summary = run.status()["solana_admissions"]
    assert summary["average_unique_tokens_per_full_hour"] == 2
    assert [(h["complete"], h["unique_tokens"], h["by_state"]) for h in summary["hours"]] == [
        (True, 2, {"launch_curve": 2, "dex": 0, "unknown": 0}),
        (False, 1, {"launch_curve": 0, "dex": 1, "unknown": 0}),
    ]
    assert summary["hours"][1]["start_utc"] == LATER
    write_json(stop_seal, {"cutoff_utc": "2026-11-24T14:06:00.000000Z"})
    summary = run.status()["solana_admissions"]
    assert summary["average_unique_tokens_per_full_hour"] == 1.5
    assert [(h["complete"], h["unique_tokens"]) for h in summary["hours"]] == [(True, 2), (True, 1)]


def test_register_counts_repeat_events_and_one_primary_reason_per_token(provenance):
    def event(stage, chain, token, at, decision, reason=None, **facts):
        return stage, chain, token, at, decision, reason, json.dumps(facts)

    events = [
        event("discovery", "sol", "Mint", T0, "FORWARDED"),
        event("discovery", "solana", "Mint", T0, "DISCARDED", "CANDIDATE_CAP"),
        event("discovery", "solana:mainnet", "Mint", LATER, "FORWARDED"),
        event("acquisition", "solana", "Mint", T0, "SELECTED"),
        event("acquisition", "solana", "Mint", T0, "SELECTED"),
        event("admission", "solana", "Mint", T0, "FILTERED", "BELOW_MIN"),
        event("admission", "solana", "Mint", LATER, "FILTERED", "ABOVE_MAX"),
        event("admission", "solana", "Mint", T0, "ADMITTED", market_state="launch_curve"),
        event("admission", "solana", "Mint", LATER, "ADMITTED", market_state="dex"),
        event("admission", "solana", "mint", LATER, "FILTERED", "BELOW_MIN"),
        event("admission", "solana", "mint", LATER, "FILTERED", "ABOVE_MAX"),
        event("discovery", "robinhood", "0xAA", T0, "FORWARDED"),
        event("discovery", "robinhood", "0xaa", T0, "DISCARDED", "DUPLICATE"),
    ]
    with closing(sqlite3.connect(provenance.root / REGISTER_FILENAME)) as db, db:
        db.execute("DELETE FROM candidate_events")
        db.executemany("""INSERT INTO candidate_events
            (event_id,stage,chain,token,recorded_at,decision,reason,payload_json,cycle,source)
            VALUES (?,?,?,?,?,?,?,?,'cycle','source')""",
                       ((f"fixture-{i}", *row) for i, row in enumerate(events)))

    run = dashboard.DashboardReadModelV1(provenance.repository_root, RUN)
    counts = run.candidate_register()
    solana = counts["chains"]["solana"]
    assert (solana["discovered"], solana["candidates"], solana["admitted"]) == (3, 2, 2)
    assert solana["discarded_by_reason"] == {"CANDIDATE_CAP": 1, "BELOW_MIN": 2, "ABOVE_MAX": 2}
    assert solana["unique_tokens"] == {
        "discovered": 1, "candidates": 1, "admitted": 1, "admitted_by_state": {"launch_curve": 1},
        "discarded_by_primary_reason": {"CANDIDATE_CAP": 1, "BELOW_MIN": 1},
    }
    hour = counts["hours"]["2026-11-24T13:00:00Z"]["solana"]["unique_tokens"]
    assert hour == {"discovered": 1, "candidates": 0, "admitted": 1, "admitted_by_state": {"dex": 1},
                    "discarded_by_primary_reason": {"ABOVE_MAX": 1, "BELOW_MIN": 1}}
    assert counts["chains"]["robinhood"]["unique_tokens"]["discovered"] == 1


def test_closed_diagnostics_are_aggregate_only_and_bound_to_coverage(provenance, tmp_path):
    from m3m3.campaign.reference_coverage_v1 import read_coverage_metrics
    from m3m3.decision.signal_contract_v1 import canonical_digest
    from test_reference_coverage_v1 import at, capture

    root = tmp_path / "capture"
    _, bridges, _ = capture(root)
    policy = {"liquidity_adjudication": True, "liquidity_follow_up_seconds": 3600, "close_certification": True}
    write_json(root / "contract.json", {"policy": policy})
    data = read_coverage_metrics(root, at(450), bridges, chains=("solana",))
    run = dashboard.DashboardReadModelV1(provenance.repository_root, RUN)
    assert "liquidity_diagnostics" not in run.outcome_reference()
    contract = json.loads(provenance.contract.read_bytes())
    write_json(provenance.contract, {**contract, "policy": policy})
    reports = provenance.root / "reports"
    write_json(reports / "stop-seal.json", {"cutoff_utc": at(450)})
    write_json(reports / "final-report.json", {"reference_coverage_digest": canonical_digest(data)})
    path = reports / "reference-coverage.json"
    write_json(path, data)
    before = path.read_bytes()
    result = run.outcome_reference()["liquidity_diagnostics"]
    assert path.read_bytes() == before and result["follow_up_seconds"] == 3600
    assert "token" not in json.dumps(result) and "at_t" not in json.dumps(result)
    groups = result["rows"][0]["liquidity_by_universe"]
    assert groups == data["rows"][0]["liquidity_by_universe"]
    assert groups["unknown"]["original_losses_to_unknown"]["points"] == 1
    write_json(path, {**data, "extra": "changed"})
    assert run.outcome_reference()["liquidity_diagnostics"] == {"status": "UNAVAILABLE"}
    data["rows"][0]["matured"] += 1
    write_json(path, data)
    write_json(reports / "final-report.json", {"reference_coverage_digest": canonical_digest(data)})
    assert run.outcome_reference()["liquidity_diagnostics"] == {"status": "UNAVAILABLE"}
    set_state(provenance, "RUNNING")
    assert "liquidity_diagnostics" not in run.outcome_reference()


def test_discard_sample_uses_stored_draws_and_all_eligible_points(provenance, monkeypatch):
    ref = provenance.root / "outcome-reference.sqlite3"
    selected = ("pair", "no_exit", "no_entry", "pending", "admitted", "published", "immature")
    with store(ref, SAMPLE_SCHEMA) as db:
        for token in selected:
            db.execute("INSERT INTO points VALUES (?,?,?,?,?)", (sample.PROVISIONAL, token, "entry", T0, END))
            db.executemany("INSERT INTO points VALUES (?,?,?,?,?)", [
                (sample.PROVISIONAL, token, f"exit_{horizon}", LATER if token == "immature" else END, LATER)
                for horizon in sample.HORIZONS
            ])
        for token, point, reason in [
            ("pair", "entry", "AVAILABLE"), ("pair", "exit_300", "AVAILABLE"),
            ("no_exit", "entry", "AVAILABLE"), ("no_exit", "exit_300", "BUDGET_EXHAUSTED"),
            ("no_entry", "entry", "NO_POOL_AT_T"), ("published", "entry", "AVAILABLE"),
        ]:
            db.execute("INSERT INTO marks VALUES (?,?,?,?,NULL,?,NULL,NULL,?)",
                       (sample.PROVISIONAL, token, point, reason, 1 if reason == "AVAILABLE" else None, END))
        db.executemany("INSERT INTO cohorts VALUES (?,?,?, ?,NULL,NULL,'test',NULL,NULL,NULL,NULL,?)",
                       [("admitted", "admitted", "origin", T0, T0),
                        ("decided", "unselected", "origin", T0, T0)])
        db.executemany("INSERT INTO discard_sample_published VALUES (?)", [("published",), ("admitted",)])
    with store(provenance.root / REGISTER_FILENAME, sample.SCHEMA) as db:
        db.executemany("INSERT INTO discard_sample_draws VALUES (?,?,?,?,?,?,?,?,?,?,?)", [
            (i, token, f"scope-{i}", END, "dex", "0-15m", "20-100k", "filtered", 80_000, "seed", token in selected)
            for i, token in enumerate((*selected, "unselected"), start=1)
        ])
        db.execute("""INSERT INTO discard_sample_draws VALUES
            (9,'no-draw','scope-9',?,'unknown','not_applicable','other_or_unknown','no_discard_yet',0,'seed',0),
            (10,'post-cutoff','scope-10',?,'dex','0-15m','20-100k','filtered',80000,'seed',0)
        """, (END, LATER))

    run = dashboard.DashboardReadModelV1(provenance.repository_root, RUN)
    report = run.outcome_reference()
    assert report["discard_sample"] == {"status": "AVAILABLE", "strata": [
        {"market_state": "dex", "age_band": "0-15m", "fdv_band": "20-100k", "reason_class": "filtered",
         "seen": 8, "drawn": 7, "excluded": 3, "sampled": 5,
         "inclusion_probability": 0.08, "inverse_probability_weight": 12.5},
        {"market_state": "unknown", "age_band": "not_applicable", "fdv_band": "other_or_unknown",
         "reason_class": "no_discard_yet", "seen": 1, "drawn": 0, "excluded": 0, "sampled": 0,
         "inclusion_probability": 0, "inverse_probability_weight": None},
    ]}
    assert report["horizons"]["300"][sample.COHORT] == {
        "eligible": 4, "evaluable": 1,
        "missing_by_cause": {"ENTRY_NO_POOL_AT_T": 1, "ENTRY_UNRECORDED": 1, "EXIT_BUDGET_EXHAUSTED": 1},
    }
    for horizon in (600, 1800, 3600):
        assert report["horizons"][str(horizon)][sample.COHORT] == {
            "eligible": 4, "evaluable": 0,
            "missing_by_cause": {"ENTRY_NO_POOL_AT_T": 1, "ENTRY_UNRECORDED": 1, "EXIT_UNRECORDED": 2},
        }
    set_state(provenance, "RUNNING")
    monkeypatch.setattr(dashboard, "_utc_now", lambda: datetime.fromisoformat(END))
    assert run.outcome_reference()["horizons"]["3600"][sample.COHORT]["missing_by_cause"] == {
        "ENTRY_NO_POOL_AT_T": 1, "ENTRY_PENDING": 1, "EXIT_PENDING": 2,
    }
    set_state(provenance, "STOPPING")
    assert run.outcome_reference()["status"] == "UNAVAILABLE"


@pytest.mark.parametrize(("state", "verdict", "live", "mode"), [
    ("RUNNING", None, True, "mode=ro"),
    ("STOPPING", None, True, None),
    ("STOPPING", "INVALID", False, None),
    ("CLOSED", None, False, "mode=ro&immutable=1"),
    ("FAILED", None, False, "mode=ro&immutable=1"),
    ("FAILED", None, True, None),
    ("RUNNING", "INVALID", False, "mode=ro&immutable=1"),
    ("RUNNING", "INVALID", True, None),
    ("RUNNING", "ABORTED", False, "mode=ro&immutable=1"),
    ("RUNNING", "ABORTED", True, None),
    ("ABORTED", None, False, "mode=ro&immutable=1"),
    ("ABORTED", None, True, None),
])
def test_v1_lifecycle_sqlite_modes(provenance, monkeypatch, state, verdict, live, mode):
    with store(provenance.root / REGISTER_FILENAME, sample.SCHEMA):
        pass
    with store(provenance.root / "outcome-reference.sqlite3", SAMPLE_SCHEMA):
        pass
    set_state(provenance, state)
    if verdict:
        write_json(provenance.classification, {"classification": verdict})
    if live:
        # A chain collector may outlive the campaign manager.
        write_json(provenance.prospective_root("robinhood") / "process/pid.json", {"pid": os.getpid()})
    root = provenance.repository_root
    before = {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in root.rglob("*.sqlite3")}
    opens = []
    real_connect = sqlite3.connect

    def observe(database, *args, **kwargs):
        opens.append(database)
        assert kwargs["uri"] is True and database.partition("?")[2] == mode
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", observe)
    run = dashboard.DashboardReadModelV1(root).select_run(RUN)
    status = run.status()
    run.tokens()
    sorted_tokens = run.tokens(sort="fdv", direction="asc")["tokens"]
    assert bool(sorted_tokens) == (mode is not None)
    run.outcomes()
    assert run.admissions()["status"] == ("UNAVAILABLE" if mode is None else "AVAILABLE")
    assert status["solana_admissions"]["status"] == ("UNAVAILABLE" if mode is None else "AVAILABLE")
    assert run.candidate_register()["data_status"] == ("UNAVAILABLE" if mode is None else "AVAILABLE")
    reference = run.outcome_reference()
    assert reference["status"] == ("UNAVAILABLE" if mode is None else "AVAILABLE")
    assert reference.get("discard_sample") == (None if mode is None else {"status": "AVAILABLE", "strata": []})
    assert run.cycle_profile()["status"] == "AVAILABLE"
    assert bool(opens) == (mode is not None)
    for path, (content, mtime) in before.items():
        assert (path.read_bytes(), path.stat().st_mtime_ns) == (content, mtime)
    assert not list(root.rglob("*-wal"))
    assert not list(root.rglob("*-shm"))
    assert not list(root.rglob("*-journal"))


def test_v1_token_sort_ranks_before_limit_and_preserves_valuation_basis(provenance, monkeypatch):
    monkeypatch.setattr(dashboard, "_TOKEN_FEED_BATCH_SIZE", 2)
    low, high = "AZeroFDV", "ZHighFDV"
    older = "2026-11-24T11:00:00.000000Z"
    with store(ledger(provenance, "solana"), LEDGER_SCHEMA) as db:
        for sequence, token, at, score in ((2, low, END, 0), (3, high, older, 90)):
            db.execute("""
                INSERT INTO shadow_decision_ledger_v1 VALUES
                (?,?,'solana','mainnet',?, ?,?,'WATCH','BLOCK',?,?, '',?,'m3m3-shadow-decision-ledger-entry/v1',1)
            """, (sequence, token, token, token, at, json.dumps({"meta": {
                "aggregate_score": score, "decision_confidence": score / 100,
            }}), at, token))
    with store(ledger(provenance, "robinhood"), LEDGER_SCHEMA) as db:
        insert_ledger(db, "robinhood", [(2, "HigherButSkip", END, "SKIP")])
    for chain, token, at, metric in (("solana", low, END, 0), ("solana", high, older, 25),
                                    ("robinhood", "HigherButSkip", END, 50)):
        with store(provenance.intake_root(chain) / "bridge-state.sqlite3", BRIDGE_SCHEMA) as db:
            insert_admission(db, 6 if token != high else 7, token, at, {
                "fdv_usd": {"value": metric * 1000, "basis": VALUATION_BASIS},
                "market_cap_usd": {"value": None},
                "liquidity_usd": {"value": metric * 1000},
                "volume_1h_usd": {"value": metric * 10},
                "pool_age_seconds": {"value": metric},
            })
        with store(provenance.market_db, FUSED_SCHEMA_SQL + GECKO_SCHEMA_SQL + SHADOW_SCHEMA_SQL) as db:
            db.execute("""
                INSERT INTO fused_v1_snapshots VALUES
                (?, ?, ?, ?, 'v1','v1','policy',120,'contract','PARTIAL',.5,.5,.5,'{}','[]',?,'v1')
            """, (token, chain, token, at, json.dumps({
                "features": {"volume_24h_usd": {"availability": "VALUE", "value": metric * 20}},
            })))
            if token == high:
                db.execute("""
                    INSERT INTO gecko_shadow_v1_observations(
                        observation_id,raw_hash,chain,network,view,pool_id,pool_address,base_token_address,
                        base_token_symbol,base_token_name,fdv_usd,observed_at_utc,
                        provider_source,freshness,raw_reference,schema_version)
                    VALUES ('sample','raw','sol','mainnet','trending','pool','pool',?,
                            'OLDR','Earlier candidate',999999,?,'gecko','LIVE','raw','v1')
                """, (token, at))

    model = dashboard.DashboardReadModelV1(provenance.repository_root)
    with ThreadingHTTPServer(("127.0.0.1", 0), create_handler(model)) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()

        def tokens(query=""):
            url = f"http://127.0.0.1:{server.server_port}/api/v1/tokens?run_id={RUN}{query}"
            with urlopen(url, timeout=5) as response:
                return json.load(response)["tokens"]

        try:
            assert [row["address"] for row in tokens()] == [
                low, "HigherButSkip", SOLANA_ADDRESS, ROBINHOOD_ADDRESS, high,
            ]
            assert tokens("&limit=1&sort=fdv")[0]["address"] == "HigherButSkip"
            for sort in ("liquidity", "fdv", "volume_1h", "volume_24h", "score", "confidence"):
                filters = f"&sort={sort}&decision=WATCH&limit=1"
                assert tokens(filters + "&direction=asc")[0]["address"] == low
                assert tokens(filters + "&direction=desc")[0]["address"] == high
            fdv_asc = tokens("&sort=fdv&direction=asc&decision=WATCH")
            fdv_desc = tokens("&sort=fdv&direction=desc&decision=WATCH")
            assert [row["address"] for row in fdv_asc] == [low, SOLANA_ADDRESS, high, ROBINHOOD_ADDRESS]
            assert [row["address"] for row in fdv_desc] == [high, SOLANA_ADDRESS, low, ROBINHOOD_ADDRESS]
            assert [row["market"]["fdv_usd"] for row in fdv_asc] == [0, 9000, 25000, None]
            for direction in ("asc", "desc"):
                caps = tokens(f"&sort=market_cap&direction={direction}")
                assert [row["address"] for row in caps[:2]] == [SOLANA_ADDRESS, low]
                holders = tokens(f"&sort=holders&direction={direction}")
                assert holders == tokens()
                assert all(row["insights"]["holder_count"] is None for row in holders)
            assert tokens("&sort=age&direction=asc&limit=1")[0]["address"] == low
            assert tokens("&sort=age&direction=desc&limit=1")[0]["address"] == SOLANA_ADDRESS
            match, = tokens("&sort=fdv&direction=asc&chain=solana&decision=WATCH&q=earlier&limit=1")
            assert match["address"] == high
            assert match["market"]["fdv_usd"] == 25000
            assert match["market"]["fdv_basis"] == VALUATION_BASIS
            assert match["market"]["market_cap_usd"] is None
            assert tokens("&sort=fdv&chain=robinhood&decision=WATCH&q=earlier") == []
        finally:
            server.shutdown()
            thread.join(timeout=2)


def test_v1_wal_readers_leave_writer_transactions_and_sidecars_alone(provenance, monkeypatch):
    set_state(provenance, "RUNNING")
    monkeypatch.setattr(dashboard, "_utc_now", lambda: datetime.fromisoformat(END))
    register = provenance.root / REGISTER_FILENAME
    reference = provenance.root / "outcome-reference.sqlite3"
    run = dashboard.DashboardReadModelV1(provenance.repository_root, RUN)
    with ExitStack() as stack:
        for path, committed, pending in (
            (register, "UPDATE candidate_events SET reason='DISCOVERY_PERSISTENCE_ERROR' WHERE event_id='two'",
             "UPDATE candidate_events SET decision='DISCARDED' WHERE decision='SELECTED'"),
            (reference, "UPDATE marks SET reason='RESPONSE_OUTSIDE_WINDOW' WHERE token='no_exit' AND point='exit_300'",
             "DELETE FROM marks"),
        ):
            writer = stack.enter_context(closing(sqlite3.connect(path)))
            assert writer.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
            writer.execute(committed)
            writer.commit()
            writer.execute("BEGIN IMMEDIATE")
            writer.execute(pending)
        wal = {sidecar: sidecar.read_bytes() for sidecar in provenance.root.glob("*-wal")}
        assert len(wal) == 2 and all(wal.values())
        solana = run.candidate_register()["chains"]["solana"]
        assert solana["candidates"] == 1
        assert solana["discarded_by_reason"] == {"DISCOVERY_PERSISTENCE_ERROR": 1}
        admitted = run.outcome_reference()["horizons"]["300"]["admitted"]
        assert admitted["evaluable"] == 1
        assert admitted["missing_by_cause"]["EXIT_RESPONSE_OUTSIDE_WINDOW"] == 1
        for path, content in wal.items():
            assert path.read_bytes() == content
        with closing(run._connect(register)) as reader:
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                reader.execute("DELETE FROM candidate_events")
    # A WAL-mode header remains after the writers close their sidecars.
    assert not list(provenance.root.glob("*-wal"))
    assert run.candidate_register()["data_status"] == "UNAVAILABLE"
    assert run.outcome_reference()["status"] == "UNAVAILABLE"
    assert not list(provenance.root.glob("*-wal"))
    assert not list(provenance.root.glob("*-shm"))
