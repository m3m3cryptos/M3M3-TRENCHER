from contextlib import closing
from hashlib import sha256
import json
import sqlite3

import pytest

from m3m3.campaign import discard_sample_v1 as sample, liquidity_loss_v1 as liquidity
from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME, SCHEMA as REGISTER_SCHEMA
from m3m3.campaign.outcome_reference_v2 import OutcomeReferenceV2, replay_scheduler
from m3m3.campaign.reference_coverage_v1 import (
    SCENARIO, _lookup_in_point_window, _marks, point_outcome, read_coverage_metrics, with_coverage_metrics,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.storage.decision_intake_admission_v1 import SCHEMA as ADMISSION_SCHEMA
from m3m3.storage.decision_intake_bridge_state_v1 import SCHEMA_SQL as BRIDGE_SCHEMA
from test_admission_market_and_reference_v1 import at
from test_outcome_reference_v2 import Clock, provider_prices, register


def pool(address, reserve):
    return {"type": "pool", "id": f"solana_{address}",
            "attributes": {"address": address, "reserve_in_usd": reserve},
            "relationships": {"base_token": {"data": {"id": "solana_loss"}}}}


@pytest.mark.parametrize("pools,links,verdict", [
    ([pool("loss", "0")], {}, liquidity.VERIFIED),
    ([], {}, liquidity.UNVERIFIED),
    ([pool("loss", "0")], {"next": "page=2"}, liquidity.UNVERIFIED),
    ([pool("loss", "0"), pool("alt", None)], {}, liquidity.UNVERIFIED),
    ([pool("loss", "0"), pool("alt", "12")], {}, liquidity.ALTERNATIVE),
    ([pool("loss", "3")], {}, liquidity.UNVERIFIED),
    ([pool("loss", "0")] + [pool(f"alt-{i}", 0) for i in range(19)], {}, liquidity.UNVERIFIED),
])
def test_token_pool_evidence_requires_a_complete_contemporaneous_negative_check(pools, links, verdict):
    assert liquidity.token_pool_verdict(json.dumps({"data": pools, "links": links}), "loss", "loss") == verdict


@pytest.mark.parametrize("reason,price,error,code,expected", [
    ("ZERO_LIQUIDITY", 3, "TIMEOUT", None, "TIMEOUT"),
    ("ZERO_LIQUIDITY", 3, None, 503, "HTTP_ERROR"),
    ("BUDGET_SKIPPED", None, None, None, "BUDGET_SKIPPED"),
    ("NO_PRICE_RETURNED", 3, None, None, "NO_PRICE_RETURNED"),
    ("ZERO_LIQUIDITY", 3, None, None, liquidity.UNVERIFIED),
    ("POINT_NOT_REGISTERED", None, None, None, "POINT_NOT_REGISTERED"),
])
def test_invalid_or_uncaptured_prices_remain_unknown(reason, price, error, code, expected):
    assert point_outcome(reason, price, error, code, alternatives=[liquidity.VERIFIED]) == (expected, None)


def create_denominator_sources(root):
    root.mkdir(exist_ok=True)
    with closing(sqlite3.connect(root / REGISTER_FILENAME)) as db:
        db.executescript(REGISTER_SCHEMA)
    bridge = root / "bridge-state.sqlite3"
    with closing(sqlite3.connect(bridge)) as db:
        db.executescript(BRIDGE_SCHEMA + ADMISSION_SCHEMA)
    return {"solana": bridge}


def capture(root, *, enabled=True, market=None, lookup_pools=None):
    bridges = create_denominator_sources(root)
    clock = Clock()

    def prices(pools):
        marks = provider_prices(pools)
        if "loss" in marks and clock.seconds > 300:
            marks["loss"]["reserve_in_usd"] = 0
        if market:
            market(marks, clock.seconds)
        clock.seconds += 0.1
        return marks, None, None

    def lookup(mint):
        assert enabled and mint == "loss"
        clock.seconds += 0.1
        return json.dumps({"data": lookup_pools or [pool("loss", 0)]}), None, 200

    worker = OutcomeReferenceV2(
        root / "outcome-reference.sqlite3", root / "market", bridges["solana"], root / "ledger",
        120, clock=clock, fetch=prices, fetch_token_pools=lookup, liquidity_loss_verification=enabled,
    )
    with closing(worker._open()) as db:
        with db:
            for mint in ("loss", *(f"other-{index}" for index in range(29))):
                register(worker, db, mint)
        for clock.seconds in (31, 301, 360):
            worker.tick(db)
        worker.tick(db, final_at=at(450))
        proof = replay_scheduler(db, at(450), at(0), 120, None, liquidity_loss_verification=enabled)
        frozen = {table: db.execute(f"SELECT * FROM {table} ORDER BY 1,2").fetchall()
                  for table in ("cohorts", "points", "requests", "responses", "attempts", "marks")}
    return worker.path, bridges, {"scheduler_evidence": proof, "existing_digest": canonical_digest(frozen)}


def test_coverage_overlay_preserves_price_evidence(tmp_path):
    def run(root, **options):
        _, bridges, report = capture(root, **options)
        off = with_coverage_metrics(report, root, at(450), bridges, enabled=False)
        on = with_coverage_metrics(report, root, at(450), bridges)
        assert {k: v for k, v in on.items() if k != "coverage_metrics"} == off
        assert ("r" + "ug") not in json.dumps(on).lower()
        off["scheduler_evidence"].pop("liquidity_lookup_digest", None)
        return off, on["coverage_metrics"]

    unverified_old, unverified = run(tmp_path / "off", enabled=False)
    verified_old, verified = run(tmp_path / "on")
    alternative_old, alternative = run(tmp_path / "alt", lookup_pools=[pool("loss", 0), pool("alt", 10)])
    assert verified_old == alternative_old
    assert unverified_old["existing_digest"] == verified_old["existing_digest"]
    for metric in ("coverage", "coverage_target", "skipped_by_cause"):
        assert unverified_old["scheduler_evidence"][metric] == verified_old["scheduler_evidence"][metric]
    for data, reason, known, economic, scenarios in (
        (unverified, liquidity.UNVERIFIED, 29, 29, 1),
        (verified, liquidity.VERIFIED, 30, 30, 0),
        (alternative, liquidity.ALTERNATIVE, 30, 29, 0),
    ):
        row = data["rows"][0]
        assert row["exit_reason_counts"][reason] == 1
        assert row["price_coverage"]["covered"] == row["measured_return_pairs"] == 29
        assert row["known_outcome_coverage"]["covered"] == known
        assert row["economic_coverage"]["covered"] == economic
        assert row["known_non_loss_outcomes"] == int(reason == liquidity.ALTERNATIVE)
        assert row[SCENARIO]["points"] == scenarios
        assert data["liquidity_lookup_budget"]["total_peak_rolling_hour"] <= 120
    assert unverified["liquidity_lookup_budget"]["lookup_requests_reserved"] == 0
    assert verified["liquidity_lookup_budget"]["lookup_requests_reserved"] == 1
    assert verified["liquidity_lookup_budget"]["total_requests_reserved"] == 3


def test_solana_scope_coverage_omits_robinhood_rows(tmp_path):
    _, bridges, _ = capture(tmp_path)
    default = read_coverage_metrics(tmp_path, at(450), bridges)
    scoped = read_coverage_metrics(tmp_path, at(450), bridges, chains=("solana",))
    assert {row["chain"] for row in default["rows"]} == {"solana", "robinhood"}
    assert scoped == {**default, "rows": [row for row in default["rows"] if row["chain"] == "solana"]}


@pytest.mark.parametrize("damage,details", [
    ("register_file", {"reason": "REGISTER_FILE_MISSING"}),
    ("register_table", {"reason": "REGISTER_TABLE_MISSING", "table": "candidate_events"}),
    ("sample_table", {"reason": "REGISTER_TABLE_MISSING", "table": "discard_sample_draws"}),
    ("bridge_file", {"reason": "BRIDGE_FILE_MISSING", "chain": "solana"}),
    ("bridge_table", {"reason": "BRIDGE_TABLE_MISSING", "chain": "solana", "table": "decision_intake_admission_v1"}),
    ("robinhood_file", {"reason": "BRIDGE_FILE_MISSING", "chain": "robinhood"}),
    ("trigger_table", {"reason": "BRIDGE_TABLE_MISSING", "chain": "solana", "table": "decision_intake_trigger_v1"}),
])
def test_denominator_refuses_missing_sources(tmp_path, damage, details):
    bridges = create_denominator_sources(tmp_path)
    register_path = tmp_path / REGISTER_FILENAME
    if damage == "register_file":
        register_path.unlink()
    elif damage == "register_table":
        with closing(sqlite3.connect(register_path)) as db:
            db.execute("DROP TABLE candidate_events")
    elif damage == "bridge_file":
        bridges["solana"].unlink()
    elif damage == "bridge_table":
        with closing(sqlite3.connect(bridges["solana"])) as db:
            db.execute("DROP TABLE decision_intake_admission_v1")
    elif damage == "robinhood_file":
        bridges["robinhood"] = tmp_path / "robinhood-bridge.sqlite3"
    elif damage == "trigger_table":
        with closing(sqlite3.connect(register_path)) as db:
            db.executescript(sample.SCHEMA)
        with closing(sqlite3.connect(bridges["solana"])) as db:
            db.execute("DROP TABLE decision_intake_trigger_v1")
    assert read_coverage_metrics(tmp_path, at(450), bridges, sampling=damage in {"sample_table", "trigger_table"}) == {
        "status": "INCOMPLETE", **details,
    }


def test_denominator_includes_unregistered_solana_admission_and_excludes_entry_only_coverage(tmp_path):
    def market(prices, now):
        if now < 300:
            prices.pop("loss")  # Verified loss without a captured entry.
        if now > 300:
            prices.pop("other-1")  # Captured entry with no known exit.

    _, bridges, _ = capture(tmp_path, market=market)
    with closing(sqlite3.connect(bridges["solana"])) as db, db:
        payload = {"source_name": "FUSED_SNAPSHOTS", "verdict": {"state": "ADMITTED"}}
        db.execute("INSERT INTO decision_intake_admission_v1 VALUES(1,?, 'admission-1', 1, ?, ?, ?, ?)",
                   ("FUSED_SNAPSHOTS", "unregistered", at(0), at(0), json.dumps(payload)))
    row = read_coverage_metrics(tmp_path, at(450), bridges)["rows"][0]
    assert row["origins"] == row["matured"] == 31
    assert row["exit_reason_counts"]["POINT_NOT_REGISTERED"] == 1
    assert row["known_outcome_coverage"]["covered"] == 29
    assert row["economic_coverage"] == {"covered": 28, "unknown": 3, "fraction": 28 / 31}
    assert row["measured_return_pairs"] == 28


@pytest.mark.parametrize("damage", ["early_start", "late_observation", "wrong_zero_payload", "missing_witness"])
def test_lookup_requires_an_earlier_valid_in_window_zero_from_the_point(tmp_path, damage):
    path, bridges, _ = capture(tmp_path)
    with closing(sqlite3.connect(path)) as db, db:
        if damage == "early_start":
            db.execute("UPDATE reference_liquidity_lookups_v1 SET started_at=?", (at(301.05),))
        if damage == "late_observation":
            db.execute("UPDATE reference_liquidity_lookups_v1 SET observed_at=?", (at(420),))
        if damage == "wrong_zero_payload":
            raw, = db.execute("SELECT data_json FROM responses WHERE request_id=2").fetchone()
            payload = json.loads(raw)
            payload["loss"]["reserve_in_usd"] = 50
            raw = json.dumps(payload)
            db.execute("UPDATE responses SET data_json=?,digest=? WHERE request_id=2",
                       (raw, sha256(raw.encode()).hexdigest()))
        if damage == "missing_witness":
            db.execute("UPDATE reference_liquidity_lookups_v1 SET zero_request_id=3")
    row = read_coverage_metrics(tmp_path, at(450), bridges)["rows"][0]
    assert row["exit_reason_counts"][liquidity.UNVERIFIED] >= 1
    assert row["known_risk_outcomes"] == 0


@pytest.mark.parametrize("kind,point", [("admitted", "exit_600"), ("discard_sample_draw", "exit_300")])
def test_lookup_cannot_be_reused_by_another_point_or_kind(tmp_path, kind, point):
    path, _, _ = capture(tmp_path)
    with closing(sqlite3.connect(path)) as db, db:
        if kind != "admitted":
            db.execute("""INSERT INTO cohorts SELECT ?,token,origin_id,t,pool,side,source,anchor_observation,
                          anchor_raw_hash,anchor_observed_at,anchor_available_at,registered_at
                          FROM cohorts WHERE kind='admitted' AND token='loss'""", (kind,))
            db.execute("INSERT INTO points VALUES(?,?,?, ?, ?)", (kind, "loss", point, at(300), at(420)))
        else:
            db.execute("UPDATE points SET due=?,expires=? WHERE kind=? AND token='loss' AND point=?",
                       (at(300), at(420), kind, point))
            db.execute("DELETE FROM marks WHERE kind=? AND token='loss' AND point=?", (kind, point))
        db.execute("INSERT INTO marks SELECT ?, token, ?, reason, request_id, price_usd, observed_at, http_code, recorded_at "
                   "FROM marks WHERE kind='admitted' AND token='loss' AND point='exit_300'", (kind, point))
        marks = _marks(db, at(450))
    assert marks["admitted", "loss", "exit_300"] == (liquidity.VERIFIED, None)
    assert marks[kind, "loss", point] == (liquidity.UNVERIFIED, None)


def test_lookup_window_requires_start_at_or_after_due():
    assert _lookup_in_point_window(at(300), at(420), at(450), at(301), at(410), at(419))
    assert not _lookup_in_point_window(at(300), at(420), at(450), at(301), at(300), at(310))
    assert not _lookup_in_point_window(at(300), at(420), at(450), at(301), at(299.999999), at(310))
    assert not _lookup_in_point_window(at(300), at(420), at(419), at(301), at(410), at(419))


@pytest.mark.parametrize("reserves,verdict", [([pool("loss", 0)], liquidity.VERIFIED),
                                              ([pool("alt", 10)], liquidity.ALTERNATIVE)])
def test_point_lookup_survives_a_later_terminal_zero(tmp_path, reserves, verdict):
    path, _, _ = capture(tmp_path, lookup_pools=reserves)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO requests SELECT 3,?,pools_json FROM requests WHERE id=2", (at(391),))
        db.execute("""INSERT INTO responses SELECT 3,?,?,digest,data_json,error,http_code
                      FROM responses WHERE request_id=2""", (at(391.1), at(391.2)))
        db.execute("""INSERT INTO attempts SELECT kind,token,point,3,reason,?,http_code FROM attempts
                      WHERE kind='admitted' AND token='loss' AND point='exit_300' AND request_id=2""", (at(391.1),))
        db.execute("""UPDATE marks SET request_id=3,observed_at=?
                      WHERE kind='admitted' AND token='loss' AND point='exit_300'""", (at(391.1),))
        assert _marks(db, at(450))["admitted", "loss", "exit_300"] == (verdict, None)
