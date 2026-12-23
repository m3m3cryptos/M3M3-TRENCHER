from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from m3m3.campaign.admission_market_v1 import SEMANTICS, _eligible_pools, age_stratum
from m3m3.campaign.admission_profile_bridge_v1 import frozen_admission_v1, snapshot_admission_v1
from m3m3.campaign.candidate_register_v1 import gecko_candidate, gmgn_candidate, record
from m3m3.campaign.outcome_reference_v1 import OutcomeReferenceV1, readonly
from m3m3.dashboard.admission_profiles_v1 import AdmissionProfileError, AdmissionProfileStoreV1, profile_digest
from m3m3.decision.signal_contract_v1 import parse_utc
from m3m3.fusion.v1 import fuse_observations
from m3m3.ingestion.gecko.canonical_v1 import normalize_gecko_pool_v1
from m3m3.ingestion.gecko.client import GeckoClient
from m3m3.ingestion.gecko.normalizer import normalize_pool_payload
from m3m3.ingestion.gecko.shared_budget_v1 import GeckoSharedBudgetV1
from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.providers import ProviderBudgetExceeded
from m3m3.storage.fused_v1 import load_shadow_source_observations
from m3m3.storage.gecko_shadow_v1 import append_gecko_observation, open_gecko_shadow_v1
from m3m3.storage.shadow_v1 import append_shadow_observation, ensure_shadow_v1_schema
from test_gecko_shadow_v1 import RecordingOpener


def at(seconds):
    return (datetime(2026, 12, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def save_pool(db, chain, address, reserve, observed, *, cap=80_000, fdv=300_000, created=0, ingested=None,
              venue="dex", activity=False, completed=False, volume=500, buys=21, sells=9):
    data = {"data": [{"id": address, "type": "pool", "attributes": {
        "address": address, "reserve_in_usd": reserve, "base_token_price_usd": 1,
        "market_cap_usd": cap, "fdv_usd": fdv, "pool_created_at": at(created) if created is not None else None,
        **({"volume_usd": {"h1": volume}, "transactions": {"h24": {"buys": buys, "sells": sells}}} if activity else {}),
        **({"launchpad_details": {"completed": True}} if completed else {}),
    }, "relationships": {"base_token": {"data": {"id": "fixture_token"}}, "dex": {"data": {"id": venue}}}}]}
    row, = normalize_pool_payload(data, chain=chain, network=chain, view="new_pools",
                                  observed_at_utc=at(observed), raw_reference="fixture")
    append_gecko_observation(db, row, raw_payload=data, provider_source="LIVE", freshness="FRESH", cache_age_seconds=None)
    append_shadow_observation(db, normalize_gecko_pool_v1(
        row, raw_payload=data, available_at_utc=at(observed if ingested is None else ingested),
    ))
    return row


def save_curve_trenches(db, captured, *, observed=None, launchpad="Pump.fun", platform="Pump.fun"):
    payload = {
        "address": "token", "pool_address": "curve", "launchpad": launchpad, "launchpad_status": 0,
        "_gmgn_category": "new_creation", "price": "0.00002", "total_supply": 1_000_000_000,
    }
    if platform is not None:
        payload["launchpad_platform"] = platform
    append_shadow_observation(db, normalize_gmgn_payload_v1(
        payload, chain="sol", endpoint="GMGN:market/trenches", captured_at_utc=at(captured),
        provider_observed_at=at(observed) if observed is not None else None, ingested_at_utc=at(captured),
    ))


def _rule(field, low=None, high=None, missing="reject"):
    return {"field": field, "enabled": True, "min": low, "max": high, "missing_policy": missing,
            "pending_ttl_seconds": 10}


def _config(chain, rules, main=False, *, launch_curve_policy=None):
    profile = {"schema_version": "m3m3-admission-profile/v0", "name": "fixture", "version": 1,
               "created_by": "manual", "parent_digest": None, "sample": {"rate": 0, "near_limit_band_pct": 0, "seed": ""},
               "chains": {key: {"filters": rules if key == chain else [], "stale_max_age_seconds": 120}
                          for key in ("solana", "robinhood")}}
    if launch_curve_policy is not None:
        profile["chains"][chain]["launch_curve_policy"] = launch_curve_policy
    record = {"chain": chain, "digest": profile_digest(profile), "profile": profile}
    if main:
        record["market_fields"] = SEMANTICS
    return frozen_admission_v1({chain: record})[chain]


@pytest.mark.parametrize("chain", ["solana", "robinhood"])
@pytest.mark.parametrize("field,value,missing_kwargs", [
    ("market_cap_usd", 80_000, {"cap": None}), ("fdv_usd", 300_000, {"fdv": None}),
    ("pool_age_seconds", 100, {"created": 102}),
])
def test_point_in_time_bounds_and_missing(tmp_path, chain, field, value, missing_kwargs):
    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        ensure_shadow_v1_schema(db)
        save_pool(db, chain, "one", 30_000, 99)
        save_pool(db, chain, "one", 30_000, 101, **missing_kwargs)
        for at_second, rules, highwater, expected in (
            (100, [_rule(field, value, value)], 1, "IN_RANGE"),
            (100, [_rule(field, value + 1)], 1, "BELOW_MIN"),
            (100, [_rule(field, high=value - 1)], 1, "ABOVE_MAX"),
            (101, [_rule(field, missing="pass")], 2, "MISSING_PASS"),
            (101, [_rule(field, missing="pending")], 2, "PENDING"),
            (101, [_rule(field)], 2, "MISSING"),
        ):
            snap = fuse_observations(load_shadow_source_observations(db), fused_at_utc=at(at_second),
                                     source_cutoff_utc=at(at_second), source_highwater=highwater).snapshot
            result = snapshot_admission_v1(_config(chain, rules, chain == "solana"), db, snap, None, highwater=highwater)
            assert result["rules"][0]["reason"] == expected


def test_highest_reserve_deduplicates_and_honors_ingest_prefix(tmp_path):
    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        ensure_shadow_v1_schema(db)
        save_pool(db, "solana", "old-head", 100_000, 80)
        selected = save_pool(db, "solana", "main", 50_000, 90)
        save_pool(db, "solana", "old-head", 10_000, 95)
        save_pool(db, "solana", "late", 1_000_000, 96, ingested=101)
        save_pool(db, "solana", "outside-prefix", 2_000_000, 97)
        snap = fuse_observations(load_shadow_source_observations(db), fused_at_utc=at(100),
                                 source_cutoff_utc=at(100), source_highwater=4).snapshot
        config = _config("solana", [_rule("liquidity_usd", 50_000), _rule("market_cap_usd", high=100_000)], True)
        result = snapshot_admission_v1(config, db, snap, None, highwater=5)
        assert result["state"] == "ADMITTED"
        facts = result["market_facts"]
        assert facts["liquidity_usd"]["value"] == 50_000
        assert facts["liquidity_usd"]["observation_id"] == selected.observation_id
        assert len(facts["liquidity_usd"]["pool_observation_ids"]) == 2
        assert facts["fdv_usd"]["value"] == 300_000
        assert facts["market_cap_usd"]["value"] == 80_000
        assert facts["pool_age_seconds"]["value"] == 100
        assert [age_stratum(age) for age in (0, 900, 3600, 21600, 86400, 604800, 604801)] == [
            "0-15m", "15-60m", "1-6h", "6-24h", "1-7d", "1-7d", "over-7d"]


def test_eligible_pools_sql_excludes_post_t_before_python_filter(tmp_path):
    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        ensure_shadow_v1_schema(db)
        eligible = save_pool(db, "solana", "at-boundary", 30_000, 100)
        save_pool(db, "solana", "after-boundary", 50_000, 101)

        class CaptureSQLRows:
            def execute(self, query, parameters):
                cursor = db.execute(query, parameters)
                self.rows = cursor.fetchall()
                return self.rows

        market = CaptureSQLRows()
        assert len(list(_eligible_pools(market, eligible.chain, eligible.base_token_address,
                                        parse_utc(at(100)), 2, 120, None))) == 1
        assert [row[1] for row in market.rows] == [eligible.observation_id]


def test_curve_pool_cannot_enter_dex_cohort_with_missing_pass(tmp_path):
    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        ensure_shadow_v1_schema(db)
        save_pool(db, "solana", "curve", 100_000, 99, venue="pump-fun")
        snap = fuse_observations(load_shadow_source_observations(db), fused_at_utc=at(100),
                                 source_cutoff_utc=at(100), source_highwater=1).snapshot
        config = _config("solana", [_rule("liquidity_usd", missing="pass")], True)
        result = snapshot_admission_v1(config, db, snap, None, highwater=1)
        assert result["state"] == "FILTERED"
        assert result["reason"] == "LAUNCH_CURVE_OUTSIDE_DEX_COHORT"
        assert "launch_curve_policy" not in result and "venue_class" not in result


@pytest.fixture
def curve_market(tmp_path):
    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        ensure_shadow_v1_schema(db)
        yield db


@pytest.fixture
def pilot_config():
    fixture = Path(__file__).parents[1] / "fixtures" / "solana_broad_pilot_profile_v1.json"
    profile = json.loads(fixture.read_text(encoding="utf-8"))
    digest = profile_digest(profile)
    assert digest == "9b62b45bc1cd5011b80ea3a74366e5cc515b835654c2bfc6bea727913e1be7ed"
    return frozen_admission_v1({"solana": {"chain": "solana", "digest": digest, "profile": profile}})["solana"]


def evaluate_pilot(db, config, seconds, highwater, prior=None):
    snapshot = fuse_observations(load_shadow_source_observations(db), fused_at_utc=at(seconds),
                                 source_cutoff_utc=at(seconds), source_highwater=highwater).snapshot
    result = snapshot_admission_v1(config, db, snapshot, prior, highwater=highwater)
    return snapshot, result


def test_pilot_state_selection_respects_anchor_and_pool_cohort(curve_market, pilot_config):
    db = curve_market
    old = -604800
    main = save_pool(db, "sol", "main", 2_500, 90, fdv=2_000_001, created=old, activity=True, volume=150, buys=15, sells=0)
    curve = save_pool(db, "sol", "curve", 2_000, 99, venue="pump-fun", fdv=2_000_000, cap=9_000_000,
                      created=old, activity=True, volume=100, buys=10, sells=0)
    dex = save_pool(db, "sol", "graduated", 2_000, 101, venue="pumpswap", activity=True)
    _, live = evaluate_pilot(db, pilot_config, 100, 2)
    assert (live["market_state"], live["state"], live["venue_observation_id"]) == ("launch_curve", "ADMITTED", curve.observation_id)
    assert live["market_facts"]["market_cap_usd"]["value"] == 9_000_000
    assert "pool_age_seconds" not in {rule["field"] for rule in live["rules"]}
    _, graduated = evaluate_pilot(db, pilot_config, 102, 3, live)
    assert (graduated["market_state"], graduated["state"], graduated["venue_observation_id"]) == ("dex", "FILTERED", dex.observation_id)
    assert graduated["market_state_evidence"]["snapshot_field"] == "price_usd"
    assert {rule["field"]: rule["reason"] for rule in graduated["rules"]} == {
        "liquidity_usd": "BELOW_MIN", "volume_1h_usd": "BELOW_MIN", "swap_count_24h": "BELOW_MIN",
        "fdv_usd": "ABOVE_MAX", "pool_age_seconds": "ABOVE_MAX",
    }
    assert {rule["evidence"]["observation_id"] for rule in graduated["rules"]} == {main.observation_id}


def test_pilot_state_needs_a_causal_anchor(curve_market, pilot_config):
    db = curve_market
    save_pool(db, "sol", "unclassified", 8_000, 100, venue=None, activity=True)
    dex = save_pool(db, "sol", "dex", 6_000, 101, ingested=103, activity=True)
    _, unresolved = evaluate_pilot(db, pilot_config, 102, 2)
    assert unresolved["market_state"] == "unknown"
    assert unresolved["market_state_evidence"] is None
    assert (unresolved["state"], unresolved["reason"], unresolved["rules"]) == ("FILTERED", "MARKET_STATE_UNRESOLVED", [])
    # A row entering after the snapshot's observation cut cannot select the state.
    snapshot, _ = evaluate_pilot(db, pilot_config, 104, 2)
    result = snapshot_admission_v1(pilot_config, db, snapshot, None, highwater=1)
    assert result["market_state"] == "unknown"
    _, identified = evaluate_pilot(db, pilot_config, 104, 2)
    assert (identified["market_state"], identified["state"]) == ("dex", "ADMITTED")
    db.execute("UPDATE gecko_shadow_v1_observations SET dex_id='pump-fun' WHERE observation_id=?", (dex.observation_id,))
    _, conflicting = evaluate_pilot(db, pilot_config, 104, 2)
    assert conflicting["reason"] == "MARKET_STATE_UNRESOLVED"


def test_pilot_missing_policies_restart_on_state_change(curve_market, pilot_config):
    db = curve_market
    prior = None
    for highwater, (second, venue, expected, first) in enumerate((
        (100, "pump-fun", "PENDING", 100), (399, "pump-fun", "PENDING", 100),
        (400, "pump-fun", "MISSING", 100), (401, "pumpswap", "PENDING", 401),
    ), 1):
        save_pool(db, "sol", venue, 3_000, second, venue=venue, cap=None, activity=False)
        _, prior = evaluate_pilot(db, pilot_config, second, highwater, prior)
        rules = {rule["field"]: rule for rule in prior["rules"]}
        assert rules["volume_1h_usd"]["reason"] == expected
        assert parse_utc(rules["volume_1h_usd"]["first_missing_at_utc"]) == parse_utc(at(first))
        assert rules["swap_count_24h"]["reason"] == "MISSING_PASS"
        assert prior["market_facts"]["market_cap_usd"]["status"] == "MISSING"
    save_pool(db, "sol", "pumpswap", 3_000, 402, venue="pumpswap", fdv=None, created=None, activity=True, buys=None)
    _, rejected = evaluate_pilot(db, pilot_config, 402, 5, prior)
    rules = {rule["field"]: rule["reason"] for rule in rejected["rules"]}
    assert rules["fdv_usd"] == rules["pool_age_seconds"] == "MISSING"
    assert rules["swap_count_24h"] == "MISSING_PASS"


def evaluate_curve_fdv(db, highwater):
    snapshot = fuse_observations(load_shadow_source_observations(db), fused_at_utc=at(200),
                                 source_cutoff_utc=at(200), source_highwater=highwater).snapshot
    config = _config("solana", [_rule("fdv_usd")], launch_curve_policy="include")
    result = snapshot_admission_v1(config, db, snapshot, None, highwater=highwater)
    assert result["venue_class"] == "launch_curve"
    return result["market_facts"]["fdv_usd"]


@pytest.mark.parametrize("venue,launchpad,platform,expected_value", [
    pytest.param("pump-fun", "Pump.fun", "Pump.fun", 20_000, id="regular-pump"),
    pytest.param("pump-fun", "pump", "Pump.fun", 20_000, id="pump-alias"),
    pytest.param("pump-fun", "Pump.fun", "pump_mayhem", None, id="mayhem"),
    pytest.param("letsbonk-fun", "ray_launchpad", "letsbonk", None, id="other-launchpad"),
    pytest.param("letsbonk-fun", "ray_launchpad", "Pump.fun", None, id="conflicting-launchpad"),
    pytest.param("pump-fun", "Pump.fun", None, None, id="missing-platform"),
])
def test_gmgn_curve_fdv_launch_platform(curve_market, venue, launchpad, platform, expected_value):
    save_pool(curve_market, "sol", "curve", 10_000, 199, venue=venue, fdv=None, activity=True)
    save_curve_trenches(curve_market, 198, launchpad=launchpad, platform=platform)
    fdv = evaluate_curve_fdv(curve_market, highwater=2)
    assert fdv["value"] == expected_value
    if expected_value is None:
        assert fdv["status"] == "MISSING"
        assert fdv["detail"] == "GMGN_LAUNCH_PLATFORM_UNSUPPORTED"
    else:
        assert fdv["status"] == "AVAILABLE"
        assert fdv["source_identifier"] == "GMGN:market/trenches"


@pytest.mark.parametrize("observed,captured,highwater", [
    pytest.param(79, 198, 2, id="stale"),  # Fresh capture, provider observation 121 seconds old.
    pytest.param(201, 201, 2, id="after-evaluation"),
    pytest.param(198, 198, 1, id="above-highwater"),
])
def test_gmgn_curve_fdv_point_in_time(curve_market, observed, captured, highwater):
    save_pool(curve_market, "sol", "curve", 10_000, 199, venue="pump-fun", fdv=None, activity=True)
    save_curve_trenches(curve_market, captured, observed=observed)
    fdv = evaluate_curve_fdv(curve_market, highwater)
    assert fdv["status"] == "MISSING"
    assert fdv["value"] is None


def test_cohort_a_curve_provenance_and_graduation(tmp_path):
    fixture = Path(__file__).parents[1] / "fixtures" / "cohort_a_launch_curve_profile_v2.json"
    profile = json.loads(fixture.read_text(encoding="utf-8"))
    digest = profile_digest(profile)
    assert digest == "f607d73b7fabf81c9b1dcb6ed7bcb6c6113d94a9b4bba017ed456930d2727355"
    config = frozen_admission_v1({"solana": {
        "chain": "solana", "digest": digest, "profile": profile, "market_fields": SEMANTICS,
    }})["solana"]
    solana = profile["chains"]["solana"]
    assert solana.pop("launch_curve_policy") == "include"
    assert profile_digest(profile) != digest
    solana["launch_curve_policy"] = "exclude"
    assert profile_digest(profile) != digest

    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        ensure_shadow_v1_schema(db)
        save_pool(db, "sol", "other", 60_000, 95, activity=True)
        curve = save_pool(db, "sol", "curve", 10_000, 99, venue="pump-fun", fdv=None, cap=None, activity=True)
        save_curve_trenches(db, 98)

        def evaluate(seconds, highwater):
            shot = fuse_observations(load_shadow_source_observations(db), fused_at_utc=at(seconds),
                                     source_cutoff_utc=at(seconds), source_highwater=highwater).snapshot
            return shot, snapshot_admission_v1(config, db, shot, None, highwater=highwater)

        shot, result = evaluate(100, 3)
        assert result["state"] == "ADMITTED" and result["venue_class"] == "launch_curve"
        assert result["launch_curve_policy"] == "include" and result["venue_observation_id"] == curve.observation_id
        facts = result["market_facts"]
        for field, value, path in (
            ("liquidity_usd", 10_000, "reserve_in_usd"), ("pool_age_seconds", 100, "pool_created_at"),
            ("volume_1h_usd", 500, "volume_usd.h1"), ("swap_count_24h", 30, "transactions.h24"),
        ):
            fact = facts[field]
            assert (fact["observation_id"], fact["source_identifier"], fact["value"]) == (curve.observation_id, "GECKO:pool", value)
            assert fact["source_observed_at"] == at(99) and fact["source_path"].endswith(path)
            assert fact["pool_address"] == "curve" and "curve" in fact["basis"]
        assert facts["fdv_usd"]["value"] == 20_000
        assert facts["fdv_usd"]["source_identifier"] == "GMGN:market/trenches"
        assert parse_utc(facts["fdv_usd"]["source_observed_at"]) == parse_utc(at(98))
        assert facts["fdv_usd"]["curve_observation_id"] == curve.observation_id
        assert facts["market_cap_usd"]["status"] == "MISSING"
        save_curve_trenches(db, 100, platform="pump_mayhem")
        assert evaluate(101, 4)[1]["market_facts"]["fdv_usd"]["status"] == "MISSING"
        save_pool(db, "sol", "curve", 10_000, 102, venue="pump-fun", completed=True, activity=True)
        completed = evaluate(103, 5)[1]
        assert completed["state"] == "FILTERED"
        assert all(fact["status"] == "MISSING" for fact in completed["market_facts"].values())
        dex = save_pool(db, "sol", "graduated", 70_000, 104, venue="pumpswap", fdv=30_000, activity=True)
        later, result = evaluate(105, 6)
        assert (shot.identity.chain, shot.identity.address) == (later.identity.chain, later.identity.address)
        assert result["state"] == "ADMITTED" and result["venue_class"] == "dex"
        assert result["venue_observation_id"] == dex.observation_id


def test_candidate_register_is_idempotent_and_includes_cap_discard(tmp_path):
    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        ensure_shadow_v1_schema(db)
        pool = save_pool(db, "solana", "pool", 30_000, 80)
    row = gecko_candidate(pool, cycle=1, received=at(80), rank=2, cap=1)
    gmgn = gmgn_candidate({"address": "token", "pool_address": "curve", "launchpad": "pump", "launchpad_status": 0,
                          "market_cap": 20, "total_supply": 100, "price": 2},
                         cycle=1, chain="sol", received=at(80), rank=2, cap=1)
    journal = tmp_path / "candidates.sqlite3"
    record([row], journal)
    record([row], journal)
    with closing(readonly(journal)) as db:
        (decision, reason, rank, payload), = db.execute("SELECT decision,reason,rank,payload_json FROM candidate_events")
        assert (decision, reason, rank) == ("DISCARDED", "CANDIDATE_CAP", 2)
        assert json.loads(payload)["market_cap_usd"] == 80_000
    assert gmgn[-1]["market_cap_usd"] is None and gmgn[-1]["fdv_usd"] == 200
    with pytest.raises(AdmissionProfileError, match="unknown or duplicate filter field"):
        AdmissionProfileStoreV1(tmp_path).update({"operation": "new", "name": "unsupported", "chains": {
            chain: {"filters": [_rule("holder_count")], "stale_max_age_seconds": 120}
            for chain in ("solana", "robinhood")}})


def test_reference_windows_retries_and_fixed_pool(tmp_path):
    seconds = 0
    calls = []

    def fetch(pools):
        calls.append(pools)
        if len(calls) == 1:
            return {}, "HTTP_ERROR", 503
        return {"pool": {"base_token_price_usd": 0.1, "reserve_in_usd": 50_000,
                         "assets": {"base": "solana_token"}}}, None, None

    path = tmp_path / "reference.sqlite3"
    worker = OutcomeReferenceV1(path, path, path, path, 2, clock=lambda: at(seconds), fetch=fetch)
    with closing(worker._open()) as db:
        with db:
            worker.register(db, "decided", "token", "origin", at(0), ("pool", "base", "obs", "raw", at(0), at(0)))
            worker.register(db, "decided", "other", "missing", at(0), (None,) * 6)
        for seconds in (29, 30, 59, 60, 300, 360):
            worker.tick(db)
        worker.tick(db, final_at=at(360))
        assert calls == [("pool",)] * 4
        assert db.execute("SELECT due,expires FROM points WHERE kind='decided' AND token='token' AND point='entry'").fetchone() == (at(30), at(150))
        assert db.execute("SELECT reason,http_code FROM attempts ORDER BY request_id LIMIT 1").fetchone() == ("HTTP_ERROR", 503)
        rows = dict(db.execute("SELECT point,reason FROM marks WHERE token='token'"))
        assert rows["entry"] == rows["exit_300"] == rows["watch_60"] == "AVAILABLE"
        assert rows["exit_600"] == "NOT_MATURED"
        assert rows["watch_120"] == "BUDGET_SKIPPED"
        assert db.execute("SELECT reason FROM marks WHERE token='other' AND point='entry'").fetchone() == ("NO_POOL_AT_T",)


def test_reference_429_enforces_full_minute_pause(tmp_path):
    seconds = 0
    calls = []

    def fetch(pools):
        calls.append(seconds)
        return {}, "HTTP_ERROR", 429

    path = tmp_path / "reference.sqlite3"
    worker = OutcomeReferenceV1(path, path, path, path, 2, clock=lambda: at(seconds), fetch=fetch)
    with closing(worker._open()) as db, db:
        worker.register(db, "decided", "token", "origin", at(0), ("pool", "base", "obs", "raw", at(0), at(0)))
        for seconds in (30, 60, 89, 90):
            worker.tick(db)
        assert calls == [30, 90]


@pytest.mark.parametrize(("observed", "close_cutoff", "mint", "reason"), [
    (151, None, "token", "RESPONSE_OUTSIDE_WINDOW"),
    (32, 31, "token", "RESPONSE_OUTSIDE_WINDOW"),
    (31, None, "wrong", "POOL_IDENTITY_MISMATCH"),
])
def test_reference_rejects_late_response_or_wrong_mint(tmp_path, observed, close_cutoff, mint, reason):
    seconds = 30

    def fetch(pools):
        nonlocal seconds
        seconds = observed
        return {"pool": {"base_token_price_usd": 1, "reserve_in_usd": 50_000,
                         "assets": {"base": f"solana_{mint}"}}}, None, None

    path = tmp_path / "reference.sqlite3"
    worker = OutcomeReferenceV1(path, path, path, path, 1, clock=lambda: at(seconds), fetch=fetch)
    worker.close_cutoff = None if close_cutoff is None else at(close_cutoff)
    with closing(worker._open()) as db, db:
        worker.register(db, "decided", "token", "origin", at(0), ("pool", "base", "obs", "raw", at(0), at(0)))
        worker.tick(db)
        assert db.execute("SELECT reason FROM attempts").fetchall() == [(reason,)]
        assert db.execute("SELECT COUNT(*) FROM marks").fetchone() == (0,)
        worker.tick(db, final_at=at(160))
        assert db.execute("SELECT reason,price_usd FROM marks WHERE point='entry'").fetchone() == (reason, None)


def test_reference_intake_pins_first_admission_and_first_decision(tmp_path):
    market, bridge, ledger = (tmp_path / f"{name}.sqlite3" for name in ("market", "bridge", "ledger"))
    with closing(open_gecko_shadow_v1(market)) as db, db:
        ensure_shadow_v1_schema(db)
        first = save_pool(db, "solana", "initial", 55_000, 4)
        second = save_pool(db, "solana", "later", 80_000, 8)
        save_pool(db, "solana", "unavailable", 99_000, 10, ingested=20)
    with closing(sqlite3.connect(bridge)) as db, db:
        db.execute("""CREATE TABLE decision_intake_admission_v1 (
            sequence,token_address,source_row_id,available_at_utc,payload_json)""")
        for sequence, second_now, state in ((1, 4, "FILTERED"), (2, 6, "ADMITTED"), (3, 10, "ADMITTED")):
            db.execute("INSERT INTO decision_intake_admission_v1 VALUES(?,?,?,?,?)", (
                sequence, "token", f"source-{sequence}", at(second_now),
                json.dumps({"source_name": "FUSED_SNAPSHOTS", "verdict": {"state": state}}),
            ))
    with closing(sqlite3.connect(ledger)) as db, db:
        db.execute("""CREATE TABLE shadow_decision_ledger_v1 (
            sequence,token_address,ledger_entry_id,evaluated_at_utc,created_at_utc)""")
        db.executemany("INSERT INTO shadow_decision_ledger_v1 VALUES(?,?,?,?,?)", (
            (1, "token", "ledger-1", at(7), at(10)), (2, "token", "ledger-2", at(19), at(20)),
        ))
    ref = OutcomeReferenceV1(tmp_path / "reference.sqlite3", market, bridge, ledger, 1, clock=lambda: at(22))
    with closing(ref._open()) as db:
        assert not ref.intake(db)
        assert not ref.intake(db)
        assert db.execute("SELECT kind,origin_id,t,pool,anchor_observation FROM cohorts ORDER BY kind").fetchall() == [
            ("admitted", "source-2", at(6), "initial", first.observation_id),
            ("decided", "ledger-1", at(10), "later", second.observation_id),
        ]


def test_reference_worker_reports_unexpected_intake_error(tmp_path):
    market, bridge, ledger = (tmp_path / f"{name}.sqlite3" for name in ("market", "bridge", "ledger"))
    sqlite3.connect(market).close()
    with closing(sqlite3.connect(bridge)) as db, db:
        db.execute("""CREATE TABLE decision_intake_admission_v1 (
            sequence,token_address,source_row_id,available_at_utc,payload_json)""")
        db.execute("INSERT INTO decision_intake_admission_v1 VALUES (?,?,?,?,?)", (
            1, "token", "row", at(0), json.dumps({"source_name": "FUSED_SNAPSHOTS", "verdict": {}}),
        ))
    worker = OutcomeReferenceV1(tmp_path / "references.sqlite3", market, bridge, ledger, 1)
    worker.start()
    try:
        worker.worker.join(timeout=3)
        report = worker.report()
        assert report["worker_running"] is False
        assert report["worker_error"] == "KeyError:'state'"
    finally:
        worker.stop(at(0), 2, finalize=False)


def test_discovery_and_reference_share_a_cross_process_gecko_budget(tmp_path):
    seconds = 30
    budget_path = tmp_path / "budget.sqlite3"
    discovery_budget = GeckoSharedBudgetV1(budget_path, clock=lambda: seconds)
    reference_budget = GeckoSharedBudgetV1(budget_path, clock=lambda: seconds)
    opener = RecordingOpener({"data": []})
    client = GeckoClient(opener=opener, shared_budget=discovery_budget)
    requests = []

    def fetch(pools):
        requests.append(pools)
        return {}, "HTTP_ERROR", 503

    path = tmp_path / "references.sqlite3"
    worker = OutcomeReferenceV1(
        path, path, path, path, 2, clock=lambda: at(seconds), fetch=fetch, shared_budget=reference_budget,
    )
    with closing(worker._open()) as db, db:
        worker.register(db, "decided", "token", "origin", at(0), ("pool", "base", "obs", "raw", at(0), at(0)))
        for page in range(1, 5):
            client.fetch_pools("sol", "top_pools", page=page)
        worker.tick(db)
        assert requests == [("pool",)]
        with pytest.raises(ProviderBudgetExceeded, match="campaign shared budget"):
            client.fetch_pools("sol", "top_pools", page=5)
        assert len(opener.calls) == 4
        seconds = 60
        worker.tick(db)
        assert requests == [("pool",)]
        child = subprocess.run([
            sys.executable, "-c",
            "import sys; from m3m3.ingestion.gecko.shared_budget_v1 import GeckoSharedBudgetV1; "
            "print(GeckoSharedBudgetV1(sys.argv[1], clock=lambda: 60).reserve())",
            str(budget_path),
        ], capture_output=True, text=True, timeout=15, check=True)
        assert child.stdout.strip() == "False"
        seconds = 90
        worker.tick(db)
        assert requests == [("pool",), ("pool",)]


def test_reference_429_also_pauses_discovery(tmp_path):
    seconds = 30
    budget_path = tmp_path / "budget.sqlite3"
    opener = RecordingOpener({"data": []})
    client = GeckoClient(opener=opener, shared_budget=GeckoSharedBudgetV1(budget_path, clock=lambda: seconds))
    path = tmp_path / "references.sqlite3"
    worker = OutcomeReferenceV1(
        path, path, path, path, 2, clock=lambda: at(seconds), fetch=lambda _: ({}, "HTTP_ERROR", 429),
        shared_budget=GeckoSharedBudgetV1(budget_path, clock=lambda: seconds),
    )
    with closing(worker._open()) as db, db:
        worker.register(db, "decided", "token", "origin", at(0), ("pool", "base", "obs", "raw", at(0), at(0)))
        worker.tick(db)
        seconds = 89
        with pytest.raises(ProviderBudgetExceeded):
            client.fetch_pools("sol", "top_pools")
        assert not opener.calls
        seconds = 90
        client.fetch_pools("sol", "top_pools")
        assert len(opener.calls) == 1
