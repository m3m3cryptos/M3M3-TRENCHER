from contextlib import closing
import json
import sqlite3
import subprocess
import sys

import pytest

from m3m3.campaign import candidate_register_v1 as journal
from m3m3.campaign import discard_sample_v1 as sample
from m3m3.campaign.outcome_reference_v1 import MAX_POOLS, OutcomeReferenceV1, sample_evidence
from test_admission_market_and_reference_v1 import at


def event(token, *, stamp=None, decision="DISCARDED", reason="CANDIDATE_CAP", stage="discovery", chain="sol"):
    return (stage, "cycle", chain, token, f"pool-{token}", "fixture", stamp or at(0),
            None, None, decision, reason, 1, {"venue": "fixture-dex", "pool_age_seconds": 900, "fdv_usd": 20_000})


def selected_token(campaign_id):
    seed = sample.campaign_seed(campaign_id)
    for index in range(10_000):
        token = f"mint-{index}"
        if sample.draw((1, token, "origin", at(0), "discovery", "DISCARDED", "CANDIDATE_CAP",
                        json.dumps(event(token)[-1])), seed)[-1]:
            return token
    raise AssertionError("fixture requires a selected mint")


def test_register_draws_commit_with_first_events_across_processes(tmp_path):
    path = tmp_path / journal.REGISTER_FILENAME
    campaign_id = "concurrent"
    seed = sample.campaign_seed(campaign_id)
    journal.enable_discard_sample(path, campaign_id)
    token = selected_token(campaign_id)
    initial = event(token)
    journal.record([initial], path)
    script = """
import json, sys
from m3m3.campaign.candidate_register_v1 import record
record(json.loads(sys.argv[2]), sys.argv[1])
"""
    latest = [
        event(token, stage="acquisition", chain="solana", stamp=at(2), reason="QUEUE_CAP"),
        event("late", stage="admission", chain="solana", stamp=at(2), decision="PENDING", reason="MISSING"),
        event("evm", chain="robinhood"),
    ]
    with subprocess.Popen([sys.executable, "-c", script, str(path), json.dumps(latest)]) as child:
        journal.record([initial, event("other")], path)
        assert child.wait(timeout=15) == 0
    journal.enable_discard_sample(path, campaign_id)  # normal manager resume
    with closing(sample.immutable(path)) as db:
        stored = list(db.execute(f"SELECT {sample.DRAW_COLUMNS} FROM discard_sample_draws ORDER BY event_sequence"))
        assert stored == list(sample.replay_draws(db, seed))
        assert {row[1] for row in stored} == {token, "other", "late"}
        assert stored[0][3:9] == (at(0), "dex", "15-60m", "20-100k", "candidate_cap", sample.SCALE)
        assert stored[0][-1] == 1
        assert next(row for row in stored if row[1] == "late")[7] == "pending"
    assert journal.close_report(path, {"sync_complete": True})["status"] == "COMPLETE"

    journal.record([event("good"), event("bad", stamp="invalid clock")], path)
    assert journal.close_report(path, {"sync_complete": True})["dropped_writes"] == 2
    with closing(sample.immutable(path)) as db:
        assert db.execute("SELECT COUNT(*) FROM candidate_events WHERE token IN ('good','bad')").fetchone() == (0,)
        assert db.execute("SELECT COUNT(*) FROM discard_sample_draws").fetchone() == (3,)


def test_expanded_profile_replays_the_same_draws_and_preserves_ipw(tmp_path):
    from m3m3.campaign.outcome_reference_v2 import OutcomeReferenceV2, replay_scheduler
    from m3m3.campaign.prospective_calibration_campaign_v1 import (
        CampaignPathsV1, CampaignPolicyV1, _policy_from_contract, campaign_contract_v1,
    )

    version = sample.EXPANDED_VERSION
    policy = CampaignPolicyV1(reference_scheduler="v2", reference_requests_per_hour=120, candidate_register=True,
                              discard_sample_requests_per_hour=1, discard_sample_expanded=True)
    with pytest.raises(ValueError, match="expanded discard sampling"):
        CampaignPolicyV1(reference_scheduler="v2", reference_requests_per_hour=121, candidate_register=True,
                         discard_sample_requests_per_hour=1, discard_sample_expanded=True)
    campaign_id = "expanded"
    contract = campaign_contract_v1(CampaignPathsV1(campaign_id, tmp_path), policy, created_at_utc=at(0),
                                   code_head="fixture")
    assert _policy_from_contract(contract) == policy
    assert contract[sample.CONTRACT_KEY] == sample.contract_policy(version)
    assert contract[sample.CONTRACT_KEY]["rates_ppm"] == [
        ["dex", "0-15m", 58_000],
        ["dex", "1-6h", 1_000_000],
        ["dex", "1-7d", 1_000_000],
        ["dex", "15-60m", 1_000_000],
        ["dex", "6-24h", 1_000_000],
        ["dex", "over-7d", 700_000],
        ["launch_curve", "not_applicable", 1_150],
    ]
    seed = sample.campaign_seed(campaign_id, version)
    register = tmp_path / journal.REGISTER_FILENAME
    journal.enable_discard_sample(register, campaign_id, expected_version=version)
    journal.record([event(f"candidate-{i}") for i in range(35)], register)
    journal.record([(*event("curve")[:-1], {"venue": "pump-fun", "venue_class": "launch_curve", "fdv_usd": 20_000})],
                   register)
    now = 110
    worker = OutcomeReferenceV2(
        tmp_path / "outcome-reference.sqlite3", tmp_path / "market", tmp_path / "bridge", tmp_path / "ledger",
        policy.reference_requests_per_hour, clock=lambda: at(now), sample_register=register,
        sample_requests_per_hour=policy.discard_sample_requests_per_hour, strict_sample_priority=True,
        fetch=lambda pools: ({pool: {"assets": {"base": f"solana_{pool.removeprefix('pool-')}"},
                                     "base_token_price_usd": 2, "reserve_in_usd": 100} for pool in pools}, None, None),
    )
    with closing(worker._open()) as db, closing(sample.immutable(register)) as journal_db:
        worker.intake(db)
        worker.tick(db)
        now = 410
        worker.tick(db)
        cutoff = at(500)
        worker.tick(db, final_at=cutoff)
        proof = replay_scheduler(db, cutoff, at(0), 120, 1, strict_sample_priority=True)
        assert proof["peak_rolling_hour_requests"] == 1
        evidence = sample_evidence(journal_db, db, seed, cutoff, scheduler="v2")
        group = evidence["strata"][0]
        assert group["sampled"] == 35 and group["inverse_probability_weight"] == 1
        curve = next(row for row in evidence["strata"] if row["market_state"] == "launch_curve")
        assert curve["seen"] == 1 and curve["probability"] == 0.00115
        assert curve["inverse_probability_weight"] == pytest.approx(1 / curve["probability"])
        assert evidence["sample_only_requests"] == 1
        assert all(count == 0 for count in group["evaluable"].values())
    report_dir = tmp_path / "reports"
    report_dir.mkdir()
    (report_dir / "final-report.json").write_text(json.dumps({
        "campaign_id": campaign_id, "discard_sample": evidence, "candidate_register": {"status": "COMPLETE"},
    }), encoding="utf-8")
    assert sample.verify_closed_sample(tmp_path, campaign_id, worker.bridge, worker.ledger,
                                       expected_version=version, scheduler="v2") == evidence
    assert sample.contract_policy(version)["rates_digest"] != sample.contract_policy()["rates_digest"]


def test_worker_batches_primary_first_restarts_and_excludes_published_tokens(tmp_path):
    campaign_id = "batching"
    token = selected_token(campaign_id)
    register = tmp_path / journal.REGISTER_FILENAME
    journal.enable_discard_sample(register, campaign_id)
    journal.record([event(token)], register)
    bridge, ledger, outcome = (tmp_path / f"{name}.sqlite3" for name in ("bridge", "ledger", "outcome"))
    seconds, calls = 0, []

    def fetch(pools):
        nonlocal seconds
        calls.append(pools)
        seconds += 1
        return {pool: {"assets": {"base": f"solana_{pool.removeprefix('pool-')}"},
                       "base_token_price_usd": 2 if seconds <= 60 else 3,
                       "reserve_in_usd": 20_000} for pool in pools}, None, None

    def collector():
        return OutcomeReferenceV1(outcome, tmp_path / "market", bridge, ledger, 1, clock=lambda: at(seconds), fetch=fetch,
                                  sample_register=register, sample_requests_per_hour=1)

    worker = collector()
    with closing(worker._open()) as db:
        with db:
            worker.register(db, "admitted", "primary", "admitted-origin", at(0),
                            ("pool-primary", "base", None, None, None, None))
        assert not worker.intake(db)
        worker.tick(db)
        assert calls == []  # the admitted entry is due before the next request slot
        seconds = 30
        worker.tick(db)
        assert calls == [("pool-primary", f"pool-{token}")]
        seconds = 300
        worker.tick(db)
        worker.close_cutoff = at(500)
        worker.tick(db, final_at=at(500))
        assert db.execute("SELECT return_fraction FROM sampled_non_admitted WHERE point='exit_300'").fetchone() == (0.5,)
        assert db.execute("SELECT COUNT(*) FROM discard_sample_requests").fetchone() == (0,)
    with closing(sample.immutable(register)) as journal_db, closing(sample.immutable(outcome)) as ref_db:
        evidence = sample_evidence(journal_db, ref_db, sample.campaign_seed(campaign_id), at(500))
        assert evidence["strata"][0]["sampled"] == evidence["strata"][0]["evaluable"]["300"] == 1
        assert evidence["broad_strata"]["dex/15-60m"]["evaluable"]["300"] == 1
        assert evidence["broad_strata"]["dex/1-6h"]["eligible"] == 0

    # A publication without a profile receipt, even before a decision is written,
    # disqualifies the provisional reference from the sample.
    with closing(sqlite3.connect(bridge)) as db, db:
        db.execute("CREATE TABLE decision_intake_trigger_v1(trigger_id TEXT PRIMARY KEY, trigger_json TEXT)")
        db.execute("INSERT INTO decision_intake_trigger_v1 VALUES(?,?)",
                   ("trigger", json.dumps({"identity": {"token_address": token}})))
    # The same selected mint now also has an admission in the journal.
    journal.record([event(token, stage="admission", decision="ADMITTED", stamp=at(505), chain="solana")], register)
    worker = collector()
    seconds = 510
    with closing(worker._open()) as db, closing(sample.immutable(register)) as journal_db, closing(
        sample.immutable(bridge)
    ) as bridge_db:
        assert not worker.intake(db)
        assert not worker.intake(db)
        assert db.execute("SELECT COUNT(*) FROM sampled_non_admitted").fetchone() == (0,)
        evidence = sample_evidence(journal_db, db, sample.campaign_seed(campaign_id), at(510), bridge=bridge_db)
        assert evidence["strata"][0]["seen"] == evidence["strata"][0]["drawn"] == 1
        assert evidence["strata"][0]["excluded_admitted_or_decided"] == 1
        assert evidence["strata"][0]["sampled"] == 0


def test_sample_only_budget_persists_across_restart_and_marks_denials(tmp_path):
    campaign_id = "budget"
    token = selected_token(campaign_id)
    register = tmp_path / journal.REGISTER_FILENAME
    journal.enable_discard_sample(register, campaign_id)
    journal.record([event(token)], register)
    now, requested = 1, []

    def fetch(pools):
        requested.append(pools)
        return {}, "TIMEOUT", None

    def worker():
        return OutcomeReferenceV1(tmp_path / "outcome", tmp_path / "market", tmp_path / "bridge", tmp_path / "ledger",
                                  1, sample_register=register, sample_requests_per_hour=1, clock=lambda: at(now), fetch=fetch)

    first = worker()
    with closing(first._open()) as db:
        first.intake(db)
        first.tick(db)
        assert requested == []
        now = 60
        first.tick(db)
    restarted = worker()
    now = 360
    with closing(restarted._open()) as db:
        restarted.intake(db)
        restarted.tick(db)
        now = 450
        restarted.tick(db, final_at=at(now))
        row = db.execute("SELECT entry_reason,outcome_reason,return_fraction FROM sampled_non_admitted WHERE point='exit_300'")
        assert row.fetchone() == ("TIMEOUT", "SAMPLE_BUDGET_SKIPPED", None)
        assert db.execute("SELECT COUNT(*) FROM discard_sample_requests").fetchone() == (1,)
        assert requested == [(f"pool-{token}",)]


def test_v1_register_resumes_original_draws(tmp_path):
    path = tmp_path / journal.REGISTER_FILENAME
    campaign_id = "legacy"
    seed = sample.campaign_seed(campaign_id, sample.LEGACY_VERSION)
    with closing(journal._open(path)) as db:
        db.executescript(sample.SCHEMA)
        with db:
            db.execute("DROP TABLE discard_sample_policy")
            db.execute("INSERT INTO discard_sample_state VALUES(1,?,0)", (seed,))
    journal.record([event("original")], path)
    with pytest.raises(ValueError, match="DISCARD_SAMPLE_JOURNAL_VERSION_MISMATCH"):
        journal.enable_discard_sample(path, campaign_id, expected_version=sample.VERSION)
    journal.enable_discard_sample(path, campaign_id)
    journal.record([event("after-restart", stamp=at(2))], path)
    with closing(sample.immutable(path)) as db:
        assert sample.journal_version(db) == sample.LEGACY_VERSION
        rows = list(db.execute(f"SELECT {sample.DRAW_COLUMNS} FROM discard_sample_draws ORDER BY event_sequence"))
        assert rows == list(sample.replay_draws(db, seed, sample.LEGACY_VERSION))
        assert [row[8] for row in rows] == [20_000, 20_000]


def test_sample_batches_fill_only_spare_primary_pool_slots(tmp_path):
    register = tmp_path / journal.REGISTER_FILENAME
    journal.enable_discard_sample(register, "full-batches")
    sampled = [f"sample-{i:02}" for i in range(35)]
    journal.record([event(token) for token in sampled], register)
    at_seconds = 30
    calls = []

    def fetch(pools):
        calls.append(pools)
        return {pool: {"assets": {"base": f"solana_{pool.removeprefix('pool-')}"},
                       "base_token_price_usd": 1, "reserve_in_usd": 20_000} for pool in pools}, None, None

    worker = OutcomeReferenceV1(
        tmp_path / "references.sqlite3", tmp_path / "market", tmp_path / "bridge", tmp_path / "ledger",
        1, clock=lambda: at(at_seconds), fetch=fetch, sample_register=register,
        sample_requests_per_hour=sample.DEFAULT_REQUESTS_PER_HOUR,
    )
    primary = tuple(f"pool-primary-{i:02}" for i in range(3))
    with closing(worker._open()) as db:
        with db:
            for pool in primary:
                token = pool.removeprefix("pool-")
                worker.register(db, "decided", token, f"decision-{token}", at(0),
                                (pool, "base", None, None, None, None))
        worker.intake(db)
        worker.tick(db)
        assert calls[0][:len(primary)] == primary and len(calls[0]) == MAX_POOLS
        at_seconds = 90
        worker.tick(db)
        assert calls[1][:len(primary)] == primary and len(calls[1]) == 11
        assert db.execute("SELECT COUNT(*) FROM marks WHERE kind='decided' AND point='entry'").fetchone()[0] == len(primary)
        assert db.execute("SELECT COUNT(*) FROM marks WHERE kind=? AND point='entry'",
                          (sample.PROVISIONAL,)).fetchone()[0] == len(sampled)
        assert db.execute("SELECT COUNT(*) FROM discard_sample_requests").fetchone()[0] == 0


@pytest.mark.parametrize("version", [sample.VERSION, sample.EXPANDED_VERSION])
def test_single_scan_replay_matches_independent_first_events_and_checks_late_overlap(tmp_path, version):
    path = tmp_path / journal.REGISTER_FILENAME
    seed = sample.campaign_seed("single-scan", version)
    journal.enable_discard_sample(path, "single-scan", expected_version=version)
    journal.record([
        event("first", stamp=at(2)), event("first", stamp=at(1), reason="QUEUE_CAP"),
        event("filtered", stage="admission", decision="FILTERED", chain="solana:mainnet"),
        event("other", chain="robinhood"), event("later", stamp=at(501)),
        event("first", stage="admission", decision="ADMITTED", stamp=at(600), chain="solana"),
    ], path)
    worker = OutcomeReferenceV1(tmp_path / "outcome", tmp_path / "market", tmp_path / "bridge",
                                tmp_path / "ledger", 1, sample_register=path, sample_requests_per_hour=0)
    with closing(sample.immutable(path)) as db, closing(worker._open()) as ref:
        first = {}
        for row in db.execute(f"SELECT {sample.EVENT_COLUMNS} FROM candidate_events WHERE {sample.ELIGIBLE} ORDER BY sequence"):
            first.setdefault(row[1], row)
        admissions = set()
        assert list(sample.replay_draws(db, seed, version, admitted=admissions)) == [
            sample.draw(row, seed, version) for row in first.values()
        ]
        assert admissions == {"first"}
        statements = []
        db.set_trace_callback(statements.append)
        with pytest.raises(ValueError, match="DISCARD_SAMPLE_ADMITTED_OVERLAP"):
            sample_evidence(db, ref, seed, at(500))
        scans = [q for q in statements if "FROM candidate_events" in q and "MAX(sequence)" not in q]
        assert len(scans) == 1
