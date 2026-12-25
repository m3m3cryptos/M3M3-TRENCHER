from contextlib import closing
from hashlib import sha256
import os
import shutil
import sqlite3
from unittest.mock import Mock
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pytest

from m3m3.campaign import candidate_register_v1 as journal
from m3m3.campaign import close_certification_v1 as cert
from m3m3.campaign import discard_sample_v1 as sample
from m3m3.campaign import liquidity_diagnostics_v1 as diagnostics
from m3m3.campaign import reference_coverage_v1 as coverage_module
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.decision.signal_contract_v1 import canonical_digest


def test_flag_off_contract_bytes_from_963030d(tmp_path):
    policy = campaign.CampaignPolicyV1(
        reference_scheduler="v2", reference_requests_per_hour=120, discard_sample_requests_per_hour=12,
        candidate_register=True, liquidity_loss_verification=True, prioritize_reference_liquidity=True,
        discard_sample_expanded=True,
    )
    contract = campaign.campaign_contract_v1(
        campaign.CampaignPathsV1("golden", PurePosixPath("/shadow")), policy,
        created_at_utc="2026-12-01T00:00:00Z", code_head="a" * 40,
    )
    target = tmp_path / "contract.json"
    campaign._atomic_json(target, contract)
    assert sha256(target.read_bytes()).hexdigest() == "4d01f5bca3d64611de4e94be03c3a2d472acf3b6c6ff63d9bfaef926dc308156"
    assert campaign._policy_from_contract(contract) == policy


@pytest.mark.parametrize("remaining,expected", [(3600, 379.875), (561, 0), (1, 0)])
def test_sample_protects_cleanup_replay_and_coverage(remaining, expected, monkeypatch):
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager.policy = campaign.CampaignPolicyV1(
        reference_scheduler="v2", discard_sample_requests_per_hour=12, candidate_register=True,
        close_certification=True,
    )
    manager._sample_budget = {}
    manager._candidate_register_close = {"status": "COMPLETE"}
    manager._cleanup_reserve = 251
    manager._close_deadline = 100 + remaining
    monkeypatch.setattr(campaign.time, "monotonic", lambda: 100)
    proof = manager._audit_discard_sample(SimpleNamespace(), {"worker_error": None})
    assert proof["status"] == "INCOMPLETE"
    assert manager._sample_budget["allocated_seconds"] == expected
    assert manager._sample_budget["protected_seconds"] == 561
    if not expected:
        assert "TimeoutError" in proof["reason"]


def test_missing_mandatory_proof_cannot_pass():
    contract = {"code_head": "a" * 40, "campaign_id": "test", "contract_digest": "b" * 64}
    for missing in cert.REQUIRED:
        remaining = {k: {"status": "PASS"} for k in cert.REQUIRED if k != missing}
        assert cert.receipt(contract, None, None, remaining)["verdict"] == "FAIL"


def test_temporal_scan_requires_a_present_store_and_final_rows(tmp_path):
    path = tmp_path / "feature-evidence.sqlite3"
    assert campaign._temporal_audit(path)["status"] == "INCOMPLETE"
    with closing(sqlite3.connect(path)) as db:
        db.execute("""CREATE TABLE feature_evidence_snapshot_v1(
            snapshot_id, evaluated_at_utc, observed_at_utc, source_cutoff_utc, payload_json, availability)""")
        assert campaign._temporal_audit(path)["status"] == "INCOMPLETE"
        at = "2026-01-01T00:00:00Z"
        db.execute("INSERT INTO feature_evidence_snapshot_v1 VALUES ('a',?,?,?,'{}','PENDING')", (at, at, at))
        db.commit()
        assert campaign._temporal_audit(path)["status"] == "INCOMPLETE"
        db.execute("UPDATE feature_evidence_snapshot_v1 SET availability='AVAILABLE'")
        db.commit()
        scan = campaign._temporal_audit(path)
        assert scan["status"] == "COMPLETE" and scan["checked"] == 1 and scan["violations"] == 0


@pytest.fixture(scope="module")
def unknown_coverage(tmp_path_factory):
    from test_reference_coverage_v1 import at, capture

    root = tmp_path_factory.mktemp("unknown")
    _, bridges, _ = capture(root)
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", liquidity_loss_verification=True,
                                       liquidity_adjudication=True)
    campaign._atomic_json(root / "contract.json", {"policy": policy.to_dict()})
    return coverage_module.read_coverage_metrics(root, at(450), bridges, chains=("solana",))


@pytest.fixture
def proofs(tmp_path, unknown_coverage):
    paths = campaign.CampaignPathsV1.create("test", tmp_path)
    root = paths.root
    reports = root / "reports"
    reports.mkdir(parents=True)
    paths.state_log.write_bytes(b"{}\n")
    campaign._atomic_json(reports / "close-attempts/001/retry.json", {"status": "COMPLETE"})
    paths.market_root.mkdir(parents=True)
    paths.market_db.write_bytes(b"market data")
    (root / "process").mkdir()
    (root / "process/gecko-budget.sqlite3").write_bytes(b"budget data")
    paths.feature_root.mkdir(parents=True)
    paths.intake_root("solana").mkdir(parents=True)
    (paths.intake_root("solana") / "bridge-state.sqlite3").write_bytes(b"synthetic bridge")
    for path in (root / cert.REGISTER_FILENAME, root / "outcome-reference.sqlite3",
                 paths.feature_root / "feature-evidence.sqlite3"):
        path.touch()
    policy = dict(close_certification=True, chains=["solana"], finalization_timeout_seconds=4200, replay_timeout_seconds=300,
                  liquidity_loss_verification=True, liquidity_adjudication=True, liquidity_follow_up_seconds=3600)
    contract = dict(campaign_id="test", code_head="a" * 40, policy=policy, chains=["solana"],
                    roots={"feature_evidence": str(paths.feature_root)})
    contract[sample.CONTRACT_KEY] = {"version": sample.VERSION}
    contract["contract_digest"] = canonical_digest(contract)
    campaign._atomic_json(paths.contract, contract)
    cutoff = unknown_coverage["cutoff_utc"]
    seal = dict(campaign_id="test", code={"head": contract["code_head"]}, cutoff_utc=cutoff,
                contract_digest=contract["contract_digest"], evidence_prefix_heads={"stream": 1})
    seal["seal_digest"] = canonical_digest(seal)
    complete = dict(status="COMPLETE", cutoff_utc=cutoff)
    draw = dict(**complete, version=sample.VERSION, cohort=sample.COHORT, strata=[],
                point_digest="c" * 64, draw_digest="d" * 64)
    scheduler = dict(**complete, scheduler="v2", input_output_digest="e" * 64, liquidity_lookup_digest="f" * 64)
    coverage = unknown_coverage
    phases = [dict(phase=name, status="COMPLETE", started_elapsed_seconds=i, completed_elapsed_seconds=i+1)
              for i, name in enumerate(cert.PHASES)]
    phases[2]["discard_sample"] = dict(remaining_seconds=4198, protected_seconds=561,
                                       allocated_seconds=454.625, elapsed_seconds=0.1)
    phases[3]["allocated_seconds"] = 300
    budget = dict(campaign_id="test", status="COMPLETE", global_budget_seconds=4200, replay_tail_budget_seconds=300,
                  elapsed_seconds=6, remaining_seconds=4194, margin_seconds=4194, cleanup_report_reserve_seconds=251,
                  cleanup_estimate=dict(sweep_seconds=1, sweep_bytes=100, additional_store_bytes={},
                                        projected_replay_bytes=0, manifest_bytes=100,
                                        hash_bytes_per_second=cert.HASH_BYTES_PER_SECOND),
                  current_phase=None, phases=phases, stop_seal_digest=seal["seal_digest"])
    cleanup = dict(campaign_id="test", reason=None, sqlite_integrity_failures=[], sqlite_diagnostic_errors={},
                   databases={"db": dict(quick_check="ok", integrity_check="ok", wal_present=False, shm_present=False)},
                   unresolved_pending_work=0, residual_sidecars=[], open_writers=0, orphan_processes=[])
    final = dict(campaign_id="test", cutoff_utc=cutoff, stop_seal_digest=seal["seal_digest"], replay_status="MATCH",
                 candidate_register=dict(status="COMPLETE", sync_complete=True, dropped_writes=0, receipt_errors=[]),
                 discard_sample=draw, reference_scheduler=scheduler, reference_coverage_digest=canonical_digest(coverage),
                 evidence_prefix_heads=seal["evidence_prefix_heads"], identity_status="MATCH", identity_failures=0,
                 duplicate_finals=0, temporal_status="COMPLETE", temporal_checked=1, temporal_violations=0, pending=0,
                 cleanup_residual_sidecars=[], drain=dict(boundary_utc=cutoff, blocking_total_complete=True,
                 admission_closed=True, blocking_total=0, admitted_delta=0, provider_activity={"requests_in_flight": 0}))
    for name, data in {
        "stop-seal": seal, "reference-coverage": coverage, "final-cleanup": cleanup, "finalization-budget": budget,
        "replay": dict(campaign_id="test", status="MATCH", chains={"solana": {"status": "MATCH"}}),
        "outcome-reference": dict(worker_running=False, discard_sample=draw, scheduler_evidence=scheduler),
    }.items():
        campaign._atomic_json(reports / f"{name}.json", data)
    files = cert.manifest.capture(root)
    campaign._atomic_json(root / cert.manifest.MANIFEST, files)
    receipt = cert.evaluate(root, contract, final, ("solana",), files=files)
    assert receipt["verdict"] == "PASS", receipt
    campaign._atomic_json(reports / "final-report.json", dict(final, certification=receipt))
    campaign._atomic_json(paths.finalization, dict(campaign_id="test", admission_closed=True, certification_verdict="PASS",
                          finalization_status="COMPLETE",
                          finalization_phase="CLOSED", stop_seal_digest=seal["seal_digest"], certification=receipt))
    campaign._atomic_json(paths.lifecycle, dict(campaign_id="test", state="CLOSED", certification_verdict="PASS", certification=receipt))
    campaign._atomic_json(root / cert.manifest.PUBLICATION, cert.manifest.publication(root, receipt))
    assert cert.verified(root, contract, campaign._read_json(paths.lifecycle), ("solana",))
    return paths, contract


@pytest.mark.parametrize("damage", ["missing_follow_up", "missing_decision", "matured", "incomplete", "label",
                                    "truncated", "missing_cell", "unseen_contradiction"])
def test_justified_unknown_passes_but_incomplete_coverage_fails(proofs, damage):
    paths, contract = proofs
    target = paths.root / "reports/reference-coverage.json"
    data = campaign._read_json(target)
    final = campaign._read_json(paths.root / "reports/final-report.json")
    decision, = data["liquidity_adjudication"]
    assert decision["status"] == "UNKNOWN"
    assert cert.evaluate(paths.root, contract, final, ("solana",))["verdict"] == "PASS"
    if damage == "missing_follow_up":
        del decision["follow_up"]
    elif damage == "missing_decision":
        data["liquidity_adjudication"].clear()
    elif damage == "missing_cell":
        data["rows"].pop(0)  # Leave a counted decision with no matching horizon.
        assert not diagnostics.complete(data, contract["policy"])
    elif damage in ("truncated", "unseen_contradiction"):
        # Keep both summaries consistent so only the evidence check can reject the report.
        group = data["rows"][0]["liquidity_by_universe"][decision["universe"]]
        follow = decision["follow_up"]
        if damage == "truncated":
            follow["truncated"] = False
        else:
            follow.update(category="later_contradicting_evidence", lookup_ids=[7], contradicting_lookup_ids=[8])
        for split in (group["uncertain"], group["original_losses_to_unknown"]):
            if damage == "truncated":
                split["truncated"] = 0
            else:
                split["insufficient_follow_up"] = 0
                split["later_contradicting_evidence"] = 1
    elif damage == "matured":
        data["rows"][0]["matured"] += 1
    elif damage == "label":
        del data["rows"][0]["independent_verification"]
    else:
        data["status"] = "INCOMPLETE"
    campaign._atomic_json(target, data)
    final["reference_coverage_digest"] = canonical_digest(data)
    result = cert.evaluate(paths.root, contract, final, ("solana",))
    assert result["proofs"]["reference_coverage"]["status"] == result["verdict"] == "FAIL"


@pytest.mark.parametrize("source,key,value,proof", [
    ("final-report", "identity_failures", 1, "identity"),
    ("final-report", "identity_failures", False, "identity"),
    ("final-report", "identity_failures", 0.0, "identity"),
    ("final-report", "cleanup_residual_sidecars", ["db-wal"], "sidecars"),
    ("final-report", "drain.boundary_utc", "2026-01-01T00:00:01.000000Z", "drain"),
    ("final-report", "duplicate_finals", 1, "identity"),
    ("final-report", "candidate_register.dropped_writes", 1, "candidate_register"),
    ("final-report", "candidate_register.sync_complete", False, "candidate_register"),
    ("final-report", "candidate_register.receipt_errors", ["bad"], "candidate_register"),
    ("final-report", "temporal_checked", 0, "temporal"),
    ("final-report", "temporal_violations", 1, "temporal"),
    ("final-report", "temporal_status", None, "temporal"),
    ("final-report", "reference_coverage_digest", "1" * 64, "reference_coverage"),
    ("replay", "chains.extra", {"status": "MATCH"}, "replay"),
    ("replay", "chains.solana.status", "DIVERGED", "replay"),
    ("replay", "chains", ["solana"], "replay"),
    ("stop-seal", "code.head", "b" * 40, "stop_seal"),
    ("outcome-reference", "discard_sample.point_digest", "1" * 64, "discard_sample"),
    ("outcome-reference", "scheduler_evidence.input_output_digest", "2" * 64, "reference_scheduler"),
    ("outcome-reference", "worker_running", None, "reference_worker"),
    ("final-report", "drain.blocking_total", 1, "drain"),
    ("final-report", "drain.admitted_delta", 1, "drain"),
    ("final-report", "drain.admission_closed", False, "drain"),
    ("final-report", "drain.provider_activity.requests_in_flight", 1, "provider"),
    ("final-report", "pending", 1, "pending"),
    ("final-cleanup", "unresolved_pending_work", 1, "pending"),
    ("final-cleanup", "databases.db.quick_check", "bad", "sqlite"),
    ("final-cleanup", "databases.db.integrity_check", "bad", "sqlite"),
    ("final-cleanup", "databases.db.wal_present", True, "sidecars"),
    ("final-cleanup", "databases.db.shm_present", True, "sidecars"),
    ("final-cleanup", "residual_sidecars", ["db-wal"], "sidecars"),
    ("final-cleanup", "open_writers", 1, "processes"),
    ("final-cleanup", "orphan_processes", [123], "processes"),
    ("finalization-budget", "margin_seconds", -1, "budget"),
    ("finalization-budget", "elapsed_seconds", 999, "budget"),
    ("finalization-budget", "phases", [], "budget"),
    ("lifecycle", "certification.digest", "x", None),
    ("finalization", "certification.digest", "x", None),
    ("finalization", "admission_closed", False, None),
    ("lifecycle", "certification_verdict", "FAIL", None),
    ("finalization", "certification_verdict", "FAIL", None),
])
def test_one_broken_link_blocks_certification(proofs, source, key, value, proof):
    paths, contract = proofs
    reports = paths.root / "reports"
    path = paths.lifecycle if source == "lifecycle" else reports / f"{source}.json"
    data = target = campaign._read_json(path)
    *parents, field = key.split(".")
    for parent in parents:
        target = target[parent]
    target[field] = value
    if source == "stop-seal":
        # Rehash and relink so only the head comparison can reject this seal.
        del data["seal_digest"]
        data["seal_digest"] = canonical_digest(data)
        for other in ("final-report", "finalization", "finalization-budget"):
            linked = reports / f"{other}.json"
            campaign._atomic_json(linked, dict(campaign._read_json(linked), stop_seal_digest=data["seal_digest"]))
    campaign._atomic_json(path, data)
    if proof:
        final = campaign._read_json(reports / "final-report.json")
        result = cert.evaluate(paths.root, contract, final, ("solana",))
        assert result["verdict"] == "FAIL" and result["proofs"][proof]["cause"]
        assert [k for k, v in result["proofs"].items() if v["status"] == "FAIL"] == [proof]
    assert not cert.verified(paths.root, contract, campaign._read_json(paths.lifecycle), ("solana",))


@pytest.mark.parametrize("field,proof", [("dropped_writes", "candidate_register"), ("requests_in_flight", "provider")])
@pytest.mark.parametrize("damage", ["missing", "null"])
def test_counter_requires_explicit_zero(proofs, field, proof, damage):
    paths, contract = proofs
    final = campaign._read_json(paths.root / "reports/final-report.json")
    counters = final[proof] if proof == "candidate_register" else final["drain"]["provider_activity"]
    if damage == "missing":
        del counters[field]
    else:
        counters[field] = None
    result = cert.evaluate(paths.root, contract, final, ("solana",))
    assert result["proofs"][proof]["status"] == result["verdict"] == "FAIL"


def test_empty_store_inventory_fails_sqlite_proof(proofs):
    paths, contract = proofs
    path = paths.root / "reports/final-cleanup.json"
    campaign._atomic_json(path, dict(campaign._read_json(path), databases={}))
    final = campaign._read_json(paths.root / "reports/final-report.json")
    result = cert.evaluate(paths.root, contract, final, ("solana",))
    # Sidecars also fail here. Check the SQLite proof independently.
    assert result["proofs"]["sqlite"]["status"] == "FAIL"


@pytest.mark.parametrize("damage", ["negative", "deadline", "overlap"])
def test_budget_rejects_bad_sample_or_phase_timing(proofs, damage):
    paths, contract = proofs
    budget = campaign._read_json(paths.root / "reports/finalization-budget.json")
    phases = budget["phases"]
    # Leave enough room inside FREEZE for a sample at its exact deadline.
    for row in phases[3:]:
        row["started_elapsed_seconds"] += 500
        row["completed_elapsed_seconds"] += 500
    phases[2]["completed_elapsed_seconds"] += 500
    budget.update(elapsed_seconds=506, remaining_seconds=3694, margin_seconds=3694)
    seal = budget["stop_seal_digest"]
    assert cert._coherent_budget(budget, contract, seal)
    timing = phases[2]["discard_sample"]
    if damage == "overlap":
        phases[1]["started_elapsed_seconds"] = 0.9
    else:
        timing["elapsed_seconds"] = -0.01 if damage == "negative" else timing["allocated_seconds"]
    assert not cert._coherent_budget(budget, contract, seal)


def test_tampered_seal_without_rehash_fails_its_own_proof(proofs):
    paths, contract = proofs
    seal = campaign._read_json(paths.stop_seal)
    campaign._atomic_json(paths.stop_seal, dict(seal, extra="tampered"))
    final = campaign._read_json(paths.root / "reports/final-report.json")
    result = cert.evaluate(paths.root, contract, final, ("solana",))
    assert result["proofs"]["stop_seal"]["status"] == result["verdict"] == "FAIL"


@pytest.mark.parametrize("policy", [None, [], ["bad"], "bad", 1, {"close_certification": "yes"}])
def test_status_fails_closed_on_malformed_policy(proofs, policy):
    paths, contract = proofs
    for lifecycle in (campaign._read_json(paths.lifecycle), {"state": "RUNNING"}):
        fields = cert.status_fields(paths.root, dict(contract, policy=policy), lifecycle, ("solana",))
        assert fields == {"certification_verdict": "FAIL"}


def test_feature_store_must_still_exist(proofs):
    paths, contract = proofs
    (paths.feature_root / "feature-evidence.sqlite3").unlink()
    final = campaign._read_json(paths.root / "reports/final-report.json")
    assert cert.evaluate(paths.root, contract, final, ("solana",))["proofs"]["temporal"]["status"] == "FAIL"
    assert not cert.verified(paths.root, contract, campaign._read_json(paths.lifecycle), ("solana",))


def test_publish_rechecks_receipt_even_without_strict_attribute(proofs):
    paths, contract = proofs
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager.paths, manager.contract, manager.chains = paths, contract, ("solana",)
    manager.policy = SimpleNamespace(close_certification=True)
    (paths.root / "reports/replay.json").write_text("{}")
    with pytest.raises(ValueError, match="CLOSE_CERTIFICATION_CHANGED"):
        manager._publish_close({"recorded_at_utc": "2026-01-01T00:00:00Z", "checkpoint_id": "test"}, [])
    assert campaign._read_json(paths.lifecycle)["certification_verdict"] == "PASS"


@pytest.mark.parametrize("duration,accepted", [(250.999999, True), (251, True), (251.000001, False)])
def test_receipt_checks_cleanup_through_budget_publication(proofs, duration, accepted):
    paths, contract = proofs
    ledger = paths.root / "reports/finalization-budget.json"
    budget = campaign._read_json(ledger)
    elapsed = budget["phases"][4]["started_elapsed_seconds"] + duration
    budget.update(elapsed_seconds=elapsed, remaining_seconds=4200-elapsed, margin_seconds=4200-elapsed)
    campaign._atomic_json(ledger, budget)
    final = campaign._read_json(paths.root / "reports/final-report.json")
    campaign._atomic_json(paths.root / cert.manifest.MANIFEST, cert.manifest.capture(paths.root))
    receipt = cert.evaluate(paths.root, contract, final, ("solana",))
    proof = receipt["proofs"]["budget"]
    assert proof["cleanup_report_seconds"] == duration
    assert proof["cleanup_report_reserve_seconds"] == 251
    assert (receipt["verdict"] == "PASS") is accepted
    assert cert._coherent_budget(budget, contract, budget["stop_seal_digest"]) is accepted
    if not accepted:
        assert proof["cause"] == "CLEANUP_REPORT_RESERVE_EXCEEDED"
    for path in (paths.lifecycle, paths.finalization, paths.root / "reports/final-report.json"):
        campaign._atomic_json(path, {**campaign._read_json(path), "certification": receipt})
    campaign._atomic_json(paths.root / cert.manifest.PUBLICATION, cert.manifest.publication(paths.root, receipt))
    assert cert.verified(paths.root, contract, campaign._read_json(paths.lifecycle), ("solana",)) is accepted


def test_reserve_failure_alone_disqualifies_an_otherwise_coherent_budget(proofs):
    paths, contract = proofs
    ledger = paths.root / cert.manifest.BUDGET
    budget = campaign._read_json(ledger)
    assert cert._coherent_budget(budget, contract, budget["stop_seal_digest"])
    campaign._atomic_json(ledger, {**budget, "reserve_failure": cert.RESERVE_UNAVAILABLE})
    final = campaign._read_json(paths.root / "reports/final-report.json")
    receipt = cert.evaluate(paths.root, contract, final, paths.chains)
    assert receipt["verdict"] == "FAIL"
    assert {name for name, proof in receipt["proofs"].items() if proof["status"] != "PASS"} == {"budget"}
    assert receipt["proofs"]["budget"]["cause"] == "CLEANUP_REPORT_RESERVE_UNAVAILABLE"


def test_reserve_prices_entire_cleanup_inventory_and_future_replay(tmp_path):
    paths = campaign.CampaignPathsV1.create("test", tmp_path)
    for path, size in (
        (paths.market_db, 700), (paths.runtime_root("solana") / "state/runtime.sqlite3", 200),
        (paths.runtime_root("solana") / "ledger/shadow-decisions.sqlite3", 100),
        (paths.root / cert.REGISTER_FILENAME, 500), (paths.root / "outcome-reference.sqlite3", 50),
        (paths.root / "process/gecko-budget.sqlite3", 10), (paths.root / "replay/rolling/db.sqlite3", 100),
        (paths.market_root / "other.sqlite3", 30), (paths.market_root / "other.sqlite3-wal", 10),
        (paths.state_log, 17), (paths.root / "reports/replay.json", 23),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(bytes(size))
    estimate = campaign._cleanup_estimate(paths, 300)
    assert estimate["sweep_bytes"] == 1000
    assert estimate["projected_replay_bytes"] == 300
    assert sorted(estimate["additional_store_bytes"].values()) == [10, 40, 50, 100, 500]
    # Include the Gecko budget and both carrier passes over the journal.
    assert estimate["manifest_bytes"] == 1700 + 2 * 17 + 23
    assert estimate["hash_bytes_per_second"] == 100 * 1024**2
    assert cert.estimated_reserve(estimate) == 751
    # Include non-SQLite evidence and future replay bytes in the hash pass.
    estimate["manifest_bytes"] = 8 * cert.HASH_BYTES_PER_SECOND
    assert cert.estimated_reserve(estimate) == 761
    estimate["hash_bytes_per_second"] *= 2
    with pytest.raises(ValueError, match="INVALID_MANIFEST_ESTIMATE"):
        cert.estimated_reserve(estimate)


@pytest.fixture
def vanishing(tmp_path, monkeypatch):
    """Delete one listed file just before or just after the walk stats it."""
    paths = campaign.CampaignPathsV1.create("test", tmp_path)

    def arm(name, *, after_lstat, folder="process"):
        kept, target = paths.root / "process/kept.json", paths.root / folder / name
        kept.parent.mkdir(parents=True, exist_ok=True)
        kept.write_bytes(bytes(7))
        target.write_bytes(bytes(1000))
        lstat = Path.lstat

        def race(path):
            if path != target:
                return lstat(path)
            info = lstat(path) if after_lstat else None
            target.unlink(missing_ok=True)
            return info or lstat(path)

        monkeypatch.setattr(Path, "lstat", race)
        return paths

    return arm


@pytest.mark.parametrize("after_lstat", [False, True])
@pytest.mark.parametrize("folder,name", [("", "outcome-reference.sqlite3-journal"),
                                         ("process", "gecko-budget.sqlite3-journal")])
def test_cleanup_estimate_survives_a_live_reference_commit(vanishing, folder, name, after_lstat):
    paths = vanishing(name, folder=folder, after_lstat=after_lstat)
    assert campaign._cleanup_estimate(paths, 1)["manifest_bytes"] == 7


def test_cleanup_estimate_does_not_hide_an_unreadable_journal():
    journal = Path("outcome-reference.sqlite3-journal")
    with pytest.raises(PermissionError):
        cert.manifest._live_stat(journal, Mock(side_effect=PermissionError))


@pytest.mark.parametrize("after_lstat", [False, True])
@pytest.mark.parametrize("name", ["gecko-budget.sqlite3", "gecko-budget.sqlite3-wal", "report.json", "other-journal"])
def test_cleanup_estimate_rejects_any_other_missing_file(vanishing, name, after_lstat):
    paths = vanishing(name, after_lstat=after_lstat)
    with pytest.raises(FileNotFoundError):
        cert.manifest.evidence_bytes(paths)


@pytest.mark.parametrize("after_lstat", [False, True])
def test_sealed_capture_stays_strict_about_missing_journals(vanishing, after_lstat):
    paths = vanishing("gecko-budget.sqlite3-journal", after_lstat=after_lstat)
    with pytest.raises(FileNotFoundError):
        cert.manifest.capture(paths.root)


def test_sealed_check_stays_strict_about_missing_journals(vanishing):
    paths = vanishing("gecko-budget.sqlite3-journal", after_lstat=False)
    with pytest.raises(FileNotFoundError):
        cert.manifest.check(paths.root, {"any": {}}, full=False)


def test_cleanup_reserve_is_rounded_up_with_safety_factor():
    assert cert.cleanup_reserve(1) == 251
    assert cert.cleanup_reserve(300.1) == 376


@pytest.mark.parametrize("timeout", [None, 1326, 1327])
def test_start_checks_sample_budget_before_creating_campaign(tmp_path, monkeypatch, capsys, timeout):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    create = Mock(side_effect=RuntimeError("start accepted"))
    monkeypatch.setattr(campaign, "create_campaign_v1", create)
    args = ["start", "--close-certification", "--discard-sample", "--reference-scheduler", "v2",
            "--admission-profile-solana", "a" * 64, "--evidence-provenance-version",
            campaign.EVIDENCE_PROVENANCE_VERSION_V1]
    if timeout:
        args += ["--finalization-timeout-seconds", str(timeout)]
    if timeout == 1327:
        with pytest.raises(RuntimeError, match="start accepted"):
            campaign.main(args)
        create.assert_called_once()
    else:
        with pytest.raises(SystemExit) as exc:
            campaign.main(args)
        assert exc.value.code == 2 and ">= 1327 for at least 32s" in capsys.readouterr().err
        create.assert_not_called()


def test_create_campaign_rejects_insufficient_certified_budget(tmp_path):
    from test_admission_bridge_v1 import starter

    profiles = dict.fromkeys(campaign.CHAINS, starter(tmp_path)["digest"])
    policy = campaign.CampaignPolicyV1(
        reference_scheduler="v2", discard_sample_requests_per_hour=12, candidate_register=True,
        close_certification=True, finalization_timeout_seconds=1326,
    )
    with pytest.raises(ValueError, match="INSUFFICIENT_CLOSE_CERTIFICATION_BUDGET"):
        campaign.create_campaign_v1("short", policy, repository_root=tmp_path, code_head="a" * 40,
                                    admission_digests=profiles,
                                    evidence_provenance_version=campaign.EVIDENCE_PROVENANCE_VERSION_V1)
    assert not campaign.CampaignPathsV1.create("short", tmp_path).root.exists()


def _finish_sample_at(monkeypatch, tmp_path, finished):
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager.policy = SimpleNamespace(close_certification=True, replay_timeout_seconds=300, reference_scheduler="v2")
    manager._sample_budget, manager._cleanup_reserve, manager._close_deadline = {}, 251, 641
    manager._candidate_register_close = {"status": "COMPLETE"}
    manager.contract, manager.paths = {}, SimpleNamespace(campaign_id="test")
    clock = Mock(return_value=0)
    monkeypatch.setattr(campaign.time, "monotonic", clock)
    monkeypatch.setattr(campaign, "readonly", lambda path: Mock())
    monkeypatch.setattr(sample, "journal_version", lambda *a, **k: sample.VERSION)
    monkeypatch.setattr(sample, "table_exists", lambda *a: True)

    def finish(*args, **kwargs):
        # A second reading after the decision would cross the deadline.
        clock.side_effect = [finished, 10.000001]
        return {"status": "COMPLETE"}

    monkeypatch.setattr(campaign, "sample_evidence", finish)
    path = tmp_path / "fixture"
    path.touch()
    reference = SimpleNamespace(sample_register=path, path=path, bridge=path, ledger=path, close_cutoff="cut")
    result = manager._audit_discard_sample(reference, {"worker_error": None})
    return result, manager._sample_budget


def test_completed_sample_returned_after_deadline_is_incomplete(monkeypatch, tmp_path):
    result, budget = _finish_sample_at(monkeypatch, tmp_path, 10)
    assert result["status"] == "INCOMPLETE" and "TimeoutError" in result["reason"]
    assert budget["elapsed_seconds"] == budget["allocated_seconds"] == 10


def test_sample_elapsed_uses_the_deadline_check_instant(monkeypatch, tmp_path):
    result, budget = _finish_sample_at(monkeypatch, tmp_path, 9.999999)
    assert result["status"] == "COMPLETE"
    assert budget["elapsed_seconds"] == 9.999999 < budget["allocated_seconds"]


@pytest.mark.parametrize("certified,admission,recovering,expected", [
    (True, True, False, 1), (False, True, False, 0), (True, False, False, 0), (True, True, True, 0),
])
def test_only_manager_at_certified_intake_creates_indexes(tmp_path, monkeypatch, certified, admission, recovering, expected):
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager.paths = campaign.CampaignPathsV1.create("test", tmp_path)
    manager.policy = SimpleNamespace(close_certification=certified)
    manager.contract = {"code_head": "a" * 40}
    manager.chains, manager.bridges, manager.strict_evidence = ("solana",), {}, True
    manager.admission_profiles = {"solana": SimpleNamespace(material_change_bps=None)} if admission else {}
    bridge = Mock()
    monkeypatch.setattr(campaign, "DurableDecisionIntakeBridgeV1", bridge)
    manager._open_intake_bridges(recovering_close=recovering)
    assert bridge.return_value.state.enable_close_proof_indexes.call_count == expected


def test_no_reader_or_worker_enables_close_indexes():
    source = Path(campaign.__file__).parents[1]
    callers = [path for path in source.rglob("*.py")
               if ".enable_close_proof_indexes(" in path.read_text(encoding="utf-8")]
    assert callers == [Path(campaign.__file__)]


def test_standalone_reassessment_cli_blocks_failed_campaign_before_dataset_read(proofs, tmp_path, capsys):
    from m3m3.campaign import calibration_readiness_reassessment_v2 as cli

    paths, contract = proofs
    campaign._atomic_json(paths.contract, contract)
    lifecycle = campaign._read_json(paths.lifecycle)
    lifecycle["certification"]["verdict"] = "FAIL"
    campaign._atomic_json(paths.lifecycle, lifecycle)
    output = tmp_path / "readiness.json"
    assert cli.main(["build", "--evidence-root", str(paths.feature_root), "--dataset-root", str(tmp_path),
                     "--output", str(output)]) == 2
    assert cert.FAILED in capsys.readouterr().out and not output.exists()


def test_standalone_cli_requires_lifecycle_receipt_even_if_policy_flag_removed(proofs, tmp_path, capsys):
    from m3m3.campaign import calibration_readiness_reassessment_v2 as cli

    paths, contract = proofs
    del contract["policy"]["close_certification"]
    campaign._atomic_json(paths.contract, contract)
    output = tmp_path / "readiness.json"
    assert cli.main(["build", "--evidence-root", str(paths.feature_root), "--dataset-root", str(tmp_path),
                     "--output", str(output)]) == 2
    assert cert.FAILED in capsys.readouterr().out and not output.exists()


def _record_match(paths):
    lifecycle = campaign._read_json(paths.lifecycle)
    head = lifecycle["certification"]["code_head"]
    result = dict(schema_version="m3m3-offline-replay/v1", campaign_id=paths.campaign_id,
                  campaign_state="CLOSED", code_head=head, executed_code_head=head, code_head_match=True,
                  sources_unchanged=True, executed_tree_clean=True, status="MATCH", chains={"solana": {"status": "MATCH"}},
                  certification=dict(status="MATCH", digest=lifecycle["certification"]["digest"]),
                  reference_scheduler=dict(status="MATCH"), discard_sample=dict(status="MATCH"))
    campaign._atomic_json(paths.readiness_root / "offline-replay.json", result)
    return result


@pytest.mark.parametrize("target", ["manifest", "publication", "lifecycle", "finalization", "final-report"])
def test_missing_or_damaged_manifest_fails_closed(proofs, target):
    paths, contract = proofs
    if target == "manifest":
        # Relink the carriers and outer digest, leaving only the manifest digest invalid.
        receipt = campaign._read_json(paths.lifecycle)["certification"]
        receipt["proofs"]["evidence_manifest"]["digest"] = "0" * 64
        receipt["digest"] = canonical_digest({k: v for k, v in receipt.items() if k != "digest"})
        for name in cert.manifest.CARRIERS:
            path = paths.root / name
            campaign._atomic_json(path, {**campaign._read_json(path), "certification": receipt})
        campaign._atomic_json(paths.root / cert.manifest.PUBLICATION, cert.manifest.publication(paths.root, receipt))
    elif target == "publication":
        (paths.root / cert.manifest.PUBLICATION).unlink()
    else:
        path = paths.lifecycle if target == "lifecycle" else paths.root / f"reports/{target}.json"
        path.unlink()
    status = campaign.campaign_status_v1(paths)
    assert status["certification_verdict"] == "FAIL" and "CHANGED" in status["certification_cause"]
    assert cert.FAILED in status["readiness_blockers"]
    assert not cert.verified(paths.root, contract, status["lifecycle"], paths.chains)


@pytest.mark.parametrize("late", ["pending", "tmp", "json", "memory", "active"])
def test_fresh_manifest_cannot_bless_late_drop_evidence(proofs, late, monkeypatch):
    paths, contract = proofs
    final = campaign._read_json(paths.root / "reports/final-report.json")
    assert final["candidate_register"]["dropped_writes"] == 0
    path = paths.root / journal.REGISTER_FILENAME
    directory = path.with_suffix(".drops")
    if late == "memory":
        # A failed publication can leave no file at all.
        with monkeypatch.context() as patch:
            patch.setattr(Path, "mkdir", Mock(side_effect=PermissionError))
            journal.record_drop(path, "admission_sync", ValueError())
        assert not directory.exists()
    elif late == "active":
        journal._mark_writer(path)
        journal._receipt_path(path).with_suffix(".pending").unlink()
    else:
        directory.mkdir()
        entry = directory / f"123-late.{late}"
        if late == "json":
            campaign._atomic_json(entry, {"dropped_writes": 1, "first_error": {}})
        else:
            entry.touch()
    files = cert.manifest.capture(paths.root)
    if late in ("pending", "tmp", "json"):
        assert entry.relative_to(paths.repository_root).as_posix() in files
    result = cert.evaluate(paths.root, contract, final, paths.chains, files=files)
    assert result["proofs"]["evidence_manifest"]["status"] == "PASS"
    assert result["proofs"]["candidate_register"]["status"] == result["verdict"] == "FAIL"


def test_manifest_covers_local_evidence_and_receipt_carriers(proofs):
    paths, _ = proofs
    receipt = campaign._read_json(paths.lifecycle)["certification"]
    proof = receipt["proofs"]["evidence_manifest"]
    assert "files" not in proof
    files = campaign._read_json(paths.root / cert.manifest.MANIFEST)
    assert proof["digest"] == canonical_digest(files)
    envelope = campaign._read_json(paths.root / cert.manifest.PUBLICATION)
    assert envelope["receipt_digest"] == receipt["digest"]
    assert envelope["digest"] == canonical_digest({k: v for k, v in envelope.items() if k != "digest"})
    for path in paths.repository_root.rglob("*"):
        if not path.is_file() or path in (paths.root / cert.manifest.PUBLICATION, paths.root / cert.manifest.MANIFEST):
            continue
        key = path.relative_to(paths.repository_root).as_posix()
        row = (files | envelope["files"])[key]
        assert row == {"mtime_ns": path.stat().st_mtime_ns, "size": path.stat().st_size,
                       "sha256": sha256(path.read_bytes()).hexdigest()}
    assert all(not Path(name).is_absolute() and ".." not in Path(name).parts for name in files)


@pytest.mark.parametrize("damage,reason", [
    ("size", "SIZE"), ("mtime", "MTIME_NS"), ("added", "FILE_SET"), ("removed", "FILE_SET"),
    ("sidecar", "FILE_SET"), ("report", "MTIME_NS"), ("carrier", "MTIME_NS"),
])
def test_readers_reject_changed_manifest_without_hashing_stores(proofs, monkeypatch, damage, reason):
    paths, contract = proofs
    _record_match(paths)
    campaign._atomic_json(paths.readiness_root / "campaign-readiness.json",
                          dict(verdict="READY_FOR_REASSESSMENT", blockers=[]))
    monkeypatch.setattr(cert.manifest, "close_input_digest", lambda *a, **k: pytest.fail("reader hashed a store"))
    assert campaign.campaign_status_v1(paths)["independent_replay"] == "MATCH"
    assert campaign.campaign_readiness_report_v1(paths)["verdict"] == "READY_FOR_REASSESSMENT"
    path = paths.intake_root("solana") / "bridge-state.sqlite3"
    if damage == "size":
        stamp = path.stat().st_mtime_ns
        path.write_bytes(path.read_bytes() + b"x")
        os.utime(path, ns=(stamp, stamp))
    elif damage == "removed":
        path.unlink()
    elif damage == "added":
        (paths.root / "reports/added.json").write_bytes(b"{}")
    elif damage == "sidecar":
        path.with_name(path.name + "-wal").touch()
    else:
        if damage == "report":
            path = paths.stop_seal
        if damage == "carrier":
            path = paths.finalization
        stamp = path.stat().st_mtime_ns + 1000000000
        os.utime(path, ns=(stamp, stamp))
    status = campaign.campaign_status_v1(paths)
    ready = campaign.campaign_readiness_report_v1(paths)
    assert status["certification_verdict"] == ready["certification_verdict"] == "FAIL"
    assert status["certification_cause"].startswith(f"CHANGED:{reason}:")
    assert ready["verdict"] == "NOT_READY" and cert.FAILED in ready["blockers"]
    assert cert.FAILED in status["readiness_blockers"]


def test_restored_mtime_bit_flip_fails_both_reassessments_and_offline_cli(proofs, tmp_path, monkeypatch, capsys):
    from m3m3.campaign import calibration_readiness_reassessment_v2 as cli
    from m3m3.campaign import campaign_reassessment_v2 as reassessment
    from m3m3.campaign import offline_replay_v1 as offline

    paths, contract = proofs
    _record_match(paths)
    cli._require_campaign_certification(paths.feature_root)
    path = paths.intake_root("solana") / "bridge-state.sqlite3"
    before = path.stat()
    contents = bytearray(path.read_bytes())
    contents[-1] ^= 1
    path.write_bytes(contents)
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert path.stat().st_mtime_ns == before.st_mtime_ns and path.stat().st_size == before.st_size
    lifecycle = campaign._read_json(paths.lifecycle)
    assert cert.verified(paths.root, contract, lifecycle, paths.chains, full=False)
    assert not cert.verified(paths.root, contract, lifecycle, paths.chains)
    with pytest.raises(ValueError, match="CHANGED:SHA256:.*bridge-state"):
        cli._require_campaign_certification(paths.feature_root)
    with pytest.raises(ValueError, match="CHANGED:SHA256:.*bridge-state"):
        reassessment.reassess_campaign_v2(paths, build_dataset=lambda *a, **k: pytest.fail("dataset read"))
    monkeypatch.setattr(offline, "_replay", lambda *a, **k: pytest.fail("replayed altered input"))
    assert offline.main(["--campaign-id", paths.campaign_id, "--repository-root", str(paths.repository_root),
                         "--work-dir", str(tmp_path / "replay")]) == 2
    assert "CHANGED:SHA256:" in capsys.readouterr().err
    assert "CHANGED:SHA256:" in campaign._read_json(paths.readiness_root / "offline-replay.json")["error"]
    status = campaign.campaign_status_v1(paths)
    assert status["independent_replay"] == "ERROR" and cert.FAILED in status["readiness_blockers"]
    assert status["certification_verdict"] == "FAIL" and "CHANGED:SHA256:" in status["certification_cause"]


@pytest.mark.parametrize("field,bad", [
    ("campaign_id", "other"), ("code_head", "x"), ("executed_code_head", "x"),
    ("code_head_match", False), ("sources_unchanged", False), ("campaign_state", "FAILED"),
    ("status", "ERROR"), ("certification.digest", "0" * 64), ("certification.status", "ERROR"),
    ("reference_scheduler.status", "MISMATCH"), ("discard_sample.status", "ERROR"),
    ("chains", {}), ("chains.solana.status", "DIVERGED"), ("schema_version", "other"),
    ("chain_scope", ["robinhood"]), ("executed_tree_clean", False),
])
def test_readiness_requires_matching_global_replay(proofs, field, bad):
    paths, contract = proofs
    lifecycle = campaign._read_json(paths.lifecycle)
    assert cert.REPLAY_PENDING in campaign.campaign_status_v1(paths)["readiness_blockers"]
    with pytest.raises(ValueError, match=cert.REPLAY_PENDING):
        cert.require_reassessment(paths.root, contract, lifecycle, paths.chains)
    report = target = _record_match(paths)
    assert campaign.campaign_status_v1(paths)["readiness_blockers"] == []
    *parents, key = field.split(".")
    for parent in parents:
        target = target[parent]
    target[key] = bad
    campaign._atomic_json(paths.readiness_root / "offline-replay.json", report)
    status = campaign.campaign_status_v1(paths)
    assert status["certification_verdict"] == "PASS" and status["independent_replay"] == "ERROR"
    assert cert.REPLAY_ERROR in status["readiness_blockers"]
    with pytest.raises(ValueError, match=cert.REPLAY_ERROR):
        cert.require_reassessment(paths.root, contract, lifecycle, paths.chains)


def test_dashboard_displays_certification_beside_replay():
    static = Path(campaign.__file__).parents[1] / "dashboard/static"
    assert 'id="close-certification" hidden' in (static / "index.html").read_text(encoding="utf-8")
    script = (static / "app.js").read_text(encoding="utf-8")
    assert 'certification.hidden=!status.certification_verdict' in script
    assert 'Certification ${status.certification_verdict}' in script
    assert 'status.certification_summary' in script
    assert 'certification.className=tone(status.certification_verdict)' in script


@pytest.mark.parametrize("rounding", [None, 1, 2])
def test_full_checks_survive_timestamp_loss_but_detect_content_changes(proofs, tmp_path, rounding):
    original, contract = proofs
    copy = campaign.CampaignPathsV1.create(original.campaign_id, tmp_path / "copy")
    shutil.copytree(tmp_path / "data", copy.repository_root / "data", copy_function=shutil.copyfile)
    for path in copy.repository_root.rglob("*"):
        if path.is_file():
            if rounding:
                original_ns = (tmp_path / path.relative_to(copy.repository_root)).stat().st_mtime_ns
                quantum = rounding * 10**9
                stamp = original_ns // quantum * quantum
                os.utime(path, ns=(stamp, stamp))
    # Coarse filesystems can give a fresh copy its source's timestamp.
    if rounding is None:
        os.utime(copy.market_db, (1, 1))
    lifecycle = campaign._read_json(copy.lifecycle)
    _record_match(copy)
    assert not cert.verified(copy.root, contract, lifecycle, copy.chains, full=False)
    cert.require_reassessment(copy.root, contract, lifecycle, copy.chains)
    copy.market_db.write_bytes(b"market datA")
    with pytest.raises(ValueError, match="CHANGED:SHA256:.*shadow.sqlite3"):
        cert.require_reassessment(copy.root, contract, lifecycle, copy.chains)


@pytest.mark.parametrize("relative", ["lifecycle.jsonl", "reports/close-attempts/001/retry.json"])
def test_terminal_history_is_bound(proofs, relative):
    paths, contract = proofs
    with (paths.root / relative).open("ab") as stream:
        stream.write(b" ")
    lifecycle = campaign._read_json(paths.lifecycle)
    assert not cert.verified(paths.root, contract, lifecycle, paths.chains)
    assert campaign.campaign_status_v1(paths)["certification_verdict"] == "FAIL"


@pytest.mark.parametrize("value", ["INVALID", "aborted"])
def test_operator_classification_blocks_even_a_recorded_match(proofs, value):
    paths, contract = proofs
    _record_match(paths)
    campaign._atomic_json(paths.classification, {"classification": value})
    reason = f"CAMPAIGN_{value.upper()}"
    assert reason in campaign.campaign_status_v1(paths)["readiness_blockers"]
    assert reason in campaign.campaign_readiness_report_v1(paths)["blockers"]
    with pytest.raises(ValueError, match=reason):
        cert.require_reassessment(paths.root, contract, campaign._read_json(paths.lifecycle), paths.chains)


def test_operational_files_can_change_after_close(proofs, monkeypatch):
    paths, contract = proofs
    monkeypatch.setattr(campaign, "_repo_root", lambda: paths.repository_root)
    log = paths.root / "logs/manager.log"
    log.parent.mkdir()
    with log.open("ab") as stream:
        for i in range(2):
            stream.write(b"additional stderr\n")
            stream.flush()
            assert campaign.main(["stop", "--campaign-id", paths.campaign_id]) == 0
            campaign._atomic_json(paths.checkpoint_request, {"iteration": i})
            for name in ("manager.json", ".manager.json.exit.tmp", "campaign-state.json",
                         "campaign-state.json.writer.lock", "campaign-state.json.writer.lock.gate",
                         "campaign-state.json.writer.lock.stale.old"):
                campaign._atomic_json(paths.root / "process" / name, {"iteration": i})
            assert campaign.campaign_status_v1(paths)["certification_verdict"] == "PASS"
            assert cert.verified(paths.root, contract, campaign._read_json(paths.lifecycle), paths.chains)
    # A nested operational-looking name in another evidence tree is still evidence.
    campaign._atomic_json(paths.market_root / "logs/extra.json", {})
    assert campaign.campaign_status_v1(paths)["certification_verdict"] == "FAIL"


@pytest.mark.parametrize("name", ["gecko-budget.sqlite3", "extra.json", "nested/manager.json",
                                  "nested/campaign-state.json.writer.lock"])
def test_process_evidence_stays_bound(proofs, name):
    paths, contract = proofs
    target = paths.root / "process" / name
    lifecycle = campaign._read_json(paths.lifecycle)
    if name == "gecko-budget.sqlite3":
        stamp = target.stat().st_mtime_ns
        target.write_bytes(b"budget datA")
        os.utime(target, ns=(stamp, stamp))
        assert cert.verified(paths.root, contract, lifecycle, paths.chains, full=False)
        assert cert.verification_error(paths.root, contract, lifecycle, paths.chains, full=True).startswith("CHANGED:SHA256:")
    else:
        campaign._atomic_json(target, {})
        assert not cert.verified(paths.root, contract, lifecycle, paths.chains, full=False)
    assert not cert.verified(paths.root, contract, lifecycle, paths.chains)


@pytest.mark.parametrize("target", ["logs", "control", "process/manager.json"])
def test_operational_exclusions_reject_redirects(proofs, monkeypatch, target):
    paths, _ = proofs
    redirected = paths.root / target
    if redirected == paths.manager_pid:
        redirected.touch()
    else:
        redirected.mkdir()
    original = Path.lstat

    def reparse(path):
        info = original(path)
        if path == redirected:
            return SimpleNamespace(st_mode=info.st_mode, st_reparse_tag=0xA0000003)
        return info

    monkeypatch.setattr(Path, "lstat", reparse)
    with pytest.raises(ValueError, match="REDIRECTED_EVIDENCE"):
        cert.manifest.capture(paths.root)


@pytest.mark.parametrize("kind", ["symlink", "reparse"])
def test_redirected_evidence_is_refused_even_when_target_bytes_match(proofs, monkeypatch, kind):
    import stat

    paths, contract = proofs
    original = Path.lstat

    def redirected(path):
        result = original(path)
        if path == paths.market_db:
            return SimpleNamespace(st_mode=stat.S_IFLNK if kind == "symlink" else result.st_mode,
                                   st_reparse_tag=0 if kind == "symlink" else 0xA0000003)
        return result

    # Works on Windows accounts without the symlink creation privilege.
    monkeypatch.setattr(Path, "lstat", redirected)
    with pytest.raises(ValueError, match="REDIRECTED_EVIDENCE:shadow.sqlite3"):
        cert.manifest.capture(paths.root)
    assert not cert.verified(paths.root, contract, campaign._read_json(paths.lifecycle), paths.chains)


def test_change_during_hash_is_refused(proofs, monkeypatch):
    paths, _ = proofs
    digest = cert.manifest.close_input_digest

    def change_after_read(path, **kwargs):
        result = digest(path, **kwargs)
        if path == paths.market_db:
            path.write_bytes(b"changed while reading")
        return result

    monkeypatch.setattr(cert.manifest, "close_input_digest", change_after_read)
    with pytest.raises(ValueError, match="EVIDENCE_CHANGED_DURING_HASH:shadow.sqlite3"):
        cert.manifest.capture(paths.root)


def test_status_reuses_parsed_manifest_but_checks_actual_bytes(proofs):
    paths, _ = proofs
    cert.manifest._decode.cache_clear()
    for _ in range(2):
        assert campaign.campaign_status_v1(paths)["certification_verdict"] == "PASS"
    assert cert.manifest._decode.cache_info().misses == 1
    target = paths.root / cert.manifest.MANIFEST
    stamp = target.stat().st_mtime_ns
    # Keep a structurally valid map with unchanged stat fields. Only the
    # receipt's digest distinguishes it during a cheap poll.
    files = campaign._read_json(target)
    entry = files[paths.market_db.relative_to(paths.repository_root).as_posix()]
    entry["sha256"] = "0" * 64
    campaign._atomic_json(target, files)
    os.utime(target, ns=(stamp, stamp))
    status = campaign.campaign_status_v1(paths)
    assert status["certification_verdict"] == "FAIL"
    assert status["certification_cause"] == "CHANGED:MANIFEST_DIGEST"


def test_executing_tree_uses_porcelain_and_fails_closed(monkeypatch, tmp_path):
    from m3m3.campaign import offline_replay_v1 as offline

    run = Mock()
    monkeypatch.setattr(offline.subprocess, "run", run)
    package = tmp_path / "nonstandard" / "layout" / "package" / "__init__.py"
    monkeypatch.setattr(offline.m3m3, "__file__", str(package))
    for raw, clean in ((b"", True), (b"?? extra\n", False), (b" M tracked.py\n", False)):
        run.reset_mock()
        run.side_effect = [SimpleNamespace(stdout=f"{tmp_path}\n"), SimpleNamespace(stdout=raw)]
        assert offline.executing_tree_clean_v1() is clean
        resolve, status = run.call_args_list
        assert resolve.args[0] == ["git", "rev-parse", "--show-toplevel"]
        assert resolve.kwargs["cwd"] == package.parent
        assert resolve.kwargs["check"] and status.kwargs["check"]
        assert run.call_args.args[0] == ["git", "status", "--porcelain"]
        assert status.kwargs["cwd"] == tmp_path
    run.side_effect = [SimpleNamespace(stdout="\n")]
    assert not offline.executing_tree_clean_v1()
    run.side_effect = [SimpleNamespace(stdout=f"{tmp_path}\n"), OSError("status failed")]
    assert not offline.executing_tree_clean_v1()
    run.side_effect = OSError("git missing")
    assert not offline.executing_tree_clean_v1()


@pytest.mark.parametrize("damage", ["none", "receipt", "carrier", "evidence", "metadata", "intent",
                                    "early_replay", "missing_report", "intent_digest"])
def test_publication_recovery_requires_original_receipt_and_unchanged_files(proofs, monkeypatch, damage):
    paths, contract = proofs
    manifest = cert.manifest
    publication = paths.root / manifest.PUBLICATION
    publication.unlink()
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager.paths, manager.contract, manager.chains = paths, contract, paths.chains
    manager.policy = SimpleNamespace(close_certification=True)
    write = campaign._atomic_json
    polls = []

    def interrupted(path, value):
        if path == publication:
            status = campaign.campaign_status_v1(paths)
            polls.append(status["certification_verdict"])
            assert cert.PENDING in status["readiness_blockers"]
            assert not cert.verified(paths.root, contract, status["lifecycle"], paths.chains)
            raise PermissionError("locked")
        write(path, value)

    waits = []
    with monkeypatch.context() as locked:
        locked.setattr(campaign, "_atomic_json", interrupted)
        locked.setattr(campaign, "time", SimpleNamespace(monotonic=lambda: sum(waits), sleep=waits.append))
        manager._publish_close({"recorded_at_utc": "2026-01-01T00:00:00Z", "checkpoint_id": "test"}, [])
    assert waits[:4] == [0.05, 0.1, 0.2, 0.4] and max(waits) == 0.5
    assert sum(waits) == pytest.approx(5.0)
    assert polls == ["PENDING"] * len(waits) and manager._certification_failed
    assert not publication.exists()
    monkeypatch.setattr(campaign, "_repo_root", lambda: paths.repository_root)
    if damage == "receipt":
        lifecycle = campaign._read_json(paths.lifecycle)
        lifecycle["certification"]["digest"] = "0" * 64
        write(paths.lifecycle, lifecycle)
    elif damage == "carrier":
        # A change outside the receipt, even with identical size and timestamp.
        stamp = paths.lifecycle.stat().st_mtime_ns
        raw = paths.lifecycle.read_bytes()
        assert b'"last_checkpoint_id": "test"' in raw
        paths.lifecycle.write_bytes(raw.replace(b'"last_checkpoint_id": "test"', b'"last_checkpoint_id": "fake"'))
        os.utime(paths.lifecycle, ns=(stamp, stamp))
    elif damage in {"metadata", "evidence"}:
        stamp = paths.market_db.stat().st_mtime_ns
        if damage == "metadata":
            stamp += 10**9
        else:
            paths.market_db.write_bytes(b"market datA")
        os.utime(paths.market_db, ns=(stamp, stamp))
    elif damage == "intent":
        (paths.root / manifest.INTENT).unlink()
    elif damage == "intent_digest":
        pending = paths.root / manifest.INTENT
        write(pending, {**campaign._read_json(pending), "receipt_digest": "0" * 64})
        # Check before recovery can mark the intent as refused.
        assert campaign.campaign_status_v1(paths)["certification_verdict"] == "FAIL"
    elif damage == "missing_report":
        (paths.root / "reports/final-report.json").unlink()
    elif damage == "early_replay":
        from m3m3.campaign import offline_replay_v1 as offline

        with pytest.raises(ValueError, match=cert.PENDING):
            offline.offline_replay_campaign_v1(paths, work_dir=paths.repository_root / "early")
        assert campaign.campaign_status_v1(paths)["certification_verdict"] == "PENDING"
    result = campaign.main(["recover-finalization", "--campaign-id", paths.campaign_id])
    status = campaign.campaign_status_v1(paths)
    if damage in {"none", "early_replay"}:
        assert result == 0 and status["certification_verdict"] == "PASS"
        assert cert.verified(paths.root, contract, status["lifecycle"], paths.chains)
        assert not (paths.root / manifest.INTENT).exists()
        # A completed publication cannot be silently re-baselined after deletion.
        publication.unlink()
        with pytest.raises(ValueError, match="MISSING_PUBLICATION_INTENT"):
            campaign.recover_stopping_campaign_v1(paths)
    else:
        assert result == 2 and not publication.exists()
        assert status["certification_verdict"] == "FAIL"
