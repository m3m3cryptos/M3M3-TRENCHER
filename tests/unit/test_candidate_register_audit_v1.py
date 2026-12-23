from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
from queue import SimpleQueue
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from m3m3.campaign import candidate_register_v1 as journal
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.ingestion.gecko import shadow_v1 as gecko
from m3m3.ingestion.gmgn import shadow_runner_v1 as gmgn
from m3m3.ingestion.solana.token_evidence_v1 import SolanaTokenEvidenceClientV1
from m3m3.storage.gecko_shadow_v1 import open_gecko_shadow_v1
from m3m3.storage.shadow_v1 import open_shadow_v1
from test_admission_market_and_reference_v1 import at
from test_gecko_shadow_v1 import FakeClient
from test_gmgn_shadow_runner_v1 import DiscoveryClient, _discovery_token
from test_live_feature_evidence_acquisition_v1 import Response, TOKEN


def _feed(path, payloads):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE decision_intake_admission_v1 (
            sequence INTEGER PRIMARY KEY, source_name, token_address, available_at_utc, payload_json)""")
        db.executemany("INSERT INTO decision_intake_admission_v1 VALUES (?,?,?,?,?)", (
            (seq, "FUSED_SNAPSHOTS", "mint", at(seq), json.dumps(payload))
            for seq, payload in enumerate(payloads, 1)
        ))


def _payload(snapshot):
    # Optional legacy fields are deliberately absent.
    return {"market_snapshot_id": snapshot, "verdict": {"state": "ADMITTED", "reason": "RULES_SATISFIED"}}


def test_candidate_drops_persist_first_error_and_merge_writer_processes(tmp_path, monkeypatch):
    path = tmp_path / journal.REGISTER_FILENAME
    with closing(journal._open(path)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert db.execute("PRAGMA busy_timeout").fetchone()[0] > 1000

    def failed_open(_path):
        raise sqlite3.OperationalError("injected first write failure")

    with monkeypatch.context() as patch:
        patch.setattr(journal, "_open", failed_open)
        journal.record([object(), object()], path)
    journal.record_mint_supplies(path, [object()], at(1))

    # This process has independent counters and exits before the manager reads its receipt.
    child = subprocess.run([
        sys.executable, "-c",
        "import sys; from m3m3.campaign.candidate_register_v1 import record; "
        "record([object()], sys.argv[1])",
        str(path),
    ], capture_output=True, timeout=15, check=True)
    assert b"candidate register loss" in child.stderr
    receipts = [json.loads(file.read_text(encoding="utf-8")) for file in path.with_suffix(".drops").glob("*.json")]
    assert sorted(row["dropped_writes"] for row in receipts) == [1, 3]
    assert len({row["pid"] for row in receipts}) == 2
    assert next(row for row in receipts if row["dropped_writes"] == 3)["first_error"] == {
        "operation": "candidate_events", "type": "OperationalError", "message": "injected first write failure",
    }
    report = journal.close_report(path, {"sync_complete": True, "admission_backlog": {}})
    assert report["status"] == "INCOMPLETE" and report["dropped_writes"] == 4
    assert report["dropped_by_operation"] == {"candidate_events": 3, "mint_supply": 1}
    assert report["unattributed_drops"] == 0
    assert all(v["first_at_utc"] <= v["last_at_utc"]
               for receipt in receipts for v in receipt["operations"].values())
    assert report["receipt_errors"] == []


def test_full_register_keeps_a_loss_receipt_across_writer_reopen(tmp_path, monkeypatch):
    path = tmp_path / journal.REGISTER_FILENAME
    journal.initialize_register(path)
    with closing(journal._open(path)) as db:
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        assert db.execute("PRAGMA max_page_count").fetchone()[0] * page_size == journal.STORE_MAX_BYTES
        used = db.execute("PRAGMA page_count").fetchone()[0]
    monkeypatch.setattr(journal, "STORE_MAX_BYTES", used * page_size)
    row = ("discovery", "1", "solana", "mint", None, "fixture", at(1),
           None, None, "FORWARDED", None, 1, {"raw": "x" * (page_size * 3)})
    for _ in range(2):
        journal.record([row], path, operation="gecko_discovery")
    report = journal.close_report(path, {"sync_complete": True})
    assert report["status"] == "INCOMPLETE"
    assert report["dropped_by_operation"] == {"gecko_discovery": 2}
    assert report["writer_drops"][0]["operations"]["gecko_discovery"]["failures"] == 2
    with closing(journal.readonly(path)) as db:
        assert db.execute("SELECT COUNT(*) FROM candidate_events").fetchone() == (0,)


def test_unsealed_writer_makes_the_register_incomplete(tmp_path):
    path = tmp_path / journal.REGISTER_FILENAME
    subprocess.run([
        sys.executable, "-c",
        "import os, sys; from m3m3.campaign.candidate_register_v1 import _mark_writer; "
        "_mark_writer(sys.argv[1]); os._exit(0)",
        str(path),
    ], timeout=15, check=True)
    report = journal.close_report(path, {"sync_complete": True, "admission_backlog": {}})
    assert report["dropped_writes"] == 0
    assert report["status"] == "INCOMPLETE" and len(report["receipt_errors"]) == 1


def test_nonduplicate_sql_constraints_are_counted_as_drops(tmp_path):
    path = tmp_path / journal.REGISTER_FILENAME
    no_source = ("discovery", "1", "sol", "mint", None, None, at(1), None, None, "FORWARDED", None, 1, {})
    journal.record([no_source], path)
    report = journal.close_report(path, {"sync_complete": True, "admission_backlog": {}})
    assert report["status"] == "INCOMPLETE" and report["dropped_writes"] == 1
    assert report["writer_drops"][0]["first_error"]["type"] == "IntegrityError"


def test_malformed_admission_is_counted_and_sync_continues(tmp_path):
    path, feed = tmp_path / journal.REGISTER_FILENAME, tmp_path / "bridge.sqlite3"
    invalid_rule = _payload("bad-rule")
    invalid_rule["verdict"]["primary_rule"] = 99
    _feed(feed, [_payload("first"), invalid_rule, {"verdict": {}}, _payload("last")])
    assert journal.sync_admission(path, {"solana": feed}) == {
        "sync_complete": True, "admission_backlog": {"solana": 0},
    }
    with closing(journal.readonly(path)) as db:
        assert list(db.execute("SELECT snapshot_id FROM candidate_events ORDER BY sequence")) == [("first",), ("last",)]
        assert list(db.execute("SELECT sequence FROM admission_cursor")) == [(4,)]
    report = journal.close_report(path, {"sync_complete": True, "admission_backlog": {"solana": 0}})
    assert report["status"] == "INCOMPLETE" and report["dropped_writes"] == 2
    assert report["writer_drops"][0]["first_error"]["operation"] == "admission_payload"


def _manager(tmp_path, **policy):
    paths = campaign.create_campaign_v1(
        "register", campaign.CampaignPolicyV1(**policy), repository_root=tmp_path, code_head="a" * 40,
    )
    return campaign.ProspectiveCalibrationCampaignV1(paths)


def test_uncertified_register_close_preserves_e8b0df3_bytes_and_writer_lifetime(tmp_path):
    manager = _manager(tmp_path, candidate_register=True)
    manager._close_pipeline(clean=True)
    path = manager.paths.root / journal.REGISTER_FILENAME
    assert journal._receipt_path(path).with_suffix(".pending").read_bytes() == b""
    report = tmp_path / "report.json"
    campaign._atomic_json(report, manager._candidate_register_close)
    assert sha256(report.read_bytes()).hexdigest() == "1a77464535c8dda03f8a1abfe29a2bc3c99a9daa1f41269fff3b4a94b765fac6"


@pytest.mark.parametrize("damage", ["missing", "nonempty", "redirected", "symlink", "reparse", "locked", "unowned"])
def test_certified_seal_requires_own_intact_marker(tmp_path, monkeypatch, damage):
    path = tmp_path / journal.REGISTER_FILENAME
    target = journal._receipt_path(path)
    marker = target.with_suffix(".pending")
    journal._mark_writer(path)
    if damage == "missing":
        marker.unlink()
    elif damage == "nonempty":
        marker.write_bytes(b"unexpected")
    elif damage == "redirected":
        resolve = Path.resolve
        monkeypatch.setattr(Path, "resolve", lambda p, **kw: tmp_path if p == marker.parent else resolve(p, **kw))
    elif damage in ("symlink", "reparse"):
        # Model both indicators without requiring Windows symlink privileges.
        lstat = Path.lstat
        info = SimpleNamespace(st_mode=0o120777 if damage == "symlink" else 0o100644,
                               st_reparse_tag=int(damage == "reparse"), st_size=0)
        monkeypatch.setattr(Path, "lstat", lambda p: info if p == marker else lstat(p))
    elif damage == "locked":
        unlink = Path.unlink

        def deny(p, **kw):
            if p == marker:
                raise PermissionError("locked")
            return unlink(p, **kw)

        monkeypatch.setattr(Path, "unlink", deny)
    else:
        journal._active_writers.remove(target)
    report = journal.close_report(path, {"sync_complete": True}, seal_writer=True)
    assert report["status"] == "INCOMPLETE" and report["receipt_errors"]
    assert marker.exists() == (damage != "missing")
    assert target not in journal._active_writers


def test_sealing_one_manager_leaves_other_registers_active_and_rearms_on_write(tmp_path):
    path = tmp_path / journal.REGISTER_FILENAME
    other = tmp_path / "other" / journal.REGISTER_FILENAME
    for store in (path, other):
        journal._mark_writer(store)
    assert journal.close_report(path, {"sync_complete": True}, seal_writer=True)["status"] == "COMPLETE"
    assert journal.drop_receipts_clear(path)
    assert journal._receipt_path(other).with_suffix(".pending").is_file()
    journal._mark_writer(path)
    assert journal._receipt_path(path).with_suffix(".pending").is_file()
    assert not journal.drop_receipts_clear(path)


def test_malformed_acquisition_journal_row_preserves_acquired_result(tmp_path):
    manager = _manager(tmp_path, candidate_register=True)
    candidate = SimpleNamespace(source_identity="id", chain="solana", token_address="mint",
                                observed_at_utc=at(0), activity_metrics=object())
    manager._fused_loader = SimpleNamespace(new_candidates=[candidate])

    def acquire(candidates, *, register):
        register(candidates[0], 1, "SELECTED", [])
        return ("acquired",)

    manager.acquirer = SimpleNamespace(acquire=acquire)
    assert manager._acquire_with_candidate_register([candidate]) == ("acquired",)
    report = journal.close_report(manager.paths.root / journal.REGISTER_FILENAME,
                                  {"sync_complete": True, "admission_backlog": {}})
    assert report["status"] == "INCOMPLETE" and report["dropped_writes"] == 1
    assert report["writer_drops"][0]["first_error"]["operation"] == "acquisition_candidate"


def test_clean_close_sync_reports_backlog_and_drains_past_old_limit(tmp_path, monkeypatch):
    manager = _manager(tmp_path, candidate_register=True)
    root = manager.paths.root
    path = root / journal.REGISTER_FILENAME
    feed = manager.paths.intake_root("solana") / "bridge-state.sqlite3"
    monkeypatch.setattr(journal, "ADMISSION_PAGE_SIZE", 2)
    _feed(feed, [_payload(f"snapshot-{i}") for i in range(37)])
    partial = journal.sync_admission(path, {"solana": feed}, max_pages=1)
    assert partial == {"sync_complete": False, "admission_backlog": {"solana": 35}}
    assert journal.close_report(path, partial)["status"] == "INCOMPLETE"
    manager._close_pipeline(clean=True)
    report = manager._candidate_register_close
    assert report["status"] == "COMPLETE" and report["sync_complete"] is True
    assert report["admission_backlog"] == {"solana": 0, "robinhood": 0}
    campaign._atomic_json(manager.paths.lifecycle, {"state": "CLOSED"})
    campaign._atomic_json(root / "reports/final-report.json", {"candidate_register": report})
    assert journal.REGISTER_INCOMPLETE not in campaign.campaign_checkpoint_readiness_blockers_v1(manager.paths)
    with closing(journal.open_candidate_register(root)) as db:
        assert db.execute("SELECT COUNT(*) FROM candidate_events").fetchone() == (37,)


def test_clean_close_contains_sync_and_reference_report_failures(tmp_path, monkeypatch):
    manager = _manager(tmp_path, candidate_register=True, reference_requests_per_minute=1)
    root = manager.paths.root

    def fail_sync(*args, **kwargs):
        raise KeyError("malformed feed")

    def fail_report():
        raise RuntimeError("side report error")

    manager.reference_outcomes = SimpleNamespace(stop=lambda *args, **kwargs: None, report=fail_report)
    monkeypatch.setattr(campaign, "sync_admission", fail_sync)
    manager._sync_candidate_admission()
    manager._close_pipeline(clean=True)
    assert manager._pipeline_closed is True
    assert manager._candidate_register_close["status"] == "INCOMPLETE"
    assert manager._candidate_register_close["dropped_writes"] == 2
    assert manager._candidate_register_close["admission_backlog"] == {"solana": None, "robinhood": None}
    reference_report = json.loads((root / "reports/outcome-reference.json").read_text(encoding="utf-8"))
    assert reference_report["worker_error"] == "RuntimeError:side report error"
    campaign._atomic_json(manager.paths.lifecycle, {"state": "CLOSED"})
    campaign._atomic_json(root / "reports/final-report.json", {"candidate_register": manager._candidate_register_close})
    assert journal.REGISTER_INCOMPLETE in campaign.campaign_checkpoint_readiness_blockers_v1(manager.paths)
    with pytest.raises(ValueError, match=journal.REGISTER_INCOMPLETE):
        journal.open_candidate_register(root)


def test_gecko_register_failure_preserves_stop_and_rolls_back(tmp_path, monkeypatch):
    path = tmp_path / journal.REGISTER_FILENAME
    stop_file = tmp_path / "stop"
    monkeypatch.setenv(journal.REGISTER_ENV, str(path))

    def stop_during_write(*args, **kwargs):
        stop_file.touch()
        raise gecko._StopRequested

    def malformed_candidate(*args, **kwargs):
        raise KeyError("candidate")

    monkeypatch.setattr(gecko, "append_gecko_observation", stop_during_write)
    monkeypatch.setattr(gecko, "gecko_candidate", malformed_candidate)
    with closing(open_gecko_shadow_v1(tmp_path / "market.sqlite3")) as db:
        with pytest.raises(gecko._StopRequested):
            gecko.run_cycle(db, client=FakeClient(), chains=("sol",), views=("new_pools",), stop_file=stop_file)
        assert db.execute("SELECT COUNT(*) FROM gecko_shadow_v1_observations").fetchone()[0] == 0
    report = journal.close_report(path, {"sync_complete": True, "admission_backlog": {}})
    assert report["status"] == "INCOMPLETE" and report["dropped_writes"] > 0
    assert report["writer_drops"][0]["first_error"]["operation"] == "gecko_discovery"


def test_gmgn_register_failure_preserves_provider_commit(tmp_path, monkeypatch):
    path = tmp_path / journal.REGISTER_FILENAME
    monkeypatch.setenv(journal.REGISTER_ENV, str(path))

    def malformed_candidate(*args, **kwargs):
        raise TypeError("candidate")

    monkeypatch.setattr(gmgn, "gmgn_candidate", malformed_candidate)
    client = DiscoveryClient({"sol": {"new_creation": [_discovery_token("gmgn_v1_sol_discovery.json")]}})
    with closing(open_shadow_v1(tmp_path / "market.sqlite3")) as db:
        assert gmgn.run_shadow_cycle(db, client=client, chains=("sol",)).persisted == 1
        assert db.execute("SELECT COUNT(*) FROM shadow_v1_observations").fetchone()[0] == 1
    report = journal.close_report(path, {"sync_complete": True, "admission_backlog": {}})
    assert report["status"] == "INCOMPLETE" and report["dropped_writes"] == 1


def test_mint_supply_probe_budget_survives_process_restart(tmp_path):
    path = tmp_path / journal.REGISTER_FILENAME
    first = 59  # Just before a wall-clock minute boundary.
    subprocess.run([
        sys.executable, "-c",
        "import sys; from m3m3.campaign.candidate_register_v1 import reserve_mint_supply_probe; "
        "assert reserve_mint_supply_probe(*sys.argv[1:])",
        str(path), TOKEN, "before-restart", at(first),
    ], timeout=15, check=True)

    # A different token and snapshot cannot bypass the persisted campaign-wide permit.
    assert not journal.reserve_mint_supply_probe(path, "other-mint", "after-restart", at(60))
    for minute in range(1, 60):
        boundary = first + minute * 60
        assert not journal.reserve_mint_supply_probe(path, TOKEN, "early", at(boundary - 0.000001))
        assert journal.reserve_mint_supply_probe(path, TOKEN, f"minute-{minute}", at(boundary))

    hour = first + 3600
    assert not journal.reserve_mint_supply_probe(path, TOKEN, "early-hour", at(hour - 0.000001))
    assert journal.reserve_mint_supply_probe(path, TOKEN, "next-hour", at(hour))
    with closing(journal.readonly(path)) as db:
        starts = db.execute("SELECT started_at FROM mint_supply_probe ORDER BY started_at").fetchall()
    assert starts == [(at(start),) for start in range(first, hour + 1, 60)]


def test_mint_supply_rpc_observer_drains_to_side_store(tmp_path, monkeypatch):
    manager = _manager(tmp_path, candidate_register=True)
    manager._mint_supply_samples = SimpleQueue()
    calls = []

    def opener(request, timeout):
        payload = json.loads(request.data)
        calls.append(payload["method"])
        if payload["method"] == "getTokenSupply":
            assert payload["params"] == [TOKEN, {"commitment": "confirmed"}]
            result = {"context": {"slot": 42}, "value": {"amount": "1000", "decimals": 6}}
        else:
            result = {"value": [{"address": "a", "amount": "500"}]}
        return Response({"jsonrpc": "2.0", "id": payload["id"], "result": result})

    rpc = SolanaTokenEvidenceClientV1(
        opener=opener, wall_clock=lambda: at(10), mint_supply_observer=manager._observe_mint_supply,
    )
    assert rpc.acquire_holder(TOKEN)["evidence_level"] == 2
    assert rpc.acquire_holder(TOKEN)["evidence_level"] == 2
    assert calls == ["getTokenSupply", "getTokenLargestAccounts"]
    monkeypatch.setattr(campaign, "utc_now", lambda: at(20))
    manager._drain_mint_supplies()
    manager._drain_mint_supplies()
    assert manager._mint_supply_samples.empty()
    with closing(journal.readonly(manager.paths.root / journal.REGISTER_FILENAME)) as db:
        rows = list(db.execute("SELECT * FROM mint_supply"))
        assert len(rows) == 1
        identity, mint, observed, available, slot, amount, decimals, source, basis, digest = rows[0]
        assert (mint, observed, available, slot, amount, decimals) == (TOKEN, at(10), at(20), 42, "1000", 6)
        assert identity and source == "solana_rpc:getTokenSupply:confirmed" and basis == "on-chain outstanding mint supply"
        assert digest == journal.canonical_digest([source, mint, slot, amount, decimals])


@pytest.mark.parametrize(("flags", "register", "reference_budget", "sample_budget"), [
    ([], False, None, None),
    (["--candidate-register"], True, None, None),
    (["--reference-outcomes"], False, 1, None),
    (["--candidate-register", "--reference-requests-per-minute", "2"], True, 2, None),
    (["--discard-sample"], True, 1, 12),
    (["--discard-sample", "--discard-sample-requests-per-hour", "0"], True, 1, 0),
])
def test_cli_research_options_are_explicit(tmp_path, monkeypatch, flags, register, reference_budget, sample_budget):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setattr(campaign, "_git_head", lambda: "a" * 40)
    monkeypatch.setattr(campaign.ProspectiveCalibrationCampaignV1, "run", lambda self: 0)
    campaign_id = "cli-register"
    assert campaign.main(["start", "--campaign-id", campaign_id, "--foreground", *flags]) == 0
    paths = campaign.CampaignPathsV1.create(campaign_id, tmp_path)
    contract = campaign._read_campaign_contract(paths.contract)
    policy = campaign.CampaignPolicyV1(candidate_register=register, reference_requests_per_minute=reference_budget,
                                      discard_sample_requests_per_hour=sample_budget)
    assert contract["policy"] == policy.to_dict() and contract["policy_digest"] == policy.policy_digest
    assert ("candidate_register" in contract["policy"]) is register
    assert contract["policy"].get("reference_requests_per_minute") == reference_budget
    assert contract["policy"].get("discard_sample_requests_per_hour") == sample_budget
    if sample_budget is None:
        assert "discard_sample_policy" not in contract
    else:
        assert contract["discard_sample_policy"] == {
            "version": "discard-sample/v2",
            "rates_digest": "23d2b5f1b5e0ae72771fab01d868524507c54964895181b7a10cdf0c34650433",
        }
