"""Synthetic transports and existing writers, without a network or a running campaign."""
from contextlib import closing
from http.client import IncompleteRead
import json
from pathlib import Path
import sqlite3
import sys
from unittest.mock import Mock

import pytest

from m3m3.campaign import channel_bytes_v1 as counters
from m3m3.campaign import close_certification_v1 as cert
from m3m3.campaign import liquidity_loss_v1 as liquidity
from m3m3.campaign import outcome_reference_v1 as ref
from m3m3.campaign import outcome_reference_v2 as v2
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import reference_coverage_v1 as coverage
from m3m3.ingestion.gecko import shadow_v1 as gecko
from m3m3.ingestion.gmgn import shadow_runner_v1 as gmgn
from test_close_certification_v1 import proofs, unknown_coverage
from test_gecko_shadow_v1 import RecordingOpener, payload
from test_gmgn_shadow_runner_v1 import _discovery_token
from test_market_originals_v1 import Response, body
from test_outcome_reference_v2 import Clock, at, register


def totals(root, channel):
    return counters.summary(root, at(0), at(7200))["channels"][channel]


def discovery_rows(db):
    return {table: [tuple(row) for row in db.execute(f"SELECT * FROM {table}")] for table in (
        "shadow_v1_raw_evidence", "shadow_v1_observations", "shadow_v1_feature_values",
    )}


def test_gecko_live_only_whole_payload_once_and_no_changed_inputs(tmp_path, monkeypatch):
    value = payload()
    value["untouched"] = ["outside", "the", "projection"]
    monkeypatch.setattr(gecko, "utc_now_iso", lambda: at(1))
    monkeypatch.delenv(counters.LOG_ENV, raising=False)

    def run(name):
        opener = RecordingOpener(value)
        client = gecko.GeckoClient(opener=opener, wall_clock=lambda: at(0))
        with closing(gecko.open_gecko_shadow_v1(tmp_path / name)) as db:
            options = dict(client=client, chains=("sol",), views=("new_pools",), canonical_output=True)
            assert gecko.run_cycle(db, **options).persisted == 1
            assert gecko.run_cycle(db, **options).duplicates == 1
            assert len(opener.calls) == 1
            assert gecko.run_cycle(db, **{**options, "views": ("top_pools",)}).persisted == 1
            assert len(opener.calls) == 2
            raw, = db.execute("SELECT canonical_raw_json FROM gecko_shadow_v1_raw_evidence").fetchone()
            assert json.loads(raw) == value
            return discovery_rows(db), len(raw.encode())

    baseline = run("before")
    assert not (tmp_path / "logs").exists()
    monkeypatch.setenv(counters.LOG_ENV, str(tmp_path / "logs"))
    assert run("after") == baseline
    stats = totals(tmp_path, counters.GECKO)
    assert stats["requests_made"] == 2
    assert stats["bytes_received"] == stats["exact_body_append_bytes"] == 2 * len(json.dumps(value).encode())
    assert stats["original_bytes_kept"] == stats["mirrored_bytes"] == baseline[1]
    assert stats["additional_original_bytes"] == 0
    assert stats["estimates"]["24h"]["requests_made"] == 24
    assert stats["estimates"]["7d"]["bytes_received"] == stats["bytes_received"] * 84
    assert b"untouched" not in counters._path(tmp_path / "logs", counters.GECKO).read_bytes()


def test_no_budget_no_request_but_invalid_json_counts(tmp_path, monkeypatch):
    monkeypatch.setenv(counters.LOG_ENV, str(tmp_path / "logs"))
    with closing(gecko.open_gecko_shadow_v1(tmp_path / "market")) as db:
        client = gecko.GeckoClient(opener=lambda *a, **kw: Response(b"bad"))
        options = dict(client=client, chains=("sol",), views=("new_pools",))
        assert gecko.run_cycle(db, **options).errors
        client.shared_budget = Mock()
        client.shared_budget.reserve.return_value = False
        gecko.run_cycle(db, **options)
    stats = totals(tmp_path, counters.GECKO)
    assert stats["requests_made"] == 1
    assert stats["bytes_received"] == stats["additional_original_bytes"] == 3
    assert stats["original_bytes_kept"] == 0


def test_gmgn_cli_stdout_before_limit_deduplicated_tokens_unchanged(tmp_path, monkeypatch):
    single = _discovery_token("gmgn_v1_sol_discovery.json")
    value = {"new_creation": [single], "completed": [{**single, "address": "pastCap"}], "envelope": "private"}
    raw = json.dumps(value, indent=2).replace("\n", "\r\n").encode() + b"\r\n"
    # Run the real CLI transport with Python as a local stand-in for the command.
    monkeypatch.chdir(tmp_path)
    (tmp_path / "market").write_text(f"import sys\nsys.stdout.buffer.write({raw!r})\n")
    monkeypatch.setattr(gmgn, "utc_now_iso", lambda: at(1))
    monkeypatch.delenv(counters.LOG_ENV, raising=False)

    def run(name):
        with closing(gmgn.open_shadow_v1(tmp_path / name)) as db:
            client = gmgn.GMGNClient(sys.executable)
            options = dict(client=client, limit=1, chains=("sol",))
            assert gmgn.run_shadow_cycle(db, **options).persisted == 1
            return discovery_rows(db)

    baseline = run("before")
    monkeypatch.setenv(counters.LOG_ENV, str(tmp_path / "logs"))
    assert run("after") == baseline
    stored, = baseline["shadow_v1_raw_evidence"]
    assert json.loads(stored[1]) == {**single, "_gmgn_category": "new_creation"}
    stats = totals(tmp_path, counters.GMGN)
    assert stats["requests_made"] == 1
    assert stats["original_bytes_kept"] == len(stored[1].encode())
    assert stats["bytes_received"] == stats["additional_original_bytes"] == len(raw)
    assert "pastCap" not in counters._path(tmp_path / "logs", counters.GMGN).read_text()
    monkeypatch.setenv(counters.LOG_ENV, str(tmp_path / "market"))  # Not a directory.
    assert run("failed-telemetry") == baseline


def test_prices_and_lookup_counts_match_with_identical_replay_and_coverage(tmp_path, monkeypatch):
    raw = body(reserve=0)
    page = b'{"data":[]}\n'

    def run(enabled):
        clock = Clock()
        worker = v2.OutcomeReferenceV2(
            tmp_path / str(enabled), tmp_path / "m", tmp_path / "b", tmp_path / "l", 120,
            clock=clock, capture_market_originals=enabled, liquidity_loss_verification=True,
        )
        price = Mock(side_effect=lambda *a, **kw: Response(raw))
        lookup = Mock(side_effect=lambda *a, **kw: Response(page))
        monkeypatch.setattr(ref, "urlopen", price)
        monkeypatch.setattr(liquidity, "urlopen", lookup)
        with closing(worker._open()) as db:
            with db:
                register(worker, db, "mint")
            for clock.seconds in (130, 330, 365):
                worker.tick(db)
            worker.tick(db, final_at=at(450))
            assert (price.call_count, lookup.call_count) == (2, 1)
            proof = v2.replay_scheduler(db, at(450), at(0), 120, None, liquidity_loss_verification=True,
                                        capture_market_originals=enabled)
            # Guard against research-table access by either production reader.
            def guard(action, table, *args):
                if action == sqlite3.SQLITE_READ and table in (v2.originals.TABLE, v2.originals.OMISSIONS):
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            db.set_authorizer(guard)
            assert proof == v2.close_evidence(db, at(450), at(0), liquidity_loss_verification=True, reject_bool=enabled)
            return proof, coverage.coverage_metrics(db, at(450), register=db, bridges={}, reject_bool=enabled)

    assert run(False) == run(True)
    prices = totals(tmp_path, counters.PRICE)
    assert prices["requests_made"] == 2 and prices["original_bytes_kept"] == 0
    assert prices["bytes_received"] == prices["additional_original_bytes"] == prices["new_original_bytes_kept"] == 2 * len(raw)
    lookups = totals(tmp_path, counters.LIQUIDITY)
    assert lookups["requests_made"] == 1 and lookups["additional_original_bytes"] == 0
    assert lookups["bytes_received"] == lookups["original_bytes_kept"] == len(page)


def test_diagnostics_do_not_enter_proofs_or_receipt(proofs):
    paths, contract = proofs
    root = paths.root
    final = campaign._read_json(root / "reports/final-report.json")
    before = cert.evaluate(root, contract, final, ("solana",))
    assert before["verdict"] == "PASS"
    counters.Transfer(root / "logs", counters.GMGN, 1, 200, 30).append(committed=True)
    final["channel_bytes"] = counters.summary(root, at(0), at(7200))
    assert cert.evaluate(root, contract, final, ("solana",)) == before
    counters._path(root / "logs", counters.PRICE).write_bytes(b"{")
    assert totals(root, counters.PRICE)["status"] == "INCOMPLETE"
    assert totals(root, counters.LIQUIDITY)["status"] == "NO_RECORDS"
    assert cert.verified(root, contract, campaign._read_json(paths.lifecycle), ("solana",))


def test_missing_cli_and_empty_log_are_not_zero_demand(tmp_path, monkeypatch):
    monkeypatch.setenv(counters.LOG_ENV, str(tmp_path / "logs"))
    with closing(gmgn.open_shadow_v1(tmp_path / "db")) as db:
        client = gmgn.GMGNClient(str(tmp_path / "missing.exe"))
        assert gmgn.run_shadow_cycle(db, client=client, chains=("sol",)).errors == 1
    assert totals(tmp_path, counters.GMGN)["status"] == "NO_RECORDS"
    (tmp_path / "logs").mkdir(exist_ok=True)
    counters._path(tmp_path / "logs", counters.GMGN).touch()
    stats = totals(tmp_path, counters.GMGN)
    assert stats["status"] == "NO_RECORDS" and not stats["estimates"]


@pytest.mark.parametrize("enabled", [False, True])
def test_launcher_freezes_worker_option_and_sanitizes_inherited_switch(tmp_path, monkeypatch, enabled):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    monkeypatch.setenv(counters.LOG_ENV, "wrong")
    create = Mock(side_effect=RuntimeError("parse only"))
    monkeypatch.setattr(campaign, "create_campaign_v1", create)
    with pytest.raises(RuntimeError, match="parse only"):
        campaign.main(["start", "--duration-seconds", "7200", "--checkpoint-interval", "1800",
                       "--reference-scheduler", "v2", "--reference-requests-per-hour", "120",
                       *(["--capture-market-originals"] if enabled else [])])
    manager = object.__new__(campaign.ProspectiveCalibrationCampaignV1)
    manager.paths = campaign.CampaignPathsV1.create("test", tmp_path)
    manager.strict_evidence = False
    manager.policy = create.call_args.args[1]
    manager.contract = {"created_at_utc": at(0)}
    assert manager._reference_collector().capture_market_originals is enabled
    env = manager._sanitise_process_environment()
    assert env.get(counters.LOG_ENV) == (str(manager.paths.root / "logs") if enabled else None)

def test_incomplete_reads_count_only_bytes_exposed_by_transport(tmp_path, monkeypatch):
    class Broken(Response):
        def read(self, *args):
            raise IncompleteRead(b"partial", 90)

    monkeypatch.setenv(counters.LOG_ENV, str(tmp_path / "logs"))
    with closing(gecko.open_gecko_shadow_v1(tmp_path / "market")) as db:
        client = gecko.GeckoClient(opener=lambda *a, **kw: Broken())
        assert gecko.run_cycle(db, client=client, chains=("sol",), views=("new_pools",)).errors
    stats = totals(tmp_path, counters.GECKO)
    assert stats["bytes_received"] == 7 * stats["requests_made"] > 0
    assert stats["original_bytes_kept"] == 0
    transfer = counters.Transfer(tmp_path / "logs", counters.LIQUIDITY, requests=1)
    monkeypatch.setattr(liquidity, "urlopen", lambda *a, **kw: Broken())
    assert liquidity.fetch_token_pools("mint", transfer=transfer) == (None, "PROVIDER_ERROR", None)
    assert transfer.received == 7


def test_timed_out_cli_counts_partial_stdout(tmp_path, monkeypatch):
    import subprocess

    monkeypatch.chdir(tmp_path)
    (tmp_path / "market").write_text("import sys, time\nsys.stdout.buffer.write(b'partial')\nsys.stdout.flush()\ntime.sleep(30)")
    client = gmgn.GMGNClient(sys.executable)
    client.transfer = counters.Transfer(tmp_path, counters.GMGN)
    with pytest.raises(subprocess.TimeoutExpired):
        client.run(["market", "trenches"], timeout_seconds=2)
    assert client.transfer.requests == 1 and client.transfer.received == 7
